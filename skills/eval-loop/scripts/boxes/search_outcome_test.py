"""The one measure of search (boxes/score_rules.py, "the search outcome"), on
the worked examples of the study it was built from: five questions of one
real run, with the calls each try made and what came back, word for word."""
import unittest

from boxes import measure_rules
from boxes import score_rules as R

PACKAGE = {"environment": "examples", "package": "feederwatch"}


def call(mode, ids, ranked="lexical"):
    return {"mode": mode, "ids": ids, "retrieval_mode": ranked if mode == "ranked" else None}


def route(source, fields, kinds=None, state="reproduces", origin="golden_agent"):
    kinds = kinds or {}
    return {"source": source, "fields": fields, "state": state, "origin": origin,
            "needs": [f"{kinds.get(f, 'dimension')}:{source}:{f}" for f in fields]}


def routes(*rs, missing=None):
    return {"qid": "q", "routes": list(rs), "missing": missing or []}


class TheStudysExamples(unittest.TestCase):
    def test_avg_feeders_2023_needed_a_listing(self):
        """The search for "average number of feeders" returned two measures of another source. The agent
        then listed `sites` and took `avg_feeders` from the listing."""
        calls = [
            call("ranked", ["source:checklists:checklists", "measure:checklists:avg_birds_per_checklist",
                            "measure:checklists:avg_species_per_checklist", "dimension:checklists:season",
                            "source:observations:observations", "dimension:observations:season_label",
                            "dimension:observations:season", "source:sites:sites", "dimension:sites:season"]),
            call("listing", ["source:sites:sites", "measure:sites:avg_feeders",
                             "measure:sites:described_site_count", "dimension:sites:season"])]
        got = R.search_outcome(calls, routes(route("sites", ["season", "avg_feeders"], {"avg_feeders": "measure"})))
        self.assertEqual((got["search_outcome"], got["source"], got["by_listing"]),
                         ("listing", "sites", ["measure:sites:avg_feeders"]))
        self.assertEqual(got["first_missing"], ["measure:sites:avg_feeders"])
        self.assertEqual((got["searches"], got["listings"], got["ranked_by"]), (1, 1, "lexical"))

    def test_checklists_by_season_is_found_by_the_first_search_on_a_second_route(self):
        """Both tries queried `checklists`. The golden agent's route is on `observations` and reads
        `season_label`, which the search did not return. `checklists` is simply a second route."""
        calls = [call("ranked", ["source:checklists:checklists", "dimension:checklists:season",
                                 "measure:checklists:avg_birds_per_checklist", "measure:checklists:checklist_count",
                                 "source:observations:observations", "dimension:observations:season",
                                 "source:sites:sites", "dimension:sites:season", "dimension:sites:has_cats"])]
        golden = route("observations", ["season_label", "checklist_count"], {"checklist_count": "measure"})
        answer = route("checklists", ["season", "checklist_count"], {"checklist_count": "measure"}, origin="answer")
        only = R.search_outcome(calls, routes(golden))
        self.assertEqual((only["search_outcome"], only["missing"]),
                         ("never", ["dimension:observations:season_label", "measure:observations:checklist_count"]))
        got = R.search_outcome(calls, routes(golden, answer))
        self.assertEqual((got["search_outcome"], got["route"], got["source"], got["rank"]),
                         ("first_search", 1, "checklists", 1))

    def test_cats_share_2022_needed_a_second_search(self):
        """The package-wide search returned `checklist_count` on `checklists` only. A second search,
        scoped to `observations`, returned it there. Neither response alone holds the route: the
        `observations` card over both does."""
        first = call("ranked", ["source:observations:observations", "dimension:observations:sites.has_cats",
                                "dimension:observations:season_label", "dimension:observations:season",
                                "source:sites:sites", "dimension:sites:has_cats", "dimension:sites:season",
                                "source:checklists:checklists", "measure:checklists:checklist_count",
                                "dimension:checklists:season"])
        second = call("ranked", ["source:observations:observations", "measure:observations:birds_per_checklist",
                                 "measure:observations:checklist_count", "dimension:observations:checklist_id"])
        r = routes(route("observations", ["season", "checklist_count", "sites.has_cats"],
                         {"checklist_count": "measure"}))
        got = R.search_outcome([first, second], r)
        self.assertEqual((got["search_outcome"], got["source"], got["rank"], got["call"]),
                         ("later_search", "observations", 1, 1))
        self.assertEqual(got["first_missing"], ["measure:observations:checklist_count"])
        self.assertEqual(R.search_outcome([first], r)["search_outcome"], "never")
        self.assertEqual(R.search_outcome([second], r)["search_outcome"], "never", "the second response alone is not the card")

    def test_sites_with_cats_2023_never_got_the_count(self):
        """The real search problem: `observations.site_count` did not come back. The two description
        counts on `sites` came back in its place, and the answer that read them was wrong."""
        calls = [call("ranked", ["source:sites:sites", "dimension:sites:has_cats", "dimension:sites:season",
                                 "measure:sites:site_description_count", "measure:sites:described_site_count",
                                 "source:observations:observations", "dimension:observations:sites.has_cats",
                                 "dimension:observations:season", "source:checklists:checklists",
                                 "dimension:checklists:season"])]
        got = R.search_outcome(calls, routes(route("observations", ["season", "sites.has_cats", "site_count"],
                                                  {"site_count": "measure"})))
        self.assertEqual((got["search_outcome"], got["source"], got["missing"], got["rank"]),
                         ("never", "observations", ["measure:observations:site_count"], None))

    def test_sites_all_time_found_the_count_and_never_searched_for_a_season(self):
        """The data starts in 2020-21, and the question asks for all time. The route is the count and
        the season. The search asked for the count alone, so the season never came back."""
        calls = [call("ranked", ["source:observations:observations", "measure:observations:site_count",
                                 "source:sites:sites", "measure:sites:described_site_count"])]
        got = R.search_outcome(calls, routes(route("observations", ["site_count", "season"],
                                                  {"site_count": "measure"})))
        self.assertEqual((got["search_outcome"], got["missing"]), ("never", ["dimension:observations:season"]))
        # While its routes line still says the data lacks the period, it has no field to search for.
        none = R.search_outcome(calls, routes(missing=[{"term": "seasons before 2020-21", "why": "not held"}]))
        self.assertEqual(none["search_outcome"], "no_route")


class TheRule(unittest.TestCase):
    R1 = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}))

    def test_a_field_on_another_source_is_not_the_field(self):
        got = R.search_outcome([call("ranked", ["source:orders:orders", "dimension:orders:status",
                                               "source:overview:overview", "measure:overview:revenue"])], self.R1)
        self.assertEqual((got["search_outcome"], got["missing"]), ("never", ["measure:orders:revenue"]))

    def test_the_rank_is_the_source_s_place_among_the_sources_returned(self):
        got = R.search_outcome([call("ranked", ["source:overview:overview", "measure:overview:revenue",
                                               "source:orders:orders", "dimension:orders:status",
                                               "measure:orders:revenue"])], self.R1)
        self.assertEqual((got["search_outcome"], got["rank"]), ("first_search", 2))

    def test_of_two_routes_the_first_search_completes_the_higher_source_is_taken(self):
        both = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}),
                      route("overview", ["revenue"], {"revenue": "measure"}, origin="copy"))
        got = R.search_outcome([call("ranked", ["source:overview:overview", "measure:overview:revenue",
                                               "source:orders:orders", "dimension:orders:status",
                                               "measure:orders:revenue"])], both)
        self.assertEqual((got["route"], got["source"], got["rank"]), (1, "overview", 1))

    def test_an_enumeration_is_a_listing(self):
        got = R.search_outcome([call("ranked", ["source:orders:orders", "dimension:orders:status"]),
                               call("enumerated", ["source:orders:orders", "measure:orders:revenue"])], self.R1)
        self.assertEqual((got["search_outcome"], got["by_listing"]), ("listing", ["measure:orders:revenue"]))

    def test_a_listing_before_the_first_search_does_not_make_it_a_later_search(self):
        got = R.search_outcome([call("listing", ["source:orders:orders", "source:overview:overview"]),
                               call("ranked", ["source:orders:orders", "dimension:orders:status",
                                               "measure:orders:revenue"])], self.R1)
        self.assertEqual((got["search_outcome"], got["call"]), ("first_search", 1))

    def test_a_route_that_does_not_give_the_golden_s_value_is_not_read(self):
        stale = routes(route("orders", ["status"], state="differs"))
        got = R.search_outcome([call("ranked", ["source:orders:orders", "dimension:orders:status"])], stale)
        self.assertEqual(got["search_outcome"], "undecided")
        self.assertIn("no route gives the golden's value", got["note"])

    def test_what_cannot_be_read_is_not_judged(self):
        self.assertEqual(R.search_outcome([call("ranked", [])], None)["search_outcome"], "undecided")
        self.assertEqual(R.search_outcome([], self.R1)["note"], "the try sent no search")
        lost = [call("ranked", ["source:orders:orders", "dimension:orders:status"]),
                {"mode": "ranked", "ids": [], "unmeasured": True}]
        self.assertEqual(R.search_outcome(lost, self.R1)["search_outcome"], "undecided")
        # A first search that held everything is read, whatever a later call lost.
        found = [call("ranked", ["source:orders:orders", "dimension:orders:status", "measure:orders:revenue"]),
                 {"mode": "ranked", "ids": [], "unmeasured": True}]
        self.assertEqual(R.search_outcome(found, self.R1)["search_outcome"], "first_search")

    def test_fields_that_came_back_only_where_the_route_could_not_be_run_are_not_judged(self):
        r = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}),
                   route("overview", ["status", "revenue"], {"revenue": "measure"}, state="unchecked", origin="copy"))
        got = R.search_outcome([call("ranked", ["source:overview:overview", "dimension:overview:status",
                                               "measure:overview:revenue"])], r)
        self.assertEqual(got["search_outcome"], "undecided")
        self.assertIn("could not be checked", got["note"])

    def test_a_right_answer_s_route_gives_a_question_the_model_lacks_a_definition_for_a_search_outcome(self):
        """The owner's ruling: a question is not "no field to search for" when the model's fields answer
        it. The `missing` entry stays as a finding about the model. It makes the question `no_route` only
        while no right answer has given it a route."""
        lacking = [{"term": "state", "lacks": "definition"}]
        first = [call("ranked", ["source:orders:orders", "dimension:orders:status", "measure:orders:revenue"])]
        self.assertEqual(R.search_outcome(first, routes(missing=lacking))["search_outcome"], "no_route")
        answered = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}, origin="answer"), missing=lacking)
        got = R.search_outcome(first, answered)
        self.assertEqual((got["search_outcome"], got["source"], got["lacks"]), ("first_search", "orders", ""))
        self.assertEqual(R.search_outcome([call("ranked", ["source:orders:orders"])], answered)["search_outcome"], "never")
        # A route nobody answered right by does not: the golden agent's own stays unread on such a line.
        agent = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}), missing=lacking)
        self.assertEqual(R.search_outcome(first, agent)["search_outcome"], "no_route")
        # The data has no such thing: no field answers it, whatever an answer read on the way to saying so.
        no_data = routes(route("orders", ["status"], origin="answer"), missing=[{"term": "family", "lacks": "data"}])
        got = R.search_outcome(first, no_data)
        self.assertEqual((got["search_outcome"], got["lacks"]), ("no_route", "data"))

    def test_how_the_searches_were_ranked(self):
        a = [call("ranked", ["source:orders:orders"], "lexical"), call("ranked", [], "semantic")]
        self.assertEqual(R.search_outcome(a, self.R1)["ranked_by"], "mixed")
        self.assertEqual(R.search_outcome(a[1:], self.R1)["ranked_by"], "semantic")
        self.assertEqual(R.SEARCH_RANKED_WORDS["semantic"], "embeddings")


class TheFirstCall(unittest.TestCase):
    """score_rules.first_call_complete: was the first get_context call itself a complete search?"""
    R1 = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}))
    BOTH = ["source:orders:orders", "dimension:orders:status", "measure:orders:revenue"]
    PART, REST = BOTH[:2], [BOTH[0], BOTH[2]]

    def test_each_order_of_calls(self):
        two = routes(route("orders", ["status", "revenue"]), route("overview", ["status", "revenue"]))
        lost = {"mode": "ranked", "ids": [], "unmeasured": True}
        for name, calls, by, outcome, first in (
                ("a complete search, then a listing", [call("ranked", self.BOTH), call("listing", self.BOTH)],
                 self.R1, "first_search", "passed"),
                ("a second search completes one route", [call("ranked", self.PART), call("ranked", self.REST)],
                 self.R1, "later_search", "failed"),
                ("a listing supplies the rest", [call("ranked", self.PART), call("listing", self.BOTH)],
                 self.R1, "listing", "failed"),
                ("a listing first, then a complete search", [call("listing", self.PART), call("ranked", self.BOTH)],
                 self.R1, "first_search", "failed"),
                ("an opening listing of the packages", [call("listing", []), call("ranked", self.BOTH)],
                 self.R1, "first_search", "failed"),
                ("parts of two routes", [call("ranked", ["dimension:orders:status"]),
                                         call("ranked", ["dimension:overview:revenue"])], two, "never", "failed"),
                ("the first response was not recorded", [lost, call("ranked", self.BOTH)],
                 self.R1, "undecided", "unknown"),
                ("no route", [call("ranked", self.BOTH)], None, "undecided", None),
                ("no field to find", [call("ranked", self.BOTH)],
                 routes(missing=[{"term": "x", "lacks": "data"}]), "no_route", None)):
            with self.subTest(name):
                self.assertEqual((R.search_outcome(calls, by)["search_outcome"], R.first_call_complete(calls, by)),
                                 (outcome, first))
        self.assertEqual([R.first_call_complete([], self.R1, trace_complete=x) for x in (True, False)],
                         ["failed", "unknown"])

    def test_the_count_says_its_denominator_and_what_is_outside_it(self):
        rows = [{"first_call_complete": x} for x in ("passed", "failed", "failed", "unknown", None)]
        self.assertIn("for 1 of 3 questions (no call, or a listing made first, is a miss); 1 unknown, 1 not counted",
                      R.first_call_sentence(rows))
        # A record stored before the reading has none, and nothing is said of it.
        self.assertEqual(R.first_call_sentence([{"search_outcome": "first_search"}]), "")


class TheStoredValues(unittest.TestCase):
    """score_rules.value_reading: did search return the stored values a right answer filters on?"""
    CODE, NAME, SEASON = "dimension:plays:team_code", "dimension:plays:teams.nick", "dimension:plays:season"
    BY_CODE = {"source": "plays", "state": "reproduces", "needs": [CODE], "query": "run: plays -> { where: team_code = 'GB' }"}

    def test_the_values_are_read_off_the_query_or_not_at_all(self):
        needs = [self.CODE, self.NAME, self.SEASON]
        for query, want in (
                ("{ where: season = 2023, team_code = 'GB' aggregate: c }", [(self.CODE, "GB")]),
                ("{ where: (team_code ? 'GB' | 'NYG') and not teams.nick != \"Bears\" }",
                 [(self.CODE, "GB"), (self.CODE, "NYG"), (self.NAME, "Bears")]),
                ("{ aggregate: n is c { where: teams.nick = 'O\\'Hare' } / c -- 'x'\n }", [(self.NAME, "O'Hare")]),
                # An escape is read as the server reads it, and one that is not whole is not guessed at.
                (r"{ where: team_code = '\u0047B' | '\u0032\u0030' }", [(self.CODE, "GB")]),
                (r"{ where: team_code = '\u00B' }", None),
                ("{ where: teams.nick = 'a, b} and c' }", [(self.NAME, "a, b} and c")]),
                # A number, a date and a period code are not named values, and a text outside a filter is none.
                ("{ where: season = '2023-24', day = @2024-01-02 group_by: x is concat(team_code, ' of') }", []),
                ("{ where: season = 2023 }", []),
                # What it cannot read for certain it does not guess at.
                ("{ where: teams.nick ~ 'Pack%' }", None), ("{ where: teams.nick ~ r'(?i)pack' }", None),
                ("{ where: lower(teams.nick) = 'packers' }", None), ("{ where: city = 'Green Bay' }", None),
                ("{ group_by: team_code } -> { where: team_code = 'GB' }", None),
                ("{ group_by: t is min(team_code) having: t = 'GB' }", None),
                ("extend { dimension: is_gb is team_code = 'GB' } -> { where: is_gb }", None)):
            with self.subTest(query):
                got = R.filter_values({"needs": needs, "query": f"run: plays {'' if query[0] == 'e' else '-> '}{query}"})
                self.assertEqual(None if got is None else [(v["field"], v["value"]) for v in got], want)

    def test_where_a_value_stands(self):
        def one(ids, **more):
            return {**call("ranked", ids), "values": {}, **more}
        packers = {self.CODE: ["Packers"]}
        wrong = one([self.CODE], values={self.CODE: [["NYG", "Packers"]]}, asked_values=packers)
        right = one([self.CODE], values={self.CODE: [["GB", "GB"]]}, asked_values={self.CODE: ["GB"]})
        for name, calls, want in (
                ("another value", [wrong], ("missed", "")), ("no value", [one([self.CODE], asked_values=packers)], ("missed", "")),
                ("a later call returned it", [wrong, right], ("returned", "")),
                ("no search carried a value", [one([self.CODE])], ("not_asked", "")),
                ("the field never came back", [one([self.SEASON])], ("no_field", "")),
                ("a call stored before values were kept", [call("ranked", [self.CODE])], ("", "not_recorded"))):
            with self.subTest(name):
                got = R.value_reading(calls, routes(self.BY_CODE))
                self.assertEqual((got["values"][0]["state"], got["unknown"]), want)
        # Another right query filters on the name, and the name came back: nothing is lacking.
        named = {**self.BY_CODE, "needs": [self.NAME], "query": "run: plays -> { where: teams.nick = 'Packers' }"}
        both = one([self.CODE, self.NAME], values={self.CODE: [["NYG", "Packers"]], self.NAME: [["Packers", "Packers"]]})
        self.assertEqual(R.value_reading([both], routes(self.BY_CODE, named))["route"], 1)
        # A join a later call lists says where an earlier call's value belongs, whichever came first.
        far = {**self.BY_CODE, "needs": ["dimension:plays:clubs.code"], "query": "run: plays -> { where: clubs.code = 'GB' }"}
        value = one(["dimension:clubs:code"], values={"dimension:clubs:code": [["GB", "GB"]]})
        card = one([self.SEASON], joins={"plays": ["clubs"]})
        for calls in ([value, card], [card, value]):
            self.assertEqual(R.value_reading(calls, routes(far), {"plays": {"clubs": "clubs"}})["values"][0]["state"], "returned")
        # The record cuts a long value, so one that only starts the same is not known to be it.
        long = "a" * measure_rules.MAX_VALUE_CHARS
        cut = one([self.CODE], values={self.CODE: [[long, long]]})
        for text, state in ((long, "returned"), (long + "b", "")):
            got = R.value_reading([cut], routes({**self.BY_CODE, "query": f"run: plays -> {{ where: team_code = '{text}' }}"}))
            self.assertEqual(got["values"][0]["state"], state)
        # And a stored value the record clipped may only start as the filter's does.
        got = R.value_reading([{**cut, "values_clipped": [self.CODE]}],
                              routes({**self.BY_CODE, "query": f"run: plays -> {{ where: team_code = '{long}' }}"}))
        self.assertEqual((got["values"][0]["state"], got["unknown"]), ("", "not_recorded"))
        # Outside the count: no text in the filter, and no route.
        self.assertIsNone(R.value_reading([wrong], routes({**self.BY_CODE, "query": "run: plays -> { where: season = 1 }"})))
        self.assertIsNone(R.value_reading([wrong], None))


class TheHeadline(unittest.TestCase):
    def test_the_sentence_of_the_study_s_base(self):
        rows = ([{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical"}] * 37
                + [{"search_outcome": "first_search", "rank": 2, "ranked_by": "lexical"}] * 3
                + [{"search_outcome": "later_search", "rank": 1, "ranked_by": "lexical"}] * 6
                + [{"search_outcome": "listing", "rank": 1, "ranked_by": "lexical"}] * 6
                + [{"search_outcome": "never", "rank": None, "ranked_by": "lexical"}] * 4
                + [{"search_outcome": "no_route", "rank": None, "ranked_by": "lexical"}] * 7)
        self.assertEqual(R.search_sentence(R.search_counts(rows)),
                         "The first search put everything a right answer reads on one source for 40 of 56 "
                         "questions (37 on the first source returned). 6 more needed a second search, 6 a "
                         "listing, 4 never got it. 7 questions have no field to search for. Searches were "
                         "ranked by: lexical.")

    def test_a_field_named_only_in_a_description_is_said_in_the_sentence(self):
        """No call returned the field, and a description that came back names it. It is no search outcome of its own:
        the try is still `never`, and the sentence says how many of those read the name."""
        rows = ([{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical"}] * 3
                + [{"search_outcome": "never", "ranked_by": "lexical", "named": ["measure:s:checklist_count"]}] * 2
                + [{"search_outcome": "never", "ranked_by": "lexical", "named_in_docs": "measure:s:site_count"}]
                + [{"search_outcome": "never", "ranked_by": "lexical", "named": []}] * 2)
        counts = R.search_counts(rows)
        self.assertEqual((counts["never"], counts["named"]), (5, 3))
        self.assertEqual(R.search_sentence(counts),
                         "The first search put everything a right answer reads on one source for 3 of 8 "
                         "questions (3 on the first source returned). 0 more needed a second search, 0 a "
                         "listing, 5 never got it from a search or a listing (3 of them read the field's "
                         "name in a description or a package guide that came back). 0 questions have no field "
                         "to search for. Searches were ranked by: lexical.")
        # With none, the sentence is as it was.
        self.assertIn("2 never got it. ", R.search_sentence(R.search_counts(rows[:3] + rows[-2:])))

    def test_the_sentence_says_whether_the_servers_model_picked_the_fields(self):
        """A check measured with no model configured serves each target's top hits only. Every number says
        which it was, from what the answers reported."""
        none = [call("ranked", ["source:orders:orders", "dimension:orders:status", "measure:orders:revenue"])]
        none[0]["picked"] = "none"
        model = [{**none[0], "picked": "model"}]
        r1 = routes(route("orders", ["status", "revenue"], {"revenue": "measure"}))
        self.assertEqual((R.search_outcome(none, r1)["picked_by"], R.search_outcome(model, r1)["picked_by"]), ("none", "model"))
        # One call of a try picked by the model and one not: said as that, never as either.
        self.assertEqual(R.search_outcome([*model, *none], r1)["picked_by"], "degraded")
        self.assertEqual(R.search_outcome([{**none[0], "picked": "degraded"}], r1)["picked_by"], "degraded")
        rows = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "semantic", "picked_by": "model"}] * 2
        self.assertTrue(R.search_sentence(R.search_counts(rows)).endswith(
            "Searches were ranked by: embeddings, fields picked by the server's model."))
        rows = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical", "picked_by": "none"}] * 2
        self.assertTrue(R.search_sentence(R.search_counts(rows)).endswith(
            "Searches were ranked by: lexical, top hits only (no model picked the fields)."))
        mixed = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical", "picked_by": "none"},
                 {"search_outcome": "never", "ranked_by": "lexical", "picked_by": "model"}]
        self.assertIn("the server's model picked the fields of some answers and not of others",
                      R.search_sentence(R.search_counts(mixed)))
        # A reading that recorded nothing of it says nothing of it.
        self.assertTrue(R.search_sentence(R.search_counts([{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical"}]))
                        .endswith("Searches were ranked by: lexical."))

    def test_a_check_converted_from_an_older_record_says_so(self):
        rows = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical", "converted": True},
                {"search_outcome": "never", "ranked_by": "lexical", "converted": True}]
        said = R.search_sentence(R.search_counts(rows))
        self.assertTrue(said.endswith("Searches were ranked by: lexical. Converted from an older record: one merged "
                                      "request a question, so it cannot show a second search or a listing."), said)
        self.assertNotIn("Converted", R.search_sentence(R.search_counts([{**r, "converted": False} for r in rows])))

    def test_a_question_that_could_not_be_judged_is_said_and_left_out(self):
        rows = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "semantic"}, {"search_outcome": "undecided"},
                {"search_outcome": "no_route"}]
        self.assertEqual(R.search_sentence(R.search_counts(rows)),
                         "The first search put everything a right answer reads on one source for 1 of 1 "
                         "question (1 on the first source returned). 0 more needed a second search, 0 a "
                         "listing, 0 never got it. 1 question has no field to search for. 1 could not be "
                         "judged. Searches were ranked by: embeddings.")

    def test_a_question_has_the_worst_search_outcome_of_its_tries(self):
        self.assertEqual(R.question_search_outcome(["first_search", "listing"]), "listing")
        self.assertEqual(R.question_search_outcome(["first_search", "first_search"]), "first_search")
        self.assertEqual(R.question_search_outcome(["first_search", "undecided"]), "undecided")
        self.assertEqual(R.question_search_outcome(["no_route", "no_route"]), "no_route")
        self.assertEqual(R.search_outcome_score(["first_search", "never"]), 0.5)
        self.assertIsNone(R.search_outcome_score(["no_route"]))

    def test_every_status_has_its_words(self):
        for k in (*R.SEARCH_STATUSES, R.SEARCH_UNDECIDED):
            self.assertTrue(R.SEARCH_OUTCOME_WORDS[k]["label"] and R.SEARCH_OUTCOME_WORDS[k]["words"], k)


def joined_call(mode, ids, listed, ranked="lexical"):
    """A call whose cards say which joins each source lists (`joins`: {source: [join names]})."""
    return {**call(mode, ids, ranked), "joins": listed}


class AFieldOnAJoinedSourcesOwnCard(unittest.TestCase):
    """A route reads `species.common_name` on `observations`. The response holds the `species` source's own
    card with `common_name`, and the `observations` card lists the join `species`. The answerer has what it
    needs, so the field counts as found, and the reading says it was found on the joined source's card."""
    # What the served model says each join reads (Pin keeps it: subject_field.joined_source).
    MODEL = {"observations": {"species": "species", "sites": "sites"}}
    NAME = "dimension:observations:species.common_name"
    COUNT = "measure:observations:birds_counted"
    ROUTE = routes(route("observations", ["species.common_name", "birds_counted"], {"birds_counted": "measure"}))
    IDS = ["source:observations:observations", "measure:observations:birds_counted",
           "source:species:species", "dimension:species:common_name"]

    def test_it_is_found_and_the_reading_says_which_way(self):
        got = R.search_outcome([joined_call("ranked", self.IDS, {"observations": ["species", "sites"], "species": []})],
                               self.ROUTE, self.MODEL)
        self.assertEqual((got["search_outcome"], got["source"], got["rank"], got["missing"], got["by_join"]),
                         ("first_search", "observations", 1, [], [self.NAME]))

    def test_without_the_rule_s_three_facts_it_is_what_it_was(self):
        """The same response read with no model joins, as every record made before this was."""
        got = R.search_outcome([joined_call("ranked", self.IDS, {"observations": ["species"]})], self.ROUTE)
        self.assertEqual((got["search_outcome"], got["missing"], got["by_join"]), ("never", [self.NAME], []))

    def test_a_field_on_the_route_s_own_card_is_not_said_to_be_found_through_a_join(self):
        ids = ["source:observations:observations", self.COUNT, self.NAME, "source:species:species",
               "dimension:species:common_name"]
        got = R.search_outcome([joined_call("ranked", ids, {"observations": ["species"]})], self.ROUTE, self.MODEL)
        self.assertEqual((got["search_outcome"], got["by_join"]), ("first_search", []))

    def test_boundary_the_join_is_not_listed(self):
        """The joined source's card holds the field. The route's source's card came back and lists no such
        join (a stored call that kept no join list reads the same way), or did not come back at all."""
        for listed in ({"observations": ["sites"], "species": []}, {"observations": []}, {}):
            got = R.search_outcome([joined_call("ranked", self.IDS, listed)], self.ROUTE, self.MODEL)
            self.assertEqual((got["search_outcome"], got["missing"], got["by_join"]), ("never", [self.NAME], []), listed)
        alone = R.search_outcome([joined_call("ranked", self.IDS[2:], {"species": []})], self.ROUTE, self.MODEL)
        self.assertEqual((alone["search_outcome"], sorted(alone["missing"])), ("never", sorted([self.NAME, self.COUNT])))

    def test_boundary_the_field_is_on_an_unrelated_source_of_the_same_name(self):
        """The model's join `species` on `observations` reads the source `taxa`. A source that happens to be
        named `species` came back with a `common_name`. It is not the field the route reads."""
        model = {"observations": {"species": "taxa"}}
        got = R.search_outcome([joined_call("ranked", self.IDS, {"observations": ["species"]})], self.ROUTE, model)
        self.assertEqual((got["search_outcome"], got["missing"], got["by_join"]), ("never", [self.NAME], []))
        # With `taxa`'s own card in the response it is found: the map decides, not the name.
        ids = [*self.IDS[:2], "source:taxa:taxa", "dimension:taxa:common_name"]
        got = R.search_outcome([joined_call("ranked", ids, {"observations": ["species"]})], self.ROUTE, model)
        self.assertEqual((got["search_outcome"], got["by_join"]), ("first_search", [self.NAME]))

    def test_boundary_a_renamed_join(self):
        """`join_one: bird is species`: the route reads `bird.common_name`, and the field is on the card of
        the source `species`. Found when the model says `bird` reads `species`; never guessed from a name."""
        need = "dimension:observations:bird.common_name"
        r = routes(route("observations", ["bird.common_name", "birds_counted"], {"birds_counted": "measure"}))
        calls = [joined_call("ranked", self.IDS, {"observations": ["bird"]})]
        got = R.search_outcome(calls, r, {"observations": {"bird": "species"}})
        self.assertEqual((got["search_outcome"], got["by_join"]), ("first_search", [need]))
        for model in (None, {}, {"observations": {}}, {"checklists": {"bird": "species"}}):
            got = R.search_outcome(calls, r, model)
            self.assertEqual((got["search_outcome"], got["missing"]), ("never", [need]), model)

    def test_a_join_and_a_source_of_one_name_are_not_matched_without_the_model_s_word(self):
        got = R.search_outcome([joined_call("ranked", self.IDS, {"observations": ["species"]})], self.ROUTE, {})
        self.assertEqual(got["search_outcome"], "never")

    def test_the_joined_card_may_come_with_a_later_search(self):
        first = joined_call("ranked", self.IDS[:2], {"observations": ["species"]})
        second = joined_call("ranked", self.IDS[2:], {"species": []})
        got = R.search_outcome([first, second], self.ROUTE, self.MODEL)
        self.assertEqual((got["search_outcome"], got["call"], got["first_missing"], got["by_join"]),
                         ("later_search", 1, [self.NAME], [self.NAME]))
        listed = R.search_outcome([first, joined_call("listing", self.IDS[2:], {"species": []})], self.ROUTE, self.MODEL)
        self.assertEqual((listed["search_outcome"], listed["by_listing"], listed["by_join"]),
                         ("listing", [self.NAME], [self.NAME]))

    def test_a_route_found_on_its_own_card_is_read_before_one_found_through_a_join(self):
        """Two routes are complete after the same call. The one whose fields are all on its own source's
        card is the reading, as it was before this rule, whatever the order of the sources."""
        own = route("checklists", ["common_name", "birds_counted"], {"birds_counted": "measure"})
        ids = [*self.IDS, "source:checklists:checklists", "dimension:checklists:common_name",
               "measure:checklists:birds_counted"]
        got = R.search_outcome([joined_call("ranked", ids, {"observations": ["species"]})],
                               routes(self.ROUTE["routes"][0], own), self.MODEL)
        self.assertEqual((got["search_outcome"], got["route"], got["source"], got["rank"], got["by_join"]),
                         ("first_search", 1, "checklists", 3, []))

    def test_a_deeper_path_is_read_off_the_joined_source_s_card(self):
        """`sites.region.name` on `observations`: `sites` is the join, and the `sites` source's own card
        holds `region.name`."""
        r = routes(route("observations", ["sites.region.name"]))
        ids = ["source:observations:observations", "source:sites:sites", "dimension:sites:region.name"]
        got = R.search_outcome([joined_call("ranked", ids, {"observations": ["sites"]})], r, self.MODEL)
        self.assertEqual((got["search_outcome"], got["by_join"]),
                         ("first_search", ["dimension:observations:sites.region.name"]))

    def test_each_need_says_which_card_held_it(self):
        calls = [joined_call("ranked", self.IDS, {"observations": ["species"]})]
        got = R.need_delivery(calls, [self.NAME, self.COUNT, "dimension:observations:season"], self.MODEL)
        self.assertEqual([(g["need"], g["delivery"], g["found_on"]) for g in got],
                         [(self.NAME, "first_search", "joined_source"), (self.COUNT, "first_search", "route_source"),
                          ("dimension:observations:season", "no_call", "")])
        self.assertEqual([g["found_on"] for g in R.need_delivery(calls, [self.NAME, self.COUNT])],
                         ["", "route_source"])
        fields = R.field_delivery(calls, "observations", ["species.common_name", "birds_counted"], self.MODEL)
        self.assertEqual([(f["field"], f["delivery"], f["found_on"]) for f in fields],
                         [("species.common_name", "first_search", "joined_source"),
                          ("birds_counted", "first_search", "route_source")])

    def test_the_sentence_says_how_many_were_found_that_way(self):
        rows = [{"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical", "by_join": [self.NAME]},
                # A stored row holds the same list joined by commas.
                {"search_outcome": "first_search", "rank": 1, "ranked_by": "lexical", "by_join": self.NAME},
                {"search_outcome": "first_search", "rank": 2, "ranked_by": "lexical", "by_join": ""},
                {"search_outcome": "later_search", "ranked_by": "lexical", "by_join": [self.NAME]}]
        self.assertEqual(R.search_counts(rows)["by_join"], 2)
        self.assertEqual(R.search_sentence(R.search_counts(rows)),
                         "The first search put everything a right answer reads on one source for 3 of 4 "
                         "questions (2 on the first source returned). 1 more needed a second search, 0 a "
                         "listing, 0 never got it. 0 questions have no field to search for. For 2 of the 3, a "
                         "field was on the card of a source the route joins, and the route's own source listed "
                         "the join. Searches were ranked by: lexical.")
        self.assertNotIn("joins", R.search_sentence(R.search_counts(rows[2:3])))

    def test_what_the_model_s_stored_fields_say_each_join_reads(self):
        fields = [{"source": "observations", "name": "species.common_name", "kind": "dimension",
                   "joined_source": "species"},
                  {"source": "observations", "name": "bird.region.name", "kind": "dimension", "joined_source": "taxa"},
                  {"source": "observations", "name": "inline.x", "kind": "dimension", "joined_source": ""},
                  {"source": "observations", "name": "birds_counted", "kind": "measure"}]
        self.assertEqual(R.joins_of(fields), {"observations": {"species": "species", "bird": "taxa"}})
        self.assertIsNone(R.joins_of(None), "no stored fields: nothing is known of the model's joins")

    def test_fields_stored_without_the_model_s_joins_say_nothing_of_them(self):
        """Fields can be stored with no word on the joins: Pin could not read the entities route that day, or
        the rows were stored before a row said which source a join reads. Read as "the model has no join",
        Score would say it knew the joins, and a later pin that did read them would show a gain no edit made."""
        own = {"source": "observations", "name": "birds_counted", "kind": "measure"}
        through = {"source": "observations", "name": "species.common_name", "kind": "dimension"}
        # Not read (`joins_read` false or absent, as rows stored before it are): not known.
        self.assertIsNone(R.joins_of([own, through]))
        self.assertIsNone(R.joins_of([{**own, "joins_read": False}, {**through, "joined_source": "", "joins_read": False}]))
        self.assertIsNone(R.joins_of([]))
        # Read, and no join reads a named source: known, and empty.
        self.assertEqual(R.joins_of([{**own, "joins_read": True}, {**through, "joined_source": "", "joins_read": True}]), {})
        # A row that names a joined source was read from the route, whether or not it says so.
        self.assertEqual(R.joins_of([own, {**through, "joined_source": "species"}]), {"observations": {"species": "species"}})


class WhichCallDeliveredAField(unittest.TestCase):
    def test_each_field_of_a_final_query(self):
        calls = [call("ranked", ["source:orders:orders", "dimension:orders:status"]),
                 call("ranked", ["source:orders:orders", "measure:orders:revenue"]),
                 call("listing", ["source:orders:orders", "dimension:orders:region", "dimension:orders:status"])]
        got = R.field_delivery(calls, "orders", ["status", "revenue", "region", "margin"])
        self.assertEqual([(g["field"], g["delivery"], g["call"]) for g in got],
                         [("status", "first_search", 0), ("revenue", "later_search", 1),
                          ("region", "listing", 2), ("margin", "no_call", None)])


if __name__ == "__main__":
    unittest.main()
