"""Score keeps every item, and gives each the worst search outcome of its tries."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, measure_search, score_rules, score_search, values
from boxes.answer_fixtures import PICK_FAILED


class EveryItem(unittest.TestCase):
    def test_no_item_is_dropped_and_one_it_cannot_judge_is_undecided(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        self.assertEqual([(v["qid"], v["status"], v["why"]) for v in sc.items], [
            ("found", "first_search", "found by the first search: on order_items, source 1 of those returned"),
            ("missed", "never", "never returned: no call returned measure:customers:total_spend on customers"),
            ("nogolden", "undecided", score_rules.NO_ROUTES),
            ("broken", "undecided", "the request failed")])
        self.assertEqual({k: sc.totals[k] for k in ("items", "first_search", "later_search", "listing", "never",
                                                    "no_route", "undecided", "judged")},
                         {"items": 4, "first_search": 1, "later_search": 0, "listing": 0, "never": 1, "no_route": 0,
                          "undecided": 2, "judged": 2})
        self.assertEqual((sc.totals["search_outcome_score"], sc.totals["first_search_share"], sc.totals["ranked_by"]),
                         (0.5, 0.25, "lexical"))
        self.assertEqual(sc.parents(), [m.id, sc.golden_id, score_search.scorer().id, sc.routes_id])
        # The set's own targets are one try of one call, named for the set.
        self.assertEqual([t["run"] for t in sc.items[0]["tries"]], [measure_search.SET_TRY])
        # Each verdict carries its split, so the totals say the headline over the working questions.
        [one] = sc.totals["tries"]
        self.assertEqual((one["try"], one["working"]["first_search"], one["working"]["of"], one["working"]["rank1"],
                          one["working"]["never"], one["working"]["undecided"]), (1, 1, 2, 1, 1, 2))
        self.assertEqual(score_search.sentences(sc.totals), [
            "The first search put everything a right answer reads on one source for 1 of 2 questions (1 on the "
            "first source returned). 0 more needed a second search, 0 a listing, 1 never got it. 0 questions have "
            "no field to search for. 2 could not be judged. Searches were ranked by: lexical, top hits only (no model picked the fields)."])


class ByRoute(unittest.TestCase):
    """Found is every need of one route, on that route's source."""

    def test_the_same_name_on_another_source_is_never_and_a_missing_definition_has_no_route(self):
        with tempfile.TemporaryDirectory() as t:
            w, m, k, _ = fixtures.chain(pathlib.Path(t))
            # "missed" got total_sales on order_items back; its route reads total_sales on customers.
            other = fixtures.routes(w, {"missed": ["measure:customers:total_sales"]})
            sc = score_search.score(m, k, w, routes=other)
            self.assertEqual(next(v["status"] for v in sc.items if v["qid"] == "missed"), "never")
            gap = fixtures.routes(w, {"missed": [fixtures.SALES]})
            gap = gap.__class__(**{**gap.__dict__, "items": [{**gap.items[0], "missing": [
                {"term": "spend", "why": "the model has no field for it"}]}]})
            sc = score_search.score(m, k, w, routes=gap)
            v = next(v for v in sc.items if v["qid"] == "missed")
            self.assertEqual((v["status"], v["score"], v["tries"][0]["lacks"]), ("no_route", None, "definition"))
            self.assertIn("spend", v["why"])


class EveryStoredTry(unittest.TestCase):
    """An item's tries are read one by one, each call under the scope it was sent with, and the item
    has the worst search outcome of any try."""
    SPEND = fixtures.SPEND

    def scored(self, tries):
        def send(args):
            ts = args.get("search_targets") or []
            scoped = (args.get("scopes") or [{}])[0].get("source")
            if not ts:
                return fixtures.response(self.SPEND, text="")          # a listing of customers
            if scoped == "customers":
                return fixtures.response(self.SPEND, text=ts[0]["search_text"])
            return fixtures.response(fixtures.SALES, text=ts[0]["search_text"])
        search = {"search_targets": [{"target_type": "measure", "search_text": "spend"}]}
        calls = {"search": {**search, "scopes": [{"environment": "e", "package": "p"}]},
                 "scoped": {**search, "scopes": [{"environment": "e", "package": "p", "source": "customers"}]},
                 "list": {"search_targets": [], "scopes": [{"environment": "e", "package": "p", "source": "customers"}]}}
        item = {"qid": "q", "question": "Who spent most?", "split": "dev",
                "tries": [{"run": f"run-{n}", "calls": [calls[c] for c in t]} for n, t in enumerate(tries, 1)]}
        w = values.Workload(set_name="s", version="v", items=[item])
        self.sent = fixtures.SENT
        m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, send)
        r = fixtures.routes(w, {"q": [self.SPEND]})
        return m, score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": "q"}]), w, routes=r)

    def test_a_scoped_second_search_and_a_listing_are_sent_as_they_were(self):
        m, sc = self.scored([["search", "scoped"], ["search", "list"], ["search"]])
        [v] = sc.items
        self.assertEqual([(t["run"], t["search_outcome"], t["rank"]) for t in v["tries"]],
                         [("run-1", "later_search", 1), ("run-2", "listing", 1), ("run-3", "never", None)])
        self.assertEqual((v["status"], v["score"]), ("never", (2 / 3 + 1 / 3 + 0) / 3))
        # Each call went under its own scope, and the listing with no target.
        sent = [c for t in m.items[0]["request"]["tries"] for c in t["calls"]]
        self.assertEqual([(c.get("scopes")[0].get("source"), "search_targets" in c) for c in sent],
                         [(None, True), ("customers", True), (None, True), ("customers", False), (None, True)])
        # The try that needed a listing names the search that fell short and what only the listing returned.
        listed = v["tries"][1]
        self.assertEqual((listed["by_listing"], listed["fell_short"]["searched"], listed["fell_short"]["returned"],
                          listed["fell_short"]["scope"]),
                         ([self.SPEND], "measure: spend", [fixtures.SALES], "the package"))
        self.assertEqual([x["working"]["never"] for x in sc.totals["tries"]], [0, 0, 1])

    def picked(self, replies):
        """One question, two stored tries of one search each, on a server set to pick: each answer says
        who picked (`replies`: per call, the answer's own fields)."""
        said = iter(replies)
        search = {"search_targets": [{"target_type": "measure", "search_text": "spend"}],
                  "scopes": [{"environment": "e", "package": "p"}]}
        item = {"qid": "q", "question": "Who spent most?", "split": "dev",
                "tries": [{"run": f"run-{n}", "calls": [search]} for n in (1, 2)]}
        other = {"qid": "r", "question": "Who spent least?", "split": "dev", "tries": [{"run": "run-1", "calls": [search]}]}
        w = values.Workload(set_name="s", version="v", items=[item, other])
        m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, lambda args: {
            **fixtures.response(fixtures.SALES, text="spend"), "judge_model": "vertex/a-model", **next(said)})
        r = fixtures.routes(w, {"q": [self.SPEND], "r": [self.SPEND]})
        return score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": "q"}, {"qid": "r"}]), w, routes=r)

    def test_a_try_the_picking_step_did_not_answer_for_is_not_judged_never_a_miss(self):
        # The paid proof run: the server's model did not answer for one call, so that try's fields were top
        # hits. It read `never`, a worse search outcome, though the try was measured another way.
        sc = self.picked([{}, PICK_FAILED, {}])
        q, r = sc.items
        self.assertEqual(sc.search_mode, "lexical+model")
        self.assertEqual([(t["search_outcome"], t.get("unpicked", False)) for t in q["tries"]],
                         [("never", False), ("undecided", True)])
        self.assertEqual((q["status"], q["unpicked"], q["score"]), ("undecided", 1, 0.0))
        self.assertIn("the server's picking step did not answer for this try", q["why"])
        self.assertEqual((r["status"], r["unpicked"]), ("never", 0))
        # The count is on the Scorecard, with the questions and how many tries it has.
        self.assertEqual((sc.totals["unpicked_tries"], sc.totals["unpicked"], sc.totals["try_count"]), (1, ["q"], 3))
        # An answer that names no model, on a server that picks for the others, is the same try.
        sc = self.picked([{}, {"judge_model": "off"}, {}])
        self.assertEqual((sc.search_mode, sc.items[0]["unpicked"], sc.totals["unpicked_tries"]), ("lexical+model", 1, 1))
        # The model picked and only its call that orders the sources did not answer: the try is judged like
        # any other, and the Scorecard counts it.
        sc = self.picked([{}, {"ranking": "search"}, {}])
        self.assertEqual((sc.items[0]["status"], sc.items[0]["unpicked"], sc.totals["unpicked_tries"],
                          sc.totals["search_ordered_tries"]), ("never", 0, 0, 1))
        # A server with no model picks for nobody: every try is measured the one way, and none is marked.
        sc = self.picked([{"judge_model": "off"}] * 3)
        self.assertEqual((sc.search_mode, sc.totals["unpicked_tries"], sc.items[0]["status"]), ("lexical", 0, "never"))

    def test_a_field_a_try_got_by_a_scoped_search_or_an_enumeration_is_reached_at_the_pre_check(self):
        """Paid run 9, the pre-check before an answer run (fix-reports/app-9b.md, E4): the base try's first,
        package-wide search returned the count on the sibling source only, and the try got it on the route's
        source by a second search scoped there (or by listing the source). The old check sent every target
        again as ONE package-wide request and no listing, so it read the count as not returned, and the
        pre-check held the edit to a field the edit had not touched. Each call is now sent as it was, so the
        try reads as it did on the base, and nothing is unreached."""
        from boxes import propose_rules
        for calls, outcome in ((["search", "scoped"], "later_search"), (["search", "list"], "listing")):
            with self.subTest(calls=calls):
                _, sc = self.scored([calls])
                [t] = sc.items[0]["tries"]
                self.assertEqual((t["search_outcome"], t["missing"], t["first_missing"]), (outcome, [], [self.SPEND]))
                tries = [{"status": t["search_outcome"], "missing": t["missing"], "named": [], "unchanged": [], "searched": ["spend"]}]
                self.assertEqual(propose_rules.unreached([{"qid": "q", "tries": tries}]), [])
        # A try that never got it is still held: the one package-wide search, and nothing after.
        _, sc = self.scored([["search"]])
        [t] = sc.items[0]["tries"]
        self.assertEqual([x["missing"] for x in propose_rules.unreached([{"qid": "q", "tries": [
            {"status": t["search_outcome"], "missing": t["missing"], "named": [], "unchanged": [], "searched": ["spend"]}]}])],
            [[self.SPEND]])

    def test_the_rows_of_each_try(self):
        _, sc = self.scored([["search", "scoped"], ["search", "list"]])
        rows = score_search.need_rows(sc)
        self.assertEqual([(r["try_n"], r["run"], r["search_outcome"], r["source"], r["source_rank"], r["first_missing"],
                           r["by_listing"], r["fell_short"]) for r in rows["search_try"]],
                         [(1, "run-1", "later_search", "customers", 1, self.SPEND, "", "measure: spend"),
                          (2, "run-2", "listing", "customers", 1, self.SPEND, self.SPEND, "measure: spend")])
        # The needs are those of the try that decides the status, each with the call that delivered it.
        self.assertEqual([(r["need"], r["found"], r["delivery"]) for r in rows["search_need"]],
                         [(self.SPEND, True, "listing")])
        # Whether each try's first call was a complete search, and on the verdict, over its tries.
        self.assertEqual([r["first_call_complete"] for r in rows["search_try"]], ["failed", "failed"])
        self.assertEqual(score_search.verdict_columns(sc.items[0])["first_call_complete"], "failed")

    def test_what_a_person_reads(self):
        _, sc = self.scored([["search", "list"], ["search"]])
        self.assertEqual(score_search.report_lines(sc), [
            "try 1 (run-1): The first search put everything a right answer reads on one source for 0 of 1 "
            "question (0 on the first source returned). 0 more needed a second search, 1 a listing, 0 never got "
            "it. 0 questions have no field to search for. Searches were ranked by: lexical, top hits only (no model picked the fields).",
            "try 2 (run-2): The first search put everything a right answer reads on one source for 0 of 1 "
            "question (0 on the first source returned). 0 more needed a second search, 0 a listing, 1 never got "
            "it. 0 questions have no field to search for. Searches were ranked by: lexical, top hits only (no model picked the fields).",
            "try 1: The first get_context call was a search that put everything a right answer reads on one "
            "source for 0 of 1 question (no call, or a listing made first, is a miss); 0 unknown, 0 not counted (no field to "
            "search for, no route, or nothing sent).",
            "try 2: The first get_context call was a search that put everything a right answer reads on one "
            "source for 0 of 1 question (no call, or a listing made first, is a miss); 0 unknown, 0 not counted (no field to "
            "search for, no route, or nothing sent).",
            "needed a listing (1 question):",
            '  q (try 1): the search "measure: spend" over the package returned measure:order_items:total_sales; '
            "only a listing returned measure:customers:total_spend",
            "never returned (1 question):",
            '  q (try 2): no call returned measure:customers:total_spend on customers; the search "measure: spend" '
            "over the package returned measure:order_items:total_sales"])
        # A held-out question is counted, never named.
        hidden = score_search.report_lines(sc, {"q"})
        self.assertIn("needed a listing (1 question, 1 held out and not named):", hidden)
        self.assertFalse(any(x.startswith("  q") for x in hidden))


if __name__ == "__main__":
    unittest.main()
