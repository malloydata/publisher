"""Diagnose for the search check: what a Finding says, from the record alone.

A Finding is about a first search that fell short: the try needed a later
search or a listing, or never got its fields."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import diagnose_search, fixtures, measure_search, score_search, values

SPEND = fixtures.SPEND  # measure:customers:total_spend
OTHER_SPEND = "measure:order_items:total_spend"
SUBJECT = fixtures.SUBJECT


def call(*targets, source=None):
    """One stored call: ranked when it has targets, a listing of `source` when it has none."""
    return {"search_targets": [{"target_type": k, "search_text": t} for k, t in targets],
            "scopes": [{"environment": "e", "package": "p", **({"source": source} if source else {})}]}


def checked(items, answers, routes, searches_from="run"):
    """Measure, Score and Diagnose over `items` ({qid: [tries, each a list of calls]}). `answers` maps a
    call's first search text (or "list:<source>" for a listing) to the entity ids it returns; `routes`
    {qid: [route dicts]}."""
    def send(args):
        ts = args.get("search_targets") or []
        key = ts[0]["search_text"] if ts else "list:" + args["scopes"][0].get("source", "")
        return fixtures.response(*answers.get(key, []), text=key)
    w_items = [{"qid": q, "question": q, "split": "dev", "searchesFrom": searches_from,
                "tries": [{"run": f"run-{n}", "calls": calls} for n, calls in enumerate(tries, 1)]}
               for q, tries in items.items()]
    w = values.Workload(set_name="s", version="v", items=w_items)
    m = measure_search.measure(w.items, SUBJECT, w.id, send)
    r = values.Routes(workload_id=w.id, subject_id=SUBJECT.id, content_hash="h", items=[
        {"qid": q, "golden_sha": "", "state": "reproduces", "missing": [], "routes": rs} for q, rs in routes.items()])
    sc = score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": q} for q in items]), w, routes=r)
    return m, sc, diagnose_search.diagnose(sc, m)


def route(source, needs, state="reproduces", **more):
    return {"query": "run: x", "reading": 0, "source": source, "view": "", "joins": [],
            "fields": [n.split(":")[2] for n in needs], "needs": needs, "state": state, "note": "", **more}


class AStoredValue(unittest.TestCase):
    """The question names "Packers", the route filters the code 'GB', and search returned the code field."""
    CODE = "dimension:plays:team_code"

    def checked(self, *values_back):
        items = [{"qid": "q", "question": "How did the Packers do?", "split": "dev", "tries": [{"run": "run-1", "calls": [
            {"search_targets": [{"target_type": "dimension", "search_text": "team", "example_values": ["Packers"]}],
             "scopes": []}]}]}]
        w = values.Workload(set_name="s", version="v", items=items)
        m = measure_search.measure(items, SUBJECT, w.id, lambda args: {"retrieval": "lexical", "sources": [{
            "source_info": {"resource_id": {"source": "plays"}}, "entities": [
                {"entity_id": self.CODE, "matched_targets": [{"search_text": "team"}],
                 **({"values": [{"value": v, "search_text": "Packers"} for v in values_back]} if values_back else {})}]}]})
        r = values.Routes(workload_id=w.id, subject_id=SUBJECT.id, content_hash="h", items=[
            {"qid": "q", "golden_sha": "", "state": "reproduces", "missing": [], "routes": [
                route("plays", [self.CODE], query="run: plays -> { where: team_code = 'GB' }")]}])
        sc = score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": "q"}]), w, routes=r)
        return sc, diagnose_search.diagnose(sc, m)

    def test_a_field_that_came_back_without_the_value_is_a_finding_beside_a_perfect_search(self):
        sc, [f] = self.checked("NYG")
        # The search outcome is what it was; the values are a count of their own.
        self.assertEqual((sc.items[0]["status"], sc.items[0]["score"]), ("first_search", 1.0))
        [row] = score_search.need_rows(sc)["search_try"]
        self.assertEqual([row[k] for k in ("values_needed", "values_returned", "values_missing", "values_unknown")],
                         [1, 0, f"{self.CODE} = GB (missed)", ""])
        self.assertIn("Right answers to 1 question filter on 1 stored value: search returned 0 on the field that holds "
                      "it (1 looked for and not returned", "\n".join(score_search.report_lines(sc)))
        self.assertEqual((f.need, f.cause, f.code, f.owner), (self.CODE, "value_not_returned", "FILTER-LITERAL", "model"))
        self.assertEqual(f.items[0]["said"], "the route filters it on 'GB'; the search looked for \"Packers\", and "
                                             "\"Packers\" matched 'NYG'")
        self.assertIn("no stored value came back", self.checked()[1][0].items[0]["said"])

    def test_a_value_that_came_back_is_no_finding(self):
        sc, found = self.checked("NYG", "GB")
        self.assertEqual(found, [])
        self.assertEqual(score_search.need_rows(sc)["search_try"][0]["values_returned"], 1)

    def test_the_edit_is_an_index_edit_the_search_check_would_drop(self):
        from boxes import diagnose_rules as dr
        self.assertEqual(dr.search_edit_kinds("value_not_returned"), ("index",))
        self.assertIn("reads which fields came back, not which stored values", dr.search_fixable("value_not_returned"))


class Findings(unittest.TestCase):
    def test_a_first_search_that_fell_short_names_the_field_the_search_and_what_came_back(self):
        with tempfile.TemporaryDirectory() as t:
            _, m, _, sc = fixtures.chain(pathlib.Path(t))
        [f] = diagnose_search.diagnose(sc, m)
        self.assertEqual((f.need, f.cause, f.code, f.owner), (SPEND, "no_trace", "NOT-RETURNED", "model"))
        [it] = f.items
        self.assertEqual((it["qid"], it["status"], it["got"], it["siblings"]),
                         ("missed", "never", "no call returned it", []))
        self.assertEqual(it["searches"], [{"target_type": "measure", "search_text": "spend",
                                           "first_hits": [fixtures.SALES]}])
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
        """Two questions got the field only under a sibling source: one Finding, one cause for the field."""
        tries = [[call(("measure", "spend"))]]
        _, sc, found = checked({"a": tries, "b": tries}, {"spend": [OTHER_SPEND]},
                               {q: [route("customers", [SPEND])] for q in "ab"})
        self.assertEqual([v["status"] for v in sc.items], ["never", "never"])
        [f] = found
        self.assertEqual((f.cause, f.code, [i["qid"] for i in f.items], f.items[0]["siblings"]),
                         ("sibling_won", "SCOPE", ["a", "b"], [OTHER_SPEND]))

    def test_a_field_only_a_listing_returned_is_a_finding_and_says_so(self):
        """The signal of a search failure worth fixing: the search did not return it, a listing did."""
        _, sc, [f] = checked({"q": [[call(("measure", "spend")), call(source="customers")]]},
                             {"spend": [fixtures.SALES], "list:customers": [SPEND]},
                             {"q": [route("customers", [SPEND])]})
        self.assertEqual(sc.items[0]["status"], "listing")
        self.assertEqual((f.need, f.cause, f.items[0]["status"], f.items[0]["got"]),
                         (SPEND, "no_trace", "listing", "only a listing returned it"))
        self.assertIn("q (needed a listing: only a listing returned it)", "\n".join(diagnose_search.lines(f)))

    def test_a_question_the_first_search_served_has_no_finding(self):
        _, sc, found = checked({"q": [[call(("measure", "spend"))]]}, {"spend": [SPEND]},
                               {"q": [route("customers", [SPEND])]})
        self.assertEqual((sc.items[0]["status"], found), ("first_search", []))

    def test_a_question_is_named_once_by_its_worst_try(self):
        """Two stored tries: one needed a second search, one never got the field."""
        tries = [[call(("measure", "spend")), call(("measure", "total spend"))], [call(("measure", "spend"))]]
        _, sc, [f] = checked({"q": tries}, {"spend": [fixtures.SALES], "total spend": [SPEND]},
                             {"q": [route("customers", [SPEND])]})
        self.assertEqual((sc.items[0]["status"], [t["search_outcome"] for t in sc.items[0]["tries"]]),
                         ("never", ["later_search", "never"]))
        self.assertEqual([(i["qid"], i["status"], i["run"]) for i in f.items], [("q", "never", "run-2")])


class NeverAskedOwner(unittest.TestCase):
    """The first search sent no target of the field's kind. Who chose the searches owns that."""

    def never_asked(self, searches_from):
        _, _, [f] = checked({"q": [[call(("dimension", "spend"))]]}, {"spend": []},
                            {"q": [route("customers", [SPEND])]}, searches_from=searches_from)
        return f

    def test_searches_an_answerer_sent_make_it_the_agents_skills(self):
        f = self.never_asked("run")
        self.assertEqual((f.cause, f.code, f.owner), ("never_asked", "NEVER-ASKED", "agent-skill"))

    def test_searches_authored_in_the_set_make_it_the_sets(self):
        self.assertEqual(self.never_asked("set").owner, "dataset")


def traced(payload, picking, targets, **more):
    """`payload` with the server's own trace of the search: `targets` is [(type, text, [(id, picked)])],
    each target's candidates in rank order. Every candidate's source is kept and offers it. `more` is what
    else the trace holds (`indexed`, from a server that reports what it indexed)."""
    sources = sorted({c.split(":")[1] for _, _, cs in targets for c, _ in cs})
    return {**payload, "judge_model": "a-model" if picking == "judged" else "off", "retrieval_trace_full": {"fcj": {
        **more,
        "search": [{"target_index": i, "target_type": kind, "text": text, "lists": {},
                    "candidates": [{"id": c, "rank": n, "ranks": {"close": n, "keyword": n}}
                                   for n, (c, _) in enumerate(cs, 1)]} for i, (kind, text, cs) in enumerate(targets)],
        "group": {"kept": [{"source": src, "offers": {str(i): [{"id": c} for c, _ in cs if c.split(":")[1] == src]
                                                      for i, (_, _, cs) in enumerate(targets)}} for src in sources]},
        "rerank": {"mode": picking, "sources": [
            {"source": src, "picks": [{"target_index": i, "ids": [c for c, got in cs if got and c.split(":")[1] == src]}
                                      for i, (_, _, cs) in enumerate(targets)]} for src in sources]}}}}


class WithTheServersTrace(unittest.TestCase):
    """The first search's own trace says where the needed field ranked and what cut it, so the cause is
    one of the list's (diagnose_rules.SEARCH_CAUSES), with the trace's row as evidence."""
    NAME, CODE, BIRDS = ("dimension:observations:species.common_name", "dimension:observations:species.species_level_code",
                         "measure:observations:birds_counted")

    def check(self, returned, picking, targets, needs, trace_more=None, warnings=None, **route_more):
        def send(args):
            return traced({**fixtures.response(*returned, text="species name"), "warnings": warnings or []},
                          picking, targets, **(trace_more or {}))
        w = values.Workload(set_name="s", version="v", items=[
            {"qid": "q", "question": "q", "split": "dev", "searchesFrom": "run", "tries": [{"run": "run-1", "calls": [
                call(*[(kind, text) for kind, text, _ in targets])]}]}])
        m = measure_search.measure(w.items, SUBJECT, w.id, send)
        r = values.Routes(workload_id=w.id, subject_id=SUBJECT.id, content_hash="h", items=[
            {"qid": "q", "golden_sha": "", "state": "reproduces", "missing": [],
             "routes": [route("observations", needs, **route_more)]}])
        sc = score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": "q"}]), w, routes=r)
        return diagnose_search.diagnose(sc, m, routes=r)

    def test_a_field_nobody_asked_for_goes_with_the_field_the_search_returned(self):
        [f] = self.check([self.NAME, self.BIRDS], "judged",
                         [("dimension", "species name", [(self.NAME, True), (self.CODE, False)]),
                          ("measure", "count of birds", [(self.BIRDS, True)])], [self.CODE, self.BIRDS])
        self.assertEqual((f.need, f.cause, f.code, f.owner), (self.CODE, "never_asked", "NEVER-ASKED", "model"))
        [it] = f.items
        self.assertEqual(it["with"], self.NAME)
        self.assertEqual(it["rows"], ['ranked 2 for dimension "species name" (cosine rank 2, keyword rank 2): '
                                      "not picked by the server's model"])
        shown = "\n".join(diagnose_search.lines(f))
        self.assertIn("never_asked (no search asked for it)", shown)
        self.assertIn(f"the search returned {self.NAME} for that target", shown)

    def test_a_field_the_model_picked_and_the_response_did_not_hold_is_the_server_s(self):
        [f] = self.check([self.NAME], "judged",
                         [("dimension", "species name", [(self.NAME, True), (self.CODE, True)])], [self.CODE])
        self.assertEqual((f.cause, f.code, f.owner), ("server_cut", "RETRIEVAL", "retrieval"))

    def test_a_route_that_tests_a_joined_field_for_no_match(self):
        site = "dimension:observations:sites.site_id"
        [f] = self.check([self.BIRDS], "judged", [("measure", "count of birds", [(self.BIRDS, True)])],
                         [site, self.BIRDS], query="run: observations -> { where: sites.site_id is null }")
        self.assertEqual((f.need, f.cause, f.items[0]["test"]), (site, "needs_absence", "sites.site_id is null"))

    def test_a_server_that_reports_its_index_is_believed_whoever_picks(self):
        said = "Number of birds, valid rows only."
        targets = [("measure", "birds counted", [("measure:observations:birds_per_checklist", True), (self.BIRDS, False)])]
        [f] = self.check(["measure:observations:birds_per_checklist"], "judged", targets, [self.BIRDS],
                         trace_more={"indexed": [{"id": self.BIRDS, "text": "birds counted", "rule_sentences": [said]}]})
        self.assertEqual((f.cause, f.items[0]["sentences"]), ("not_indexed", said))
        # The same search on a server that reports nothing of its index: the trace's rank and cut decide.
        [f] = self.check(["measure:observations:birds_per_checklist"], "judged", targets, [self.BIRDS])
        self.assertEqual(f.cause, "ranked_below_cut")

    def test_a_warning_of_the_response_is_quoted_in_the_evidence(self):
        targets = [("measure", "birds counted", [("measure:observations:birds_per_checklist", True), (self.BIRDS, False)])]
        [f] = self.check(["measure:observations:birds_per_checklist"], "unjudged", targets, [self.BIRDS],
                         warnings=['Only the top 1 of 2 search matches for the measure target "birds counted" were considered.'])
        self.assertEqual(f.cause, "ranked_below_cut")
        self.assertEqual(f.items[0]["warnings"], ['Only the top 1 of 2 search matches for the measure target '
                                                  '"birds counted" were considered.'])

    def test_with_no_routes_value_the_trace_still_names_the_cause(self):
        """box.py diagnose on a Scorecard whose Routes value is not at hand: no cause is read from a route."""
        def send(args):
            return traced(fixtures.response(self.NAME, text="species name"), "unjudged",
                          [("dimension", "species level code", [(self.NAME, True), (self.CODE, False)])])
        w = values.Workload(set_name="s", version="v", items=[
            {"qid": "q", "question": "q", "split": "dev", "tries": [{"run": "run-1", "calls": [
                call(("dimension", "species level code"))]}]}])
        m = measure_search.measure(w.items, SUBJECT, w.id, send)
        r = values.Routes(workload_id=w.id, subject_id=SUBJECT.id, content_hash="h", items=[
            {"qid": "q", "golden_sha": "", "state": "reproduces", "missing": [], "routes": [route("observations", [self.CODE])]}])
        sc = score_search.score(m, values.Golden(workload_id=w.id, items=[{"qid": "q"}]), w, routes=r)
        [f] = diagnose_search.diagnose(sc, m)
        self.assertEqual(f.cause, "ranked_below_cut")
        self.assertIn("below the top hits a server with no model serves", f.items[0]["said"])


class Copies(unittest.TestCase):
    """A published source built on a route's source is another route when the route's query gives the
    golden's value there, a hazard when it gives another, and unknown when nobody could run it."""
    DATE = "dimension:order_items:created_at"
    ON_COPY = ["measure:overview:total_sales", "dimension:overview:created_at"]

    def check(self, state):
        own = route("order_items", [fixtures.SALES, self.DATE], origin="golden_agent")
        copy = route("overview", self.ON_COPY, state=state, origin="copy", **{"from": "order_items"})
        return checked({"q": [[call(("measure", "sales"))]]}, {"sales": self.ON_COPY}, {"q": [own, copy]})

    def test_a_copy_that_gives_the_golden_s_value_is_a_route_and_no_finding(self):
        _, sc, found = self.check("reproduces")
        v = sc.items[0]
        self.assertEqual((v["status"], v["source"], v["rank"], found), ("first_search", "overview", 1, []))

    def test_a_copy_that_gives_another_answer_is_a_hazard(self):
        _, sc, found = self.check("differs")
        self.assertEqual(sc.items[0]["status"], "never")
        self.assertEqual({(f.need, f.cause, f.code) for f in found},
                         {(fixtures.SALES, "copy_gives_another_answer", "SCOPE"),
                          (self.DATE, "copy_gives_another_answer", "SCOPE")})

    def test_a_source_the_route_does_not_run_on_is_a_plain_sibling(self):
        _, sc, found = self.check("fails")
        self.assertEqual(sc.items[0]["status"], "never")
        # The measure it asked for came back on the other source; it sent no search for the date at all.
        self.assertEqual({(f.need, f.cause) for f in found},
                         {(fixtures.SALES, "sibling_won"), (self.DATE, "never_asked")})

    def test_a_copy_that_could_not_be_checked_is_not_judged_and_no_finding(self):
        _, sc, found = self.check("unchecked")
        self.assertEqual((sc.items[0]["status"], found), ("undecided", []))
        self.assertIn("could not be checked", sc.items[0]["why"])


class WhatTheConductorIsShown(unittest.TestCase):
    """Paid run 9, item 7: `box.py diagnose` is a command R show prints, so it names no held-out question:
    not with its status, not with its searches, and not in what the record knows of the field."""

    def test_a_hidden_question_is_counted_and_named_nowhere(self):
        f = values.Finding(
            instrument="search", scorecard_id="sc-1", measurement_id="ms-1", need="measure:s:total",
            cause="no_trace", code="NOT-RETURNED", owner="model",
            items=[{"qid": "q-dev", "status": "never", "siblings": [],
                    "searches": [{"target_type": "measure", "search_text": "total sales", "first_hits": []}]},
                   {"qid": "q-held", "status": "never", "siblings": ["measure:t:total"],
                    "searches": [{"target_type": "measure", "search_text": "the sealed words", "first_hits": []}]}],
            model={"published": "yes: search returned it for q-held, q-dev and 2 more"})
        shown = "\n".join(diagnose_search.lines(f, {"q-held"}))
        self.assertIn("q-dev (never returned)", shown)
        self.assertIn('measure "total sales"', shown)
        self.assertIn("and 1 held-out question(s), not shown", shown)
        self.assertIn("published: yes: search returned it for a held-out question, q-dev and 2 more", shown)
        for secret in ("q-held", "the sealed words", "measure:t:total"):
            self.assertNotIn(secret, shown)
        # With nobody hidden it is the whole finding, as a person reads it.
        self.assertIn("q-held (never returned)", "\n".join(diagnose_search.lines(f)))


if __name__ == "__main__":
    unittest.main()
