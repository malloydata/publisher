#!/usr/bin/env python3
"""Tests for score_retrieval. Stdlib only: python score_retrieval_test.py"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest

import score_retrieval

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from score_retrieval import (  # noqa: E402
    MEASURED_GAPS, attribute, cascade, coverage_report_summary,
    load_coverage_report, main, score_case, summarise,
)

M_SALES = "measure:order_items:total_sales"
M_COUNT = "measure:order_items:order_count"
D_STATUS = "dimension:order_items:status"
V_TOP = "view:order_items:top_categories"


def case(qid="q", coverage="covered", required=(M_SALES,), acceptable=()):
    return {"qid": qid, "coverage": coverage,
            "expectedEntities": {"required": list(required),
                                 "acceptable": list(acceptable) or list(required)}}


def calls(*entity_groups, qid="q", sample=None, phase="baseline"):
    return [{"kind": "tool_call", "tool": "get_context", "qid": qid,
             "sample": sample, "phase": phase,
             "rankedSummary": {"entityIds": list(g)}} for g in entity_groups]


KEY = ("q", None, "baseline")

M_SALES_ALIAS = "measure:orders:total_sales"     # same type + name, sibling source
M_REVENUE = "measure:order_items:revenue"


def calls_with_targets(entities, targets, qid="q"):
    return [{"kind": "tool_call", "tool": "get_context", "qid": qid,
             "sample": None, "phase": "baseline", "targets": list(targets),
             "rankedSummary": {"entityIds": list(entities)}}]


def calls_with_docs(entities, tokens, qid="q"):
    return [{"kind": "tool_call", "tool": "get_context", "qid": qid,
             "sample": None, "phase": "baseline",
             "rankedSummary": {"entityIds": list(entities),
                               "docTokens": list(tokens)}}]


class Routes(unittest.TestCase):
    """How an entity may reach the answerer. Only `missing` is a retrieval miss;
    the route is recorded so the strict (ranked-only) count stays recoverable."""

    def test_same_name_under_a_sibling_source_is_delivered_as_alias(self):
        r = score_case(case(required=[M_SALES]), calls([M_SALES_ALIAS]), KEY, "match")
        self.assertEqual(r["recall"], 1.0)
        self.assertEqual(r["delivery"][M_SALES], "alias")
        self.assertEqual(r["n_ranked"], 1)

    def test_named_in_a_returned_sources_docs_is_delivered_but_not_ranked(self):
        r = score_case(case(required=[M_SALES]),
                       calls_with_docs([D_STATUS], ["total_sales", "status"]),
                       KEY, "match")
        self.assertEqual(r["recall"], 1.0)
        self.assertEqual(r["delivery"][M_SALES], "in_docs")
        self.assertEqual(r["n_ranked"], 0)

    def test_a_different_type_with_the_same_name_is_not_an_alias(self):
        r = score_case(case(required=[M_SALES]),
                       calls(["dimension:order_items:total_sales"]), KEY, "no_match")
        self.assertEqual(r["delivery"][M_SALES], "missing")
        self.assertEqual(r["recall"], 0.0)


class AnyOf(unittest.TestCase):
    """A case the model can answer through more than one route names them as a
    group; any one member satisfies it. Naming only one scored the other route
    as a retrieval miss and sent diagnosis after retrieval for a failure that
    was never retrieval's."""

    def group_case(self):
        return {"qid": "q", "coverage": "covered",
                "expectedEntities": {"required": [D_STATUS],
                                     "requiredAnyOf": [[M_SALES, M_REVENUE]]}}

    def test_either_member_satisfies_the_group(self):
        for got in ([D_STATUS, M_SALES], [D_STATUS, M_REVENUE]):
            r = score_case(self.group_case(), calls(got), KEY, "match")
            self.assertEqual(r["recall"], 1.0, got)
            self.assertEqual(r["n_required"], 2)

    def test_an_unmet_group_is_one_miss_named_with_both_routes(self):
        r = score_case(self.group_case(), calls([D_STATUS]), KEY, "no_match")
        self.assertEqual(r["recall"], 0.5)
        self.assertEqual(r["missing"], [f"{M_REVENUE} | {M_SALES}"]
                         if f"{M_REVENUE} | {M_SALES}" in r["missing"]
                         else [f"{M_SALES} | {M_REVENUE}"])
        # No targets recorded at all, so nothing proves the agent asked for a
        # measure; the honest read is the ownerless one.
        self.assertEqual(r["where_to_fix"], "never asked")

    def test_full_delivery_with_a_wrong_answer_is_delivered_wrong(self):
        r = score_case(self.group_case(), calls([D_STATUS, M_REVENUE]), KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "delivered, wrong")

    def test_a_satisfied_group_does_not_make_its_unused_route_unasked(self):
        """The route not taken is not a miss, so its KIND is not unasked-for.

        Collecting every undelivered member regardless of whether its group
        was satisfied let a satisfied group contribute a phantom kind, which
        `attribute` read as NEVER-ASKED. A case whose only real miss was a
        dimension the agent DID search for came back owned by agent-skill,
        "no search asked for a join at all" -- charging the skills team for a
        route the case never needed.
        """
        c = {"qid": "q", "coverage": "covered",
             "expectedEntities": {
                 "required": [D_STATUS],
                 "requiredAnyOf": [[M_SALES, "join:order_items:users"]]}}
        # The agent asked for exactly the kinds it needed, never for a join,
        # and the group is satisfied through its measure route.
        events = calls_with_targets([M_SALES],
                                    ["dimension: order status",
                                     "measure: total sales"])
        r = score_case(c, events, KEY, "no_match")
        self.assertEqual(r["missing"], [D_STATUS])
        self.assertEqual(r["recall"], 0.5)
        self.assertEqual(r["where_to_fix"], "not retrieved")
        self.assertEqual(r["owner"], "")
        self.assertNotIn("join", r["why"])


class Recall(unittest.TestCase):
    def test_everything_needed_was_returned(self):
        r = score_case(case(required=[M_SALES, D_STATUS]),
                       calls([M_SALES, D_STATUS]), KEY, "no_match")
        self.assertEqual(r["recall"], 1.0)
        self.assertEqual(r["missing"], [])

    def test_a_missing_entity_lowers_recall_and_is_named(self):
        r = score_case(case(required=[M_SALES, D_STATUS]),
                       calls([M_SALES]), KEY, "no_match")
        self.assertEqual(r["recall"], 0.5)
        self.assertEqual(r["missing"], [D_STATUS])

    def test_entities_pool_across_calls_because_the_agent_saw_them_all(self):
        r = score_case(case(required=[M_SALES, D_STATUS]),
                       calls([M_SALES], [D_STATUS]), KEY, "no_match")
        self.assertEqual(r["recall"], 1.0)
        self.assertEqual(r["n_get_context"], 2)

    def test_only_this_attempts_calls_count(self):
        events = calls([M_SALES]) + calls([D_STATUS], sample=2)
        r = score_case(case(required=[M_SALES, D_STATUS]), events, KEY, "no_match")
        self.assertEqual(r["recall"], 0.5, "sample 2's call leaked into sample 1")

    def test_a_response_not_recorded_leaves_a_short_recall_unmeasured(self):
        unread = dict(calls([])[0], rankedSummary=None)
        r = score_case(case(required=[M_SALES, D_STATUS]),
                       calls([M_SALES]) + [unread], KEY, "no_match")
        self.assertEqual((r["recall"], r["precision"], r["retrieval_unmeasured"]),
                         (None, None, True))
        self.assertEqual(r["where_to_fix"], "retrieval not measured")
        self.assertEqual(cascade([r])["unmeasured"], 1)
        # A full recall stays full, and a FAILED call delivered nothing.
        full = score_case(case(required=[M_SALES]), calls([M_SALES]) + [unread],
                          KEY, "match")
        self.assertEqual(full["recall"], 1.0)
        failed = dict(unread, error="validation error")
        r = score_case(case(required=[M_SALES]), [failed], KEY, "no_match")
        self.assertEqual((r["recall"], r["retrieval_unmeasured"]), (0.0, False))

    def test_execute_query_calls_are_not_retrieval(self):
        events = calls([M_SALES]) + [
            {"kind": "tool_call", "tool": "execute_query", "qid": "q",
             "sample": None, "phase": "baseline",
             "rankedSummary": {"entityIds": [D_STATUS]}}]
        r = score_case(case(required=[M_SALES, D_STATUS]), events, KEY, "no_match")
        self.assertEqual(r["recall"], 0.5)


class Precision(unittest.TestCase):
    def test_an_acceptable_alternate_is_not_noise(self):
        c = case(required=[M_SALES], acceptable=[M_SALES, M_COUNT])
        r = score_case(c, calls([M_SALES, M_COUNT]), KEY, "match")
        self.assertEqual(r["precision"], 1.0)
        self.assertEqual(r["noise"], [])

    def test_an_unrelated_entity_is_noise(self):
        c = case(required=[M_SALES], acceptable=[M_SALES])
        r = score_case(c, calls([M_SALES, V_TOP]), KEY, "match")
        self.assertEqual(r["precision"], 0.5)
        self.assertEqual(r["noise"], [V_TOP])

    def test_required_is_always_acceptable_even_if_unlisted(self):
        c = {"qid": "q", "coverage": "covered",
             "expectedEntities": {"required": [M_SALES], "acceptable": []}}
        r = score_case(c, calls([M_SALES]), KEY, "match")
        self.assertEqual(r["precision"], 1.0)

    def test_returning_nothing_leaves_precision_undefined_not_zero(self):
        r = score_case(case(), calls([]), KEY, "no_match")
        self.assertIsNone(r["precision"])
        self.assertEqual(r["recall"], 0.0)


class Attribution(unittest.TestCase):
    def test_full_recall_and_a_wrong_answer_names_no_owner(self):
        # Everything arrived. eval-diagnose attributes construction only after
        # sufficiency -- WRONG-PICK is the model's if the docs did not
        # distinguish the candidates -- so charging the agent here filed
        # documentation gaps as skills bugs.
        r = score_case(case(), calls([M_SALES]), KEY, "no_match")
        self.assertEqual((r["component"], r["owner"]),
                         ("construction", ""))
        self.assertEqual(r["where_to_fix"], "delivered, wrong")

    def test_a_miss_after_a_search_of_the_right_kind_names_no_owner(self):
        # The entity exists and a measure search was issued, and it still did
        # not come back. Docs or search wording; eval-diagnose separates
        # NOT-RETURNED from QUESTION-VOCAB. The run must not pick.
        r = score_case(case(coverage="covered"),
                       calls_with_targets([], ["measure: total sales"]),
                       KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "not retrieved")
        self.assertEqual(r["owner"], "")

    def test_a_miss_with_no_search_of_that_kind_is_the_agents(self):
        # The regression, and it is from a real run: the agent searched only
        # `source:` and `dimension:` for "how many titles were released in
        # 2019?", so the measure could not come back, and a documented measure
        # was blamed on its docs. eval-diagnose calls this NEVER-ASKED.
        r = score_case(case(coverage="covered"),
                       calls_with_targets([], ["source: titles",
                                               "dimension: release year"]),
                       KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "never asked")
        self.assertEqual(r["owner"], "agent-skill")
        self.assertIn("measure", r["why"])

    def test_the_kinds_the_agent_searched_are_recorded(self):
        # So a reader can judge the search instead of taking the label's word,
        # and so a set can be surveyed for the vocabulary its questions need.
        r = score_case(case(), calls_with_targets([M_SALES],
                                                  ["measure: total sales"]),
                       KEY, "match")
        self.assertEqual(r["asked_kinds"], ["measure"])

    def test_typed_targets_are_read_as_well_as_prefixed_strings(self):
        r = score_case(case(coverage="covered"),
                       calls_with_targets([], [{"target_type": "measure",
                                                "search_text": "sales"}]),
                       KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "not retrieved")

    def test_a_missed_entity_that_does_not_exist_blames_the_model(self):
        # `derivable` is a MEASURED label: someone looked and found nothing to
        # surface. That stays the model's.
        r = score_case(case(coverage="derivable"), calls([]), KEY, "no_match")
        self.assertEqual((r["component"], r["owner"]), ("get_context/model", "model"))

    def test_a_missed_entity_with_no_coverage_label_blames_nobody_yet(self):
        # The bug: with no authored label, `case.get("coverage", "unknown")`
        # fell through to MODEL with "coverage is unknown, so the entity does
        # not exist" -- a model gap asserted on no evidence. A set that arrives
        # as bare questions has no labels, so every retrieval failure in it was
        # attributed to the model.
        # A measure WAS asked for: a miss nobody asked for is never_asked,
        # whatever the coverage (score_rules.miss_cause).
        c = {"qid": "q", "expectedEntities": {"required": [M_SALES]}}
        r = score_case(c, calls_with_targets([], [{"target_type": "measure", "search_text": "sales"}]), KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "coverage not measured")
        self.assertEqual(r["owner"], "")
        self.assertNotEqual(r["component"], "get_context/model")
        self.assertTrue(r["failed"], "still a failure; only the owner is undecided")

    def test_an_explicit_unknown_label_is_also_unmeasured(self):
        r = score_case(case(coverage="unknown"), calls_with_targets([], [{"target_type": "measure", "search_text": "sales"}]), KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "coverage not measured")

    def test_a_kind_nobody_asked_for_is_never_asked_whatever_the_coverage(self):
        # The one rule search_rows' miss_reason reads too: certain, so it does
        # not wait for coverage.
        c = {"qid": "q", "expectedEntities": {"required": [M_SALES]}}
        r = score_case(c, calls([]), KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "never asked")

    def test_a_miss_is_attributed_even_when_the_answer_was_right(self):
        # An answer that came out right WITHOUT a required entity was right by
        # another route -- usually the agent rebuilding the model's own measure
        # inline, which holds only while the measure is trivial. Attributing
        # the miss anyway is what makes it visible: measured on one run, 4 of 5
        # undelivered entities sat on passing cases.
        # A near match is neither a pass nor a fail (score_rules.outcome), so
        # it is not attributed, like a null verdict.
        r = score_case(case(), calls([]), KEY, "near_match")
        self.assertEqual((r["where_to_fix"], r["failed"]), ("", False))
        for verdict in ("match",):
            r = score_case(case(), calls([]), KEY, verdict)
            self.assertTrue(r["where_to_fix"],
                            f"{verdict} with an undelivered entity must attribute")
            # The pass rate is untouched: the answer is still not a failure.
            self.assertFalse(r["failed"])
            self.assertEqual(r["verdict"], verdict)

    def test_a_pass_that_received_everything_has_nothing_to_attribute(self):
        r = score_case(case(), calls([M_SALES]), KEY, "match")
        self.assertEqual(r["recall"], 1.0)
        self.assertEqual(r["where_to_fix"], "")

    def test_an_unscored_verdict_is_attributed_to_nobody(self):
        # needs_human and null are neither passes nor failures. Attributing them
        # would inflate whichever bucket they landed in.
        for verdict in (None, "needs_human"):
            r = score_case(case(), calls([]), KEY, verdict)
            self.assertEqual(r["where_to_fix"], "")
            self.assertFalse(r["failed"])

    def test_absent_coverage_is_excluded_from_recall_but_still_attributed(self):
        c = {"qid": "q", "coverage": "absent",
             "expectedEntities": {"required": [], "acceptable": []}}
        r = score_case(c, calls([M_SALES, D_STATUS]), KEY, "no_match")
        self.assertIsNone(r["recall"], "retrieval cannot fail with nothing to find")
        self.assertIsNone(r["precision"])
        self.assertEqual(r["where_to_fix"], "refusal behaviour")
        self.assertEqual((r["component"], r["owner"]),
                         ("construction", "agent-skill"))

    def test_a_passing_refusal_is_not_attributed(self):
        c = {"qid": "q", "coverage": "absent",
             "expectedEntities": {"required": [], "acceptable": []}}
        r = score_case(c, calls([]), KEY, "match")
        self.assertEqual(r["where_to_fix"], "")

    def test_a_covered_case_naming_no_entities_is_not_a_refusal(self):
        """`recall is None` used to mean one thing and now means two.

        A case with no `expectedEntities` reaches the same branch as an
        `absent`-coverage case, and took its label: a wrong answer to a
        perfectly ANSWERABLE question was reported as "the model cannot answer
        this and the answerer did not decline", blaming refusal behaviour for
        a golden the author was told to leave out.
        """
        c = {"qid": "q", "coverage": "covered",
             "expectedEntities": {"required": [], "acceptable": []}}
        r = score_case(c, calls([M_SALES]), KEY, "no_match")
        self.assertIsNone(r["recall"])
        self.assertEqual(r["where_to_fix"], "retrieval not measured")
        self.assertNotEqual(r["where_to_fix"], "refusal behaviour")
        self.assertIn("names no required entities", r["why"])

    def test_score_says_a_cause_and_diagnose_names_its_owner(self):
        import score_retrieval as sr
        from boxes import diagnose_rules
        said = (sr.DELIVERED, sr.NOT_RETURNED, sr.NEVER_ASKED, sr.MODEL, sr.REFUSAL, sr.UNMEASURED, sr.NO_ENTITIES)
        # Every cause Score says is one Diagnose's rule knows, and no owner is typed in Score.
        self.assertEqual({a[1] for a in said}, set(diagnose_rules.ANSWER_OWNER))
        self.assertFalse({a[1] for a in said} & set(diagnose_rules.OWNERS))
        self.assertEqual({a[1]: diagnose_rules.answer_owner(a[1]) for a in said},
                         {"delivered_wrong": "", "not_returned": "", "never_asked": "agent-skill",
                          "no_coverage": "model", "not_declined": "agent-skill", "coverage_unknown": "",
                          "no_entities": ""})
        r = score_case(case(), [], KEY, "no_match")
        self.assertEqual((r["cause"], r["owner"]), ("never_asked", "agent-skill"))

    def test_it_names_no_owner_it_has_not_established(self):
        # The empty owner yields no lever in LEVER_BY_OWNER, which is the point:
        # nothing here knows whether this was retrieval, the docs or the agent.
        c = {"qid": "q", "coverage": "covered", "expectedEntities": {}}
        r = score_case(c, calls([M_SALES]), KEY, "no_match")
        self.assertEqual(r["owner"], "")

    def test_an_absent_case_still_reads_as_a_refusal(self):
        # The branch that was always right keeps its label.
        c = {"qid": "q", "coverage": "absent", "expectedEntities": {}}
        r = score_case(c, calls([]), KEY, "no_match")
        self.assertEqual(r["where_to_fix"], "refusal behaviour")

    def test_a_covered_case_naming_no_entities_passes_unattributed(self):
        c = {"qid": "q", "coverage": "covered", "expectedEntities": {}}
        r = score_case(c, calls([M_SALES]), KEY, "match")
        self.assertEqual(r["where_to_fix"], "")


class MeasuredCoverage(unittest.TestCase):
    """check_coverage.py's verdict reaches attribution, and beats the label.

    The `--out` report it writes was read by nothing in the repo. The authored
    `coverage` label is a standing hand judgement about the question; the
    verdict is a measurement against this build, which is what an attribution
    is about.
    """

    def test_a_measured_ok_with_a_miss_is_a_retrieval_rung_finding(self):
        r = score_case(case(coverage="derivable"), calls([]), KEY, "no_match",
                       measured="MODELLED")
        self.assertIn(r["where_to_fix"], ("not retrieved", "never asked"))
        self.assertEqual(r["coverage_source"], "measured")

    def test_a_measured_gap_blames_the_model_and_names_the_code(self):
        r = score_case(case(coverage="covered"), calls([]), KEY, "no_match",
                       measured="AMBIGUOUS")
        self.assertEqual(r["where_to_fix"], "model coverage")
        self.assertIn("AMBIGUOUS", r["why"])

    def test_measurement_beats_the_authored_label(self):
        # Label says covered (retrieval's fault); measurement says the model
        # has no representing entity (model's fault). The measurement wins.
        r = score_case(case(coverage="covered"), calls([]), KEY, "no_match",
                       measured="MISSING")
        self.assertEqual(r["owner"], "model")

    def test_an_undecided_measurement_falls_back_to_the_label(self):
        r = score_case(case(coverage="covered"), calls([]), KEY, "no_match",
                       measured=None)
        self.assertEqual(r["coverage_source"], "authored")
        self.assertIn(r["where_to_fix"], ("not retrieved", "never asked"))

    def test_no_label_and_no_measurement_charges_nobody(self):
        c = {"qid": "q", "expectedEntities": {"required": [M_SALES]}}
        r = score_case(c, calls_with_targets([], [{"target_type": "measure", "search_text": "sales"}]), KEY, "no_match")
        self.assertEqual(r["coverage_source"], "none")
        self.assertEqual(r["where_to_fix"], "coverage not measured")

    def test_gap_vocabulary_matches_check_coverage(self):
        # score_retrieval stays stdlib-only and does not import check_coverage,
        # so this is the one place the two files are held to the same codes.
        import check_coverage as cc
        for v in cc.FAIL_VERDICTS:
            self.assertIn(v, MEASURED_GAPS, v)

    def test_load_coverage_report_keys_verdicts_by_qid(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "cov.json")
            with open(path, "w") as fh:
                json.dump({"version": "0.0.58", "cases_detail": [
                    {"qid": "a", "verdict": "MODELLED"},
                    {"qid": "b", "verdict": None}]}, fh)
            self.assertEqual(load_coverage_report(path), {"a": "MODELLED", "b": None})

    def test_coverage_report_summary_records_what_run_json_needs(self):
        # The file, the version, the judge, and decided-of-cases. Not the
        # percentage: 4 of 49 decided is a sample size, not a coverage number.
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "cov.json")
            with open(path, "w") as fh:
                json.dump({"version": "0.0.58", "agentModel": "sonnet",
                           "cases": 49, "decided": 45, "MODELLED": 22,
                           "coverage": 0.489, "cases_detail": []}, fh)
            got = coverage_report_summary(path)
        self.assertEqual(got, {"path": path, "version": "0.0.58",
                               "agentModel": "sonnet", "decided": 45,
                               "cases": 49})


class Cascade(unittest.TestCase):
    """Each metric conditions the next, so the report is a funnel, and the rungs
    must sum to the rows or a case has fallen between them."""

    def rows(self):
        bare = {"qid": "q", "expectedEntities": {"required": [M_SALES]}}
        return [
            score_case(case(coverage="derivable"), calls([]), KEY, "no_match"),
            score_case(bare, calls([]), KEY, "no_match"),
            score_case(case(), calls([]), KEY, "no_match"),
            score_case(case(), calls([M_SALES]), KEY, "no_match"),
            score_case(case(), calls([M_SALES]), KEY, "match"),
            score_case(case(), calls([M_SALES]), KEY, "needs_human"),
        ]

    # `passed_not_covered` and `passed_not_retrieved` OVERLAY the rungs: they
    # re-count rows already counted by "not covered" and "not retrieved". They
    # are not rungs and must never be added to them.
    #
    # `recall_scored` / `recall_short` are a parallel TALLY, not a rung either.
    # The rungs are an elif chain, so a row whose coverage was never measured
    # stops at the first one and its recall is never classified; these two
    # count recall over every row that carried one, which is what the retrieval
    # line reports. Same rows, counted on a second axis -- so they overlay.
    OVERLAY = ("total", "passed_not_covered", "passed_not_retrieved",
               "passed_unmeasured", "passed_no_entities_named",
               "recall_scored", "recall_short")

    def test_every_row_lands_on_exactly_one_rung(self):
        c = cascade(self.rows())
        self.assertEqual(c["total"], 6)
        self.assertEqual(sum(v for k, v in c.items()
                             if k not in self.OVERLAY), 6)

    def test_the_rungs_never_revise_the_pass_rate(self):
        """The rule a hand-written report broke, on a run that was 10 of 10.

        Rendered as a shrinking funnel -- 5 of 10 covered, 3 of those 5
        retrieved, 3 of those 3 correct -- the last rung reads as "3 of 10
        succeeded" on a run where every answer was right. The three numbers
        that reconcile it are `delivered, right` plus the two overlays, and a
        report that drops them cannot be checked. So pin the identity.
        """
        rows = [
            # passes that stop on the coverage rung
            score_case(case(coverage="derivable"), calls([M_SALES]), KEY, "match"),
            score_case(case(coverage="absent"), calls([M_SALES]), KEY, "match"),
            # a pass that stops on the retrieval rung
            score_case(case(required=(M_SALES, M_COUNT)), calls([M_SALES]),
                       KEY, "match"),
            # a pass that goes all the way
            score_case(case(), calls([M_SALES]), KEY, "match"),
            # and a genuine failure, which the last rung DOES own
            score_case(case(), calls([M_SALES]), KEY, "no_match"),
        ]
        c = cascade(rows)
        passes = self.passes(c)
        self.assertEqual(passes, 4, "four of the five rows matched")
        self.assertEqual(c["delivered, right"], 1)
        self.assertNotEqual(c["delivered, right"], passes,
                            "the last rung alone must not be read as the score")

    @staticmethod
    def passes(c):
        """The identity, spelled once. EVERY rung that can hold a pass is a
        term; a rung without one silently drops the passes that land there."""
        return (c["delivered, right"] + c["passed_not_covered"]
                + c["passed_not_retrieved"] + c["passed_unmeasured"]
                + c["passed_no_entities_named"])

    def test_the_identity_holds_for_the_ORDINARY_case_shape(self):
        """The shape the first version of this test never built.

        `expectedEntities` is "almost never present" (case-format.md), so a
        case with no required entities and a case with no coverage label are
        not edge shapes -- they are what most of a real set looks like. Both
        landed on rungs that had no pass counter, so every pass on them left
        the identity and the funnel under-reconciled against a correct
        headline pass rate.
        """
        no_entities = {"qid": "q", "coverage": "covered"}
        no_coverage = {"qid": "q", "expectedEntities": {"required": []}}
        rows = [
            score_case(no_entities, calls([M_SALES]), KEY, "match"),
            score_case(no_coverage, calls([M_SALES]), KEY, "match"),
            score_case(case(), calls([M_SALES]), KEY, "match"),
        ]
        c = cascade(rows)
        self.assertEqual(c["no entities named"], 1)
        self.assertEqual(c["unmeasured"], 1)
        self.assertEqual(c["delivered, right"], 1)
        self.assertEqual(self.passes(c), 3, "all three matched")

    def test_every_rung_that_can_hold_a_pass_has_a_counter(self):
        """Structural, so a rung added later cannot repeat this.

        A passing row is built for each rung in turn and the identity must
        account for it. Without the two new counters this fails on the two
        rungs that had none.
        """
        for label, c in [
            ("not covered", cascade([score_case(
                case(coverage="derivable"), calls([M_SALES]), KEY, "match")])),
            ("unmeasured", cascade([score_case(
                {"qid": "q", "expectedEntities": {"required": []}},
                calls([M_SALES]), KEY, "match")])),
            ("no entities named", cascade([score_case(
                {"qid": "q", "coverage": "covered"}, calls([M_SALES]), KEY,
                "match")])),
            ("not retrieved", cascade([score_case(
                case(required=(M_SALES, M_COUNT)), calls([M_SALES]), KEY,
                "match")])),
            ("delivered, right", cascade([score_case(
                case(), calls([M_SALES]), KEY, "match")])),
        ]:
            with self.subTest(rung=label):
                self.assertEqual(c[label], 1)
                self.assertEqual(self.passes(c), 1,
                                 f"the pass on {label!r} left the identity")

    def test_the_rungs(self):
        c = cascade(self.rows())
        self.assertEqual(c["not covered"], 1)
        self.assertEqual(c["unmeasured"], 1)
        self.assertEqual(c["not retrieved"], 1)
        self.assertEqual(c["delivered, wrong"], 1)
        self.assertEqual(c["delivered, right"], 1)
        self.assertEqual(c["not scored"], 1)

    def test_a_pass_on_an_earlier_rung_is_counted_there(self):
        # A real run: every case matched, yet the last rung read 6 because two
        # passed despite a coverage gap and incomplete retrieval. 6 is exactly
        # the number a reader mistakes for the pass rate.
        rows = [
            score_case(case(coverage="derivable"), calls([M_SALES]), KEY, "match"),
            score_case(case(required=(M_SALES, M_COUNT)), calls([M_SALES]),
                       KEY, "match"),
            score_case(case(), calls([M_SALES]), KEY, "match"),
        ]
        c = cascade(rows)
        self.assertEqual(c["passed_not_covered"], 1)
        self.assertEqual(c["passed_not_retrieved"], 1)
        self.assertEqual(c["delivered, right"], 1)
        # and the three still sum
        self.assertEqual(c["not covered"] + c["not retrieved"]
                         + c["delivered, right"], 3)

    def test_a_measured_ok_counts_as_covered(self):
        c = cascade([score_case(case(coverage="derivable"), calls([M_SALES]),
                                KEY, "match", measured="MODELLED")])
        self.assertEqual(c["delivered, right"], 1)

    def test_no_rows_is_an_empty_funnel_not_a_crash(self):
        self.assertEqual(cascade([])["total"], 0)


class LabelsMatchTheRunPackage(unittest.TestCase):
    """The run package's Malloy model counts failures by filtering on these
    labels as string literals. A label renamed here and not there makes that
    measure read zero forever, silently: the exact unearned number this script
    exists to prevent. So the two are held equal, and a new label must come with
    a measure."""

    def test_the_template_filters_on_exactly_the_labels_emitted(self):
        import re
        from score_retrieval import (DELIVERED, MODEL, NEVER_ASKED,
                                     NOT_RETURNED, REFUSAL, UNMEASURED)
        here = os.path.dirname(os.path.abspath(__file__))
        tpl = os.path.join(here, "..", "..", "eval-loop", "templates",
                           "eval-run-package", "eval_run.malloy.tmpl")
        with open(tpl) as fh:
            literals = set(re.findall(r"where_to_fix = '([^']+)'", fh.read()))
        emitted = {t[2] for t in (DELIVERED, MODEL, NEVER_ASKED, NOT_RETURNED,
                                  REFUSAL, UNMEASURED)}
        self.assertEqual(literals, emitted)

    def package_file(self, *parts):
        here = os.path.dirname(os.path.abspath(__file__))
        path = os.path.join(here, "..", "..", "eval-loop", "templates",
                            "eval-run-package", *parts)
        # Template models and manifests end in `.tmpl`, so nothing serves them.
        if not os.path.exists(path):
            path += ".tmpl"
        with open(path) as fh:
            return fh.read()

    def notebook_text(self):
        """The run package's report."""
        return self.package_file("run_report.malloy")

    def emitted(self):
        from score_retrieval import (DELIVERED, MODEL, NEVER_ASKED,
                                     NOT_RETURNED, REFUSAL, UNMEASURED)
        return {t[2] for t in (DELIVERED, MODEL, NEVER_ASKED, NOT_RETURNED,
                               REFUSAL, UNMEASURED)}

    def test_the_notebook_legend_names_every_label(self):
        """The legend is what a reader consults to interpret the column, so a
        label missing from it is worse than no legend. It named `documentation`
        -- a value that never appears -- and omitted `never asked` entirely."""
        text = self.notebook_text()
        for label in self.emitted():
            self.assertIn(f"**{label}**", text, label)

    def test_the_dashboard_tooltip_names_every_label(self):
        text = self.package_file("public", "app.js")
        start = text.index("Where a failure would have to be fixed")
        tooltip = text[start:start + 700]
        for label in self.emitted():
            self.assertIn(label, tooltip, label)

    def test_the_template_documents_the_real_component_and_owner_values(self):
        """The `where_to_fix` sweep checked its own column and left the two
        beside it: `component` was documented as `get_context/retrieval`, a
        value nothing emits, while `get_context` and `get_context/agent-call`
        went unmentioned; `owner` claimed `retrieval` and omitted the empty
        owner."""
        from boxes.diagnose_rules import answer_owner
        from score_retrieval import (DELIVERED, MODEL, NEVER_ASKED,
                                     NOT_RETURNED, REFUSAL, UNMEASURED)
        atts = (DELIVERED, MODEL, NEVER_ASKED, NOT_RETURNED, REFUSAL,
                UNMEASURED)
        text = self.package_file("eval_run.malloy")
        # The doc block for each column, up to the `public:` line it describes.
        for col, values in (("component", {a[0] for a in atts}),
                            ("owner", {answer_owner(a[1]) for a in atts})):
            block = text[:text.index(f"public: {col}")].rsplit("\n\n", 1)[-1]
            for v in values:
                if v:
                    self.assertIn(v, block, f"{col} doc omits {v!r}")

    def test_no_retired_label_survives_in_the_package(self):
        # Each of these was a real value once; each now matches nothing.
        for text in (self.package_file("eval_run.malloy"), self.notebook_text(),
                     self.package_file("public", "app.js"),
                     self.package_file("README.md")):
            for retired in ("query construction", "retrieval ranking"):
                self.assertNotIn(retired, text, retired)


class Summary(unittest.TestCase):
    def test_an_unmeasured_failure_is_counted_not_dropped(self):
        # "Every failure is attributed somewhere" must hold for this bucket too,
        # or a bare-question set's failures vanish from the where-to-fix totals.
        c = {"qid": "q", "expectedEntities": {"required": [M_SALES]}}
        s = summarise([score_case(c, calls_with_targets([], [{"target_type": "measure", "search_text": "sales"}]), KEY, "no_match")])
        self.assertEqual(s["failures"], 1)
        self.assertEqual(s["failures_by_where_to_fix"],
                         {"coverage not measured": 1})

    def test_absent_cases_stay_out_of_the_means(self):
        rows = [
            score_case(case(qid="a"), calls([M_SALES], qid="a"),
                       ("a", None, "baseline"), "match"),
            score_case({"qid": "b", "coverage": "absent",
                        "expectedEntities": {"required": [], "acceptable": []}},
                       [], ("b", None, "baseline"), "match"),
        ]
        s = summarise(rows)
        self.assertEqual(s["attempts"], 2)
        self.assertEqual(s["retrieval_scored"], 1)
        self.assertEqual(s["mean_recall"], 1.0)

    def test_every_failure_is_attributed_somewhere(self):
        # The regression this exists for: absent-coverage failures counted in the
        # score table and appeared under no heading in the attribution table, so
        # 30 failures showed as 29 attributed.
        absent = {"qid": "d", "coverage": "absent",
                  "expectedEntities": {"required": [], "acceptable": []}}
        rows = [
            score_case(case(qid="a"), calls([M_SALES], qid="a"),
                       ("a", None, "baseline"), "no_match"),
            score_case(case(qid="b"), calls([], qid="b"),
                       ("b", None, "baseline"), "no_match"),
            score_case(case(qid="c", coverage="derivable"), calls([], qid="c"),
                       ("c", None, "baseline"), "no_match"),
            score_case(absent, calls([], qid="d"),
                       ("d", None, "baseline"), "no_match"),
            score_case(case(qid="e"), calls([M_SALES], qid="e"),
                       ("e", None, "baseline"), "match"),
            score_case(case(qid="f"), calls([], qid="f"),
                       ("f", None, "baseline"), "needs_human"),
        ]
        s = summarise(rows)
        self.assertEqual(s["failures"], 4)
        self.assertEqual(s["attributed"], s["failures"],
                         "a failure fell through attribute()")
        self.assertEqual(s["failures_by_where_to_fix"], {
            "delivered, wrong": 1, "never asked": 1,
            "model coverage": 1, "refusal behaviour": 1})


class TotalRetrievalFailure(unittest.TestCase):
    """Every scored attempt returned zero entities.

    `score_case` leaves `precision` None for an empty `got_set`, so the mean of
    an all-None column is None -- while `mean_recall` is still a float, because
    it is taken over every scored row. Guarding only recall let this run reach
    `100 * None`, and it is the run whose report matters most.
    """

    def test_summarise_gives_a_recall_but_no_precision(self):
        rows = [score_case(case(qid="a"), calls(qid="a"), ("a", None, "baseline"),
                           "no_match")]
        s = summarise(rows)
        self.assertEqual(s["retrieval_scored"], 1)
        self.assertIsNotNone(s["mean_recall"])
        self.assertIsNone(s["mean_precision"])

    def test_the_cli_reports_rather_than_crashing(self):
        events = [
            {"kind": "attempt", "qid": "a", "sample": None, "phase": "baseline"},
            {"kind": "tool_call", "tool": "get_context", "qid": "a",
             "sample": None, "phase": "baseline",
             "rankedSummary": {"entityIds": []}},
            {"kind": "score", "qid": "a", "sample": None, "phase": "baseline",
             "verdict": "no_match"},
        ]
        with tempfile.TemporaryDirectory() as d:
            ep, cp = os.path.join(d, "e.jsonl"), os.path.join(d, "c.jsonl")
            for path, rows in ((ep, events), (cp, [case(qid="a")])):
                with open(path, "w") as fh:
                    for r in rows:
                        fh.write(json.dumps(r) + "\n")
            p = subprocess.run(
                [sys.executable, os.path.join(os.path.dirname(__file__),
                                              "score_retrieval.py"),
                 "--events", ep, "--cases", cp],
                capture_output=True, text=True)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertNotIn("TypeError", p.stderr)
        self.assertIn("mean precision n/a", p.stdout)


class EndToEnd(unittest.TestCase):
    def test_the_cli_reads_a_ledger_and_attributes_each_attempt(self):
        events = [
            {"kind": "attempt", "qid": "a", "sample": None, "phase": "baseline"},
            {"kind": "attempt", "qid": "b", "sample": None, "phase": "baseline"},
            {"kind": "tool_call", "tool": "get_context", "qid": "a", "sample": None,
             "phase": "baseline", "rankedSummary": {"entityIds": [M_SALES]}},
            {"kind": "tool_call", "tool": "get_context", "qid": "b", "sample": None,
             "phase": "baseline", "rankedSummary": {"entityIds": []}},
            {"kind": "score", "qid": "a", "sample": None, "phase": "baseline",
             "verdict": "no_match"},
            {"kind": "score", "qid": "b", "sample": None, "phase": "baseline",
             "verdict": "no_match"},
        ]
        cases = [case(qid="a"), case(qid="b", coverage="derivable")]
        with tempfile.TemporaryDirectory() as d:
            ep, cp = os.path.join(d, "e.jsonl"), os.path.join(d, "c.jsonl")
            for path, rows in ((ep, events), (cp, cases)):
                with open(path, "w") as fh:
                    for r in rows:
                        fh.write(json.dumps(r) + "\n")
            out = subprocess.run(
                [sys.executable, os.path.join(os.path.dirname(__file__),
                                              "score_retrieval.py"),
                 "--events", ep, "--cases", cp, "--json"],
                capture_output=True, text=True, check=True).stdout
        rows = [json.loads(l) for l in out.splitlines()]
        by = {r["qid"]: r for r in rows}
        self.assertEqual(by["a"]["owner"], "",
                         "had everything and still failed")
        self.assertEqual(by["b"]["owner"], "model",
                         "nothing to retrieve, so not retrieval's fault")


class TargetKinds(unittest.TestCase):
    """What a search target can return, and who is blamed when it cannot."""

    def test_kinds_by_target_matches_the_server(self):
        # This module is stdlib-only and cannot import the TypeScript, so the
        # map is mirrored and pinned here. Wrong in either direction
        # misattributes: too narrow blames the agent for not asking when it
        # did, too wide reads a real never-asked as a retrieval failure.
        here = os.path.dirname(os.path.abspath(__file__))
        # find.ts, not get_context_request.ts: value search is on by default,
        # and find.ts is the map it answers a value target with.
        src = os.path.join(here, "..", "..", "..", "packages", "server", "src",
                           "retrieval", "search", "find.ts")
        if not os.path.exists(src):
            # A copy of the skills outside a Publisher checkout has no server
            # source to compare with; Publisher's own run of this test does.
            self.skipTest("no Publisher server source beside these skills")
        with open(src, encoding="utf-8") as fh:
            text = fh.read()
        block = text.split("const KINDS_BY_TARGET")[1].split("};")[0]
        for target, kinds in score_retrieval.KINDS_BY_TARGET.items():
            self.assertIn(f"{target}:", block,
                          f"{target} is not in the server's map")
            line = next(l for l in block.splitlines()
                        if l.strip().startswith(f"{target}:"))
            for k in kinds:
                self.assertIn(f'"{k}"', line,
                              f"server's {target} does not select {k}")
            if not kinds:
                self.assertIn("[]", line, f"{target} should select nothing")

    def test_a_bare_target_still_counts_as_having_asked(self):
        # A target carrying no `search_text` enumerates its type. `targets`
        # drops it (there is no term to record), so reading only that scored an
        # agent who enumerated every measure as never having asked for one.
        ev = [{"kind": "tool_call", "tool": "get_context", "qid": "q",
               "sample": None, "phase": "baseline",
               "rankedSummary": {"entityIds": []},
               "targets": ["dimension: carrier"],
               "target_shapes": [{"type": "dimension", "has_text": True},
                                 {"type": "measure", "has_text": False}]}]
        _, _, _, asked = score_retrieval.retrieved(ev, KEY)
        self.assertIn("measure", asked)

    def test_a_view_target_covers_a_named_query(self):
        ev = [{"kind": "tool_call", "tool": "get_context", "qid": "q",
               "sample": None, "phase": "baseline",
               "rankedSummary": {"entityIds": []},
               "target_shapes": [{"type": "view", "has_text": True}]}]
        _, _, _, asked = score_retrieval.retrieved(ev, KEY)
        self.assertEqual(asked, {"view", "query"})

    def test_a_legacy_run_without_shapes_still_reads_its_targets(self):
        ev = [{"kind": "tool_call", "tool": "get_context", "qid": "q",
               "sample": None, "phase": "baseline",
               "rankedSummary": {"entityIds": []},
               "targets": ["measure: flight count", "dimension: carrier"]}]
        _, _, _, asked = score_retrieval.retrieved(ev, KEY)
        self.assertEqual(asked, {"measure", "dimension"})

    def test_a_measure_missed_with_no_measure_target_is_never_asked(self):
        # The deterministic case, and the one this whole distinction exists
        # for: `target_type` is a hard filter on the server, so no amount of
        # documentation could have delivered it.
        comp, owner, where, why = score_retrieval.attribute(
            recall=0.0, coverage="covered", passed=False,
            missing_kinds={"measure"}, asked_kinds={"source", "dimension"})
        self.assertEqual(owner, "agent-skill")
        self.assertIn("never asked", where)

    def test_a_measure_missed_despite_a_measure_target_is_not_never_asked(self):
        # A measure target existed but described a different concept. That is a
        # judgement about phrasing, not a mechanical miss, so it goes to
        # diagnose rather than being charged to the agent here.
        comp, owner, where, why = score_retrieval.attribute(
            recall=0.0, coverage="covered", passed=False,
            missing_kinds={"measure"}, asked_kinds={"measure", "dimension"})
        self.assertNotIn("never asked", where)
        self.assertEqual(owner, "")


class Split(unittest.TestCase):
    """The search split: six groups of answers with a verdict, the rest apart
    (score_rules.search_group)."""

    def test_each_answer_lands_in_one_group(self):
        self.assertEqual(score_retrieval.split_code(1.0, "neither"), "found_neither")
        self.assertEqual(score_retrieval.split_code(0.5, "fail"), "missed_wrong")
        self.assertEqual(score_retrieval.split_code(1.0, None), "not_scored")

    def test_counts_add_up_and_recall_is_over_the_checked_answers(self):
        c = score_retrieval.split_counts([(1.0, "pass"), (1.0, "pass"), (1.0, "fail"), (0.5, "pass"),
                                          (0.0, "fail"), (0.5, "neither"), (None, "pass"), (1.0, None)])
        self.assertEqual([c[k] for k in score_retrieval.SPLIT], [2, 1, 0, 1, 1, 1])
        # A near match or an unsure answer is checked like any other: search does not depend on the verdict.
        self.assertEqual((c["checked"], c["found"], c["not_checkable"], c["not_scored"]), (6, 3, 1, 1))
        self.assertEqual(c["mean_recall"], 0.6667)  # (1 + 1 + 1 + 0.5 + 0 + 0.5) / 6
        self.assertIsNone(score_retrieval.split_counts([(None, "pass")])["mean_recall"])

    def test_the_line_says_what_search_found_first(self):
        # The same example as the history app's words.test.mjs: the two must say the same sentence.
        rows = ([(1.0, "pass", 5, 5)] * 37 + [(1.0, "fail", 5, 5)] * 4
                + [(0.4, "pass", 2, 5)] * 2 + [(0.2, "fail", 1, 5)] + [(0.0, "fail", 0, 5)] * 6)
        c = score_retrieval.split_counts(rows)
        self.assertEqual((c["entities_found"], c["entities_needed"]), (210, 250))
        self.assertEqual(score_retrieval.split_line(c),
                         "Search found 84% of the entities the answers needed (210 of 250, over 50 questions). "
                         "It found every one for 41 questions; 37 of those were answered right. "
                         "For the other 9 it missed something; 2 of those were right anyway.")
        everything = score_retrieval.split_counts([(1.0, "pass", 1, 1), (1.0, "fail", 2, 2)])
        self.assertEqual(score_retrieval.split_line(everything, "case"),
                         "Search found 100% of the entities the answers needed (3 of 3, over 2 cases). "
                         "It found every one for 2 cases; 1 of those was answered right.")
        # A near match whose search missed something is one of the other ones, and is not right.
        near = score_retrieval.split_counts([(1.0, "pass", 1, 1), (0.5, "neither", 1, 2)])
        self.assertEqual(score_retrieval.split_line(near, "case"),
                         "Search found 67% of the entities the answers needed (2 of 3, over 2 cases). "
                         "It found every one for 1 case; 1 of those was answered right. "
                         "For the other 1 it missed something; 0 of those were right anyway.")

    def test_a_split_without_counts_says_the_mean(self):
        c = score_retrieval.split_counts([(1.0, "pass"), (0.5, "fail")])
        self.assertNotIn("entities_needed", c)
        self.assertTrue(score_retrieval.split_line(c, "case").startswith(
            "Search found 75% of the entities each answer needed, on average over 2 cases."))
        # One answer without counts makes the pool unknown, never a partial sum.
        self.assertNotIn("entities_needed", score_retrieval.split_counts([(1.0, "pass", 1, 1), (0.5, "fail")]))

    def test_unchecked_answers_are_said_apart(self):
        c = score_retrieval.split_counts([(1.0, "pass"), (None, "fail")])
        self.assertTrue(score_retrieval.split_line(c).endswith(
            "1 question could not be checked: the golden names no entity, or a search response was not recorded."))
        self.assertEqual(score_retrieval.split_line(score_retrieval.split_counts([(None, "pass")])),
                         "Search was not checked: for the 1 question scored, the golden names no entity "
                         "or no search response was recorded.")
        self.assertEqual(score_retrieval.split_line(score_retrieval.split_counts([])),
                         "Search was not checked: no answer was scored.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
