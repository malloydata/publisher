#!/usr/bin/env python3
"""Tests for salvaging a per-case diagnosis out of a cluster-shaped reply.

Both prompts used to end with the same sentence pointing at the same reference
file, and that file defines two objects. 11 of 28 per-case replies in one run
came back as the clustering object: owner, component, codes and a root cause,
all real, in the wrong envelope, and every one of them discarded by a validator
looking for the per-case keys. About $12 of that run's $20.

The prompts now name their section, which is the actual fix. Salvage is the
belt: it lifts what is present and, deliberately, does not invent `probes`.
That last part is the one worth a test, because fabricating the record that
something was checked is how a shape error becomes a false claim."""
import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import diagnose  # noqa: E402
from boxes import diagnose_rules  # noqa: E402

CLUSTER_REPLY = {
    "clusters": [{
        "cluster_id": "index-values-not-whole",
        "qids": ["q1", "q2"],
        "owner": "model",
        "component": "model-definition",
        "codes": ["RULE_UNWRITTEN", "AMBIGUOUS"],
        "rootCause": "the index measure returns long decimals",
        "evidence": "28 other places use render tags",
        "confidence": "high",
    }],
    "reasoning": "considered merging with the rounding cluster",
}


class SalvageClusterShape(unittest.TestCase):
    def test_lifts_the_fields_that_are_present(self):
        out = diagnose.salvage_cluster_shape(CLUSTER_REPLY)
        self.assertEqual(out["owner"], "model")
        self.assertEqual(out["component"], "model-definition")
        self.assertEqual(out["primary_code"], "RULE_UNWRITTEN")
        self.assertEqual(out["contributing_codes"], ["AMBIGUOUS"])
        self.assertEqual(out["diagnosis"], "the index measure returns long decimals")

    def test_never_synthesises_probes(self):
        # The field that must not be fabricated: it is the record that
        # something was checked, and the cluster shape has no probe records.
        out = diagnose.salvage_cluster_shape(CLUSTER_REPLY)
        self.assertEqual(out["probes"], [])

    def test_marks_sufficiency_unknown(self):
        # A warning carried forward, not a gate. Nothing refuses to act on it;
        # it reaches the improve step, whose prompt tells the agent to probe
        # the claim before editing on it.
        out = diagnose.salvage_cluster_shape(CLUSTER_REPLY)
        self.assertEqual(out["sufficiency"], "unknown")

    def test_a_salvaged_object_is_valid_and_unprobed(self):
        # Salvage must not launder a diagnosis into looking probed. Its
        # vocabulary passes, so it is grouped; with no probe, its sufficiency
        # is `unknown` whatever it said.
        #
        # The codes come from the skill's own table rather than being typed
        # here. A typed code made a rename fail this test for the wrong reason,
        # and its message told the renamer to edit the test.
        codes = diagnose.skill_codes()
        primary, contributing = sorted(codes)[:2]
        reply = {**CLUSTER_REPLY, "clusters": [
            {**CLUSTER_REPLY["clusters"][0], "codes": [primary, contributing]}]}
        out = diagnose.salvage_cluster_shape(reply)
        self.assertEqual(diagnose.validate(out), [])
        self.assertEqual(diagnose_rules.unprobed({**out, "sufficiency": "sufficient"})["sufficiency"], "unknown")

    def test_says_it_was_salvaged(self):
        out = diagnose.salvage_cluster_shape(CLUSTER_REPLY)
        self.assertIn("clustering shape", out["_salvaged"])

    def test_records_when_more_than_one_cluster_was_offered(self):
        # Several clusters means the agent answered about the whole run from
        # one case's evidence; that must not read as a clean single cause.
        reply = {"clusters": [CLUSTER_REPLY["clusters"][0],
                              {"cluster_id": "other", "owner": "retrieval"}]}
        out = diagnose.salvage_cluster_shape(reply)
        self.assertIn("2 clusters", out["_salvagedFrom"])

    def test_a_per_case_reply_is_left_alone(self):
        self.assertIsNone(diagnose.salvage_cluster_shape(
            {"probes": [{"why": "w", "query": "q", "result": "r"}],
             "primary_code": "RULE_UNWRITTEN", "owner": "model"}))

    def test_an_empty_or_unparseable_reply_is_not_invented_into_a_diagnosis(self):
        for empty in ({}, {"clusters": []}, {"clusters": "not a list"},
                      {"clusters": ["a string, not an object"]}):
            self.assertIsNone(diagnose.salvage_cluster_shape(empty), empty)

    def test_a_cluster_with_no_codes_yields_no_primary_code(self):
        # Better an object the validator rejects for a missing code than one
        # carrying a code nobody chose.
        out = diagnose.salvage_cluster_shape(
            {"clusters": [{"owner": "model", "component": "model-definition"}]})
        self.assertNotIn("primary_code", out)


class ClusterIdNamesTheDefect(unittest.TestCase):
    """The contract now says an id names the defect, never the remedy.

    Pinned as text because the id is produced by an agent, not by this script,
    so the rule can only be carried in the prompt and the contract. If either
    stops saying it, the next run starts prescribing fixes again."""

    CONTRACT = pathlib.Path(diagnose.__file__).resolve().parent.parent / "reference" / "output-contract.md"

    def test_the_rule_is_in_the_contract_and_not_repeated_in_the_prompt(self):
        # One home: the contract the clustering prompt points at.
        text = " ".join(self.CONTRACT.read_text().split())
        self.assertIn("`cluster_id` names the DEFECT, never the remedy", text)
        for word in ("`missing`", "`should`", "`add`", "`fix`"):
            self.assertIn(word, text)
        self.assertNotIn("names the DEFECT", diagnose.CLUSTER_PROMPT)

    def test_both_prompts_name_their_own_contract_section(self):
        # The ambiguous pointer that caused the 11 of 28. Each prompt must name
        # its section AND say the other object belongs to someone else.
        self.assertIn("## Per case", diagnose.DIAGNOSE_PROMPT)
        self.assertIn("## Per run", diagnose.DIAGNOSE_PROMPT)
        self.assertIn("## Per run, clustering", diagnose.CLUSTER_PROMPT)
        self.assertIn("## Per case", diagnose.CLUSTER_PROMPT)

    def test_the_prompts_carry_no_incident_story_and_no_rule_the_skill_holds(self):
        for gone in ("On one real set", "Not hypothetical", "Read `scopes` before you blame",
                     "matched pair", "not noise"):
            self.assertNotIn(gone, diagnose.DIAGNOSE_PROMPT)
        skill = " ".join((self.CONTRACT.parent.parent / "SKILL.md").read_text().split())
        self.assertIn("When the evidence has `passedInAnotherArm`, another run of the same model "
                      "answered right: start there.", skill)
        self.assertIn("A flip is not noise", skill)


class SufficiencyReachesImprove(unittest.TestCase):
    """The cluster's `sufficiency` is worst case, and improve.py reads it.

    It used to be `members[0]`, and it stopped at the diagnose step. Both were
    fine while nothing consumed it; now the improve prompt does, so a cluster
    whose first member happened to be probed must not read as probed when a
    later one was not."""

    @staticmethod
    def worst(*values):
        # The function cluster assembly calls, not a copy of it: a test that
        # re-implemented the ordering agreed with the code by construction and
        # could not have caught the crash below.
        return diagnose.worst(values, diagnose.SUFFICIENCY, "unknown")

    def test_one_unprobed_member_makes_the_cluster_unprobed(self):
        self.assertEqual(self.worst("sufficient", "unknown"), "unknown")
        self.assertEqual(self.worst("sufficient", "insufficient"),
                         "insufficient")

    def test_all_probed_stays_sufficient(self):
        self.assertEqual(self.worst("sufficient", "sufficient"), "sufficient")

    def test_cluster_assembly_uses_that_ordering_not_the_first_member(self):
        src = (pathlib.Path(diagnose.__file__)).read_text()
        self.assertIn("sufficiency=worst(", src)
        self.assertNotIn('sufficiency=members[0]', src)


class OffVocabularyValuesDoNotLoseTheRun(unittest.TestCase):
    """`validate()` says these fields can come back wrong; the aggregate has to
    survive one that did.

    `good` is filtered on `error`, not on `_invalid`, so a per-case agent
    emitting `sufficiency: "partial"` reaches cluster assembly. A bare
    `[...].index` raised `ValueError` there -- after every per-case call and the
    clustering call were paid for, and before `replace_events` and
    `diagnoses.jsonl` were written, so the whole diagnose spend was lost to a
    traceback."""

    def test_an_off_vocabulary_sufficiency_does_not_raise(self):
        self.assertEqual(
            diagnose.worst(["sufficient", "partial"], diagnose.SUFFICIENCY,
                           "unknown"),
            "unknown")

    def test_an_off_vocabulary_severity_does_not_raise(self):
        self.assertEqual(
            diagnose.worst(["low", "catastrophic"], diagnose.SEVERITY, "low"),
            "low")

    def test_an_unreadable_severity_is_not_evidence_of_a_high_one(self):
        # Read as the worst value it could be, an unreadable severity would
        # escalate a backlog item on a typo. It takes the same `low` the
        # missing-value default already took.
        self.assertEqual(
            diagnose.worst(["catastrophic"], diagnose.SEVERITY, "low"), "low")
        self.assertEqual(
            diagnose.worst(["medium", "catastrophic"], diagnose.SEVERITY,
                           "low"),
            "medium")

    def test_a_missing_value_still_reads_as_the_fallback(self):
        self.assertEqual(
            diagnose.worst([None, "sufficient"], diagnose.SUFFICIENCY,
                           "unknown"),
            "unknown")
        self.assertEqual(
            diagnose.worst([None, "high"], diagnose.SEVERITY, "low"), "high")

    def test_no_members_reads_as_the_fallback_rather_than_raising(self):
        self.assertEqual(
            diagnose.worst([], diagnose.SUFFICIENCY, "unknown"), "unknown")

    def test_the_result_is_always_in_vocabulary(self):
        # What lands in the ledger. Ranking an off-vocabulary value last and
        # then RETURNING it would have written "partial" into an issue event.
        self.assertIn(
            diagnose.worst(["partial"], diagnose.SUFFICIENCY, "unknown"),
            diagnose.SUFFICIENCY)

    def test_improve_passes_sufficiency_to_the_editing_agent(self):
        # The whole point: the value has to reach the step that acts on it.
        improve_py = (pathlib.Path(diagnose.__file__).parent.parent.parent
                      / "eval-improve" / "scripts" / "improve.py").read_text()
        self.assertIn('"sufficiency"', improve_py)
        self.assertIn("READ THE CLUSTER'S `sufficiency` BEFORE YOU EDIT",
                      improve_py)


class BehaviourStats(unittest.TestCase):
    """The measurements a behavioural root cause gets stated in.

    Diagnosis reads failures only, so a behaviour common to the whole run looks
    causal from inside it. On one measured run the largest cluster was built on
    "substitutes broad enumeration for targeted retrieval", and the enumeration
    rate was 25% of targets in the failures against 26% in the passes.

    THE FIXTURES HERE ARE THE SHAPES THE HARNESS ACTUALLY WRITES. An earlier
    version of this class invented a `{"target_type", "search_text"}` dict that
    no writer emits, and the code passed those tests while reading
    `targetsWithoutSearchText: 0` on every real attempt -- because `targets`
    holds `"<type>: <text>"` STRINGS and a target with no text is dropped
    before the ledger sees it.
    """

    def events(self, qid, tool_call, *, verdict="match", turns=9):
        return [
            {"kind": "attempt", "qid": qid, "n_get_context": 2, "n_execute": 5,
             "n_execute_errors": 1, "num_turns": turns,
             "skills_invoked": ["malloy-analysis"]},
            {"kind": "score", "qid": qid, "verdict": verdict},
            {"kind": "tool_call", "qid": qid, "tool": "get_context",
             **tool_call},
            {"kind": "tool_call", "qid": qid, "tool": "execute_query"},
        ]

    def shapes(self, *pairs):
        return {"target_shapes": [{"type": t, "has_text": h} for t, h in pairs]}

    def test_a_bare_target_is_counted_from_target_shapes(self):
        s = diagnose.behaviour_stats("q1", self.events("q1", self.shapes(
            ("dimension", False), ("measure", True), ("view", False))))
        self.assertEqual(s["searchTargets"], 3)
        self.assertEqual(s["targetsWithoutSearchText"], 2)
        self.assertTrue(s["targetsMeasured"])

    def test_it_records_which_target_types_were_asked_for(self):
        # A type-classification error is the most common agent-call defect, and
        # a falsifier that cannot reach it is not much of a falsifier -- which
        # a clustering agent said, in those terms, about the first version.
        s = diagnose.behaviour_stats("q1", self.events("q1", self.shapes(
            ("measure", True), ("dimension", True), ("dimension", False))))
        self.assertEqual(s["targetTypes"], {"measure": 1, "dimension": 2})

    def test_a_legacy_run_reads_types_but_abstains_on_the_bare_count(self):
        # Runs written before `target_shapes` existed. The types survive in the
        # `"<type>: <text>"` strings; the bare count does not, and reporting it
        # as 0 would be a falsifier quietly asserting the opposite of the truth.
        s = diagnose.behaviour_stats("q1", self.events(
            "q1", {"targets": ["measure: total revenue", "source: flights"]}))
        self.assertEqual(s["targetTypes"], {"measure": 1, "source": 1})
        self.assertIsNone(s["targetsWithoutSearchText"])
        self.assertFalse(s["targetsMeasured"])

    def test_the_two_shapes_do_not_get_mixed(self):
        # If both are present the measured one wins; the legacy strings are a
        # lossy view of the same call.
        s = diagnose.behaviour_stats("q1", self.events("q1", {
            "targets": ["measure: total revenue"],
            **self.shapes(("measure", True), ("dimension", False))}))
        self.assertEqual(s["searchTargets"], 2)
        self.assertEqual(s["targetsWithoutSearchText"], 1)

    def test_it_carries_the_verdict_so_the_groups_are_comparable(self):
        s = diagnose.behaviour_stats("q1", self.events("q1", self.shapes(),
                                                       verdict="match"))
        self.assertEqual(s["verdict"], "match")
        self.assertEqual(s["skillsInvoked"], ["malloy-analysis"])
        self.assertEqual(s["numTurns"], 9)

    def test_only_this_case_is_measured(self):
        ev = self.events("q1", self.shapes(("dimension", True))) + \
            self.events("q2", self.shapes(("a", True), ("b", True)))
        self.assertEqual(
            diagnose.behaviour_stats("q1", ev)["searchTargets"], 1)

    def test_an_attempt_with_no_calls_is_still_a_row(self):
        s = diagnose.behaviour_stats("q9", [])
        self.assertEqual(s["qid"], "q9")
        self.assertEqual(s["searchTargets"], 0)

    def test_the_clustering_prompt_asks_for_the_falsification(self):
        self.assertIn("{controls}", diagnose.CLUSTER_PROMPT)


class ControlsBlock(unittest.TestCase):
    """The CONTROLS section sizes itself, because the instruction that is right
    for twenty passing cases is wrong for one and meaningless for none."""

    def block(self, n):
        return diagnose.controls_block(
            [{"qid": f"q{i}", "verdict": "match"} for i in range(n)])

    def test_a_run_where_everything_failed_says_there_is_nothing_to_compare(self):
        # 10 of 10 failing is a real shape, and asking the agent to compare
        # rates against an empty list invites it to read [] as evidence.
        b = self.block(0)
        self.assertIn("CONTROLS: none", b)
        self.assertIn("Step 5's case for a run with no controls applies", b)

    def test_one_or_two_controls_is_not_a_rate(self):
        for n in (1, 2):
            with self.subTest(n=n):
                b = self.block(n)
                self.assertIn("Step 5's case for one or two passes applies", b)

    def test_three_or_more_gets_the_real_comparison(self):
        b = self.block(3)
        self.assertIn("Step 5's test of a behavioural cluster against the passes applies", b)
        self.assertNotIn("one or two passes", b)

    def test_the_prompt_renders_at_every_size(self):
        # The failure this guards: an unrendered {controls} shipping to the
        # agent, or a KeyError at the one moment the run cannot be redone.
        for n in (0, 1, 2, 3, 20):
            with self.subTest(n=n):
                out = diagnose.CLUSTER_PROMPT.format(
                    issues="[]", controls=self.block(n))
                self.assertNotIn("{controls}", out)
                self.assertNotIn("{issues}", out)

    def test_every_size_carries_the_rows_it_has(self):
        self.assertIn('"qid": "q0"', self.block(1))
        self.assertNotIn('"qid"', self.block(0))


class RetrievalMissOnAPassingCase(unittest.TestCase):
    """A correct answer that never received a required entity is a finding.

    It was silently dropped in three places: `attribute()` short-circuited on
    `passed`, `summarise()` dropped the empty label, and `diagnose.py` routed
    `match` to a control group. Measured on one run, 3 of 4 findings sat on
    passing cases and produced nothing.
    """

    def case(self, qid="q", required=("measure:m:total",)):
        return {"qid": qid, "coverage": "covered",
                "expectedEntities": {"required": list(required)}}

    def events(self, qid, returned, targets):
        return [
            {"kind": "attempt", "qid": qid, "sample": None, "phase": "baseline"},
            {"kind": "score", "qid": qid, "sample": None, "phase": "baseline",
             "verdict": "match", "reason": "ok"},
            {"kind": "tool_call", "qid": qid, "sample": None, "phase": "baseline",
             "tool": "get_context",
             "rankedSummary": {"entityIds": list(returned)},
             "target_shapes": [{"type": t, "has_text": True} for t in targets]},
        ]

    def test_a_pass_that_missed_an_entity_yields_a_finding(self):
        ev = self.events("q", [], ["source", "dimension"])
        row = diagnose.retrieval_finding(self.case(), ev,
                                         ("q", None, "baseline"), "match")
        self.assertIsNotNone(row)
        # Deterministic: it needed a measure and sent no measure target.
        self.assertIn("never asked", row["where_to_fix"])
        # And the answer is still not a failure.
        self.assertFalse(row["failed"])

    def test_a_pass_that_received_everything_yields_nothing(self):
        ev = self.events("q", ["measure:m:total"], ["measure"])
        self.assertIsNone(diagnose.retrieval_finding(
            self.case(), ev, ("q", None, "baseline"), "match"))

    def test_it_calls_the_real_scorer_rather_than_restating_the_rule(self):
        # Two definitions of "a miss" would drift, and the run summary and the
        # diagnosis would then disagree about what happened.
        src = pathlib.Path(diagnose.__file__).read_text()
        self.assertIn("score_retrieval.score_case", src)

    def test_the_prompt_says_the_answer_was_correct(self):
        # Without it the diagnoser reads the evidence as a wrong answer and
        # goes looking for a number that is not wrong.
        src = pathlib.Path(diagnose.__file__).read_text()
        self.assertIn("THIS ANSWER WAS CORRECT", src)
        self.assertIn("answered_correctly", src)

    def test_there_is_an_opt_out(self):
        src = pathlib.Path(diagnose.__file__).read_text()
        self.assertIn("--no-retrieval-misses", src)

    def test_the_coverage_denominator_excludes_them(self):
        # They are passes. Counting a diagnosed pass against a non-passing
        # denominator printed "2 of 1 non-passing case(s) diagnosed (200%)".
        src = pathlib.Path(diagnose.__file__).read_text()
        self.assertIn("good_failures", src)


class SelectingWhatToDiagnose(unittest.TestCase):
    """Every scored case lands in exactly one bucket, and narrowing what gets
    diagnosed does not change what the run failed."""

    def cases(self, n, split=None):
        return {f"q{i}": {"qid": f"q{i}", "coverage": "covered",
                          **({"split": split} if split else {})}
                for i in range(n)}

    def scores(self, n, verdict="no_match"):
        return [{"kind": "score", "qid": f"q{i}", "sample": None,
                 "phase": "baseline", "verdict": verdict, "reason": "r"}
                for i in range(n)]

    def select(self, events, cases, **kw):
        """(failed, passed, retrieval_only, excluded) -- the four buckets most
        of these assert on. `excluded_passes` has its own tests below."""
        return diagnose.select_cases(events, cases, ("no_match",), **kw)[:4]

    def test_limit_records_what_it_dropped_as_an_exclusion(self):
        # Truncating `failed` in place moved numerator and denominator
        # together: 23 failures with --limit 5 printed "5 of 5 (100%)".
        failed, _, _, excluded = self.select(
            self.scores(23), self.cases(23), limit=5)
        self.assertEqual(len(failed), 5)
        not_passing = len(failed) + sum(len(v) for v in excluded.values())
        self.assertEqual(not_passing, 23)
        self.assertEqual(len(excluded["beyond --limit 5"]), 18)

    def test_limit_zero_selects_nothing_rather_than_everything(self):
        """`if limit:` read 0 as "no limit" and diagnosed all 23, one billable
        agent each -- failing OPEN on the one axis where that costs money.
        0 means zero; unlimited is spelled by omitting the flag."""
        failed, _, _, excluded = self.select(
            self.scores(23), self.cases(23), limit=0)
        self.assertEqual(failed, [])
        self.assertEqual(len(excluded["beyond --limit 0"]), 23)

    def test_omitting_the_limit_still_means_unlimited(self):
        failed, _, _, excluded = self.select(self.scores(23), self.cases(23))
        self.assertEqual(len(failed), 23)
        self.assertEqual(excluded, {})

    def test_a_holdout_PASS_is_not_a_non_passing_case(self):
        """The invariant, for the branch that still broke it.

        The holdout test sits above the verdict checks on purpose, so the
        split cannot depend on the score. That sent a holdout case that
        PASSED into `excluded`, which `not_passing` sums: a real run with one
        failure and four holdout passes printed "1 of 5 non-passing case(s)
        diagnosed (20%)" when it had diagnosed the only failure there was.
        """
        events = self.scores(1, verdict="no_match") + [
            {"kind": "score", "qid": f"h{i}", "sample": None,
             "phase": "baseline", "verdict": "match", "reason": "r"}
            for i in range(4)]
        cases = dict(self.cases(1))
        for i in range(4):
            cases[f"h{i}"] = {"qid": f"h{i}", "split": "holdout"}
        failed, _, _, excluded, excluded_passes = diagnose.select_cases(
            events, cases, ("no_match",))
        self.assertEqual(failed, ["q0"])
        not_passing = len(failed) + sum(len(v) for v in excluded.values())
        self.assertEqual(not_passing, 1, "four holdout PASSES inflated it to 5")
        self.assertEqual(
            len(excluded_passes["holdout, withheld from diagnosis"]), 4)

    def test_a_holdout_FAILURE_is_still_a_non_passing_case(self):
        events = [{"kind": "score", "qid": "h0", "sample": None,
                   "phase": "baseline", "verdict": "no_match", "reason": "r"}]
        cases = {"h0": {"qid": "h0", "split": "holdout"}}
        failed, _, _, excluded, excluded_passes = diagnose.select_cases(
            events, cases, ("no_match",))
        self.assertEqual(failed, [])
        self.assertEqual(excluded_passes, {})
        self.assertEqual(
            len(excluded["holdout, withheld from diagnosis"]), 1,
            "a holdout failure is still withheld, and still non-passing")

    def test_a_test_case_is_never_diagnosed_and_no_flag_lets_it_through(self):
        events = [{"kind": "score", "qid": "t0", "sample": None, "phase": "baseline",
                   "verdict": "no_match", "reason": "r"},
                  {"kind": "score", "qid": "t1", "sample": None, "phase": "baseline",
                   "verdict": "match", "reason": "ok"}]
        cases = {"t0": {"qid": "t0", "split": "test"}, "t1": {"qid": "t1", "split": "test"}}
        for include in (False, True):
            failed, passed, _, excluded, excluded_passes = diagnose.select_cases(
                events, cases, ("no_match",), include_holdout=include)
            self.assertEqual((failed, passed), ([], []))
            self.assertEqual(excluded["test, never diagnosed"], ["t0"])
            self.assertEqual(excluded_passes["test, never diagnosed"], ["t1"])

    def test_only_records_what_it_dropped_as_an_exclusion(self):
        failed, _, _, excluded = self.select(
            self.scores(4), self.cases(4), only="q0,q1")
        self.assertEqual(sorted(failed), ["q0", "q1"])
        self.assertEqual(
            len(failed) + sum(len(v) for v in excluded.values()), 4)

    def test_an_unnarrowed_run_excludes_nothing_for_narrowing(self):
        failed, _, _, excluded = self.select(self.scores(3), self.cases(3))
        self.assertEqual(len(failed), 3)
        self.assertEqual(excluded, {})

    def test_a_passing_holdout_with_a_retrieval_miss_stays_withheld(self):
        """The leak: `verdict == "match"` was tested BEFORE the split, so a
        holdout case that answered correctly with an incomplete retrieval went
        into `retrieval_only` and on to a diagnosis call on every run, with no
        flag able to prevent it. Holdout exists so improve has something
        diagnosis never saw."""
        cases = {"q0": {"qid": "q0", "coverage": "covered", "split": "holdout",
                        "expectedEntities": {"required": ["measure:m:total"]}}}
        events = [
            {"kind": "score", "qid": "q0", "sample": None, "phase": "baseline",
             "verdict": "match", "reason": "ok"},
            {"kind": "tool_call", "qid": "q0", "sample": None,
             "phase": "baseline", "tool": "get_context",
             "rankedSummary": {"entityIds": []},
             "target_shapes": [{"type": "dimension", "has_text": True}]},
        ]
        (failed, passed, retrieval_only, excluded,
         excluded_passes) = diagnose.select_cases(events, cases, ("no_match",))
        self.assertEqual(retrieval_only, [])
        self.assertEqual(passed, [])
        self.assertEqual(failed, [])
        # Withheld, which is what this test is about -- and in the PASSES
        # bucket, because it matched and `not_passing` sums the other one.
        self.assertIn("q0",
                      excluded_passes["holdout, withheld from diagnosis"])
        self.assertEqual(excluded, {})

    def test_include_holdout_lets_that_same_case_through(self):
        cases = {"q0": {"qid": "q0", "coverage": "covered", "split": "holdout",
                        "expectedEntities": {"required": ["measure:m:total"]}}}
        events = [
            {"kind": "score", "qid": "q0", "sample": None, "phase": "baseline",
             "verdict": "match", "reason": "ok"},
            {"kind": "tool_call", "qid": "q0", "sample": None,
             "phase": "baseline", "tool": "get_context",
             "rankedSummary": {"entityIds": []},
             "target_shapes": [{"type": "dimension", "has_text": True}]},
        ]
        _, passed, retrieval_only, _ = self.select(
            events, cases, include_holdout=True)
        self.assertEqual(passed, ["q0"])
        self.assertEqual(retrieval_only, ["q0"])

    def passing_with_a_miss(self):
        """Three cases that all PASSED, two of them on an incomplete
        retrieval."""
        cases, ev = {}, []
        for q in ("q1", "q2", "q3"):
            cases[q] = {"qid": q, "coverage": "covered",
                        "expectedEntities": {"required": ["measure:m:total"]}}
            got = [] if q in ("q1", "q2") else ["measure:m:total"]
            ev += [{"kind": "score", "qid": q, "sample": None,
                    "phase": "baseline", "verdict": "match", "reason": "ok"},
                   {"kind": "tool_call", "qid": q, "sample": None,
                    "phase": "baseline", "tool": "get_context",
                    "rankedSummary": {"entityIds": got},
                    "target_shapes": [{"type": "measure", "has_text": True}]}]
        return cases, ev

    def test_a_pass_kept_out_of_diagnosis_is_not_a_non_passing_case(self):
        """`--no-retrieval-misses` used to push these into `excluded`, which
        `not_passing` sums, so a run where every case passed printed
        "coverage: 0 of 2 non-passing case(s) diagnosed (0%)"."""
        cases, ev = self.passing_with_a_miss()
        f, p, r, excluded, excluded_passes = diagnose.select_cases(
            ev, cases, ("no_match",), no_retrieval_misses=True)
        self.assertEqual(f, [])
        self.assertEqual(sorted(p), ["q1", "q2", "q3"])
        self.assertEqual(excluded, {})
        not_passing = len(f) + sum(len(v) for v in excluded.values())
        self.assertEqual(not_passing, 0)
        # Still reported, just not as a failure.
        self.assertEqual(
            excluded_passes["passed with a retrieval miss "
                            "(--no-retrieval-misses)"], ["q1", "q2"])

    def test_without_the_flag_those_passes_are_diagnosed(self):
        cases, ev = self.passing_with_a_miss()
        f, p, r, excluded, excluded_passes = diagnose.select_cases(
            ev, cases, ("no_match",))
        self.assertEqual(sorted(r), ["q1", "q2"])
        self.assertEqual(excluded_passes, {})
        self.assertEqual(len(f) + sum(len(v) for v in excluded.values()), 0)

    def test_an_unfinished_answer_is_not_diagnosed_and_is_still_counted_as_not_passing(self):
        events = [{"kind": "score", "qid": "q0", "sample": None, "phase": "baseline", "verdict": "no_match",
                   "wrong_tag": "unfinished", "reason": "unfinished: ..."}]
        failed, _, _, excluded = self.select(events, self.cases(1))
        self.assertEqual((failed, excluded), ([], {"unfinished, the answer was never written": ["q0"]}))

    def test_contamination_still_outranks_the_split(self):
        cases = self.cases(1, split="holdout")
        events = [{"kind": "score", "qid": "q0", "sample": None,
                   "phase": "baseline", "verdict": "no_match", "reason": "r",
                   "contaminated": True}]
        _, _, _, excluded = self.select(events, cases)
        self.assertIn("contaminated", excluded)
        self.assertNotIn("holdout, withheld from diagnosis", excluded)

class MatchedPair(unittest.TestCase):
    """A case that passed in another arm is the richest evidence in the run,
    and it was the one thing the diagnoser never saw.

    diagnose.py reads one run. A flip lives across two, so a case that passed
    once and failed once was diagnosed from the failing side alone -- with the
    matched pair, same question and same model, sitting unread in the other
    run directory.
    """

    def evidence(self, passed_elsewhere=None):
        events = [
            {"kind": "attempt", "qid": "q1",
             "final_query": "run: wrong -> { x }", "answer_text": "2 rows"},
            {"kind": "score", "qid": "q1", "verdict": "no_match",
             "reason": "expected 443"},
        ]
        return diagnose.evidence_for("q1", {"question": "how many?"}, events,
                                     passed_elsewhere)

    def test_absent_by_default(self):
        self.assertIsNone(self.evidence()["passedInAnotherArm"])

    def test_the_other_arms_query_reaches_the_agent(self):
        e = self.evidence({"arm": "aa-2", "verdict": "match",
                           "finalQuery": "run: right -> { y }"})
        self.assertEqual(e["passedInAnotherArm"]["finalQuery"],
                         "run: right -> { y }")
        self.assertEqual(e["passedInAnotherArm"]["arm"], "aa-2")

    def test_this_arms_query_is_still_there_to_diff_against(self):
        e = self.evidence({"arm": "aa-2", "finalQuery": "run: right -> { y }"})
        self.assertIn("run: wrong -> { x }", e["queriesRun"])

    def test_the_final_givens_reach_the_agent(self):
        events = [{"kind": "attempt", "qid": "q1",
                   "final_query": "run: s -> { aggregate: n }",
                   "final_givens": {"region": "West"}}]
        e = diagnose.evidence_for("q1", {"question": "how many?"}, events)
        self.assertEqual(e["finalGivens"], {"region": "West"})

    def test_a_path_held_golden_reaches_the_agent_as_its_rows(self):
        set_dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, set_dir, True)
        (set_dir / "gold").mkdir()
        (set_dir / "gold" / "q1.csv").write_text("region,n\nWest,3\n")
        case = {"question": "how many?",
                "golden": {"kind": "rows", "path": "gold/q1.csv"}}
        e = diagnose.evidence_for("q1", case, [], None, set_dir)
        self.assertEqual(e["golden"]["value"], [{"region": "West", "n": 3}])

    def test_the_prompt_names_the_field(self):
        # What to do with it is Step 1's (pinned in ClusterIdNamesTheDefect).
        self.assertIn("`passedInAnotherArm`, when present, is a run of the same model",
                      " ".join(diagnose.DIAGNOSE_PROMPT.split()))

class NothingToDiagnose(unittest.TestCase):
    """A run where everything passed is diagnosed: the report must not refuse it."""

    def setUp(self):
        import tempfile
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.set_dir, self.run = root / "set", root / "run"
        self.set_dir.mkdir()
        self.run.mkdir()
        (self.set_dir / "set.json").write_text('{"name": "s"}')
        (self.set_dir / "cases.jsonl").write_text("")
        (self.set_dir / "eval.toml").write_text(
            '[model]\nenvironment = "e"\npackage = "p"\n')
        (self.run / "events.jsonl").write_text("")

    def main(self, *extra):
        with mock.patch("builtins.print"):
            return diagnose.main(["--run", str(self.run), "--set",
                                  str(self.set_dir), "--no-role-skills", *extra])

    def test_it_records_an_empty_diagnosis(self):
        self.assertEqual(self.main(), 0)
        self.assertEqual((self.run / "clusters.jsonl").read_text(), "")

    def test_a_narrowed_pass_records_nothing(self):
        self.main("--only", "q1")
        self.assertFalse((self.run / "clusters.jsonl").exists())

    def test_earlier_clusters_are_kept(self):
        (self.run / "clusters.jsonl").write_text('{"clusterId": "c1"}\n')
        self.main()
        self.assertEqual((self.run / "clusters.jsonl").read_text(),
                         '{"clusterId": "c1"}\n')


class CostCap(unittest.TestCase):
    """--max-cost-usd: no new diagnosing agent starts once the spend reaches
    it, the questions not diagnosed are named, and the command exits 1."""

    def setUp(self):
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root, True)
        self.set_dir, self.run = root / "set", root / "run"
        self.set_dir.mkdir()
        self.run.mkdir()
        (self.set_dir / "set.json").write_text('{"name": "s"}')
        (self.set_dir / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": "?", "split": "dev"}) + "\n" for q in ("q1", "q2", "q3")))
        (self.set_dir / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n')
        (self.run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for q in ("q1", "q2", "q3") for e in (
            {"kind": "attempt", "qid": q, "answer_text": "a"},
            {"kind": "score", "qid": q, "verdict": "no_match", "reason": "r"})))

    def test_it_stops_starting_agents_at_the_cap(self):
        import contextlib
        import io
        started = []

        def one(q, *a, **k):   # a fake diagnosing agent that reports what it cost
            started.append(q)
            return {"qid": q, "cost_usd": 0.3, "component": "get_context/model", "primary_code": "OTHER",
                    "owner": "model"}
        said = io.StringIO()
        # The estimate fit the cap; the agents cost more than it said.
        with mock.patch.object(diagnose, "diagnose_one", one), \
                mock.patch.object(diagnose, "estimate", lambda *a: (0.4, 0.5)), \
                mock.patch.object(diagnose, "cluster", lambda *a, **k: self.fail("clustered past the cap")), \
                contextlib.redirect_stdout(said):
            rc = diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                                "--parallel", "1", "--max-cost-usd", "0.5"])
        self.assertEqual((rc, started), (1, ["q1", "q2"]))
        # Its spend is recorded; no finding or cluster is written from a part of a diagnosis.
        self.assertEqual([json.loads(l)["kind"] for l in (self.run / "findings.jsonl").read_text().splitlines()],
                         ["diagnoser"])
        self.assertFalse((self.run / "clusters.jsonl").exists())
        self.assertIn("stopped at the cost cap: the diagnosing agents have cost $0.60, at or over "
                      "--max-cost-usd 0.5, so 1 question(s) were not diagnosed (q3) and the diagnoses were not "
                      "grouped. Fix: eval.py diagnose again with a larger --max-cost-usd; a question already "
                      "diagnosed is read back, not paid for again", said.getvalue())

    def test_it_refuses_before_any_agent_when_the_estimate_passes_the_cap(self):
        import contextlib
        import io
        said = io.StringIO()
        with mock.patch.object(diagnose, "diagnose_one", lambda *a, **k: self.fail("an agent started")), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            rc = diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                                "--max-cost-usd", "1.2"])
        # Three questions and the grouping agent at $0.50 each (twice $0.25): $2.00, past $1.2; two calls fit.
        self.assertEqual(rc, 2)
        self.assertIn("refused: the diagnosis expects about $2.00 for 4 agent call(s), past its cost cap $1.2, so "
                      "it would stop part way and store nothing. Fix: run it again with --limit 1 or "
                      "--max-cost-usd 3", said.getvalue())

    def test_it_prices_each_agent_at_twice_what_one_answer_of_the_run_cost(self):
        from boxes import measure_rules
        # No measured cost: Measure's default price, twice, for each diagnosis and the grouping agent.
        self.assertEqual(diagnose.estimate(3, []), (2.0, measure_rules.cost_cap(4, 0.5)))
        paid = [{"kind": "attempt", "cost_usd": 0.2}, {"kind": "attempt", "cost_usd": 0.4}, {"kind": "score"}]
        self.assertEqual(diagnose.estimate(3, paid), (2.4, measure_rules.cost_cap(4, 0.6)))

    def test_paid_run_4s_diagnose_is_estimated_near_what_it_cost(self):
        # Three failed questions at $0.107 an answer: it said about $0.43, and cost $0.90 (three diagnoses
        # $0.19 to $0.23, the grouping agent $0.25).
        answers = [{"kind": "attempt", "cost_usd": 0.107}]
        self.assertEqual(diagnose.estimate(3, answers)[0], 0.86)


class NarrowCallWritesItsFinding(unittest.TestCase):
    """A call that diagnoses only some questions (--only, --no-cluster)
    writes a finding for each question it diagnosed, and keeps the run's
    earlier findings for the others. Paid run 3's narrow call wrote none, so
    R candidate refused the question it was about."""

    setUp = CostCap.setUp

    def ok(self):
        code = sorted(c for c, k in diagnose_rules.CODES.items() if k == "quality")[0]
        return {"component": "get_context/model", "primary_code": code, "owner": "model",
                "sufficiency": "sufficient", "probes": ["get_context"], "cost_usd": 0, "diagnosis": "d"}

    def main(self, *extra, clusters=None):
        import contextlib
        import io
        grouped = []

        def clustered(issues, *a, **k):
            grouped.append(sorted(i["qid"] for i in issues))
            return {"clusters": clusters or []}
        with mock.patch.object(diagnose, "diagnose_one", lambda q, *a, **k: {"qid": q, **self.ok()}), \
                mock.patch.object(diagnose, "cluster", clustered), contextlib.redirect_stdout(io.StringIO()):
            rc = diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                                "--parallel", "1", *extra])
        self.assertEqual(rc, 0)
        return grouped

    def test_a_held_out_question_is_counted_and_never_named(self):
        """The account of what was not diagnosed listed held-out failures and held-out passes in two lines, with
        --only too, so the conductor read which way each held-out question went."""
        import contextlib
        import io
        splits = {"h-fail": ("holdout", "no_match"), "h-pass": ("holdout", "match"),
                  "t-fail": ("test", "no_match"), "t-pass": ("test", "match"), "h-void": ("holdout", None)}
        with (self.set_dir / "cases.jsonl").open("a") as f:
            f.writelines(json.dumps({"qid": q, "split": s, "question": "x"}) + "\n" for q, (s, _) in splits.items())
        with (self.run / "events.jsonl").open("a") as f:
            f.writelines(json.dumps({"kind": "score", "qid": q, "verdict": v, "reason": "answerer_truncated"}) + "\n"
                         for q, (_, v) in splits.items())
        for extra in ((), ("--only", "q2", "--no-cluster")):
            said = io.StringIO()
            with self.subTest(extra=extra), contextlib.redirect_stderr(said), \
                    mock.patch.object(diagnose, "diagnose_one", lambda q, *a, **k: {"qid": q, **self.ok()}), \
                    mock.patch.object(diagnose, "cluster", lambda *a, **k: {"clusters": []}), \
                    contextlib.redirect_stdout(said):
                diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                               "--parallel", "1", *extra])
                for q in splits:
                    self.assertNotIn(q, said.getvalue())
                self.assertIn("  1 holdout, withheld from diagnosis: 1 held out", said.getvalue())
                self.assertIn("1 passing case(s) kept out of diagnosis -- test, never diagnosed: 1 held out",
                              said.getvalue())
                if extra:
                    self.assertIn("  2 not named in --only: q1, q3", said.getvalue())

    def open_issues(self):
        import ledger
        sys.path.insert(0, str(pathlib.Path(diagnose.__file__).resolve().parents[2] / "eval-loop" / "scripts"))
        from boxes import propose_rules
        return {q: f["owner"] for f in propose_rules.open_findings(ledger.read_findings(self.run), kind="quality")
                for q in f["qids"]}

    def test_a_narrow_call_with_no_grouping_writes_one_finding_per_question(self):
        self.assertEqual(self.main("--only", "q2", "--no-cluster"), [])
        self.assertEqual(self.open_issues(), {"q2": "model"})
        self.assertTrue((self.run / "clusters.jsonl").is_file())
        # A second narrow call adds its own and keeps the first.
        self.main("--only", "q3", "--no-cluster")
        self.assertEqual(self.open_issues(), {"q2": "model", "q3": "model"})

    def test_a_narrow_call_keeps_the_findings_a_whole_call_wrote_for_other_questions(self):
        whole = [{"cluster_id": "both", "qids": ["q1", "q2"], "owner": "model", "component": "get_context/model",
                  "rootCause": "r", "codes": []}]
        self.main(clusters=whole)
        # The question no group named is a group of its own.
        self.assertEqual(self.open_issues(), {"q1": "model", "q2": "model", "q3": "model"})
        self.main("--only", "q3", "--no-cluster")
        self.assertEqual(self.open_issues(), {"q1": "model", "q2": "model", "q3": "model"})
        lines = [json.loads(l) for l in (self.run / "clusters.jsonl").read_text().splitlines()]
        self.assertEqual(sorted(q for c in lines for q in c["qids"]), ["q1", "q2", "q3"])


class VocabularyAndSetDenial(unittest.TestCase):
    """Two fixes that had no test: a reply outside the skill's vocabulary is not
    grouped, and every diagnosing agent is denied Read on the set's folder."""

    setUp = CostCap.setUp

    def test_a_reply_off_the_vocabulary_is_not_grouped(self):
        import contextlib
        import io
        code = sorted(c for c, k in diagnose_rules.CODES.items() if k == "quality")[0]
        ok = {"component": "get_context/model", "primary_code": code, "owner": "model",
              "sufficiency": "sufficient", "probes": ["get_context"], "cost_usd": 0}
        replies = {"q1": ok, "q2": {**ok, "owner": "platform"}, "q3": {**ok, "primary_code": "MADE-UP"}}
        grouped = []

        def clustered(issues, *a, **k):
            grouped.extend(i["qid"] for i in issues)
            return {"clusters": []}
        with mock.patch.object(diagnose, "diagnose_one", lambda q, *a, **k: {"qid": q, **replies[q]}), \
                mock.patch.object(diagnose, "cluster", clustered), contextlib.redirect_stdout(io.StringIO()):
            diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                           "--parallel", "1"])
        self.assertEqual(grouped, ["q1"])

    def test_the_issue_carries_the_cluster_standing(self):
        import contextlib
        import io
        code = sorted(c for c, k in diagnose_rules.CODES.items() if k == "quality")[0]
        ok = {"component": "get_context/model", "primary_code": code, "owner": "model",
              "sufficiency": "sufficient", "probes": ["get_context"], "cost_usd": 0}
        clusters = {"clusters": [
            {"cluster_id": "a", "qids": ["q1"], "owner": "model", "standing": "contributing"},
            {"cluster_id": "b", "qids": ["q2"], "owner": "model"},
            {"cluster_id": "c", "qids": ["q3"], "owner": "model", "standing": "unfalsified"}]}
        with mock.patch.object(diagnose, "diagnose_one", lambda q, *a, **k: {"qid": q, **ok}), \
                mock.patch.object(diagnose, "cluster", lambda *a, **k: clusters), \
                contextlib.redirect_stdout(io.StringIO()):
            diagnose.main(["--run", str(self.run), "--set", str(self.set_dir), "--no-role-skills",
                           "--parallel", "1"])
        issues = [json.loads(l) for l in (self.run / "findings.jsonl").read_text().splitlines()]
        self.assertEqual({i["issue_id"].split(":")[-1]: i["standing"] for i in issues if i["kind"] == "issue"},
                         {"a": "contributing", "b": "primary", "c": "unfalsified"})

    def test_every_diagnosing_agent_is_denied_read_on_the_set(self):
        # The command line that is built, from the real spawn path; no agent starts.
        import argparse
        import agent_harness as ah
        cmds = []

        installed = []

        def fake_cli(cmd, **k):
            cmds.append(cmd)
            root = pathlib.Path(k["env"]["CLAUDE_PROJECT_DIR"]) / ".claude" / "skills"
            installed.append(sorted(str(f.relative_to(root)) for f in root.rglob("*.md")
                                    if f.name == "SKILL.md" or f.relative_to(root).parts[0].startswith("eval-")))
            return [], "", "", 1, 0.0
        a = argparse.Namespace(force=True, target="local", scope=None, environment="e", package="p",
                               role_skills=[], roots=[diagnose.SKILLS_ROOT], model="m", cluster_model="m",
                               mcp_url=None, hosted_mcp_server="publisher", set_dir=self.set_dir,
                               model_dir=self.run, max_turns=3, timeout=5, retries=0)
        with mock.patch.object(ah, "run_cli", fake_cli):
            diagnose.diagnose_one("q1", {"qid": "q1", "question": "?"}, [], a, self.run / "art")
            diagnose.cluster([{"qid": "q1"}], a, self.run)
        rule = f"Read(/{self.set_dir.resolve()}/**)"
        self.assertEqual(len(cmds), 2)
        # Each holds its role's files (agent_harness.ROLE_FILES), not eval-loop
        # and eval-answer whole as a `skill:` name used to pull in.
        diagnoser, cluster = installed
        self.assertEqual([n for n in diagnoser if n.startswith("eval-")],
                         ["eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md",
                          "eval-loop/reference/query-performance.md"])
        self.assertIn("malloy-gotchas-modeling/SKILL.md", diagnoser)
        self.assertEqual(cluster, ["eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md"])
        for cmd in cmds:
            denied = cmd[cmd.index("--disallowedTools") + 1:]
            self.assertIn(rule, denied[:denied.index(next(x for x in denied if x.startswith("--")))]
                          if any(x.startswith("--") for x in denied) else denied)


class Help(unittest.TestCase):
    def test_the_help_names_the_label_the_readmes_pass(self):
        # The storefront tour's README runs `eval.py diagnose --label baseline-01`; --help named only --run.
        import contextlib
        import io
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            diagnose.main(["--help"])
        self.assertIn("eval.py diagnose takes --label L instead, for <workdir>/runs/L",
                      " ".join(out.getvalue().split()))


class ModelGaps(unittest.TestCase):
    """A term the judge named in `model_gap` becomes one issue for the model,
    whatever the verdict, with no agent and nothing from the golden."""

    def score(self, qid, gap, verdict="match", **kw):
        return {"kind": "score", "qid": qid, "verdict": verdict, "reason": "r",
                "model_gap": gap, **kw}

    def test_one_issue_per_term_across_answers(self):
        cases = {q: {"qid": q, "split": "dev"} for q in ("q1", "q2", "q3")}
        events = [self.score("q1", ["Summer, on orders"]),
                  self.score("q2", ["summer on orders"], verdict="no_match"),
                  self.score("q3", [])]
        out = diagnose.gap_issues(events, cases, "run1")
        issues = [e for e in out if e["kind"] == "issue"]
        self.assertEqual(len(issues), 1)
        self.assertEqual(issues[0]["qids"], ["q1", "q2"])
        self.assertEqual(issues[0]["primary_code"], "UNDEFINED-TERM")
        self.assertEqual((issues[0]["owner"], issues[0]["component"]), ("model", "get_context/model"))
        self.assertTrue(issues[0]["issue_id"].startswith("run1:model-gap-"))
        self.assertIn("UNDEFINED-TERM", diagnose.skill_codes())

    def test_what_improve_takes_is_what_diagnose_counts(self):
        # Two terms of one question on one source are one piece of work, and a passing question's are none.
        cases = {q: {"qid": q, "split": "dev"} for q in ("good", "bad")}
        events = [self.score("good", ["summer, on orders", "season, on orders"]),
                  self.score("bad", ["active user, on users", "churned, on users"], verdict="no_match")]
        gaps = diagnose.gap_issues(events, cases, "run1")
        diagnose.mark_passing(gaps, events)
        for e in gaps:
            diagnose.ledger.event(e["kind"], **{k: v for k, v in e.items() if k != "kind"})
        with tempfile.TemporaryDirectory() as d:
            run = pathlib.Path(d)
            (run / "findings.jsonl").write_text("".join(json.dumps(e) + "\n" for e in gaps))
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                diagnose.say_to_improve(run)
            self.assertIn("1 question(s) in 1 issue(s) are open to improve (model: 1", out.getvalue())
            self.assertIn("3 more open issue(s) left out", out.getvalue())
            import improve_mode
            [one] = improve_mode.open_issues(run)
        self.assertEqual(one["qids"], ["bad"])
        # The one agent is told of both terms.
        self.assertIn("active user", json.dumps(one))
        self.assertIn("churned", json.dumps(one))

    def test_an_unstable_question_or_another_source_is_not_left_out(self):
        cases = {"q": {"qid": "q", "split": "dev"}}
        events = [self.score("q", ["summer, on orders", "active, on users"])]
        gaps = diagnose.gap_issues(events, cases, "run1")
        diagnose.mark_passing(gaps, events, ["q"])
        self.assertFalse([e for e in gaps if e.get("passing") or e.get("sameAs")])

    def test_a_mistake_a_golden_s_checker_found_is_filed_once_and_moves_no_score(self):
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root)
        set_dir, run = root / "set", root / "run"
        (set_dir / "gold").mkdir(parents=True); run.mkdir()
        (set_dir / "set.json").write_text('{"name": "s"}')
        (set_dir / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n')
        qids = {"q1": "dev", "q2": "dev", "h": "holdout", "old": "dev", "raw": "dev"}
        (set_dir / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": s, "golden": {"kind": "scalar", "value": {"n": 41907}}}) + "\n" for q, s in qids.items()))
        for q in qids:
            (set_dir / "gold" / f"{q}.json").write_text(json.dumps({"confirmation": {
                "model": {"old": "m0", "raw": None}.get(q, "m1"),
                "modelFinding": {"field": f"orders.{'n' if q in ('q1', 'q2') else q}", "what": "counts lines, so 41907"}}}))
        (run / "run.json").write_text('{"packageSha": "m1"}')
        events = json.dumps(self.score("q1", [], verdict="no_match")) + "\n"
        (run / "events.jsonl").write_text(events)
        for _ in range(2):   # a second pass files it over the first
            with mock.patch("builtins.print"):
                self.assertEqual(diagnose.main(["--run", str(run), "--set", str(set_dir), "--no-role-skills",
                                                "--only", "q2"]), 0)
        [issue] = [e for l in (run / "findings.jsonl").read_text().splitlines() if (e := json.loads(l))["kind"] == "issue"]
        self.assertEqual(issue["qids"], ["q2"])
        [issue, _] = diagnose.checked_model_issues({c["qid"]: c for c in diagnose.ledger.read_cases(set_dir)}, set_dir, run)
        self.assertEqual((issue["qids"], issue["primary_code"], issue["owner"], issue["subject"]),
                         (["q1", "q2"], "WRONG-DEFINITION", "model", "orders.n"))
        self.assertNotIn("41907", json.dumps(issue))
        self.assertEqual((run / "events.jsonl").read_text(), events)

    def checked(self, fields, verdict="match"):
        """(run folder, the issues of one run whose goldens' checkers named these fields)."""
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root)
        (root / "set" / "gold").mkdir(parents=True); (root / "run").mkdir()
        (root / "run" / "run.json").write_text('{"packageSha": "m1"}')
        cases = {f"q{i}": {"qid": f"q{i}", "split": "dev", "golden": {"kind": "scalar", "value": {"n": 41907}}}
                 for i in range(len(fields))}
        for q, field in zip(cases, fields):
            (root / "set" / "gold" / f"{q}.json").write_text(json.dumps({"confirmation": {
                "model": "m1", "modelFinding": {"field": field, "what": "counts lines"}}}))
        out = diagnose.checked_model_issues(cases, root / "set", root / "run")
        diagnose.mark_passing(out, [self.score(q, [], verdict=verdict) for q in cases])
        (root / "run" / "findings.jsonl").write_text("".join(json.dumps(e) + "\n" for e in out))
        return root / "run", [e for e in out if e["kind"] == "issue"]

    def test_one_field_spelled_several_ways_is_one_issue(self):
        _, issues = self.checked(["Orders.Net Total", "`orders`.`net total`", " orders . net  total ", "orders.n"])
        self.assertEqual([(e["subject"], e["qids"]) for e in issues],
                         [("orders.n", ["q3"]), ("Orders.Net Total", ["q0", "q1", "q2"])])
        self.assertEqual(len({e["issue_id"] for e in issues}), 2)

    def test_a_model_mistake_on_right_answers_is_listed_for_a_person_and_not_improved(self):
        import improve_mode
        for verdict, taken in (("match", 0), ("no_match", 1)):
            with self.subTest(verdict=verdict):
                run, [issue] = self.checked(["orders.n"], verdict)
                self.assertEqual(len(improve_mode.open_issues(run)), taken)
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    diagnose.say_to_improve(run)
                self.assertIn(f"in {taken} issue(s) are open to improve", out.getvalue())
                self.assertEqual("for a person" in out.getvalue() and issue["issue_id"] in out.getvalue()
                                 and "orders.n (q0)" in out.getvalue(), not taken)

    def test_holdout_test_and_contaminated_are_left_out(self):
        cases = {"h": {"qid": "h", "split": "holdout"}, "t": {"qid": "t", "split": "test"},
                 "c": {"qid": "c", "split": "dev"}}
        events = [self.score("h", ["summer"]), self.score("t", ["summer"]),
                  self.score("c", ["summer"], contaminated=True)]
        self.assertEqual(diagnose.gap_issues(events, cases, "run1"), [])

    def test_a_run_that_passed_everything_still_records_its_gaps(self):
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        set_dir, run = root / "set", root / "run"
        set_dir.mkdir(); run.mkdir()
        (set_dir / "set.json").write_text('{"name": "s"}')
        (set_dir / "cases.jsonl").write_text(json.dumps({"qid": "q1", "split": "dev"}) + "\n")
        (set_dir / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n')
        (run / "events.jsonl").write_text(json.dumps(self.score("q1", ["summer, on orders"])) + "\n")
        with mock.patch("builtins.print"):
            self.assertEqual(diagnose.main(["--run", str(run), "--set", str(set_dir),
                                            "--no-role-skills"]), 0)
        kinds = [json.loads(l)["kind"] for l in (run / "findings.jsonl").read_text().splitlines()]
        self.assertEqual(kinds, ["issue", "issue_status"])
        # The run's own ledger keeps only what Measure and Score wrote.
        self.assertEqual([json.loads(l)["kind"] for l in (run / "events.jsonl").read_text().splitlines()],
                         ["score"])


class Effort(unittest.TestCase):
    def test_a_pass_that_took_far_more_calls_or_failed_queries_is_diagnosed_for_effort(self):
        ev = [{"kind": "attempt", "qid": f"q{i}", "n_get_context": 2, "n_execute": 2} for i in range(5)]
        ev += [{"kind": "attempt", "qid": "slow", "n_get_context": 5, "n_execute": 5},
               {"kind": "attempt", "qid": "errs", "n_get_context": 1, "n_execute": 4, "n_execute_errors": 3},
               {"kind": "attempt", "qid": "bit", "n_get_context": 3, "n_execute": 4},
               {"kind": "attempt", "qid": "failed", "n_get_context": 9, "n_execute": 9}]
        passed = [f"q{i}" for i in range(5)] + ["slow", "errs", "bit"]
        got = diagnose.effortful(ev, passed)
        self.assertEqual(sorted(got), ["errs", "slow"])
        self.assertEqual(got["slow"], {"calls": 10, "median": 4, "errors": 0})
        self.assertEqual(diagnose.effortful(ev, []), {})
        # Advice that slows every case hides from the run's own median; the
        # same cases in an earlier run show it.
        slow_all = [{"kind": "attempt", "qid": f"q{i}", "n_get_context": 5, "n_execute": 5} for i in range(5)]
        self.assertEqual(diagnose.effortful(slow_all, [f"q{i}" for i in range(5)]), {})
        got = diagnose.effortful(slow_all, [f"q{i}" for i in range(5)], ev)
        self.assertEqual(sorted(got), [f"q{i}" for i in range(5)])
        self.assertEqual(got["q0"]["median"], 4)



class GoldenValuesAreRedacted(unittest.TestCase):
    """The conductor of an improve loop reads diagnose's output and must never see a
    golden: every value of the named cases' goldens becomes [golden]."""

    CASES = [
        {"qid": "q1", "split": "dev", "golden": {"kind": "scalar", "value": {"value": 233750},
                                                  "mustState": "233,750",
                                                  "rubric": "Correct if it gives 233,750 exactly."}},
        {"qid": "q2", "split": "dev", "golden": {"kind": "rows", "value": [
            {"species": "Northern Cardinal", "checklists": 98213}, {"species": "Blue Jay", "checklists": 7}]}},
    ]

    def test_a_diagnosis_loses_every_golden_value(self):
        diag = {"diagnosis": "The answer gave 231,112, not 233,750 (about 234K): it filtered PFW_2023. "
                             "Top species should be Northern Cardinal with 98,213; Blue Jay second.",
                "probes": [{"query": "run: x", "result": "233750"}], "owner": "model"}
        got = diagnose.redacted(diag, self.CASES, None)
        text = str(got)
        for leak in ("233,750", "233750", "234K", "Northern Cardinal", "98,213", "Blue Jay"):
            self.assertNotIn(leak, text)
        self.assertIn("231,112", text)       # not a golden
        self.assertIn("PFW_2023", text)      # part of a name
        self.assertEqual(got["owner"], "model")
        self.assertEqual(set(got), set(diag))  # keys are kept

    def test_tool_names_and_components_are_not_rewritten(self):
        # A golden that holds tool names as values, as a golden over agent logs can.
        cases = [{"qid": "q3", "golden": {"kind": "rows", "value": [
            {"tool": "get_context", "calls": 4120}, {"tool": "model", "calls": 880}]}}]
        diag = {"component": "get_context/model",
                "diagnosis": "The answerer called get_context twice, then execute_query; it said 4,120."}
        got = diagnose.redacted(diag, cases, None)
        self.assertEqual(got["component"], "get_context/model")
        self.assertEqual(got["diagnosis"],
                         "The answerer called get_context twice, then execute_query; it said [golden].")

    def test_only_the_named_cases_are_used(self):
        self.assertIn("98,213", diagnose.redacted("98,213", self.CASES[:1], None))


class BothArms(unittest.TestCase):
    """--both-arms reads the other run of the same model too."""

    def test_widen(self):
        cases = {q: {"qid": q, "split": "holdout" if q == "h" else "dev"} for q in ("a", "b", "h", "p")}
        theirs = {"a": {"verdict": "no_match"}, "b": {"verdict": "match"}, "h": {"verdict": "no_match"},
                  "p": {"verdict": "match"}}
        failed, passed, retr, other = diagnose.both_arms(
            ["x"], ["a", "b", "h", "p"], ["p"], {}, cases, theirs, {"no_match"})
        self.assertEqual(failed, ["x"])
        self.assertEqual(other, ["a"])             # not right only there; holdout never
        self.assertEqual(passed, ["b", "h", "p"])
        self.assertEqual(retr, ["p"])

    def test_each_compare_run_adds_the_cases_that_failed_only_there(self):
        # Paid run 5: a question wrong only on a rerun of the model was listed unstable and left out of the one
        # diagnose command, which could name one other run. Each --compare-run is an arm; a case is diagnosed
        # from the evidence of the arm it failed in.
        import contextlib
        import io
        root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, root, True)
        set_dir = root / "set"
        set_dir.mkdir()
        (set_dir / "set.json").write_text('{"name": "s"}')
        (set_dir / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "question": "?", "split": "dev"}) + "\n" for q in ("q1", "q2", "q3")))
        (set_dir / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n')
        runs = {}
        for name, wrong in (("r1", ()), ("r2", ("q2",)), ("r3", ("q3",))):
            d = root / name
            d.mkdir()
            (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for q in ("q1", "q2", "q3") for e in (
                {"kind": "attempt", "qid": q, "answer_text": f"{name} {q}"},
                {"kind": "score", "qid": q, "verdict": "no_match" if q in wrong else "match", "reason": "r"})))
            runs[name] = d
        seen = {}

        def one(q, case, events, *a, **k):
            seen[q] = {e.get("answer_text") for e in events if e.get("kind") == "attempt" and e.get("qid") == q}
            return {"qid": q, "component": "get_context/model", "primary_code": "OTHER", "owner": "model"}
        with mock.patch.object(diagnose, "diagnose_one", one), \
                mock.patch.object(diagnose, "cluster", lambda *a, **k: []), \
                contextlib.redirect_stdout(io.StringIO()):
            diagnose.main(["--run", str(runs["r1"]), "--set", str(set_dir), "--no-role-skills", "--both-arms",
                           "--compare-run", str(runs["r2"]), "--compare-run", str(runs["r3"]),
                           "--only", "q2,q3"])
        self.assertEqual(seen, {"q2": {"r2 q2"}, "q3": {"r3 q3"}})

    def test_only_narrows_the_other_arm(self):
        cases = {q: {"qid": q, "split": "dev"} for q in ("a", "b")}
        theirs = {"a": {"verdict": "no_match"}, "b": {"verdict": "no_match"}}
        *_, other = diagnose.both_arms([], ["a", "b"], [], {}, cases, theirs, {"no_match"}, only="b")
        self.assertEqual(other, ["b"])


if __name__ == "__main__":
    unittest.main()
