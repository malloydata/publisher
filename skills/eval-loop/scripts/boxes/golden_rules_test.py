"""Golden's rules: the statuses, what can be scored, one number comparison and
one row comparison. And no second copy of any of them where one was."""
import pathlib
import unittest

import boxes  # noqa: F401
from boxes import golden_rules as k

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


class Statuses(unittest.TestCase):
    def test_one_list_with_a_meaning_for_each(self):
        self.assertEqual(k.STATUSES, ("provisional", "verified", "repaired", "needs_review", "invalid",
                                      "ambiguous", "verified_wrong"))
        # The judge's doubts are not statuses: a golden is never stored `suspect`.
        self.assertEqual({"suspect", "verified_benign"} & set(k.STATUSES), set())

    def test_only_verified_and_repaired_are_scored_and_no_status_reads_as_provisional(self):
        self.assertEqual([s for s in k.STATUSES if k.scorable(s)], ["verified", "repaired"])
        self.assertFalse(k.scorable(None))
        self.assertFalse(k.scorable(""))

    def test_the_unscorable_message_names_the_status_and_the_fix(self):
        self.assertIsNone(k.unscorable_message("q1", "verified"))
        self.assertEqual(k.unscorable_message("q1", None),
                         "q1: its golden has no status (read as 'provisional'), so it is not scored. Fix: "
                         "python3 skills/eval-answer/scripts/verify_goldens.py --set <set> --promote")
        self.assertEqual(k.unscorable_message("q1", "needs_review"),
                         "q1: its golden has 'needs_review', so it is not scored. Fix: R review --accept q1 (or "
                         "--reject), in the review-set workflow")


class Numbers(unittest.TestCase):
    def test_a_half_percent_key_does_not_match_one_point_six(self):
        self.assertFalse(k.close_enough(0.005, 0.016))

    def test_half_the_last_stated_place(self):
        self.assertEqual([k.stated_places(v) for v in (75.7, "75.70", 91, 75.0, "1,234", True)],
                         [1, 2, None, None, None, None])
        self.assertTrue(k.close_enough(75.7, 75.74))
        self.assertFalse(k.close_enough(75.7, 75.76))

    def test_two_query_results_compare_on_the_relative_part_alone(self):
        self.assertFalse(k.close_enough(12.5, 12.54, written=False))
        self.assertTrue(k.close_enough(12.5, 12.500001, written=False))


class Rows(unittest.TestCase):
    def test_values_are_never_sorted_inside_a_row(self):
        self.assertFalse(k.rows_agree([{"a": 1, "b": 2}], [{"a": 2, "b": 1}]))

    def test_columns_pair_by_name_and_rows_in_any_order(self):
        self.assertTrue(k.rows_agree([{"s": "x", "n": 1}, {"s": "y", "n": 2}],
                                     [{"s": "y", "n": 2.0, "id": 9}, {"s": "x", "n": 1, "id": 8}]))

    def test_a_required_column_must_be_named_on_both_sides(self):
        self.assertIn("value column(s) n", k.rows_disagreement([{"n": 1}], [{"count": 1}], ["n"]))
        self.assertTrue(k.rows_agree([{"n": 1}], [{"count": 1}]))   # no name shared: by position

    def test_a_different_row_count_or_width_does_not_agree(self):
        self.assertEqual(k.rows_disagreement([{"a": 1}], [{"a": 1}, {"a": 2}]), "1 rows against 2")
        self.assertFalse(k.rows_agree([{"a": 1}], [{"b": 1, "c": 2}]))


class NoSecondCopy(unittest.TestCase):
    """Each rule had a copy here before it had one home."""

    def test_the_old_copies_are_gone(self):
        gone = {
            "record.py": ["def rows_agree(", "MAX_REPAIRS = 2", "AUTO_REPAIR_WHY"],
            "set_store.py": ['GOLDEN_STATUSES = ("verified"'],
            "../../eval-answer/scripts/verify_goldens.py": ["def close_enough(", "def as_number(",
                                                            "def value_columns(", "0.011"],
            "../../eval-import/scripts/import_cases.py": ['STATUSES = ("verified"'],
        }
        for f, names in gone.items():
            text = (SCRIPTS / f).read_text()
            for n in names:
                self.assertNotIn(n, text, f"{f} keeps its own {n}")

    def test_the_judge_is_told_keys_tolerance(self):
        # The judge's rule 5 has to state the number in words; it states Golden's.
        rule5 = (SCRIPTS.parent.parent / "eval-judge" / "SKILL.md").read_text().split("5. **Tolerances.**")[1]
        rule5 = " ".join(rule5.split("6. **")[0].split())
        self.assertIn(f"relative {k.REL_TOLERANCE:.0e}".replace("e-0", "e-"), rule5)
        self.assertIn("half of the last decimal place", rule5)
        self.assertIn("no absolute floor", rule5)


class UnclearPolicy(unittest.TestCase):
    """A set states its policy for an unclear question; a question may override it."""

    def test_a_set_with_none_gets_the_default_and_a_note(self):
        self.assertEqual(k.unclear_policy(None), ("answer_and_state", k.DEFAULT_POLICY_NOTE))

    def test_the_question_wins_over_the_set(self):
        self.assertEqual(k.unclear_policy("ask", "every_reading"), ("every_reading", None))
        self.assertEqual(k.unclear_policy("ask"), ("ask", None))

    def test_an_unknown_policy_falls_back_and_says_so(self):
        policy, note = k.unclear_policy("guess")
        self.assertEqual(policy, "answer_and_state")
        self.assertIn("'guess'", note)


class SignOff(unittest.TestCase):
    def test_a_person_signs_anything(self):
        self.assertTrue(k.may_sign(None, "attest_value"))
        self.assertTrue(k.may_sign("person", "signer"))

    def test_the_review_agent_signs_a_repair_and_never_an_attestation(self):
        self.assertTrue(k.may_sign("review_agent", "repair"))
        for act in k.REVIEW_AGENT_MAY_NOT:
            self.assertFalse(k.may_sign("review_agent", act), act)
        self.assertFalse(k.may_sign("someone", "repair"))


class SignOffSetting(unittest.TestCase):
    """GO8: [signoff] in eval.toml. Anything it cannot use is a person."""

    def test_none_is_a_person_silently(self):
        self.assertEqual(k.signoff(None), ({"by": "person", "turnedOnBy": ""}, None))

    def test_the_review_agent_needs_the_person_who_turned_it_on(self):
        self.assertEqual(k.signoff({"by": "review_agent", "turned_on_by": "Ana"}),
                         ({"by": "review_agent", "turnedOnBy": "Ana"}, None))
        got, note = k.signoff({"by": "review_agent"})
        self.assertEqual(got["by"], "person")
        self.assertIn("names nobody in turned_on_by", note)

    def test_an_unknown_signer_is_a_person_and_says_so(self):
        got, note = k.signoff({"by": "robot", "turned_on_by": "Ana"})
        self.assertEqual((got["by"], "'robot'" in note), ("person", True))


class RepairActs(unittest.TestCase):
    """What a change to a golden is, and who signs it (GO8, FQ4)."""
    OLD = {"authority": "model_definition", "kind": "scalar", "value": {"n": 11.29},
           "definitions": [{"term": "sales", "source": "model", "field": "measure:order_items:sales"}],
           "mustNotUse": ["dimension:order_items:raw_ts"], "rubric": {"notes": "r"}}

    def test_only_names_a_script_found_renamed_make_a_rename(self):
        new = {**self.OLD, "definitions": [{**self.OLD["definitions"][0], "field": "measure:order_items:total_sales"}]}
        names = k.renamed_fields(self.OLD, new)
        self.assertEqual(names, {"measure:order_items:sales": "measure:order_items:total_sales"})
        self.assertEqual(k.repair_act(self.OLD, new, names), "rename")
        # The model did not show the rename: a changed definition is an attestation, which waits for a person.
        self.assertEqual(k.repair_act(self.OLD, new, {}), "attest_definition")
        banned = {**self.OLD, "mustNotUse": ["dimension:order_items:raw_time"]}
        self.assertEqual(k.repair_act(self.OLD, banned, k.renamed_fields(self.OLD, banned)), "rename")
        self.assertEqual(k.repair_act(self.OLD, banned, {}), "repair")

    def test_a_new_value_is_a_repair_only_where_the_data_or_the_model_decides(self):
        self.assertEqual(k.repair_act(self.OLD, {**self.OLD, "value": {"n": 11.61}}), "value_repair")
        for authority in ("business_definition", "attested_value", "nobody"):
            old = {**self.OLD, "authority": authority}
            self.assertEqual(k.repair_act(old, {**old, "value": {"n": 11.61}}), "attest_value")
        self.assertEqual(k.repair_act(self.OLD, {**self.OLD, "authority": "data"}), "attest_definition")
        self.assertEqual(k.repair_act(self.OLD, {**self.OLD, "unclearPolicy": "ask"}), "policy")
        # A prose rubric, or a change outside the fixed part, is a plain repair.
        self.assertEqual(k.repair_act(self.OLD, {**self.OLD, "rubric": "accept either reading"}), "repair")
        self.assertEqual(k.repair_act(self.OLD, {**self.OLD, "canonicalQuery": "run: t -> v"}), "repair")

    def test_who_signs_follows_the_setting(self):
        person, agent = k.signoff({})[0], k.signoff({"by": "review_agent", "turned_on_by": "ana"})[0]
        self.assertEqual([k.signs("rename", s) for s in (person, agent, None)], ["nobody"] * 3)
        self.assertEqual([k.signs(a, person) for a in ("repair", "value_repair", "attest_value")], ["person"] * 3)
        self.assertEqual([k.signs(a, agent) for a in ("repair", "value_repair")], ["review_agent"] * 2)
        self.assertEqual([k.signs(a, agent) for a in k.WAITS_FOR_A_PERSON], ["person"] * 3)
        self.assertTrue(set(k.WAITS_FOR_A_PERSON) <= set(k.REVIEW_AGENT_MAY_NOT))
        self.assertEqual(set(k.REPAIR_ACTS), {*k.SIGNED_BY_NOBODY, *k.REVIEW_AGENT_MAY, *k.WAITS_FOR_A_PERSON})

    UNDEFINED = k.undefined_golden([{"term": "best", "source": "nobody"}],
                                   [{"reading": "by spend", "value": {"id": 1}, "query": "run: a"}, {"reading": "by orders"}])

    def test_a_term_nobody_defines_is_a_golden_the_policy_decides(self):
        g = self.UNDEFINED
        self.assertEqual((k.shape_findings(g, []), k.policy_applies(g, "answer_and_state"), "value" in g), ([], True, False))
        self.assertIn("- by spend: id 1\n- by orders", k.rubric_text(g))

    def test_only_a_field_a_script_found_and_that_is_new_moves_an_undefined_term(self):
        settled = [{"term": "Best", "field": "measure:o:best", "alsoFits": []}]
        self.assertIsNone(k.defined_blocker(self.UNDEFINED, settled, ["measure:o:other"]))
        self.assertIsNone(k.defined_blocker(self.UNDEFINED, settled))
        self.assertIn("measure:o:best was published already when the model was said to lack 'best'",
                      k.defined_blocker(self.UNDEFINED, settled, ["measure:o:best"]))
        self.assertIn("names no published field for 'best'", k.defined_blocker(self.UNDEFINED, []))
        self.assertIn("equally well", k.defined_blocker(
            self.UNDEFINED, [{**settled[0], "alsoFits": [{"field": "measure:o:top"}]}]))
        self.assertIn("a person changes it", k.defined_blocker({**self.UNDEFINED, "authority": "attested_value"},
                                                               settled))
        # New for sure: the fields of the version said to lack it are known, or no version was ever asked.
        scored = {**self.UNDEFINED, "status": "verified"}
        self.assertEqual([k.surely_new(*x) for x in ((scored, True, []), (scored, True, None), (scored, False, None),
                                                     (self.UNDEFINED, False, None))], [True, False, False, True])
        doubted = k.defined_golden(scored, settled, {"id": 7}, "run: o -> best", sure=False)
        self.assertEqual((doubted["status"], doubted["needsReviewBecause"], doubted["repair"]["signs"], doubted["value"]),
                         ("needs_review", "unchecked", "person", {"id": 7}))
        new = k.defined_golden(self.UNDEFINED, settled, {"id": 7}, "run: o -> best")
        self.assertEqual((new["authority"], new["value"], new["definitions"], k.policy_applies(new, "ask"), "rubric" in new),
                         ("model_definition", {"id": 7},
                          [{"term": "best", "source": "model", "field": "measure:o:best"}], False, False))
        self.assertEqual(k.signs(k.repair_act(self.UNDEFINED, new, defined=True), None), "nobody")
        # The same change by hand (R repair) is an attestation, which waits for a person.
        self.assertEqual(k.repair_act(self.UNDEFINED, new), "attest_definition")

    def test_a_review_signs_the_act_its_repair_recorded(self):
        self.assertEqual(k.review_act({"status": "repaired", "repair": {"act": "value_repair"}}), "value_repair")
        self.assertEqual(k.review_act({"status": "needs_review", "needsReviewBecause": "disagreed"}), "value_repair")
        # A golden that waits for any other reason is a value only a person vouches for.
        self.assertEqual(k.review_act({"status": "needs_review", "needsReviewBecause": "unchecked"}), "attest_value")
        self.assertEqual(k.review_act({"status": "repaired", "repair": {"changed": "key"}}), "attest_value")


class FixedPart(unittest.TestCase):
    """GO4: a golden's hash covers its fixed part and nothing else."""

    CASE = {"qid": "q", "question": "x", "split": "dev", "expectedEntities": {"required": ["measure:o:n"]},
            "searchTargets": [{"target_type": "measure", "search_text": "n"}],
            "golden": {"authority": "data", "kind": "scalar", "value": {"n": 1}, "status": "verified",
                       "canonicalQuery": "run: t -> n", "verifiedBy": "verify_goldens.py --promote",
                       "rubric": {"notes": "n"}, "mustState": "1"}}

    def test_the_needs_the_status_and_the_derivation_are_outside_it(self):
        self.assertEqual(k.fixed_part(self.CASE), {"authority": "data", "kind": "scalar", "value": {"n": 1},
                                                   "rubric": {"notes": "n"}, "mustState": "1"})

    def test_judge_evidence_on_the_context_is_inside_it_and_earlier_questions_are_not(self):
        c = {**self.CASE, "context": {"priorQuestions": ["a"], "nextMessage": "b"}}
        self.assertEqual(k.fixed_part(c)["context"], {"nextMessage": "b"})


class Rubric(unittest.TestCase):
    GOLDEN = {"value": {"revenue": 464861.08}, "unclearPolicy": "ask", "rubric": {
        "notes": "Revenue counts every line unless the answer says otherwise.",
        "readings": [{"reading": "every line", "value": {"revenue": 464861.08}},
                     {"reading": "without cancelled and returned lines", "value": {"revenue": 422372.54},
                      "mustSay": "that those lines were left out"}],
        "tolerance": {"absolute": 850}, "traps": [{"name": "Footwear", "why": "second, not first"}]}}

    def test_the_judge_reads_every_part(self):
        self.assertEqual(k.rubric_text(self.GOLDEN).splitlines(), [
            "Revenue counts every line unless the answer says otherwise.", "Right readings:",
            "- every line: revenue 464,861.08",
            "- without cancelled and returned lines: revenue 422,372.54 (it must say that those lines were left out)",
            "A figure is right within 850 of the value.", "Wrong answers to watch for:",
            "- Footwear: second, not first",
            "This question's policy for an unclear question: Do not answer, and ask."])
        self.assertEqual(k.rubric_findings(self.GOLDEN), [])

    def test_a_prose_rubric_is_read_as_it_is_and_reported(self):
        self.assertEqual(k.rubric_text({"rubric": "Correct if 1."}), "Correct if 1.")
        self.assertIn("prose, not parts", k.rubric_findings({"rubric": "Correct if 1."})[0])


class VerifiedByAuthority(unittest.TestCase):
    """GO1: what verified takes depends on who has the authority."""

    def blocker(self, authority, **over):
        ev = {"rederived": True, "derivations_agree": True, "route": None, "attestation": None,
              "definition_problems": []}
        ev.update(over)
        return k.verified_blocker({"authority": authority, "value": {"n": 1}} if authority else {"value": 1}, **ev)

    def test_the_data_needs_two_agreeing_raw_derivations(self):
        self.assertIsNone(self.blocker("data"))
        self.assertIn("no second derivation", self.blocker("data", derivations_agree=False))

    SETTLED = [{"term": "sales", "field": "measure:o:sales", "alsoFits": []}]

    def test_the_models_definition_needs_a_route_and_settled_words_where_no_raw_data_agrees(self):
        alone = {"rederived": None, "derivations_agree": False, "route": "reproduces"}
        self.assertIsNone(self.blocker("model_definition", **alone, settled=self.SETTLED))
        self.assertIn("has not said which field", self.blocker("model_definition", **alone))
        rival = [{**self.SETTLED[0], "alsoFits": [{"field": "measure:o:net"}]}]
        self.assertIn("fit its words equally well: sales", self.blocker("model_definition", **alone, settled=rival))
        # A raw derivation that was run and agrees needs the route alone.
        self.assertIsNone(self.blocker("model_definition", route="reproduces", rederived=True, derivations_agree=False))
        self.assertIn("no stored route", self.blocker("model_definition", route=None))
        self.assertIn("needs review (disagreed)", self.blocker("model_definition", route="differs"))
        self.assertIn("did not give its value", self.blocker("model_definition", rederived=False,
                                                              route="reproduces"))

    def test_a_business_definition_needs_its_definitions_attested_and_two_derivations(self):
        self.assertIsNone(self.blocker("business_definition"))
        self.assertIn("not settled", self.blocker("business_definition", definition_problems=["no source"]))

    def test_with_no_truth_package_only_an_attested_definition_may_rest_on_the_models_fields(self):
        g = {"authority": "business_definition", "definitions": [{"term": "summer", "source": "attested"}]}
        ev = {"rederived": None, "derivations_agree": False, "route": None, "attestation": None,
              "definition_problems": [], "derivation": "reproduces"}
        self.assertIsNone(k.verified_blocker(g, **ev))
        for bad in ({**g, "authority": "data"}, {**g, "definitions": [*g["definitions"], {"term": "best", "source": "nobody"}]}):
            self.assertIn("no truth package", k.verified_blocker(bad, **ev))
        self.assertIn("no truth package", k.verified_blocker(g, **{**ev, "derivation": "differs"}))

    def test_an_attested_value_needs_a_person_and_nothing_else(self):
        self.assertIsNone(self.blocker("attested_value", rederived=False, derivations_agree=False,
                                       attestation="Ana, 2026-12-13"))
        self.assertIn("--attest", self.blocker("attested_value"))

    def test_nobody_and_no_authority_never_promote_a_value(self):
        self.assertIn("criteria", self.blocker("nobody"))
        self.assertEqual(self.blocker(None), k.NO_AUTHORITY)


class Routes(unittest.TestCase):
    def test_a_scalar_route_reproduces_under_the_goldens_column_name(self):
        self.assertEqual(k.route_state({"n": 943}, [{"n": 943}], None), ("reproduces", ""))
        state, why = k.route_state({"n": 943}, [{"count": 943}], None)
        self.assertEqual(state, "differs")
        self.assertIn("alias the answer's column", why)
        self.assertEqual(k.route_state({"n": 943}, [{"n": 974}], None)[0], "differs")
        self.assertEqual(k.route_state({"n": 943}, [], "HTTP 400: 'x' is not defined")[0], "fails")

    def test_a_route_may_answer_another_reading(self):
        g = Rubric.GOLDEN
        self.assertEqual(k.reading_value(g, 1), {"revenue": 422372.54})
        self.assertEqual(k.reading_value(g, None), g["value"])

    def test_after_a_change_by_authority(self):
        """GO7, and the owner's words on Q4: a rename never waits for a person;
        an attested value never changes without one."""
        self.assertEqual(k.after_change("attested_value", ["reproduces", "fails"]), "carry")
        self.assertEqual(k.after_change("attested_value", ["fails"]), "rewrite")
        self.assertEqual(k.after_change("data", []), "rewrite")
        self.assertEqual(k.after_change("data", ["differs"]), "flag_edit")
        self.assertEqual(k.after_change("model_definition", ["differs"], "person"), "rederive_and_report")
        self.assertEqual(k.after_change("model_definition", ["differs"], "loop"), "needs_source")
        for a in ("business_definition", "attested_value", "nobody"):
            self.assertEqual(k.after_change(a, ["differs"]), "wait_for_person")

    def test_a_question_with_no_route_carries_over_unless_the_edit_aims_at_it(self):
        """The model lacks a definition, so there is no route to run. Nothing a script can run says the
        model now defines the term: only an edit aimed at the question sends it back to the golden agent."""
        for states in ([], ["reproduces"], ["fails"]):
            self.assertEqual(k.after_change("business_definition", states, missing=True), "carry", states)
            self.assertEqual(k.after_change("business_definition", states, aimed=True, missing=True),
                             k.AWAITING_REWRITE, states)
        # Its derivation gives another value: a change of value, by authority, as for a route.
        self.assertEqual(k.after_change("business_definition", ["differs"], missing=True), "wait_for_person")
        self.assertEqual(k.after_change("data", ["differs"], missing=True), "flag_edit")
        # Without `missing`, no route still waits for the golden agent.
        self.assertEqual(k.after_change("business_definition", []), "rewrite")

    def test_a_route_beside_a_missing_definition_is_refused(self):
        lacks = [{"term": "summer", "why": "no season field"}]
        self.assertIsNone(k.no_route_refusal([], lacks))
        self.assertIsNone(k.no_route_refusal([{"query": "run: a"}], []))
        why = k.no_route_refusal([{"query": "run: a"}], lacks)
        self.assertIn("1 route(s) beside `missing` (summer)", why)
        self.assertIn(f"Fix: move the query that gives the golden's value to `{k.DERIVATION}`", why)


class Disagreement(unittest.TestCase):
    """GO2: model and raw disagree; both values kept; settled with a reason."""

    def test_marked_then_resolved_with_a_reason(self):
        g = k.mark_disagreed({"value": {"n": 943}, "status": "verified"}, {"query": "run: o -> n"}, [{"n": 974}], "t0")
        self.assertEqual((g["status"], g["needsReviewBecause"]), ("needs_review", "disagreed"))
        self.assertEqual((g["disagreement"]["rawValue"], g["disagreement"]["modelValue"]), ({"n": 943}, [{"n": 974}]))
        self.assertFalse(k.scorable(g["status"]))
        with self.assertRaises(ValueError):
            k.resolve_disagreement(g, "raw", "Ana", "raw", "t1")
        done = k.resolve_disagreement(g, "raw", "Ana", "the model counts customers with no delivered order", "t1")
        self.assertEqual((done["status"], done["value"]), ("verified", {"n": 943}))
        self.assertEqual(done["disagreement"]["resolved"]["by"], "Ana")
        self.assertNotIn("needsReviewBecause", done)


class Conventions(unittest.TestCase):
    """GO3: each convention says who attested it, and its questions are the goldens'."""

    def test_the_questions_come_from_the_goldens(self):
        cases = [{"qid": "a", "golden": {"definitions": [{"term": "s", "source": "attested", "convention": "s"}]}},
                 {"qid": "b", "golden": {"definitions": [{"term": "r", "source": "model", "field": "measure:o:r"}]}}]
        self.assertEqual(k.convention_questions(cases), {"s": ["a"]})
        conv = [{"id": "s", "means": "m", "source": {"by": "Ana", "when": "2026"}, "questions": ["a"]}]
        self.assertEqual(k.convention_findings(conv, cases), [])
        self.assertIn("Fix: import_cases.py --stamp", k.convention_findings([{**conv[0], "questions": []}], cases)[0])


class Copies(unittest.TestCase):
    """A route's copies: the sources built on its source, and its query run on one."""
    PARENTS = {"order_items": None, "overview": "order_items", "scoped_orders": "order_items",
               "tiles": "overview", "customers": None, "loop": "loop"}

    def test_the_sources_built_on_a_source_are_those_whose_parents_reach_it(self):
        self.assertEqual(k.built_on(self.PARENTS, "order_items"), ["overview", "scoped_orders", "tiles"])
        self.assertEqual(k.built_on(self.PARENTS, "overview"), ["tiles"])
        self.assertEqual(k.built_on(self.PARENTS, "customers"), [])
        self.assertEqual(k.built_on(self.PARENTS, "loop"), [])   # a source is not built on itself

    def test_a_route_s_query_runs_on_a_copy_by_swapping_its_source(self):
        q = "run: order_items -> { aggregate: revenue is total_sales }"
        self.assertEqual(k.copy_query(q, "order_items", "overview"), "run: overview -> { aggregate: revenue is total_sales }")
        self.assertEqual(k.copy_query("  run:  order_items\n  -> by_month", "order_items", "overview"),
                         "  run:  overview\n  -> by_month")
        # Only the source it starts from is swapped, never the same word later in the query.
        self.assertEqual(k.copy_query("run: a -> { where: a_flag; aggregate: n is count() }", "a", "b"),
                         "run: b -> { where: a_flag; aggregate: n is count() }")
        # A query that does not start from the route's source says nothing of the copy.
        self.assertIsNone(k.copy_query("run: order_items_big -> { aggregate: n }", "order_items", "overview"))
        self.assertIsNone(k.copy_query("run: top_brands", "order_items", "overview"))


class TheWordsOfARouteThatRuns(unittest.TestCase):
    def test_they_are_true_of_both_routes_with_that_state(self):
        """Two routes have the state `runs`: one of a golden that holds no value because the data does not
        cover all that was asked, and one taken from a right answer that rests on the judges, whose golden
        does hold a value. The change page of paid run 10 said of the second "The golden holds no value to
        compare with: the data does not cover all that was asked". The state's words say what is true of
        both, and each route's own note says which it is."""
        words = k.ROUTE_STATES["runs"]
        self.assertEqual(words, "It runs on this model version, and no script compared what it gives with the "
                                "golden's value")
        for wrong in ("holds no value", "does not cover"):
            self.assertNotIn(wrong, words)
        state, why = k.route_state(None, [{"n": 1}], None, "seasons 2020 to 2023 only")
        self.assertEqual((state, why), ("runs", "the golden holds no value to compare with; the data holds: "
                                                "seasons 2020 to 2023 only"))
        self.assertIn("a script could not find the golden's value", k.ATTESTED_NOTE)


if __name__ == "__main__":
    unittest.main()
