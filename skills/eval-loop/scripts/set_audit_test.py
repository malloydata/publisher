#!/usr/bin/env python3
"""Tests for set_audit.py: the split checks, their fixes, and the numbers they rest on."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import set_audit as A  # noqa: E402


def case(qid, split, family, *patterns, state="selected"):
    return {"qid": qid, "split": split, "family": family, "patterns": list(patterns), "state": state}


def two_groups(n_dev=49, n_hold=21):
    return ([case(f"d{i}", "dev", f"fd{i}", "count") for i in range(n_dev)]
            + [case(f"h{i}", "holdout", f"fh{i}", "count") for i in range(n_hold)])


class Numbers(unittest.TestCase):
    def test_questions_for_99_at_95(self):
        # The research's table: none wrong, one, two.
        self.assertEqual([A.questions_needed(k) for k in (0, 1, 2)], [299, 473, 628])

    def test_lower_bounds_of_this_set(self):
        self.assertAlmostEqual(A.lower_bound(40, 40), 0.9278, places=4)
        self.assertAlmostEqual(A.lower_bound(37, 40), 0.8174, places=3)
        self.assertEqual(A.lower_bound(0, 10), 0.0)

    def test_fisher_matches_known_values(self):
        self.assertAlmostEqual(A.fisher_exact(3, 1, 1, 3), 0.4857, places=4)
        self.assertAlmostEqual(A.fisher_exact(1, 9, 11, 3), 0.0028, places=4)
        self.assertEqual(A.fisher_exact(0, 0, 0, 0), 1.0)

    def test_tiers(self):
        self.assertEqual([A.tier(n) for n in (40, 99, 100, 299, 300)],
                         ["regression", "regression", "growing", "growing", "reliability"])


class Checks(unittest.TestCase):
    def test_a_clean_two_group_set(self):
        r = A.audit(two_groups())
        self.assertTrue(r["ok"], r["gaps"])
        self.assertEqual(r["label"], "70 questions: 49 working, 21 holdout. This checks for regressions, and "
                                     "the holdout shows whether a kept edit carries over to questions the loop "
                                     "never read; it can't support a reliability claim (that needs about 300).")
        self.assertEqual(r["checks"]["parity"]["status"], "not_run")
        self.assertEqual(r["checks"]["traffic"]["status"], "not_run")

    def test_a_retired_question_is_not_measured(self):
        r = A.audit(two_groups() + [case("x", "test", "fx", "count", state="retired")])
        self.assertEqual(r["counts"], {"dev": 49, "holdout": 21, "test": 0})

    def test_untagged_cases_are_named(self):
        r = A.audit([{"qid": "q1", "split": "dev"}, *two_groups(48, 21)])
        [p, f] = [g for g in r["gaps"] if g["check"] == "tagged"]
        self.assertIn("1 question(s) have no `patterns`: q1", p["what"])
        self.assertIn("no `family`", f["what"])

    def test_a_held_out_pattern_needs_two_working_questions(self):
        cs = two_groups() + [case("h-rank", "holdout", "fr", "rank"), case("d-rank", "dev", "fr2", "rank")]
        [g] = [g for g in A.audit(cs)["gaps"] if g["check"] == "coverage"]
        self.assertEqual(g["fix"], "add 1 working question on pattern rank")
        self.assertEqual(g["pattern"], "rank")

    def test_no_working_question_on_a_pattern_is_listed_per_question(self):
        r = A.audit(two_groups() + [case("h-rank", "holdout", "fr", "count", "rank")])
        self.assertEqual(r["no_working_pattern"], {"h-rank": ["rank"]})

    def test_a_held_out_pair_needs_a_working_question_with_both(self):
        # Each pattern alone has two working questions, so coverage passes;
        # only the pair is missing.
        cs = two_groups() + [case("d-r1", "dev", "fr1", "rank"), case("d-r2", "dev", "fr2", "rank"),
                             case("d-t1", "dev", "ft1", "threshold"), case("d-t2", "dev", "ft2", "threshold"),
                             case("h-rt", "holdout", "fh", "rank", "threshold")]
        r = A.audit(cs)
        self.assertEqual(r["checks"]["coverage"]["status"], "ok")
        [g] = r["checks"]["pairs"]["gaps"]
        self.assertEqual(g["fix"], "add a working question on rank + threshold")
        self.assertEqual(g["what"], "patterns rank + threshold appear together in 1 held-out question(s) (h-rt) "
                                    "and in no working question")
        self.assertFalse(r["ok"])
        self.assertTrue(A.audit(cs + [case("d-rt", "dev", "frt", "rank", "threshold", "count")])["ok"])

    def test_pairs_do_not_run_in_one_group(self):
        cs = [case(f"d{i}", "dev", f"f{i}", "rank", "threshold") for i in range(2)]
        self.assertEqual(A.audit(cs)["checks"]["pairs"]["status"], "not_run")

    def test_a_held_out_failure_is_matched_to_working_questions_by_tags(self):
        cs = [case("d-a", "dev", "fa", "rank", "season"), case("d-b", "dev", "fb", "season"),
              case("d-c", "dev", "fc", "ratio"), case("h-x", "holdout", "fx", "rank", "season", "out-of-range")]
        n = A.working_neighbours(cs, "h-x")
        self.assertEqual(n["working"], [{"qid": "d-a", "shared": ["rank", "season"]},
                                        {"qid": "d-b", "shared": ["season"]}])
        self.assertEqual(n["missing_pairs"], [["out-of-range", "rank"], ["out-of-range", "season"]])
        cs.append(case("h-y", "test", "fy", "ratio", "season"))
        lines = A.neighbour_lines([n, A.working_neighbours(cs, "h-y")])
        self.assertEqual(lines, [
            "# 2 held out failed. Working questions on their patterns: d-a (rank + season); d-b (season); d-c (ratio)",
            "#   no working question has out-of-range. Fix: add a working question on out-of-range",
            *(f"#   no working question has {p}. Fix: add a working question on {p}"
              for p in ("out-of-range + rank", "out-of-range + season", "ratio + season"))])
        self.assertEqual(A.neighbour_lines([]), [])

    def test_read_tags_reads_no_question_key_or_answer(self):
        d = pathlib.Path(tempfile.mkdtemp())
        c = case("h-x", "holdout", "fx", "rank")
        c.update(question="SECRET-Q", golden={"value": "SECRET-KEY", "rubric": "SECRET-RUBRIC"}, answer="SECRET-A")
        (d / "cases.jsonl").write_text(json.dumps(c) + "\n")
        self.assertNotIn("SECRET", json.dumps(A.read_tags(d)))

    def test_a_family_in_two_groups(self):
        cs = two_groups()
        cs[0]["family"] = cs[-1]["family"] = "same"
        [g] = [g for g in A.audit(cs)["gaps"] if g["check"] == "families"]
        self.assertEqual(g["what"], "family same is in working and holdout")

    def test_a_small_set_with_a_test_group_is_told_to_fold_it(self):
        cs = two_groups(28, 5) + [case(f"t{i}", "test", f"ft{i}", "count") for i in range(7)]
        [g] = [g for g in A.audit(cs)["gaps"] if g["check"] == "groups"]
        # Test may move only into working, never into holdout (collect_rules.may_move).
        self.assertIn("move the test questions into working, whole families, as a new revision", g["fix"])

    def test_a_holdout_under_twenty_is_a_gap(self):
        [g] = [g for g in A.audit(two_groups(28, 12))["gaps"] if g["check"] == "groups"]
        self.assertEqual(g["what"], "the holdout holds 12 questions, under 20, too few to show whether an edit "
                                    "carries over")
        self.assertEqual(g["fix"], "grow the set until the holdout has 20, or move the holdout into working, "
                                   "whole families, as a new revision of the set")

    def test_a_lopsided_two_group_split(self):
        [g] = [g for g in A.audit(two_groups(180, 20))["gaps"] if g["check"] == "groups" and "working" in g["what"]]
        self.assertEqual(g["what"], "working holds 180 of 200 (90%); this tier wants 60% to 80%")
        # A working question is never moved out: (180 + 0.7 N) / (200 + N) = 0.8 at N = 200.
        self.assertEqual(g["fix"], "add about 200 new questions; they are split by their hash, and a working "
                                   "question stays working")
        [g] = [g for g in A.audit(two_groups(100, 100))["gaps"] if g["check"] == "groups" and "holdout" in g["what"]]
        self.assertEqual(g["fix"], "move about 40 holdout questions into working, whole families, as a new "
                                   "revision of the set")

    def test_a_large_set_needs_a_test_group(self):
        cs = two_groups(240, 100)
        self.assertEqual(A.audit(cs)["tier"], "reliability")
        self.assertIn("no test group", A.audit(cs)["gaps"][0]["what"])

    def test_a_reliability_split_states_its_claim(self):
        cs = ([case(f"d{i}", "dev", f"fd{i}", "count") for i in range(180)]
              + [case(f"h{i}", "holdout", f"fh{i}", "count") for i in range(120)]
              + [case(f"t{i}", "test", f"ft{i}", "count") for i in range(300)])
        r = A.audit(cs)
        self.assertTrue(r["ok"], r["gaps"])
        self.assertIn("supports a claim of 99.0% at 95% confidence", r["label"])

    def test_parity_uses_first_tries_and_flags_a_split(self):
        cs = two_groups(20, 10)
        a = {f"d{i}": {"verdict": "pass", "passed": True} for i in range(20)}
        a.update({f"h{i}": {"verdict": "fail", "passed": False} for i in range(10)})
        b = {q: {"verdict": "pass", "passed": True} for q in a}  # a later try never replaces the first
        r = A.audit(cs, [a, b])
        [g] = [g for g in r["gaps"] if g["check"] == "parity"]
        self.assertIn("working passed 20 of 20 and holdout 0 of 10", g["what"])
        self.assertEqual(r["checks"]["parity"]["detail"]["holdout"]["passed"], 0)

    def test_parity_passes_on_similar_groups(self):
        cs = two_groups()
        v = {c["qid"]: {"verdict": "pass", "passed": i % 7 != 0} for i, c in enumerate(cs)}
        self.assertEqual(A.audit(cs, [v])["checks"]["parity"]["status"], "ok")

    def test_traffic_names_a_missing_pattern_and_a_far_mix(self):
        traffic = [{"patterns": ["count"], "weight": 1}, {"patterns": ["trend"], "weight": 3}]
        r = A.audit(two_groups(), traffic=traffic)
        whats = [g["what"] for g in r["gaps"] if g["check"] == "traffic"]
        self.assertIn("pattern trend is 75% of traffic and has no question", whats)
        self.assertTrue(any("total variation distance" in w for w in whats))
        self.assertEqual(r["checks"]["traffic"]["detail"]["tvd"], 0.75)


class OneGroup(unittest.TestCase):
    """Every question working: the recommended setup under about 100 questions."""

    def one(self, n=40, pattern=lambda i: "count"):
        return [{"qid": f"q{i}", "split": "dev", "patterns": [pattern(i)], "question": f"How many in season {i}?"}
                for i in range(n)]

    def test_a_clean_one_group_set(self):
        r = A.audit(self.one())
        self.assertTrue(r["ok"], r["gaps"])
        self.assertEqual(r["label"], "40 questions, one group. This checks for regressions; it can't support a "
                                     "reliability claim (that needs about 300). Even 40 of 40 right shows only at "
                                     "least 92.8% at 95% confidence.")
        self.assertEqual(r["checks"]["parity"], {"status": "not_run", "why": "one group: there is no holdout to "
                                                 "compare with", "gaps": []})
        self.assertEqual(r["no_working_pattern"], {})

    def test_every_pattern_needs_two_questions(self):
        r = A.audit(self.one(pattern=lambda i: "max" if i == 0 else "count"))
        [g] = r["gaps"]
        self.assertEqual((g["check"], g["what"], g["fix"]), ("coverage", "pattern max: 1 question",
                                                             "add 1 question on pattern max"))

    def test_a_question_with_no_group_is_a_gap_that_stops_a_run(self):
        # The owner's ruling S1: every question names its group; one with none
        # is never silently a working question.
        from boxes.collect_rules import stopping_gaps
        cases = self.one()
        del cases[0]["split"]
        [g] = A.audit(cases)["gaps"]
        self.assertEqual((g["check"], g["what"], g["fix"]),
                         ("tagged", "1 question(s) have no `split`: q0", "give each dev, holdout or test"))
        self.assertEqual(stopping_gaps([g], growing=True), [g])

    def test_a_family_is_not_needed_in_one_group(self):
        self.assertEqual([g for g in A.audit(self.one())["gaps"] if g["check"] == "tagged"], [])

    def test_a_large_set_in_one_group_is_told_to_split(self):
        [g] = A.audit(self.one(120))["gaps"]
        self.assertIn("new questions are split into working and holdout by their hash", g["fix"])

    def test_duplicate_keys_and_near_identical_questions(self):
        cs = self.one(4)
        cs[0]["key_query"] = "run: t -> {  aggregate: n is count() }"
        cs[1]["key_query"] = "run: t -> { aggregate: n is count() }"
        cs[2]["question"] = cs[3]["question"] = "Which five species were reported at the most sites in 2023?"
        cs[3]["question"] = "which five species were reported at the most sites in 2023"
        whats = [g["what"] for g in A.audit(cs)["gaps"] if g["check"] == "duplicates"]
        self.assertEqual(whats, ["q0 and q1 have the same golden query", "q2 and q3 ask nearly the same question"])

    def test_one_changed_slot_is_a_new_instance_not_a_duplicate(self):
        cs = self.one(2)
        cs[0]["question"] = "Which five species were reported on the most checklists in the 2023-24 season?"
        cs[1]["question"] = "Which five species were reported at the most sites in the 2023-24 season?"
        self.assertEqual(A.audit(cs)["checks"]["duplicates"]["status"], "ok")
        # A long question whose only change is the year: still a new instance.
        long = ("In the FeederWatch data, which five species were reported at the most distinct count sites "
                "across all of the checklists submitted during the {} season?")
        cs[0]["question"], cs[1]["question"] = long.format(2022), long.format(2023)
        self.assertEqual(A.audit(cs)["checks"]["duplicates"]["status"], "ok")

    def test_spaces_inside_a_quoted_value_make_a_different_key_query(self):
        cs = self.one(2)
        cs[0]["key_query"] = "run: t -> { where: name = 'A  B'; aggregate: n is count() }"
        cs[1]["key_query"] = "run: t -> { where: name = 'A B';  aggregate: n is count() }"
        self.assertEqual(A.audit(cs)["checks"]["duplicates"]["status"], "ok")

    def test_a_pattern_named_twice_counts_once(self):
        cs = self.one(2, pattern=lambda i: "count")
        cs[0]["patterns"] = ["count", "rank", "rank"]
        self.assertEqual(A.pattern_counts(cs)["rank"]["dev"], 1)


class Needs(unittest.TestCase):
    def cases(self, tmp):
        rows = two_groups()
        rows[0]["golden"] = {"kind": "scalar", "value": {"n": 1}}
        rows[1]["golden"] = {"kind": "criteria", "rubric": "names the channels"}
        rows[2]["golden"] = {"kind": "scalar", "value": {"n": 2}}
        rows[2]["expectedEntities"] = {"required": ["measure:orders:order_count", "dimension:orders:region"]}
        (tmp / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))
        return A.read_cases(tmp)

    def test_a_value_key_with_no_needs_and_a_need_the_model_lacks_are_noted_not_gaps(self):
        cs = self.cases(pathlib.Path(tempfile.mkdtemp()))
        r = A.audit(cs)
        self.assertTrue(r["ok"], r["gaps"])  # a note never stops a run
        self.assertEqual((r["checks"]["needs"]["status"], r["checks"]["needs"]["detail"]),
                         ("note", {"names_checked": False}))
        self.assertEqual([(n["what"], n["fix"]) for n in r["notes"]], [
            ("1 question(s) with a value golden list no fields the answer needs (`expectedEntities`), "
             "so their search is never scored: d0",
             "list the fields each golden's query reads, as kind:source:field, in `expectedEntities.required`")])
        r = A.audit(cs, declared={"orders": {"source:orders", "measure:order_count", "measure:region"}})
        self.assertEqual([n["what"] for n in r["notes"]][1:], [
            "a need names something the model does not have: dimension:orders:region: orders.region is "
            "declared measure, not dimension. `target_type` is a hard filter, so no dimension search can "
            "return it (required by d2)"])
        self.assertIn("~ needs (a note, it does not stop a run): a need names something the model does not "
                      "have: dimension:orders:region", "\n".join(A.lines(r)))

    def test_needs_of_the_wrong_shape_are_no_needs_not_a_crash(self):
        """check_set.py reported the schema error, then crashed here before
        printing its report."""
        cs = self.cases(pathlib.Path(tempfile.mkdtemp()))
        cs[0]["expectedEntities"] = "bad"
        cs[2]["searchTargets"] = [{"expectedEntities": ["x"]}]
        r = A.audit(cs)
        self.assertIn("so their search is never scored: d0", r["notes"][0]["what"])

    def test_needs_that_all_exist_are_ok(self):
        cs = self.cases(pathlib.Path(tempfile.mkdtemp()))
        cs[0]["expectedEntities"] = {"required": ["measure:orders:order_count"]}
        r = A.audit(cs, declared={"orders": {"measure:order_count", "dimension:region"}})
        self.assertEqual((r["checks"]["needs"]["status"], r["notes"]), ("ok", []))


class Cli(unittest.TestCase):
    def test_exit_codes_and_no_key_read(self):
        d = pathlib.Path(tempfile.mkdtemp())
        rows = two_groups()
        rows[0]["golden"] = {"value": {"n": 1}}
        (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))
        self.assertEqual(A.main(["--set", str(d)]), 0)
        self.assertNotIn("golden", A.read_cases(d)[0])  # the golden's value is never read
        self.assertNotIn("1", str(A.read_cases(d)[0].get("key_query")))
        rows.append(case("h-x", "holdout", "fx", "rare"))
        (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))
        self.assertEqual(A.main(["--set", str(d)]), 1)
        self.assertEqual(A.main(["--set", str(d / "missing")]), 2)

    def test_the_same_key_query_is_found_from_the_case_file(self):
        d = pathlib.Path(tempfile.mkdtemp())
        rows = two_groups()
        for c in rows[:2]:
            c["golden"] = {"canonicalQuery": "run: t -> { aggregate: n is count() }"}
        (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))
        whats = [g["what"] for g in A.audit(A.read_cases(d))["gaps"] if g["check"] == "duplicates"]
        self.assertEqual(whats, ["d0 and d1 have the same golden query"])

    def test_a_line_that_is_not_a_case_refuses_the_audit(self):
        import contextlib
        import io
        d = pathlib.Path(tempfile.mkdtemp())
        rows = [json.dumps(c) for c in two_groups()]
        rows[1:1] = ["[]"]
        (d / "cases.jsonl").write_text("\n".join(rows) + "\n")
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(A.main(["--set", str(d)]), 2)   # the audit is refused, not run on part of the set
            self.assertEqual(len(A.read_tags(d)), 70)        # the after-run report still skips and names it
        self.assertIn("line 2 is not a case (a JSON list). Fix: make it an object", err.getvalue())
        self.assertEqual(err.getvalue().count("line 2 is not a case"), 2, err.getvalue())

class ShippedQualitySets(unittest.TestCase):
    """The quality sets shipped under examples/ run through R as shipped: the
    set audit finds no gap R begin refuses on (collect_rules.stopping_gaps)."""

    def test_no_gap_stops_a_recorded_run(self):
        from boxes.collect_rules import gap_line, stopping_gaps
        root = pathlib.Path(__file__).resolve().parents[3] / "examples"
        for d in (root / "storefront-evals" / "storefront-tour", root / "feederwatch-evals" / "quality"):
            gaps = stopping_gaps(A.audit(A.read_cases(d))["gaps"])
            self.assertEqual([gap_line(g) for g in gaps], [], d.name)

    def test_the_customer_count_case_credits_no_field_its_rubric_calls_wrong(self):
        """Its rubric calls customer_count's 974 wrong: the search check must not reward finding that measure."""
        root = pathlib.Path(__file__).resolve().parents[3] / "examples" / "storefront-evals" / "storefront-tour"
        (case,) = [c for c in map(json.loads, (root / "cases.jsonl").read_text().splitlines())
                   if c["qid"] == "storefront-tour-customer-count-basis"]
        self.assertIn(974, [t.get("value") for t in case["golden"]["rubric"]["traps"]])
        listed = {e for v in case["expectedEntities"].values() for e in (v if isinstance(v, list) else [v])
                  for e in (e if isinstance(e, list) else [e])}
        self.assertNotIn("measure:order_items:customer_count", listed)


if __name__ == "__main__":
    unittest.main()
