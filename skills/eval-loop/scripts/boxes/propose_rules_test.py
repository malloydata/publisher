"""Propose's rules, from their one home (boxes/propose_rules.py)."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import json
import pathlib
import tempfile
import unittest

from boxes import propose_rules as pr

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


def issue(iid, owner="model", qids=("q1",), component="get_context/model", code="MISSING"):
    return {"kind": "issue", "issue_id": iid, "owner": owner, "qids": list(qids), "component": component,
            "primary_code": code}


class OpenFindings(unittest.TestCase):
    def test_open_means_one_thing_for_every_kind(self):
        found = [issue("a"), issue("b"), issue("c", owner="agent-skill"), issue("d", owner="package-skill"),
                 issue("p", component="performance", code="SLOW-QUERY"),
                 issue("nb", component="performance", code="TABLE-NOT-BUILT"), issue("x")]
        events = found + [{"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"}
                          for e in found if e["issue_id"] != "x"]
        events.append({"kind": "issue_status", "issue_id": "b", "status": "fixed"})
        # The latest status decides; a finding with none is not open.
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events)], ["a", "d", "p"])
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events, kind="quality")], ["a", "d"])
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events, kind="performance")], ["p"])

    def test_a_cluster_that_is_not_the_root_cause_is_not_acted_on(self):
        # Before: diagnose wrote `contributing` or `unfalsified` as the first
        # word of `evidence`, and nothing read it.
        found = [issue("a"), {**issue("c"), "standing": "contributing"},
                 {**issue("u"), "standing": "unfalsified"}, {**issue("p"), "standing": "primary"},
                 {**issue("w"), "standing": "maybe"}]
        events = found + [{"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"} for e in found]
        self.assertEqual([e["issue_id"] for e in pr.open_findings(events)], ["a", "p", "w"])


class Leaks(unittest.TestCase):
    """What an edit's diff says of the set's goldens, as the conductor may see it (propose_rules.leaks)."""
    QUERY = "run: orders -> { where: status != 'Returned' aggregate: net is sale_price.sum() }"
    GOLDEN = {"kind": "scalar", "value": {"n": 464861.37}, "canonicalQuery": QUERY,
              "rubric": "Accept $440,000-$450,000 (the realised basis). Reject $512,300."}

    def leaks(self, line):
        with tempfile.TemporaryDirectory() as d:
            (pathlib.Path(d) / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (
                {"qid": "q1", "question": "net sales?", "golden": self.GOLDEN},
                {"qid": "h1", "question": "Held?", "split": "holdout",
                 "golden": {"kind": "scalar", "status": "verified", "value": {"n": 731942}}})))
            return pr.leaks("+  " + line + "\n", pathlib.Path(d))

    def test_a_value_a_figure_the_rubric_accepts_and_a_golden_query_are_leaks(self):
        for line, kind in (("#(doc) Net sales, about 464,861 last year", "value"),
                           ("#(doc) Realised net sales were about 445K", "value"), ("// " + self.QUERY, "query")):
            self.assertIn(("q1", kind), [(x["qid"], x["kind"]) for x in self.leaks(line)], line)
        self.assertEqual(self.leaks("#(doc) Net sales. Excludes returned lines."), [])

    def test_a_held_out_answer_is_reported_without_its_case_or_figure(self):
        line = "#(doc) Orders were about 732K last year"
        [leak] = self.leaks(line)
        self.assertEqual(leak, {**pr.HELD_OUT_LEAK, "line": line})
        # Nothing from the held-out record, and not which figure of the edit's own line matched it.
        self.assertIsNone(leak["found"])
        for secret in ("h1", "731942", "731,942"):
            self.assertNotIn(secret, json.dumps(leak))
        self.assertEqual(pr.leak_said(leak), f"an edit states a held-out answer in the line {line!r}: take the "
                                             "figures in that line out")


class CheckCandidate(unittest.TestCase):
    SPLITS = {"q1": "dev", "q2": "dev", "h": "holdout"}

    def check(self, **kw):
        base = {"targets": ["q1"], "splits": self.SPLITS, "findings": [issue("a")], "diff": None}
        return [(r["check"], r["passable"], r["qid"]) for r in pr.check_candidate(**{**base, **kw})]

    def test_a_clean_candidate_passes(self):
        self.assertEqual(self.check(), [])

    def test_a_held_out_target_is_refused_outright(self):
        self.assertEqual(self.check(targets=["h"]), [("not_working", False, "h")])
        self.assertEqual(pr.not_working(["x"], {}), [])  # a set with no cases file

    def test_a_target_another_owner_holds_can_be_kept_only_with_a_reason(self):
        self.assertEqual(self.check(findings=[issue("a", owner="agent-skill")]), [("not_actionable", True, "q1")])
        # Never diagnosed: the owner check cannot run; the caller says so.
        self.assertEqual(self.check(findings=None), [])

    def test_a_question_of_an_open_search_finding_search_can_test_is_a_target(self):
        # In no answer finding, it used to need --target-ok and --why.
        self.assertEqual(self.check(targets=["q2"]), [("not_actionable", True, "q2")])
        self.assertEqual(self.check(targets=["q2"], search_findings=[{"cause": "no_trace", "qids": ["q2"]}]), [])
        # A search finding search cannot test does not count.
        self.assertEqual(self.check(targets=["q2"], search_findings=[{"cause": "never_asked", "owner": "agent-skill", "qids": ["q2"]}]),
                         [("not_actionable", True, "q2")])

    def test_a_leak_and_a_repeat_are_read_from_the_diff(self):
        diff = "+++ b/m.malloy\n@@ -1 +1,2 @@\n+// 48213\n"
        working = {"qid": "q1", "kind": "value", "found": "48213", "line": "// 48213"}
        held = {**pr.HELD_OUT_LEAK, "line": "// 48213"}
        got = pr.check_candidate(targets=["q1"], splits=self.SPLITS, findings=[issue("a")], diff=diff,
                                 leaks_of=lambda d: [working, held],
                                 rejected=[{"outcome": "dropped", "patchSha": pr.attempts.patch_sha(diff),
                                            "at": "2026-12-01", "what": "same line"}])
        self.assertEqual([(r["check"], r["passable"]) for r in got],
                         [("leaked_golden", True), ("leaked_golden", False), ("repeated_edit", True)])
        self.assertEqual(got[1]["said"], "an edit states a held-out answer in the line '// 48213': take the "
                                         "figures in that line out.")
        self.assertNotIn("h", got[1]["said"].split())

    def test_a_key_read_voids_it(self):
        got = pr.check_candidate(targets=["q1"], splits=self.SPLITS, findings=[issue("a")], diff=None,
                                 golden_read=lambda: [{"agent": "conductor", "file": "/x/t.jsonl", "line": 9}])
        self.assertEqual([(r["check"], r["passable"]) for r in got], [("golden_read", False)])
        self.assertIn("conductor, t.jsonl line 9", got[0]["said"])

    def test_r_candidate_asks_this_rule(self):
        record = (SCRIPTS / "record.py").read_text()
        self.assertIn("propose_rules.check_candidate(", record)
        self.assertIn("propose_rules.golden_reads(", record)
        self.assertNotIn("golden_audit.audit(", record)


class OnlyDescriptions(unittest.TestCase):
    """What only_describes calls a change to nothing but descriptions, read from the model's text."""
    BASE = "source: s is t extend {\n  #(doc) Old.\n  dimension: a is x\n  measure: n is count() { where: b = 'x -- y' }\n}\n"

    def only(self, after, path="m.malloy", before=None):
        return pr.only_describes([(path, before or self.BASE, after)])

    def test_docs_and_comments_are_descriptions(self):
        b = self.BASE
        for after in (b.replace("Old.", "New // words 'and' more"), b.replace("  #(doc) Old.\n", ""),
                      "##(doc) The file.\n// why\n" + b, b.replace("#(doc) Old.", '#" Old.'),
                      b.replace("  #(doc) Old.\n", "  #|(doc)\n  where: a = 1, it's\n  |#\n"),
                      "/* as\n written */\n" + b, "/* why */\n" + b):
            self.assertTrue(self.only(after), after)
        self.assertTrue(self.only("new words", "skills/a/SKILL.md", "old words"))
        self.assertTrue(pr.only_describes([("skills/new.md", None, "x")]))

    def test_anything_else_is_more_than_a_description(self):
        b = self.BASE
        for after in (b.replace("a is x", "a is y"), b.replace("'x -- y'", "'x -- z'"), b.replace("n is", "m is"),
                      b.replace("#(doc) Old.", "#(doc) Old.\n  #(index_values)"), "##! experimental.x\n" + b,
                      b.replace("  dimension", "  # hidden\n  dimension"), b.replace("  dimension", "  // dimension"),
                      b.replace("  #(doc) Old.\n", "  #|(authorize)\n  a\n  |#\n")):
            self.assertFalse(self.only(after), after)
        for before, after in (
                # A block doc opened after code, whose lines hold a filter.
                ("s is t extend {\n dimension: a is x #|(doc)\n old\n |#\n}\n",
                 "s is t extend {\n dimension: a is x\n where: a = 1\n #|(doc)\n old\n |#\n}\n"),
                ("s is t extend { dimension: a is x\n}\n",
                 "s is t extend { dimension: a is x #|(doc)\n |#\n where: a = 1\n}\n"),
                # `--` in a string of more than one line is text of the string.
                ("dimension: a is f'''\n-- one\n'''\n", "dimension: a is f'''\n-- two\n'''\n"),
                ('s is d.sql("""\n-- one\n""")\n', 's is d.sql("""\n-- two\n""")\n'),
                # An escaped backtick leaves the reader unsure where the name ends.
                ("dimension: `a\\`b` is x\n-- one\n", "dimension: `a\\`b` is x\n-- two\n"),
                # A quote of three in a plain string, then a real one.
                ("a is \"'''\"\nb is f'''\n-- one\n'''\n", "a is \"'''\"\nb is f'''\n-- two\n'''\n"),
                ("#|(doc)\nwords\n", "#|(doc)\nother\n"), ("#|(doc) a |#\nx\n|#\n", "#|(doc) a |#\ny\n|#\n"), (b, b + "/* open\n")):
            self.assertFalse(self.only(after, before=before), after)
        sql = 's is d.sql("""select 1\n  , \'a\n b\' as label\n""")\n'
        for was, now in (("\n b", "\n  b"), ("select 1\n", "select 1 \n"), ("label\n", "label\n "), ("\n b", "\r\n b")):
            self.assertFalse(self.only(sql.replace(was, now), before=sql), repr(now))
        self.assertTrue(self.only("// why\n" + sql, before=sql))
        block = "source: s is t extend {\n  #|(doc)\n  old\n%s|#\n  where: a = 1\n  |#\n}\n"
        self.assertTrue(self.only((block % "  ").replace("old", "new").replace("\n  where: a = 1\n  |#", ""),
                                  before=(block % "  ").replace("\n  where: a = 1\n  |#", "")))
        for at in ("", "    ", "\t"):   # Malloy reads on to a closing mark at the opening one's indent
            self.assertFalse(self.only((block % at).replace("old", "new"), before=block % at), repr(at))
        for c in ("\x0b", "\x0c", "\x1c", "\x85", "\u2028", "\u2029", "\r"):
            self.assertFalse(self.only(b.replace("Old.", f"New.{c}where: a = 1")), repr(c))
        self.assertTrue(self.only(b.replace("Old.", "New.").replace("\n", "\r\n"), before=b.replace("\n", "\r\n")))
        nested = 's is d.sql("""\nselect * from %{ d.sql("""\n-- one\n""") }\n""")\n'
        self.assertFalse(self.only(nested.replace("one", "two"), before=nested))
        for text in ('s is d.sql("""\nselect -- one\n""")\n', "b is f'''${a} x'''\n"):
            self.assertTrue(self.only(text + "#(doc) new\nsource: q is t\n", before=text + "source: q is t\n"), text)
        self.assertFalse(self.only('{"a": 2}', "publisher.json", '{"a": 1}'))
        self.assertFalse(pr.only_describes([("new.malloy", None, "source: q is t\n")]))
        self.assertFalse(pr.only_describes([]), "no change read is not a description")

if __name__ == "__main__":
    unittest.main()


class LatencyAims(unittest.TestCase):
    """The owner's ruling L2: a latency candidate names the queries it is meant to make faster."""

    def test_named_queries_must_be_in_the_workload_and_else_the_option_names_them(self):
        aims = pr.latency_aims
        self.assertEqual(aims(["w1", "w0"], ["w2"], {"w0", "w1", "w2"}), (["w0", "w1"], None))
        self.assertEqual(aims([], ["w2", "w0"], {"w0", "w1", "w2"}), (["w0", "w2"], None))
        got, said = aims(["w9"], ["w0"], {"w0"})
        self.assertEqual(got, [])
        self.assertIn("w9 is not a query of the baseline replay", said)
        got, said = aims([], [], {"w0"})
        self.assertEqual(got, [])
        self.assertIn("names no query it is meant to make faster", said)
        # With no workload to read, named queries are taken as named.
        self.assertEqual(aims(["w9"], [], None), (["w9"], None))


class OptionMatch(unittest.TestCase):
    """A latency candidate's edit declares the tables the option it names was
    costed on (simulate.declared_tables before and after the edit)."""

    NONE = {"materialized": {}, "rollups": [], "extracts": [], "results": []}

    def after(self, **kw):
        return {**self.NONE, **kw}

    def test_the_tables_the_option_costed_pass(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month,region"}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(rollups=[("orders", ("month", "region"))])), [])
        opt = {"option": "o2", "kind": "materialized", "source": "orders", "grain": ""}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"orders": ""})), [])

    def test_another_grain_source_or_kind_is_named(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month,region"}
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(rollups=[("orders", ("month",))])),
                         ["the option fastest costs a rollup of orders at grain month,region, which the edit "
                          "does not declare",
                          "the edit declares a rollup of orders at grain month, which the option fastest did not cost"])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"orders": ""},
                                                                         rollups=[("orders", ("month", "region"))])),
                         ["the edit declares a stored copy of orders, which the option fastest did not cost"])

    def test_a_table_the_model_already_had_is_not_the_edit(self):
        opt = {"option": "fastest", "kind": "rollup", "source": "orders", "grain": "month"}
        before = self.after(rollups=[("items", ("day",))])
        after = self.after(rollups=[("items", ("day",)), ("orders", ("month",))])
        self.assertEqual(pr.option_mismatch(opt, before, after), [])

    def test_a_mixed_option_is_checked_by_what_its_row_can_pair(self):
        opt = {"option": "mix", "kind": "materialized,rollup", "source": "items,orders", "grain": "month"}
        after = self.after(materialized={"items": ""}, rollups=[("orders", ("month",))])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, after), [])
        self.assertEqual(pr.option_mismatch(opt, self.NONE, self.after(materialized={"users": ""},
                                                                         rollups=[("orders", ("month",))])),
                         ["the edit declares a stored copy of users, which the option mix did not cost"])


class KindsOfEdit(unittest.TestCase):
    def test_the_conventions_an_edit_attests_are_read_back_from_its_attested_source(self):
        conventions = [{"id": "season", "source": {"by": "the science lead", "when": "2026-12-01"}},
                       {"id": "season:winter", "source": {"document": "handbook.md", "when": "2026-12-01"}},
                       {"id": "species", "source": {"by": "the science lead", "when": "2026-12-01"}}]
        src, why, _ = pr.attested_sources("define", ["species", "the finance handbook, section 3"], conventions)
        self.assertIsNone(why)
        self.assertEqual(pr.attested_conventions(src, conventions), ["species"])
        # Two of them, and an id that is the start of another.
        src, _, _ = pr.attested_sources("define", ["season:winter,species"], conventions)
        self.assertEqual(pr.attested_conventions(src, conventions), ["season:winter", "species"])
        # A person or a document in words attests no convention of the set; nor does nothing.
        self.assertEqual(pr.attested_conventions("the finance handbook, section 3", conventions), [])
        self.assertEqual(pr.attested_conventions("", conventions), [])
        self.assertEqual(pr.attested_conventions(None, conventions), [])
        # An edit of a kind that needs no source keeps what it named as said: the id alone.
        self.assertEqual(pr.attested_conventions(pr.attested_sources("describe", ["species"], conventions)[0],
                                                 conventions), ["species"])

    def test_only_a_define_edit_needs_an_attested_source(self):
        names = [x["name"] for x in pr.KINDS_OF_EDIT.values()]
        self.assertEqual(names, ["describe", "structure", "define", "curate", "index"])
        self.assertEqual(pr.NEEDS_ATTESTED_SOURCE, ("define",))

    def test_every_edit_states_one_of_the_kinds(self):
        self.assertEqual(pr.edit_kind(" Define "), ("define", None))
        self.assertIn("every edit states its kind", pr.edit_kind("")[1])
        self.assertIn("expected one of describe", pr.edit_kind("rename")[1])
        self.assertTrue(set(pr.EDIT_CHECKS) <= {x["name"] for x in pr.KINDS_OF_EDIT.values()})
        self.assertTrue({c for cs in pr.EDIT_CHECKS.values() for c in cs} <= set(pr.EDIT_CHECK_WORDS))

    def test_a_define_edit_names_who_says_the_business_means_it(self):
        conventions = [{"id": "summer", "source": {"document": "as-received/questions.md", "when": "2026-09-21"}},
                       {"id": "customer", "source": {}}]
        self.assertEqual(pr.attested_source("describe", "", conventions), ("", None))
        self.assertIn("names no attested source", pr.attested_source("define", "  ", conventions)[1])
        self.assertEqual(pr.attested_source("define", "summer", conventions),
                         ("the set's convention summer: as-received/questions.md, 2026-09-21", None))
        # A convention that itself names nobody attests nothing; nor does a word that names nobody.
        self.assertIn("names no source of its own", pr.attested_source("define", "customer", conventions)[1])
        self.assertIn("names neither", pr.attested_source("define", "me", conventions)[1])
        self.assertEqual(pr.attested_source("define", "the finance handbook, section 3", [])[1], None)


class ProposedDefinitions(unittest.TestCase):
    TERM = {"term": "active user", "qids": ["q1"]}

    def proposal(self, evidence, **more):
        return pr.proposal({"term": "active user", "rule": "seen in 90 days", "evidence": evidence,
                            "edit": [{"file": "m.malloy"}], **more}, self.TERM,
                           docs={"guide.md": "An active  user was\nseen in 90 days."}, queries=["w1"], fields=["s.seen"])

    def test_an_unattended_define_edit_rests_on_conventions_alone(self):
        conventions = [{"id": "summer", "source": {"document": "questions.md; page 2"}},
                       {"id": "sales", "term": "Best", "source": {"by": "the owner"}}, {"id": "bare", "term": "best"},
                       {"id": "fiscal", "term": "fiscal year", "source": {"by": "the owner"}}]
        # One the question's golden cites, and one of the term nobody defines.
        goldens = [None, {"definitions": [{"term": "summer months", "source": "attested", "convention": "summer"},
                                          {"term": "best", "source": "nobody"}]}]
        kept = pr.attested_sources("define", ["summer", "sales"], conventions)[0]
        self.assertIsNone(pr.unattended_define("define", kept, conventions, goldens=goldens))
        other = pr.attested_sources("define", ["fiscal"], conventions)[0]
        for source in ("", "the finance handbook", kept + "; the finance handbook", "bare", None, other,
                       f"{kept}; {other}"):
            got = pr.unattended_define("define", source, conventions, goldens=goldens)
            self.assertEqual((got["check"], got["passable"]), ("source_missing", False), source)
            self.assertIn("R definitions", got["fix"])
        self.assertIsNone(pr.unattended_define("describe", "", conventions, goldens=goldens))
        # A new field for a question that rests on such a term defines it, whatever its author calls the edit.
        for kind in ("structure", "describe", "curate", "index", None):
            got = pr.unattended_define(kind, "fiscal", conventions, goldens=goldens, new_field=True)
            self.assertIn("says what the term means", got["said"])
            self.assertIsNone(pr.unattended_define(kind, "sales; summer", conventions, goldens=goldens, new_field=True))
            self.assertIsNone(pr.unattended_define(kind, "", conventions, goldens=[{"value": 1}], new_field=True))

    def test_a_diagnosis_that_gives_a_missing_definition_counts_as_the_golden_saying_so(self):
        diff = "diff --git a/m.malloy b/m.malloy\n+  measure: best_seller is max(x)\n"
        sales = [{"id": "sales", "term": "best seller", "source": {"by": "the owner"}}]
        held = lambda f, source="", kind="structure": pr.unattended_define(  # noqa: E731
            kind, pr.attested_source(kind, source, sales)[0], sales, new_field=True, goldens=[{"authority": "data", "value": 3}],
            findings=[{"qids": ["q1"], **f}])
        for code in (pr.MISSING_DEFINITION, pr.UNDEFINED_TERM):
            self.assertEqual(held({"primary_code": code, "subject": "best seller"})["passable"], False, code)
            self.assertEqual(held({"primary_code": code})["passable"], False, "a finding that names no term")
            self.assertIsNone(held({"primary_code": code, "subject": "orders:best_seller"}, "sales", "define"))
        self.assertIsNone(held({"primary_code": "WRONG-FIELD", "subject": "best seller"}))
        # One a kept edit closed is no cause any more.
        self.assertIsNone(pr.unattended_define("structure", "", sales, new_field=True, fixed=["q1"], findings=[
            {"primary_code": pr.MISSING_DEFINITION, "subject": "best seller", "qids": ["q1"]}]))

    def test_an_edit_adds_a_field_when_it_names_one_it_does_not_take_away(self):
        for lines, adds in (("+  dimension: best is a > 3", True), ("+  dimension:\n+    ok is a\n+    b\n+      is 2", True),
                            ("-  measure: n is count()\n+  measure: n is count(id)", False),
                            ("+  #(doc) best is the top one\n+  // so x is y", False), ("+  where: a is not null", False),
                            ("-  measure: n is count()\n+  measure: m is count()", True), ("", False)):
            self.assertEqual(pr.adds_field("diff --git a/m.malloy b/m.malloy\n--- a/m.malloy\n+++ b/m.malloy\n" + lines),
                             adds, lines)
        self.assertFalse(pr.adds_field("diff --git a/guide.md b/guide.md\n+best is the top one\n"))
        self.assertTrue(pr.adds_field(None))   # nobody could read the edit

    def test_the_terms_nobody_defined(self):
        nobody = lambda t: {"definitions": [{"term": t, "source": "nobody"}]}  # noqa: E731
        cases = [{"qid": "q1", "split": "dev", "golden": nobody("Active user")},
                 {"qid": "q2", "split": "dev", "golden": nobody("summer")}, {"qid": "q3", "split": "dev"},
                 {"qid": "h1", "split": "holdout", "golden": nobody("held term")}]
        findings = [{**issue("i1", qids=("q3", "h1"), code="UNDEFINED-TERM"), "subject": "active user"},
                    {**issue("i2", qids=("h1",), code="UNDEFINED-TERM"), "subject": "held too"},
                    {**issue("i3", qids=("q3",)), "subject": "orders:net_sales"},
                    {**issue("i4", qids=("q3",), code="AMBIGUOUS"), "subject": "date"}]
        conventions = [{"id": "s", "term": "Summer"}]
        self.assertEqual(pr.undefined_terms(cases, findings, conventions),
                         [{"term": "Active user", "qids": ["q1", "q3"]}, {"term": "net sales", "qids": ["q3"]}])
        # A kept edit that aimed at the missing definition's question closed it; the undefined term stays.
        self.assertEqual([t["term"] for t in pr.undefined_terms(cases, findings, conventions, ["q3"])], ["Active user"])

    def test_a_term_a_convention_or_a_kept_define_edit_settles_is_not_asked_about_again(self):
        """A real run asked a person about "customer" and "summer": both conventions of the set, and both
        written into the model by the edit it had just kept."""
        cases = [{"qid": "q1", "split": "dev"}, {"qid": "q2", "split": "dev"},
                 {"qid": "q3", "split": "dev", "golden": {"definitions": [{"term": "best", "source": "nobody"}]}}]
        lacks = lambda term, *qids: {**issue("i", qids=qids, code="UNDEFINED-TERM"), "subject": term}  # noqa: E731
        asked = lambda findings, *more, **kw: [t["term"] for t in pr.undefined_terms(cases, findings, *more, **kw)]  # noqa: E731
        customer, summer = lacks("customer, on customers", "q1"), lacks("summer (sales season dates), on order_items", "q2")
        # The judge names a term as "term, on source": the convention's term is the part before the source.
        self.assertEqual(asked([customer, lacks("customer, new, on customers", "q1")], [{"id": "c", "term": "customer"}]),
                         ["best", "customer, new"])
        self.assertEqual(asked([summer], [{"id": "summer", "term": "summer"}]), ["best"])  # its note is no other term
        # A kept define edit settles the term it defined: the one missing definition found on its questions.
        missing = lambda term, q="q2": {**issue("i", qids=[q], code="MISSING"), "subject": term}  # noqa: E731
        loyal, all_q2 = lacks("loyal customer, on orders", "q2"), {"fixed": ["q2"], "defined": [["q2"]]}
        self.assertEqual(asked([missing("term: summer (season window)"), summer, loyal], **all_q2),
                         ["best", "loyal customer"])
        # Two were missing there, or none was found: nothing says which it wrote, so each is asked about.
        self.assertEqual(asked([missing("summer"), missing("loyal customer"), summer, loyal], **all_q2),
                         ["best", "summer (sales season dates)", "loyal customer"])
        self.assertEqual(asked([summer, loyal], **all_q2), ["best", "summer (sales season dates)", "loyal customer"])
        # A golden that says nobody defined its term still stands.
        self.assertEqual(asked([], fixed=["q3"], defined=[["q3"]]), ["best"])

    def test_evidence_that_is_not_there_defines_nothing(self):
        real = {"kind": "docs", "where": "guide.md", "says": "active user was seen in 90 days"}
        data = {"kind": "data", "where": "run: s", "says": "most are recent"}
        got = self.proposal([data, real])
        self.assertEqual(([e["kind"] for e in got["evidence"]], got["weak"]), (["docs", "data"], False))
        self.assertTrue(self.proposal([data])["weak"])
        for bad in ({**real, "says": "active means paid"}, {**real, "where": "other.md"},
                    {"kind": "query", "where": "w9", "says": "x"}, {"kind": "field", "where": "s.gone", "says": "x"},
                    {"kind": "hunch", "where": "x", "says": "x"}):
            got = self.proposal([bad])
            self.assertIn("question", got, bad)
            self.assertNotIn("edit", got)

    def test_a_definition_only_adds_a_documented_field(self):
        files = {"m.malloy": "source: s\n}\n", "guide.md": "}\n"}
        edit = lambda new, old="}\n", file="m.malloy": pr.definition_edit(  # noqa: E731
            [{"file": file, "old": old, "new": new}], files)
        good = "#(doc) seen in 90 days\ndimension: a is 1\n}\n"
        self.assertEqual(edit(good), ({"m.malloy": "source: s\n" + good}, None))
        for got, why in ((edit("#(doc) x\n"), "only adds"), (edit("dimension: a\n}\n"), "no #(doc)"),
                         (edit(good, old="gone"), "exactly once"), (edit(good, file="guide.md"), "no model file"),
                         (pr.definition_edit([], files), "no edit")):
            self.assertEqual(got[0], {})
            self.assertIn(why, got[1])
        a, b, v = ({"source": "s", "name": n, "kind": k} for n, k in (("a", "dimension"), ("b", "measure"), ("v", "view")))
        self.assertEqual(pr.new_definition_fields([a], [a, b]), ([b], None))
        for before, after, why in (([a], [a, b, v], "adds a view"), ([a], [b], "took a field away"),
                                   ([a], [a], "no dimension or measure"), ([a], None, "could not be read")):
            self.assertIn(why, pr.new_definition_fields(before, after)[1])

    def test_a_definition_cannot_change_what_the_model_already_answers(self):
        """An added source-level `where:` kept every line and every field, and changed every measure's rows."""
        body = ("source: s is d.table('t') extend {\n  where: ok\n  #(doc) all\n  measure: n is count()\n"
                "  dimension: a is x\n    b is y\n}\n")
        doc, add = "\n  #(doc) paid: seen in 90 days", "\n  measure: paid is count() { where: status = 'paid' }"

        block = {"m.malloy": body.replace("#(doc) all", "#|(doc) all\n  of them\n  |#")}
        self.assertIn("description", pr.definition_edit([{"file": "m.malloy", "old": "  measure: n is", "new":
                                                          doc.lstrip("\n") + add + "\n  measure: n is"}], block)[1])

        def edit(after, text):
            return pr.definition_edit([{"file": "m.malloy", "old": after, "new": after + text}], {"m.malloy": body})
        for after, text in (("extend {", doc + add), ("  measure: n is count()", doc + add),
                            ("extend {", doc + "\n  public dimension: is_paid is status = 'where: } {'  // where: no"),
                            ("extend {", doc + add + "\n  # percent\n  dimension: `r` is 1")):
            self.assertIsNone(edit(after, text)[1], text)
        for after, text, why in (
                ("extend {", doc + "\n  where: status = 'paid'" + add, "`where:`"),
                ("extend {", doc + add + "\n  where: status = 'paid'", "`where:`"),
                ("extend {", doc + add + "\n  join_one: u with id", "`join_one:`"),
                ("extend {", doc + add + "\n  except: x", "`except:`"),
                ("extend {", doc + add + "\n}\nsource: z is s extend {", "bracket"),
                ("extend {", doc + "\n  is_paid is true", "dimension:"),
                ("measure: n is count()", " { where: x = 1 }" + doc + add, "lines of its own"),
                ("measure: n is count(", ")" + doc + "\n  measure: p is count(", "lines of its own"),
                ("extend {", doc + add + "\n  #(doc) left over", "description"),
                ("extend {", "\n  ##! experimental" + doc + add, "`##`"),
                ("  #(doc) all\n", doc.lstrip("\n") + add + "\n", "description"),
                ("dimension: a is x\n", "  #(doc) p\n  measure: p is count()\n", "middle"),
                ("measure: n is count", doc + add, "lines of its own"),
                # A comment, a description or a word on the same line takes in, or loses, the model's own.
                ("source: s is d.table('t') ", doc + add + " // paid", "lines of its own"), ("source: s is", doc + add + " # percent", "lines of its own"),
                ("extend {", doc + add + "\n  /*", "start with"),
                ("extend {", doc + "\n  dimension: q is d ~ r'\\' where: ok //'", "escaped quote"),
                ("extend {", doc + add + "# x\n  where: status = 'void'", "`where:`"),
                ("extend {", doc + add.replace("measure", "MEASURE") + "\n  WHERE: ok", "`WHERE:`")):
            with self.subTest(text=text, after=after):
                got, said = edit(after, text)
                self.assertEqual(got, {})
                self.assertIn(why, said)


DIFF_GUIDE = "diff --git a/skills/guide/SKILL.md b/skills/guide/SKILL.md\n@@ -1 +1,2 @@\n+Sales means net sales.\n"
DIFF_MODEL = "diff --git a/storefront.malloy b/storefront.malloy\n@@ -1 +1,2 @@\n+#(doc) Sales means net sales.\n"


class EditChecks(unittest.TestCase):
    def checks(self, got):
        return [(r["check"], r["passable"]) for r in got]

    def test_a_kind_with_no_check_of_its_own_passes(self):
        self.assertEqual(pr.edit_refusals("describe", diff=DIFF_GUIDE, compile_errors=["x"],
                                          workload={"queries": 2, "failed": [{"qid": "a", "why": "b"}]}), [])

    def test_a_definition_belongs_in_the_model_not_only_in_a_guide(self):
        self.assertEqual(self.checks(pr.edit_refusals("define", diff=DIFF_GUIDE)), [("define_outside_model", True)])
        self.assertEqual(pr.edit_refusals("define", diff=DIFF_MODEL + DIFF_GUIDE), [])
        self.assertEqual(pr.edit_refusals("define", diff=""), [])

    def test_a_curate_edit_must_compile_and_keep_the_workload_working(self):
        ok = {"queries": 3, "failed": [], "missing": None}
        self.assertEqual(pr.edit_refusals("curate", compile_errors=[], workload=ok), [])
        got = pr.edit_refusals("curate", compile_errors=["a.malloy:3: 'cost' is not defined"], workload=ok)
        self.assertEqual(self.checks(got), [("curate_compile", False)])
        self.assertIn("'cost' is not defined", got[0]["said"])
        got = pr.edit_refusals("curate", compile_errors=[], workload={
            "queries": 3, "failed": [{"qid": "wl-1", "why": "compile error: no field raw_ts"}]})
        self.assertEqual(self.checks(got), [("curate_workload", True)])
        self.assertIn("1 of 3 queries people ran no longer work", got[0]["said"])
        # No workload to check is said, and asks for a reason: it is not a pass.
        got = pr.edit_refusals("curate", compile_errors=[], workload={"queries": 0, "failed": [],
                                                                       "missing": "the set keeps no workload.jsonl"})
        self.assertEqual(self.checks(got), [("curate_workload", True)])

    def test_the_signoff_setting_never_changes_during_a_run(self):
        person, agent = {"by": "person", "turnedOnBy": ""}, {"by": "review_agent", "turnedOnBy": "ana"}
        self.assertIsNone(pr.signoff_changed(person, dict(person)))
        self.assertIsNone(pr.signoff_changed(None, agent))
        said = pr.signoff_changed(person, agent)
        self.assertIn("it was person; it is now review_agent, turned on by ana", said)
        self.assertEqual(self.checks(pr.edit_refusals("describe", signoff=said)), [("signoff_changed", False)])

    def test_a_source_is_named_or_the_edit_is_flagged(self):
        self.assertTrue(pr.unattested("define", ""))
        self.assertFalse(pr.unattested("define", "the finance handbook"))
        self.assertFalse(pr.unattested("describe", ""))

    def test_an_edit_that_changed_the_models_fields_is_sent_the_searches_already_sent(self):
        """Paid run 7, item 1: a define edit added a field no stored search returned, and both paid tries
        failed for it. Whether the search check runs is decided from the fields, and from the kind
        only when the fields were never stored. Nobody passes a flag."""
        self.assertEqual(pr.search_reach("describe", True)[0], True)
        self.assertEqual(pr.search_reach("define", False)[0], False)
        self.assertEqual([pr.search_reach(k, None)[0] for k in ("describe", "index", "structure", "define", "curate")],
                         [False, False, True, True, True])
        self.assertIn("changed none of the model's fields", pr.search_reach("describe", False)[1])
        self.assertIn("A guide or a convention is tested by the answer run", pr.search_reach("describe", None)[1])

    def test_a_route_the_stored_searches_do_not_reach_stops_the_edit_unless_a_reason_passes_it(self):
        summer = {"qid": "summer", "status": "never", "missing": ["dimension:order_items:is_summer_season"],
                  "searched": ["total sales revenue", "order date"]}
        others = [{"qid": "customers", "status": "first_search", "missing": [], "searched": ["customer count"]},
                  {"qid": "listed", "status": "listing", "missing": [], "searched": ["customer count"]},
                  {"qid": "best", "status": "no_route", "missing": [], "searched": ["best customers"]},
                  {"qid": "late", "status": "undecided", "missing": [], "searched": []}]
        self.assertEqual(pr.unreached([summer, *others]),
                         [{**{k: summer[k] for k in ("qid", "missing", "searched")}, "tries": 1, "of": 1}])
        self.assertIsNone(pr.reach_refusal(others))
        r = pr.reach_refusal([summer, *others])
        self.assertEqual((r["check"], r["passable"], r["qid"]), (pr.SEARCH_REACH_GATE, True, "summer"))
        # It names the question, the field and the searches, and the fix names what moves search.
        self.assertIn('summer: dimension:order_items:is_summer_season did not come back, and no description that '
                      'came back names it, for the searches "total sales revenue", "order date"', r["said"])
        # Paid run 7 as it was: each stored try is read on its own. One base try had searched for a season
        # and reached the new field; the other had not. Its description named total_sales, and the customer
        # count's description named the new measure: a name in a description that came back is within reach.
        season = "dimension:order_items:is_summer_season"
        total, delivered = "measure:order_items:total_sales", "measure:order_items:delivered_customer_count"
        run7 = [{"qid": "summer", "tries": [
                    {"status": "never", "missing": [total], "named": [total],
                     "searched": ["total sales revenue", "order date", "season"]},
                    {"status": "never", "missing": [season, total], "named": [total],
                     "searched": ["total sales revenue", "order date"]}]},
                {"qid": "customers", "tries": [
                    {"status": "never", "missing": [delivered], "named": [delivered], "searched": ["customer count"]},
                    {"status": "never", "missing": [delivered], "named": [delivered], "searched": ["customer count"]}]}]
        self.assertEqual(pr.unreached(run7), [{"qid": "summer", "missing": [season], "tries": 1, "of": 2,
                                               "searched": ["total sales revenue", "order date"]}])
        self.assertIn('summer: dimension:order_items:is_summer_season did not come back, and no description that '
                      'came back names it, for the searches "total sales revenue", "order date" (1 of the 2 stored '
                      'tries)', pr.reach_refusal(run7)["said"])
        self.assertNotIn("customers", pr.reach_refusal(run7)["said"])
        # Paid run 8, sent the scope the answerers sent: the new field came back, and `total_sales` did not,
        # as it had not for the same searches on the base. Every paid try was right. The edit is held to
        # what it changed: an old field out of reach before it stops nothing.
        run8 = [{"qid": "summer", "tries": [
            {"status": "never", "missing": [total], "named": [], "unchanged": [total],
             "searched": ["total sales revenue", "order date"]}] * 2}]
        self.assertEqual(pr.unreached(run8), [])
        self.assertIsNone(pr.reach_refusal(run8))
        # The field the edit added is held, beside an old one that is not.
        probe = [{"qid": "summer", "tries": [
            {"status": "never", "missing": [season, total], "named": [], "unchanged": [total],
             "searched": ["total sales revenue", "order date"]}]}]
        self.assertEqual(pr.unreached(probe), [{"qid": "summer", "missing": [season], "tries": 1, "of": 1,
                                                "searched": ["total sales revenue", "order date"]}])
        self.assertIn("#(doc)", r["fix"])
        self.assertIn("#(index)", r["fix"])
        self.assertIn("search guide", r["fix"])
        # One rule: the kind's checks read the same facts, whatever kind was stated.
        self.assertEqual(self.checks(pr.edit_refusals("describe", reach=[summer])), [(pr.SEARCH_REACH_GATE, True)])
        self.assertEqual(pr.edit_refusals("define", reach=others), [])
        self.assertIn("search_reaches", pr.EDIT_CHECKS["define"])
        self.assertIn("search_reaches", pr.EDIT_CHECKS["structure"])

    def test_an_edit_that_only_took_fields_out_has_no_route_to_write_again(self):
        # A curate edit that publishes fewer sources: the served fields differ, and it added none. Paying
        # the golden agent to write the aimed questions' routes again would buy nothing.
        self.assertEqual(pr.search_reach("curate", True)[0], True)
        ran, why = pr.search_reach("curate", True, only_removed=True)
        self.assertFalse(ran)
        self.assertIn("a curate edit that only took fields out of what the model publishes: it added none", why)
        # With the fields never stored, the kind still says.
        self.assertTrue(pr.search_reach("curate", None)[0])

    def test_a_curate_edit_is_checked_against_the_reports_and_the_data_app(self):
        # What curation can break that a compile does not show (docs/discovery-and-access.md): a report tile
        # over a source the edit took off the surface, and a data app's model file that answers 404.
        ok = {"reports": {"reports": 3, "tiles": 13, "failed": [], "missing": None},
              "apps": {"models": ["data_app.malloy"], "failed": [], "missing": None}}
        self.assertEqual(pr.edit_refusals("curate", **ok), [])
        tile = {"report": "overview.malloy", "tile": "Key figures", "why": "HTTP 404"}
        r, = pr.edit_refusals("curate", reports={**ok["reports"], "failed": [tile]}, apps=ok["apps"])
        self.assertEqual((r["check"], r["passable"]), ("curate_reports", True))
        self.assertIn("1 of 13 tiles of the package's reports no longer load on the curate edit (first: "
                      "overview.malloy, Key figures: HTTP 404)", r["said"])
        r, = pr.edit_refusals("curate", reports=ok["reports"], apps={
            "models": ["data_app.malloy"], "failed": [{"model": "data_app.malloy", "why": "404"}], "missing": None})
        self.assertEqual((r["check"], r["passable"]), ("curate_apps", True))
        # The script cannot tell which model files the app queries: it says so and asks for a reason.
        r, = pr.edit_refusals("curate", reports=ok["reports"], apps={
            "models": [], "failed": [], "missing": "the data app under public/ (3 file(s)) quotes no model file"})
        self.assertEqual((r["check"], r["passable"]), ("curate_apps", True))
        self.assertIn("was not checked against the package's data app", r["said"])
        self.assertIn("--why", r["fix"])
        # Only a curate edit is held to them.
        self.assertEqual(pr.edit_refusals("describe", reports={**ok["reports"], "failed": [tile]}), [])
        self.assertEqual(pr.EDIT_CHECKS["curate"], ("package_compiles", "workload_runs", "reports_load", "apps_query"))

    def test_every_check_of_a_kind_is_named(self):
        got = pr.edit_refusals("curate", compile_errors=["e"], signoff="s", workload={
            "queries": 1, "failed": [{"qid": "q", "why": "w"}]}, reports={
            "tiles": 1, "failed": [{"report": "r", "tile": "t", "why": "w"}]}, apps={
            "models": ["m"], "failed": [{"model": "m", "why": "w"}]}) + pr.edit_refusals("define", diff=DIFF_GUIDE)
        got += pr.edit_refusals("define", reach=[{"qid": "q", "status": "never", "missing": ["dimension:s:f"]}])
        got.append(pr.unattended_define("define", ""))
        self.assertEqual({r["check"] for r in got}, set(pr.KIND_CHECKS))
