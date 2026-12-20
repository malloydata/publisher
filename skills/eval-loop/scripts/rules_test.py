import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import rules  # noqa: E402


class AnsweredBy(unittest.TestCase):
    def test_access_record(self):
        self.assertEqual(rules.answered_by_record({"outcome": "ok"}), "live")
        self.assertEqual(rules.answered_by_record(
            {"outcome": "ok", "path": {"servedBy": {"kind": "rollup"}}}), "rollup")
        self.assertIsNone(rules.answered_by_record({"outcome": "ok", "pathUnavailable": True}))
        self.assertIsNone(rules.answered_by_record({"outcome": "error"}))
        self.assertIsNone(rules.answered_by_record({"outcome": "ok", "path": {}}))

    def test_rest_path(self):
        self.assertIsNone(rules.answered_by_path(None))
        self.assertEqual(rules.answered_by_path({"servedBy": {"kind": "live"}}), "live")



class Percentile(unittest.TestCase):
    def test_interpolates(self):
        self.assertEqual(rules.percentile([1, 2, 3, 4], 0.5), 2.5)
        self.assertEqual(rules.percentile([10], 0.95), 10)
        self.assertIsNone(rules.percentile([None], 0.5))
        self.assertEqual(rules.percentile([None, 3, 1], 1.0), 3)

    def test_weighted(self):
        self.assertEqual(rules.weighted_percentile([(100, 19), (5000, 1)], 0.95), 100)
        self.assertEqual(rules.weighted_percentile([(100, 18), (5000, 2)], 0.95), 5000)
        self.assertIsNone(rules.weighted_percentile([], 0.95))


class Passed(unittest.TestCase):
    def test_one_reading_of_a_verdict(self):
        import flip_table
        self.assertIs(flip_table.passed("match"), True)
        self.assertIs(flip_table.passed("no_match"), False)
        for v in ("near_match", "needs_human", None, "something new", "wrong"):
            self.assertIsNone(flip_table.passed(v))


class RanOn(unittest.TestCase):
    def test_where_a_query_ran_is_the_tier_that_answered_not_whether_a_table_did(self):
        # A rollup and a database copy are tables in the warehouse.
        self.assertEqual(rules.ran_on("rollup"), rules.WAREHOUSE)
        self.assertEqual(rules.ran_on("materialized", "database", ["database"]), rules.WAREHOUSE)
        self.assertEqual(rules.ran_on("live"), rules.WAREHOUSE)
        # An extract, or an older server's storage= table, is in the lake.
        self.assertEqual(rules.ran_on("extract"), rules.LAKE)
        self.assertEqual(rules.ran_on("materialized", "storage"), rules.LAKE)
        self.assertEqual(rules.ran_on("rollup", None, ["extract"]), rules.LAKE)
        self.assertEqual(rules.ran_on("materialized", None, "storage"), rules.LAKE)
        # Unknown stays unknown.
        self.assertIsNone(rules.ran_on(None))


class UnknownIsNotLive(unittest.TestCase):
    def test_simulate_leaves_out_a_query_with_no_answerer(self):
        import json, tempfile, contextlib, io
        import simulate
        d = pathlib.Path(tempfile.mkdtemp())
        rows = [{"qid": "a", "median_ms": 5, "served_by": {"kind": "live"}},
                {"qid": "b", "median_ms": 5, "served_by": {}}]
        (d / "results.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            got = simulate.read_replay(d)
        self.assertEqual([r["qid"] for r in got], ["a"])
        self.assertIn("1 of 2 queries", err.getvalue())




class TableAnnotations(unittest.TestCase):
    MODEL = ("#(materialize)\n"
             "source: usage is bq.table('u') extend {\n"
             "  #(rollup) grain=[\"d\"]\n  measure: total is cost.sum()\n"
             "  view:\n    #@ persist\n    by_d is { group_by: d }\n}\n"
             "// #@ persist\n"
             "#@ persist name=\"q\"\nquery: q is usage -> by_d\n")
    # The same model as written today: `#(materialize)` on the view and the query.
    CURRENT = MODEL.replace("#@ persist\n    by_d", "#(materialize)\n    by_d").replace(
        "#@ persist name=", "#(materialize) name=")

    def test_each_annotation_names_what_it_sits_on(self):
        got = [(a["tag"], a["on"], a["name"]) for a in rules.table_annotations(self.MODEL)]
        self.assertEqual(got, [("#(materialize)", "source", "usage"), ("#(rollup)", "measure", "total"),
                               ("#@ persist", "view", "by_d"), ("#@ persist", "query", "q")])

    def test_an_edit_may_not_add_persist_on_a_source_or_preaggregate(self):
        after = self.CURRENT + ("#@ persist\nsource: old is bq.table('o')\n"
                              "source: s is usage extend {\n  measure:\n    #@ preaggregate\n"
                              "    n is count()\n}\n")
        got = rules.check_annotations(self.CURRENT, after)
        self.assertEqual([(a["tag"], a["name"]) for a in got["added"]],
                         [("#@ persist", "old"), ("#@ preaggregate", "n")])
        self.assertEqual(got["refused"], [
            "`#@ persist` on source `old`: it is retired, and fails the load (`persist-retired`). "
            "Fix: `#(materialize)` in its place.",
            "`#@ preaggregate` on measure `n`: it is retired, and fails the load. "
            "Fix: `#(rollup) grain=[...]`."])
        self.assertEqual(got["legacy"], [])

    def test_an_old_form_the_model_already_had_is_reported_not_refused(self):
        before = "#@ persist\nsource: old is bq.table('o')\n"
        got = rules.check_annotations(before, before + self.CURRENT)
        self.assertEqual(got["refused"], [])
        self.assertEqual(len(got["legacy"]), 1)
        self.assertIn("`#@ persist` on source `old`", got["legacy"][0])

    def test_a_note_is_read_on_the_route_malloy_reads_it_on(self):
        model = ("#|(materialize)\n  name=\"b\"\n|#\nsource: blocked is bq.table('b')\n"
                 "#[materialize]\nsource: bracketed is bq.table('c')\n"
                 "#( materialize )\nsource: spaced is bq.table('d')\n"
                 "#(doc) built with #(materialize) nightly\nsource: prose is bq.table('e')\n"
                 "/*\n#(materialize)\n*/\nsource: commented is bq.table('f')\n"
                 "#@ name=\"t\" persist\nquery: later is blocked -> { select: * }\n"
                 "#@ persist\n#@ -persist\nquery: undone is blocked -> { select: * }\n"
                 "source: m is bq.table('g') extend {\n  #(preaggregate) grain=[\"d\"]\n"
                 "  measure: n is count()\n}\n")
        got = [(a["tag"], a["name"]) for a in rules.table_annotations(model)]
        self.assertEqual(got, [("#(materialize)", "blocked"), ("#(materialize)", "bracketed"),
                               ("#@ persist", "later"), ("#(preaggregate)", "n")])

    def test_preaggregate_spelled_on_its_retired_route_is_refused(self):
        got = rules.check_annotations("", "source: m is bq.table('g') extend {\n"
                                          "  #(preaggregate) grain=[\"d\"]\n  measure: n is count()\n}\n")
        self.assertEqual(got["refused"], [
            "`#(preaggregate)` on measure `n`: it is retired, and fails the load. "
            "Fix: `#(rollup) grain=[...]`."])

    def test_every_preaggregate_spelling_is_retired_and_clears_nothing(self):
        model = ("source: m is bq.table('g') extend {\n  #@ preaggregate grain=[\"d\"]\n"
                 "  #@ -preaggregate\n  measure: n is count()\n  #@ - preaggregate\n"
                 "  measure: k is count()\n}\n")
        got = [(a["tag"], a["line"], a["name"]) for a in rules.table_annotations(model)]
        self.assertEqual(got, [("#@ preaggregate", 2, "n"), ("#@ preaggregate", 3, "n"),
                               ("#@ preaggregate", 5, "k")])
        self.assertEqual(len(rules.check_annotations("", model)["refused"]), 3)

    def test_preaggregate_as_a_value_is_no_key(self):
        model = ("source: s is bq.table('s')\n#@ name=preaggregate tags=[a, preaggregate]\n"
                 "query: q is s -> { select: * }\n#@ x.preaggregate=1\nquery: r is s -> { select: * }\n")
        got = [(a["tag"], a["name"]) for a in rules.table_annotations(model)]
        self.assertEqual(got, [("#@ preaggregate", "r")])

    def test_a_closer_with_trailing_text_ends_the_block(self):
        model = ('#|(materialize)\n  name="t"\n|# // end\nsource: s is bq.table(\'s\')\n'
                 '  #|(materialize)\n  name="u"\n|# not at the column\n  |#\n  source: t is bq.table(\'t\')\n')
        got = [(a["tag"], a["name"], a["payload"]) for a in rules.table_annotations(model)]
        self.assertEqual(got, [("#(materialize)", "s", 'name="t"'),
                               ("#(materialize)", "t", 'name="u"\n|# not at the column')])

    def test_a_setting_added_inside_a_block_note_is_added(self):
        before = '#|(materialize)\n  name="t"\n|#\nsource: s is bq.table(\'s\')\n'
        after = '#|(materialize)\n  name="t"\n  storage="lake"\n|#\nsource: s is bq.table(\'s\')\n'
        got = rules.check_annotations(before, after)
        self.assertEqual([a["tag"] for a in got["added"]], ["#(materialize)"])
        self.assertEqual(len(got["refused"]), 1)
        self.assertIn("`storage=`", got["refused"][0])
        self.assertEqual(rules.check_annotations(after, after)["refused"], [])

    def test_storage_in_doc_prose_is_not_a_setting(self):
        got = rules.check_annotations("", '#(materialize)\n#(doc) we dropped storage="lake"\n'
                                          "source: s is t\n")
        self.assertEqual(got["refused"], [])


class RouteOf(unittest.TestCase):
    def test_the_prefix_is_read_as_malloy_reads_it(self):
        cases = {"# bar_chart": ("", "bar_chart"), "#(doc) a b": ("doc", "a b"),
                 "#[doc] x": ("doc", "x"), "#<doc> x": ("doc", "x"), "#{doc} x": ("doc", "x"),
                 "#|(doc)": ("doc", ""), "##(doc) x": ("doc", "x"), "#@ persist": ("@", "persist"),
                 "#|@ persist": ("@", "persist"), '#" doc': ('"', "doc"),
                 "#(doc)x": (None, ""), "#@persist": (None, ""), "#( doc )": (None, "doc )"),
                 "#word": (None, ""), "#()": (None, ""), "#": ("", "")}
        for text, want in cases.items():
            self.assertEqual(rules.route_of(text), want, text)


if __name__ == "__main__":
    unittest.main()
