import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import rules  # noqa: E402


class Percentile(unittest.TestCase):

    def test_weighted(self):
        self.assertEqual(rules.weighted_percentile([(100, 19), (5000, 1)], 0.95), 100)
        self.assertEqual(rules.weighted_percentile([(100, 18), (5000, 2)], 0.95), 5000)
        self.assertIsNone(rules.weighted_percentile([], 0.95))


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


class TableAnnotations(unittest.TestCase):
    MODEL = ("#(materialize)\n"
             "source: usage is bq.table('u') extend {\n"
             "  #(rollup) grain=[\"d\"]\n  measure: total is cost.sum()\n"
             "  view:\n    #@ persist\n    by_d is { group_by: d }\n}\n"
             "// #@ persist\n"
             "#@ persist name=\"q\"\nquery: q is usage -> by_d\n")

    def test_each_annotation_names_what_it_sits_on(self):
        got = [(a["tag"], a["on"], a["name"]) for a in rules.table_annotations(self.MODEL)]
        self.assertEqual(got, [("#(materialize)", "source", "usage"), ("#(rollup)", "measure", "total"),
                               ("#@ persist", "view", "by_d"), ("#@ persist", "query", "q")])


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


    def test_every_preaggregate_spelling_is_retired_and_clears_nothing(self):
        model = ("source: m is bq.table('g') extend {\n  #@ preaggregate grain=[\"d\"]\n"
                 "  #@ -preaggregate\n  measure: n is count()\n  #@ - preaggregate\n"
                 "  measure: k is count()\n}\n")
        got = [(a["tag"], a["line"], a["name"]) for a in rules.table_annotations(model)]
        self.assertEqual(got, [("#@ preaggregate", 2, "n"), ("#@ preaggregate", 3, "n"),
                               ("#@ preaggregate", 5, "k")])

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
