#!/usr/bin/env python3
"""access_gates: what is said of a source an access gate allows no table over, and which latency edits a person must
write."""
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import simulate as sim  # noqa: E402  (finds config)
import access_gates  # noqa: E402
from shared_keys_test import row  # noqa: E402

BASE = """import "sites.malloy"
#(secure)
given: AREAS :: string[]
#(access_filter) area in $AREAS
source: visits is db.table('p.visits') extend { where: ok measure: total is n.sum() }
source: visits_here is visits extend { dimension: big is n > 10 }
source: sites is db.table('p.sites') extend { primary_key: site }
source: by_site is sites extend { join_many: visits on site = visits.site }
query: q is visits -> { group_by: area }
export { visits_here }
"""


class AccessGates(unittest.TestCase):
    @staticmethod
    def why(after, before=BASE, **files):
        files = {k.replace("_", "."): v for k, v in files.items()}
        return access_gates.refusal(before and {"m.malloy": before, "sites.malloy": "source: s is t\n",
                                                "publisher.json": "{}"},
                                    {"m.malloy": after, "sites.malloy": "source: s is t\n", "publisher.json": "{}", **files})

    def test_every_change_to_the_code_of_a_gated_package_is_a_person_s(self):
        new = "source: fast is db.table('p.visits') -> { group_by: area aggregate: n is n.sum() }\n"
        for name, after in {
                "a new source": BASE + new,
                "a new source with the same gate": BASE + "#(access_filter) area in $AREAS\n" + new,
                "in capitals": BASE + new.replace("source:", "SOURCE:"),
                "a second source under one keyword": BASE.replace("query: q", "  more is visits\nquery: q"),
                "in backticks": BASE + new.replace("fast", "`fast`"),
                "a new query": BASE + "query: r is visits -> { group_by: area }\n",
                "a query with no name": BASE + "RUN: visits -> { group_by: area }\n",
                "a new field": BASE.replace("dimension: big", "dimension: b2 is n dimension: big"),
                "a given with another type": BASE.replace("string[]", "string"),
                "a given with a default": BASE.replace("string[]", "string[] is ['EAST']"),
                "a given no longer secure": BASE.replace("#(secure)\n", ""),
                "a new import": 'import "other.malloy"\n' + BASE,
                "a new import in capitals": 'IMPORT "other.malloy"\n' + BASE,
                "an import taken out": BASE.replace('import "sites.malloy"\n', ""),
                "another export": BASE.replace("{ visits_here }", "{ visits_here, visits }"),
                "a gate changed": BASE.replace("area in $AREAS", "site in $AREAS"),
                "a gate taken off": BASE.replace("#(access_filter) area in $AREAS\n", ""),
                "a gate added": BASE.replace("source: sites", "#(authorize) true\nsource: sites"),
                "a gate added inside": BASE.replace("extend { primary_key", "extend {\n#(ACCESS_FILTER) true\nprimary_key"),
                "a gate as a block": BASE.replace("source: sites", "#|(authorize)\n true\n|#\nsource: sites"),
                "a gate in angle brackets": BASE.replace("source: sites", "#<access_filter> true\nsource: sites"),
                "a gate in braces": BASE.replace("source: sites", "#{authorize} true\nsource: sites"),
                "a gate in square brackets": BASE.replace("source: sites", "#[authorize] true\nsource: sites"),
                "a where taken out": BASE.replace("where: ok ", ""),
                "a gate moved": BASE.replace("#(access_filter) area in $AREAS\n", "").replace(
                    "source: sites", "#(access_filter) area in $AREAS\nsource: sites")}.items():
            with self.subTest(name):
                self.assertNotEqual(after, BASE)
                self.assertIn("a person must write this", self.why(after) or "")
        self.assertIn("in new.malloy.", self.why(BASE, new_malloy=new))
        self.assertIn("in n.malloynb.", self.why(BASE, n_malloynb=">>>malloy\n" + new))
        self.assertIn("in publisher.json.", self.why(BASE, publisher_json='{"explores": ["m.malloy"]}'))
        self.assertIn("the model before the edit could not be read", self.why(BASE, before=None))

    def test_a_gate_in_any_brackets_makes_the_package_gated(self):
        for tag in ("#(secure)", "#<secure>", "#{secure}", "#[secure]", "#<access_filter> a = $A", "#{authorize} true"):
            with self.subTest(tag):
                before = f"{tag}\ngiven: A :: string\nsource: s is t\n"
                self.assertIn("a person must write this", self.why(before + "source: more is s\n", before=before) or "")
                self.assertIn("a person must write this", self.why(before.replace(tag + "\n", ""), before=before) or "")

    def test_a_word_of_a_gate_that_is_no_tag_gates_nothing(self):
        for text in ("source: s is t extend { dimension: authorized_amount is a }\n", "source: s is t extend { where: authorize = 1 }\n",
                     '#(doc) who may authorize a refund, and its access_filter\nsource: s is t\n', "source: s is f(secure)\n"):
            with self.subTest(text):
                self.assertFalse(access_gates.gated({"m.malloy": text, "publisher.json": '{"description": "authorized users"}'}))
        for text in ("source: s is t extend { #(authorize) true\n}\n", "#(authorize) true source: s is t\n", "##(authorize) true\n",
                     "#|(access_filter)\n a = $A\n|#\nsource: s is t\n", "#|\n(authorize) true\n|#\n", "##|<secure>\n|##\n",
                     "source: s is t #( Secure )\n"):
            with self.subTest(text):
                self.assertTrue(access_gates.gated({"m.malloy": text}))

    def test_a_table_on_what_the_model_has_is_allowed_and_so_is_any_edit_with_no_gate(self):
        self.assertIsNone(self.why(BASE.replace("source: visits is", '#(materialize) freshness.window="24h"\nsource: visits is')
                                   .replace("measure: total", '\n  #(rollup) grain=["area"]\n  measure: total')))
        self.assertIsNone(self.why("source: s is t\nquery: q is s -> { group_by: a }\n", before="source: s is t\n"))

    def test_the_model_before_an_edit_made_in_place_is_the_last_commit_s(self):
        with tempfile.TemporaryDirectory() as d:
            d = pathlib.Path(d)
            (d / "m.malloy").write_text(BASE)
            self.assertIsNone(access_gates.last_commit(d))
            (d / "größe 量.malloy").write_text("source: g is t\n")
            (d / "publisher.json").write_text(json.dumps({"name": "p", "version": "1.0.0", "materialization": {}}))
            for w in (["init", "-q"], ["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "m"]):
                subprocess.run(["git", "-C", str(d), *w], check=True, capture_output=True)
            (d / "m.malloy").write_text(BASE + "// edited\n")
            self.assertEqual(access_gates.last_commit(d), {"m.malloy": BASE, "größe 量.malloy": "source: g is t\n", "publisher.json": '{"name": "p"}'})

    def test_an_inherited_filter_is_reported_with_its_field_share_and_section(self):
        shape = lambda s: {"sourceName": s, "groupedBy": [], "measures": [], "filteredBy": []}  # noqa: E731
        rows = [row("here", "q", count=6, shape=None) | {"shape": shape("visits_here")},
                row("other", "q", count=3) | {"shape": shape("sites")},
                row("joined", "q", count=1) | {"shape": shape("by_site")},
                row("fast", "q", ms=5.0, count=90) | {"shape": shape("visits_here")}]
        with tempfile.TemporaryDirectory() as d:
            (pathlib.Path(d) / "m.malloy").write_text(BASE)
            refused = sim.gate_refusals(pathlib.Path(d))
        # A gate a source joins stops a warehouse table over it, not an extract, so `either` leaves by_site a way.
        self.assertEqual([b["source"] for b in access_gates.blocked(rows, refused, ["stored", "extract"], 1000.0)],
                         ["visits_here"])
        found = access_gates.blocked(rows, refused, ["stored"], 1000.0)
        self.assertEqual([(b["source"], b["fields"], b["inherited"], b["slow_share"]) for b in found],
                         [("visits_here", ["area"], True, .6), ("by_site", ["area"], False, .1)])
        said = access_gates.beyond_fastest(found, .3)
        self.assertIn("fastest speeds up 30% of the slow runs, and 60% of them read visits_here", said)
        self.assertIn("(it reads area)", said)
        self.assertIn('"When an access gate blocks the tables"', said)
        # With no fastest set the gate is still said, and nothing about what the other options do.
        none = "the simulation picked no fastest set of tables, and 60% of the slow runs read visits_here"
        self.assertTrue(sim.beyond_fastest([{"option": "fastest", "feasible": False}], [], [], 1000.0, .1,
                                           found).startswith(none))
        # Under targets nothing meets, `fastest` is not listed at all, whatever another option speeds up.
        self.assertTrue(sim.beyond_fastest([{"option": "closest", "feasible": False, "tables": ["t"]}], [], [], 1000.0,
                                           .1, found).startswith(none))
        self.assertTrue(sim.beyond_fastest([{"option": "baseline", "feasible": True}], [], [], 1000.0, .1, found)
                        .startswith("no table proposed speeds up any of the slow runs, and 60% of them read"))
        self.assertIsNone(access_gates.beyond_fastest(found, .6))
        self.assertIsNone(access_gates.beyond_fastest(found[1:], 0), "a joined gate cannot be declared on a new source")


if __name__ == "__main__":
    unittest.main()
