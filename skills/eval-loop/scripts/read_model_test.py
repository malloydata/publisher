"""The model reader (DI2): a script checks the agent's claims and stores what holds, under the Subject."""
import pathlib
import shutil
import tempfile
import unittest

import read_model as rm
from boxes import diagnose_rules, fixtures
from boxes.store import Store

MODEL = """source: order_items is duckdb.table('order_items.parquet') extend {
  measure:
    total_sales is sale_price.sum()
    revenue is   sale_price.sum()
  #(doc) Count customers: `run: order_items -> { aggregate: customer_count is count(customer) }`
  measure: customer_count is count(customers.customer_id)
}
"""


def compiles(text):
    return (None, "compile error: 'customer' is not defined") if "count(customer)" in text else ("select 1", None)


class Claims(unittest.TestCase):
    def reply(self, *findings):
        return rm.check({"findings": list(findings)}, MODEL, compiles)

    def test_a_shared_expression_is_confirmed_only_when_both_are_quoted_and_equal(self):
        same = {"code": "CONFLICTING-DEFINITIONS", "fields": ["measure:order_items:total_sales"],
                "what": "two names for one sum",
                "claim": {"kind": "same_expression",
                          "definitions": ["total_sales is sale_price.sum()", "revenue is sale_price.sum()"]}}
        (got,) = self.reply(same)
        self.assertEqual(got["checked"], "confirmed")
        other = {**same, "claim": {"kind": "same_expression",
                                   "definitions": ["total_sales is sale_price.sum()", "revenue is cost.sum()"]}}
        self.assertEqual(self.reply(other)[0]["checked"], "refuted")

    def test_an_example_that_does_not_compile_is_confirmed_by_the_compiler(self):
        bad = {"code": "MISLED", "fields": ["measure:order_items:customer_count"], "what": "its example fails",
               "claim": {"kind": "example_fails",
                         "example": "run: order_items -> { aggregate: customer_count is count(customer) }"}}
        self.assertEqual(self.reply(bad)[0]["checked"], "confirmed")
        # An example not quoted from the model is refuted, whatever it does.
        made_up = {**bad, "claim": {"kind": "example_fails", "example": "run: x -> { aggregate: count(customer) }"}}
        self.assertEqual(self.reply(made_up)[0]["checked"], "refuted")

    def test_a_quote_is_kept_unchecked_and_a_code_outside_the_list_is_refuted(self):
        q = {"code": "AMBIGUOUS", "fields": [], "what": "no default between two sales",
             "claim": {"kind": "quote", "text": "measure: total_sales"}}
        self.assertEqual(self.reply(q)[0]["checked"], "not checked by a script")
        self.assertEqual(self.reply({**q, "code": "SYNTAX"})[0]["checked"], "refuted")
        self.assertEqual(set(diagnose_rules.MODEL_READER_CODES) <= set(diagnose_rules.CODES), True)

    def test_what_holds_is_stored_with_the_subject_as_its_parent_and_its_group(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        checked = self.reply(
            {"code": "MISLED", "fields": ["measure:order_items:customer_count"], "what": "its example fails",
             "claim": {"kind": "example_fails",
                       "example": "run: order_items -> { aggregate: customer_count is count(customer) }"}},
            {"code": "CONFLICTING-DEFINITIONS", "fields": [], "what": "x",
             "claim": {"kind": "same_expression", "definitions": ["a is b", "c is d"]}})
        fs = rm.findings(checked, fixtures.SUBJECT.id, at="2026-12-13T00:00:00Z")
        self.assertEqual([(f.code, f.failure_group, f.parents()) for f in fs],
                         [("MISLED", "X11", [fixtures.SUBJECT.id])])
        st = Store(d, "p")
        st.write_findings(fixtures.SUBJECT.id, fs, batch=f"model_{fixtures.SUBJECT.id}")
        self.assertEqual(st.model_findings(fixtures.SUBJECT.id), fs)
        self.assertEqual(rm.lines(fs), ["X11 MISLED: measure:order_items:customer_count: its example fails (confirmed)"])

    def test_the_request_names_the_codes_and_the_skill(self):
        self.assertIn("malloy-review", rm.REQUEST)
        self.assertIn('"claim"', rm.REQUEST)


if __name__ == "__main__":
    unittest.main()
