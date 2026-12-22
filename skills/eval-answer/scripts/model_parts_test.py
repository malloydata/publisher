#!/usr/bin/env python3
"""model_parts.py: no line is lost, a source brings what it is built on, and the size limit holds."""
from __future__ import annotations

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import model_parts as mp  # noqa: E402

FILES = {
    "a.malloy": """import "b.malloy"
given: DAY :: date

#(doc) One row per order. Not customers with an account.
source: orders is base extend {
  join_one: customers with customer_id
  join_many:
    lines is order_lines on lines.order_id = id
  view: by_day is { group_by: day }
}
source: small is compose(orders, order_lines)
  other is small extend {}
""",
    "b.malloy": "source: base is t.table('x')\nsource: customers is t.table('c')\nsource: order_lines is t.table('l')\n",
}


class Pieces(unittest.TestCase):
    def setUp(self):
        self.found = mp.pieces(FILES)

    def names(self, found):
        return sorted(mp.declared(found))

    def test_every_line_is_in_one_piece_and_a_doc_goes_with_its_source(self):
        for path, text in FILES.items():
            self.assertEqual("\n".join(p.text for p in self.found if p.file == path), text.rstrip("\n"))
        orders = next(p for p in self.found if "orders" in p.names)
        self.assertTrue(orders.text.lstrip().startswith("#(doc) One row per order"))
        self.assertEqual(orders.names, ("orders",))         # `by_day is` is inside its braces

    def test_a_source_brings_what_it_joins_and_is_built_on(self):
        self.assertEqual(self.names(mp.choose(self.found, ["orders"], 10_000)),
                         ["base", "customers", "order_lines", "orders"])
        self.assertIn("orders", self.names(mp.choose(self.found, ["other"], 10_000)))

    def test_the_limit_holds_but_the_first_is_always_taken(self):
        self.assertEqual(self.names(mp.choose(self.found, ["orders"], 1)), ["orders"])
        groups = mp.split(self.found, 60)
        self.assertEqual([p for g in groups for p in g], self.found)
        self.assertTrue(all(len(g) == 1 or sum(len(p.text) for p in g) <= 60 for g in groups))

    def test_a_name_two_files_declare_is_shown_from_both_each_under_its_file(self):
        files = {"a.malloy": "source: orders is t.table('new')\n", "b.malloy": "source: orders is t.table('old')\n",
                 "c.malloy": "source: top is orders extend {}\nsource: other is t.table('o')\n"}
        found = mp.pieces(files)
        for wanted in ("orders", "top"):
            text = mp.render(found, mp.choose(found, [wanted], 10_000))
            self.assertIn("-- a.malloy\nsource: orders is t.table('new')", text)
            self.assertIn("-- b.malloy\nsource: orders is t.table('old')", text)
            self.assertNotIn("source: other", text)
        # One that did not fit is named with its file, though the other of its name was shown.
        shown = mp.choose(found, ["orders"], 1)
        self.assertEqual(mp.dropped(found, ["orders", "other"], shown), ["orders (b.malloy)", "other"])

    def test_a_shown_source_carries_its_files_imports_and_givens(self):
        text = mp.render(self.found, mp.choose(self.found, ["small"], 1))
        self.assertIn('import "b.malloy"', text)
        self.assertIn("given: DAY", text)
        self.assertNotIn("source: orders", text)

    def test_a_file_it_cannot_cut_is_kept_whole(self):
        odd = {"x.malloy": "  source: inner is t\n  something else"}
        self.assertEqual([p.text for p in mp.pieces(odd)], [odd["x.malloy"]])


if __name__ == "__main__":
    unittest.main()
