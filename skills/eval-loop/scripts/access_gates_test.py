#!/usr/bin/env python3
"""access_gates: which text says a package has an access gate."""
import pathlib
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import access_gates  # noqa: E402


class AccessGates(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
