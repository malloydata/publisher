# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
"""Every card the kit draws from a query shows that query's Malloy and the SQL it ran.

A card is a block: block() runs its spec's queries and its back lists each one through queryList(), whose switch
shows the Malloy or the SQL. So each kit function that hands queries to a card must build a block(), and each that
runs query() itself must show those queries through queryList(). The kit's other query() calls fill its controls
(a filter's values, the date span, the search box) and are listed below by name: a new one fails here until it is
either shown or listed with its reason.
"""
import os
import re
import unittest

KIT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "assets", "data-app", "kit")

# Top-level functions that run query() for a control, not a card, so they show no Malloy or SQL.
CONTROLS = {
    ("shell.js", "dataApp"): "each filter's values and the date span, for the controls",
    ("shell.js", "searchBox"): "the search box's suggestions",
}

TOP = re.compile(r"^(?:export\s+)?(?:async\s+)?(?:function\s+(\w+)|(?:const|let)\s+(\w+)\s*=)", re.M)
CALLS_QUERY = re.compile(r"(?<![\w.])query\(|\.map\(query\)")


def functions(path):
    """Each top-level function or binding in a module, as (name, its text up to the next one)."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    starts = [(m.start(), m.group(1) or m.group(2)) for m in TOP.finditer(text)]
    return [(name, text[at : starts[i + 1][0] if i + 1 < len(starts) else len(text)]) for i, (at, name) in enumerate(starts)]


def modules():
    return sorted(f for f in os.listdir(KIT) if f.endswith(".js"))


class EveryCardShowsItsQueries(unittest.TestCase):
    def test_a_function_with_queries_builds_a_block(self):
        for name, body in functions(os.path.join(KIT, "blocks.js")):
            if re.search(r"\bqueries\s*:\s*\(", body):
                self.assertRegex(body, r"(?<![\w.])block\(\{", f"blocks.js {name}() has queries but builds no block(), so its card shows no Malloy or SQL")

    def test_a_function_that_runs_a_query_shows_it(self):
        found = []
        for mod in modules():
            if mod == "core.js":
                continue
            for name, body in functions(os.path.join(KIT, mod)):
                if not CALLS_QUERY.search(body):
                    continue
                found.append((mod, name))
                if (mod, name) in CONTROLS:
                    continue
                shown = name == "block" and "howMade(" in body or "queryList(" in body
                self.assertTrue(shown, f"{mod} {name}() runs query() but never shows its Malloy and SQL: build a block(), pass its queries to queryList(), or, for a control, list it in CONTROLS with why")
        self.assertIn(("blocks.js", "block"), found)
        self.assertIn(("blocks.js", "entityHead"), found)
        for control in CONTROLS:
            self.assertIn(control, found, f"{control} is listed as a control but runs no query: take it off the list")

    def test_the_back_lists_every_query_with_its_malloy_and_sql(self):
        fns = dict(functions(os.path.join(KIT, "blocks.js")))
        self.assertIn("queryList(qs, results, labels)", fns["howMade"])
        self.assertIn("codeSwitch(q, label, a)", fns["queryList"])
        self.assertIn("sqlFor(q)", fns["codeSwitch"])
        self.assertIn("'Malloy'", fns["codeSwitch"])
        self.assertIn("'SQL'", fns["codeSwitch"])

    def test_the_sql_is_the_one_that_ran(self):
        # From the query route's full result, which carries the access filter; the compile route leaves it out.
        body = dict(functions(os.path.join(KIT, "core.js")))["sqlFor"]
        self.assertIn("Publisher.queryFull(", body)
        self.assertNotIn("compile", body.split("*/")[-1])


class FunctionsTest(unittest.TestCase):
    def test_it_splits_a_module_at_each_top_level_function(self):
        import tempfile

        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as f:
            f.write("export function a() {\n  query(x)\n}\nconst b = () => 1\nfunction c() {}\n")
        try:
            got = functions(f.name)
        finally:
            os.unlink(f.name)
        self.assertEqual([n for n, _ in got], ["a", "b", "c"])
        self.assertTrue(CALLS_QUERY.search(got[0][1]))
        self.assertFalse(CALLS_QUERY.search("Publisher.query(m, q)"))


if __name__ == "__main__":
    unittest.main()
