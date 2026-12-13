"""reference/framework.md's tables are the lists in the boxes' rules files.

The tables are generated (framework_page.py), so this holds the page equal to
the code: a list changed without `framework_page.py --write` fails here. A row
with a blank cell fails too, so a new failure group or kind of edit is one
complete row."""
import re
import unittest

import framework_page as fp


class Page(unittest.TestCase):
    def test_the_page_s_tables_are_the_lists_in_code(self):
        text = fp.PAGE.read_text()
        self.assertEqual(fp.render(text), text, "run python3 framework_page.py --write")

    def test_no_table_has_a_blank_cell(self):
        for name, t in fp.tables().items():
            for row in t.splitlines()[2:]:
                cells = [c.strip() for c in re.split(r"(?<!\\)\|", row)[1:-1]]
                self.assertTrue(all(cells), f"{name}: {row}")

    def test_every_list_a_box_names_exists(self):
        import importlib
        for box, _, lists in fp.BOXES:
            for ref in lists:
                module, name = ref.split(".")
                self.assertTrue(hasattr(importlib.import_module(f"boxes.{module}"), name), f"{box}: {ref}")

    def test_no_em_dash(self):
        self.assertNotIn("\u2014", fp.PAGE.read_text())


if __name__ == "__main__":
    unittest.main()
