"""A reference file another skill's docs point at must exist.

Three eval-loop docs sent readers to `malloy-materialization`'s
`reference/extract.md`, which was never written. This reads every markdown
file under skills/ and checks each "`<skill>` skill's `reference/<file>.md`"
it names.
"""
import pathlib
import re
import unittest

SKILLS = pathlib.Path(__file__).resolve().parents[2]
# "the `malloy-materialization` skill's `reference/serving.md`", or "that
# skill's" after the skill was named in the sentence before.
NAMED = re.compile(r"`([a-z0-9-]+)`(?:'s| skill's)\s+`?(reference/[\w./-]+\.md)`?")


class SkillReferences(unittest.TestCase):
    def test_every_reference_a_doc_names_in_another_skill_exists(self):
        missing = []
        for doc in sorted(SKILLS.glob("*/**/*.md")):
            text = re.sub(r"\s+", " ", doc.read_text(encoding="utf-8"))
            for skill, ref in NAMED.findall(text):
                if (SKILLS / skill).is_dir() and not (SKILLS / skill / ref).is_file():
                    missing.append(f"{doc.relative_to(SKILLS)}: {skill}/{ref}")
        self.assertEqual(missing, [])

    def test_every_page_the_loop_names_at_a_step_exists(self):
        named = {ref for f in SKILLS.glob("eval-loop/scripts/loop*.py") if not f.name.endswith("_test.py")
                 for ref in re.findall(r"the eval-loop skill, (reference/[\w-]+\.md)", f.read_text(encoding="utf-8"))}
        self.assertLessEqual({"reference/diagnose.md", "reference/improve.md", "reference/reporting.md"}, named)
        self.assertEqual([r for r in sorted(named) if not (SKILLS / "eval-loop" / r).is_file()], [])


if __name__ == "__main__":
    unittest.main()
