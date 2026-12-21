"""Collect's rules: the groups, one question id, one near-duplicate rule, what
counts as a question. And no second copy of any of them where one was."""
import pathlib
import re
import unittest

import boxes  # noqa: F401
from boxes import collect_rules as c

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


class Groups(unittest.TestCase):
    def test_tiers(self):
        self.assertEqual([c.tier(n) for n in (40, 99, 100, 299, 300)],
                         ["regression", "regression", "growing", "growing", "reliability"])

    def test_a_new_question_follows_the_tier_and_the_groups_in_use(self):
        qids = [f"q-{i}" for i in range(2000)]
        share = lambda size, groups=(): {g: sum(c.split_for(q, size, groups) == g for q in qids) / len(qids)  # noqa: E731
                                         for g in c.GROUPS}
        self.assertEqual(share(40), {"dev": 1.0, "holdout": 0.0, "test": 0.0})   # one group under 100
        two = share(40, ("dev", "holdout"))                                     # a demo holdout
        self.assertAlmostEqual(two["dev"], 0.7, delta=0.03)
        self.assertEqual(two["test"], 0.0)
        self.assertAlmostEqual(share(150)["holdout"], 0.3, delta=0.03)
        three = share(400)
        self.assertAlmostEqual(three["dev"], 0.3, delta=0.03)
        self.assertAlmostEqual(three["test"], 0.5, delta=0.03)
        # The same id lands in the same group every time.
        self.assertEqual(c.split_for("q-7", 400), c.split_for("q-7", 400))

    def test_a_question_moves_only_from_held_out_to_working(self):
        self.assertTrue(c.may_move("holdout", "dev"))
        self.assertTrue(c.may_move("test", "dev"))
        self.assertFalse(c.may_move("dev", "holdout"))
        self.assertFalse(c.may_move("holdout", "test"))
        self.assertEqual(c.settled_split(["holdout", "dev", "holdout"]), "dev")
        self.assertEqual(c.settled_split(["dev", "test"]), "dev")
        self.assertEqual(c.settled_split([None, "test", "holdout"]), "test")

    def test_a_case_from_the_logs_is_not_asked_for_patterns_and_its_id_is_its_family(self):
        log = {"qid": "q-1", "tags": ["from_logs"]}
        self.assertEqual((c.needs_patterns(log), c.family_of(log)), (False, "q-1"))
        self.assertEqual((c.needs_patterns({"qid": "x"}), c.family_of({"qid": "x"})), (True, None))


class OneQuestion(unittest.TestCase):
    def test_one_id_whatever_the_case_and_spacing(self):
        self.assertEqual(c.question_id("Top  Species?"), c.question_id("top species?"))
        self.assertNotEqual(c.question_id("top species?"), c.question_id("top species?", ["in 2023"]))
        self.assertTrue(re.fullmatch(r"q-[0-9a-f]{10}", c.question_id("x")))

    def test_near_duplicates(self):
        self.assertTrue(c.near_duplicate("north wind summer sales", "what were northwind summer sales?"))
        self.assertFalse(c.near_duplicate("top 5 in 2023", "top 5 in 2024"))
        self.assertFalse(c.near_duplicate("how many flights were cancelled for each carrier?",
                                          "top 10 carriers by flight count"))

    def test_a_verb_that_reads_data_asks_a_question(self):
        self.assertEqual(c.kind_of("find the top 5 species"), "question")
        self.assertEqual(c.kind_of("build a dashboard"), "instruction")


class MayBeMeasured(unittest.TestCase):
    """R begin and eval.py check ask one function which gaps stop a recorded run."""

    def test_the_gaps_that_stop_a_recorded_run(self):
        from boxes import collect_rules as C
        gaps = [{"check": "tagged", "what": "1 question(s) have no `patterns`: q1", "fix": "tag it"},
                {"check": "coverage", "what": "pattern rank has 1 working question", "fix": "add one"}]
        self.assertEqual(C.stopping_gaps(gaps), gaps)
        self.assertEqual(C.stopping_gaps(gaps, growing=True), gaps[:1])   # more questions close coverage
        self.assertEqual(C.gap_line(gaps[0]), "1 question(s) have no `patterns`: q1. Fix: tag it")
        self.assertEqual(C.RECORDED_ONLY, "a direct `eval.py run` does not run the set audit; R begin does, "
                         "and refuses a recorded quality run on a gap")


class NoSecondCopy(unittest.TestCase):
    """Each rule had a copy here before it had one home."""

    def test_the_old_copies_are_gone(self):
        gone = {
            "set_audit.py": ["TWO_GROUPS_BELOW", "NEAR_SAME_TEXT", "def tier(", "THREE_GROUP_SHARES = {"],
            "sample_logs.py": ["def same_question(", "def words(", "INSTRUCTION = ", "STOP = "],
            "derive_keys.py": ["def split_of(", "def qid_of("],
            "build_set.py": ["def qid_for(", "def normal("],
            "../../eval-import/scripts/import_cases.py": ["SPLITS = (\"dev\""],
        }
        for f, names in gone.items():
            text = (SCRIPTS / f).read_text()
            for n in names:
                self.assertNotIn(n, text, f"{f} keeps its own {n}")



class SetOverTime(unittest.TestCase):
    def test_a_revision_stored_with_two_contents_is_counted_once(self):
        cases = [{"qid": "q1", "revision": 1, "at": "2026-01-01T10:00:00", "workflow_run_id": "w1", "source": "s",
                  "state": "", "content_sha": "a"},
                 {"qid": "q1", "revision": 1, "at": "2026-01-01T11:00:00", "workflow_run_id": "w1", "source": "s",
                  "state": "", "content_sha": "b"}]
        goldens = [{"qid": "q1", "revision": 2, "at": "2026-01-02T10:00:00", "workflow_run_id": "w2", "content_sha": x}
                   for x in ("a", "b")]
        got = c.set_events(cases, goldens, [])
        self.assertEqual([(r["what"], r["n"]) for r in got], [("added", 1), ("golden_revised", 1)])


if __name__ == "__main__":
    unittest.main()
