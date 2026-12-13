"""Checks for sample_logs.py, on rows shaped like a real logs query.

  python3 -m unittest scripts/sample_logs_test.py
"""
import pathlib
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import sample_logs as s  # noqa: E402

# Rows as the logs query returns them: one per distinct text, asks counted.
ROWS = [
    {"question": "north wind summer sales", "asks": 49, "users": 2},
    {"question": "northwind summer sales", "asks": 2, "users": 1},
    {"question": "north wind summer sale", "asks": 1, "users": 1},
    {"question": "what were north wind summer sales?", "asks": 1, "users": 1},
    {"question": "north wind summer sales - ecommerce", "asks": 1, "users": 1},
    {"question": "how many flights were cancelled for each carrier?", "asks": 3, "users": 2},
    {"question": "top 10 carriers by flight count", "asks": 1, "users": 1},
    {"question": "how many gm recalls were there in 2020", "asks": 1, "users": 1},
    {"question": "how many gm recalls were there in 2021", "asks": 1, "users": 1},
    {"question": "demo-007 legacy-replay: north wind summer sales", "asks": 1, "users": 1},
    {"question": "", "asks": 13, "users": 2},
    {"question": "create a new dashboard on this package", "asks": 1, "users": 1},
    {"question": "let's migrate this report to givens", "asks": 1, "users": 1},
    {"question": "what data do i have access to", "asks": 1, "users": 1},
    {"question": "what's in the sales-wh package?", "asks": 1, "users": 1},
    {"question": "and what about 2024?", "asks": 1, "users": 1},
    {"question": "what share of theft incidents ended in an arrest in each year?", "asks": 1, "users": 1},
]


class KindTest(unittest.TestCase):
    def test_each_kind(self):
        got = {r["question"]: s.kind_of(r["question"]) for r in ROWS}
        self.assertEqual(got["demo-007 legacy-replay: north wind summer sales"], "label")
        self.assertEqual(got[""], "no_text")
        self.assertEqual(got["create a new dashboard on this package"], "instruction")
        self.assertEqual(got["let's migrate this report to givens"], "instruction")
        self.assertEqual(got["what data do i have access to"], "discovery")
        self.assertEqual(got["what's in the sales-wh package?"], "discovery")
        self.assertEqual(got["and what about 2024?"], "follow_up")
        # A data question that mentions neither a package nor the data itself stays a question.
        self.assertEqual(got["what share of theft incidents ended in an arrest in each year?"], "question")
        self.assertEqual(got["top 10 carriers by flight count"], "question")

    def test_a_verb_that_reads_data_asks_a_question(self):
        # "find", "check", "query", "use" and "test" open real questions.
        for q in ("find the top 5 species", "check how many sightings there were in 2023",
                  "test scores by school", "could you tell me the top species"):
            self.assertEqual(s.kind_of(q), "question", q)
        for q in ("please build a dashboard", "can you migrate this report"):
            self.assertEqual(s.kind_of(q), "instruction", q)


class GroupTest(unittest.TestCase):
    def test_wordings_merge_and_asks_add_up(self):
        qs = [r for r in ROWS if s.kind_of(r["question"]) == "question"]
        groups = s.group(qs)
        top = groups[0]
        self.assertEqual(top["question"], "north wind summer sales")
        self.assertEqual(top["asks"], 49 + 2 + 1 + 1 + 1)
        self.assertEqual(len(top["wordings"]), 5)

    def test_different_years_stay_apart(self):
        self.assertFalse(s.near_duplicate("how many gm recalls were there in 2020",
                                         "how many gm recalls were there in 2021"))

    def test_different_questions_stay_apart(self):
        self.assertFalse(s.near_duplicate("how many flights were cancelled for each carrier?",
                                         "top 10 carriers by flight count"))


class RunTest(unittest.TestCase):
    def test_set_coverage_and_sample(self):
        picked, summary = s.run(ROWS, [("q-rb", "North-Wind summer sales")], n=4, seed="x")
        self.assertEqual(summary["asks_covered_by_set"], 54)
        # The group the set already holds names the stored question it matched.
        self.assertEqual([(g["qid"], g["asks"]) for g in summary["covered"]], [("q-rb", 54)])
        self.assertNotIn("north wind summer sales", [g["question"] for g in picked])
        self.assertEqual(summary["by_kind"]["label"]["texts"], 1)
        self.assertEqual(summary["by_kind"]["no_text"]["asks"], 13)
        self.assertEqual(len(picked), 4)
        # Asked by two people, so drawn first, ahead of one person's repeats.
        self.assertEqual(picked[0]["why"], "most_people")
        self.assertEqual(picked[0]["question"], "how many flights were cancelled for each carrier?")

    def test_one_person_repeating_does_not_lead(self):
        rows = [{"question": "north wind summer sales", "asks": 49, "users": 1},
                {"question": "nike versus adidas revenue", "asks": 2, "users": 2}]
        picked, _ = s.run(rows, [], n=2, seed="x")
        self.assertEqual(picked[0]["question"], "nike versus adidas revenue")

    def test_same_seed_same_sample(self):
        a, _ = s.run(ROWS, [], n=3, seed="w1")
        b, _ = s.run(ROWS, [], n=3, seed="w1")
        self.assertEqual([g["question"] for g in a], [g["question"] for g in b])



class OwnAsksTest(unittest.TestCase):
    """Guard: the run's own identity is not one of the people the set measures."""

    def test_a_question_only_this_identity_asked_is_left_out(self):
        rows = [{"question": "how many gm recalls were there in 2020", "asks": 4, "users": 1, "own_asks": 4},
                {"question": "top 10 carriers by flight count", "asks": 3, "users": 2, "own_asks": 1},
                {"question": "how many flights were cancelled for each carrier?", "asks": 2, "users": 2,
                 "own_asks": 0}]
        picked, sm = s.run(rows, [], n=10, seed="w")
        names = {g["question"]: g for g in picked}
        self.assertNotIn("how many gm recalls were there in 2020", names)
        self.assertEqual(sm["by_kind"]["own"], {"texts": 1, "asks": 4})
        # Asked by others too: kept, with this identity's asks and person taken off.
        self.assertEqual((names["top 10 carriers by flight count"]["asks"],
                          names["top 10 carriers by flight count"]["users"]), (2, 1))
        self.assertEqual(sm["asks"], 4)

    def test_the_owners_real_questions_are_kept_and_the_harness_asks_dropped(self):
        # The run acts as the person who also asks the target real questions:
        # every logged ask shared one login. Only the asks made inside this
        # run's own window are the harness's; the rest are kept by default.
        rows = [{"question": "what percent of sites have a bird bath?", "asks": 2, "users": 1,
                 "own_asks": 0, "identity_asks": 2},
                {"question": "which state has the most feederwatch sites?", "asks": 3, "users": 2,
                 "own_asks": 1, "identity_asks": 2},
                {"question": "how many species are in the data per site", "asks": 1, "users": 1,
                 "own_asks": 1, "identity_asks": 1}]
        picked, sm = s.run(rows, [], n=10, seed="w")
        names = {g["question"]: g for g in picked}
        self.assertEqual(names["what percent of sites have a bird bath?"]["asks"], 2)
        # One harness ask off; the person also asked outside the run, so they still count.
        self.assertEqual((names["which state has the most feederwatch sites?"]["asks"],
                          names["which state has the most feederwatch sites?"]["users"]), (2, 2))
        self.assertEqual(sm["by_kind"]["own"], {"texts": 1, "asks": 1})
        # Identity-wide exclusion only when asked for.
        picked, sm = s.run(rows, [], n=10, seed="w", exclude_identity=True)
        self.assertEqual([g["question"] for g in picked], ["which state has the most feederwatch sites?"])
        self.assertEqual((picked[0]["asks"], picked[0]["users"]), (1, 1))
        self.assertEqual(sm["by_kind"]["own"], {"texts": 2, "asks": 3})

    def test_exclude_identity_needs_identity_asks(self):
        import json
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "q.json").write_text(json.dumps([{**r, "own_asks": 0} for r in ROWS]))
        common = ["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01",
                  "--until", "2026-12-02", "--out", str(tmp / "out")]
        self.assertEqual(s.main(common + ["--exclude-identity"]), 1)
        self.assertEqual(s.main(common), 0)

    def test_rows_with_no_own_asks_are_refused_unless_allowed(self):
        import json
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "q.json").write_text(json.dumps(ROWS))
        common = ["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01",
                  "--until", "2026-12-02", "--out", str(tmp / "out")]
        self.assertEqual(s.main(common), 1)
        self.assertFalse((tmp / "out" / "candidates.jsonl").exists())
        self.assertEqual(s.main(common + ["--allow-no-identity"]), 0)
        self.assertTrue((tmp / "out" / "candidates.jsonl").is_file())


    def test_a_retired_question_is_not_sampled_again(self):
        """The set holds a retired question without measuring it
        (set_store.NOT_SELECTED); the logs asking it again add nothing."""
        import contextlib
        import io
        import json
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "q.json").write_text(json.dumps(ROWS))
        (tmp / "set").mkdir()
        common = ["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01", "--until", "2026-12-02",
                  "--set", str(tmp / "set"), "--allow-no-identity", "--n", "50"]

        def picked(out):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(s.main(common + ["--out", str(tmp / out)]), 0)
            return [json.loads(l)["question"] for l in (tmp / out / "candidates.jsonl").read_text().splitlines()]
        before = picked("a")
        (tmp / "set" / "not_selected.jsonl").write_text(json.dumps(
            {"qid": "r", "question": before[0], "state": "retired"}) + "\n")
        self.assertEqual(sorted(picked("b")), sorted(before[1:]))

    def test_covered_groups_are_written_with_their_qid(self):
        """A question the set already holds is asked again: its asks are
        written too (covered.jsonl, then case_ask), so the set knows it was
        asked in this window."""
        import contextlib
        import io
        import json
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "q.json").write_text(json.dumps([{**r, "first_seen": "2026-12-01", "last_seen": "2026-12-02"}
                                                for r in ROWS]))
        (tmp / "set").mkdir()
        (tmp / "set" / "cases.jsonl").write_text(json.dumps({"qid": "q-rb", "question": "North-Wind summer sales"}) + "\n")
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01",
                                     "--until", "2026-12-02", "--set", str(tmp / "set"), "--allow-no-identity",
                                     "--out", str(tmp / "out")]), 0)
        covered = [json.loads(l) for l in (tmp / "out" / "covered.jsonl").read_text().splitlines()]
        self.assertEqual(covered, [{"qid": "q-rb", "asks": 54, "users": 2, "first_seen": "2026-12-01",
                                    "last_seen": "2026-12-02"}])
        summary = json.loads((tmp / "out" / "summary.json").read_text())
        self.assertEqual((summary["covered_groups"], summary["asks_covered_by_set"]), (1, 54))
        self.assertNotIn("covered", summary)

    def test_what_it_set_aside_is_written_and_one_can_be_added_back(self):
        """Before, summary.json held only counts per kind, and a person had to
        dig the texts out of questions.json and type a line back by hand."""
        import contextlib
        import io
        import json
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        rows = [{"question": "and for 2024?", "asks": 3, "users": 2},
                {"question": "build me a dashboard of sales", "asks": 1, "users": 1},
                {"question": "what were total sales by region last year", "asks": 9, "users": 3},
                {"question": "", "asks": 4, "users": 1}]
        (tmp / "q.json").write_text(json.dumps(rows))
        out = tmp / "out"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01",
                                     "--until", "2026-12-02", "--allow-no-identity", "--out", str(out),
                                     "--n", "1"]), 0)
        aside = [json.loads(l) for l in (out / "set_aside.jsonl").read_text().splitlines()]
        self.assertEqual(sorted((x["question"], x["why"]) for x in aside),
                         [("", "no_text"), ("and for 2024?", "follow_up"),
                          ("build me a dashboard of sales", "instruction")])
        self.assertEqual([json.loads(l)["question"] for l in (out / "candidates.jsonl").read_text().splitlines()],
                         ["what were total sales by region last year"])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(["add-back", "--out", str(out), "--question", "and for 2024?"]), 0)
        last = json.loads((out / "candidates.jsonl").read_text().splitlines()[-1])
        self.assertEqual((last["question"], last["asks"], last["sampled_because"], last["set_aside_because"]),
                         ("and for 2024?", 3, "added_back", "follow_up"))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(s.main(["add-back", "--out", str(out), "--question", "and for 2024?"]), 1)
            self.assertEqual(s.main(["add-back", "--out", str(out), "--question", "never asked"]), 1)
        self.assertIn("already a candidate", err.getvalue())
        self.assertIn("is not in", err.getvalue())

    def test_with_no_out_the_pick_goes_to_the_sets_workdir(self):
        import contextlib
        import io
        import json
        import shutil
        import tempfile
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        (tmp / "q.json").write_text(json.dumps(ROWS))
        (tmp / "set").mkdir()
        (tmp / "set" / "eval.toml").write_text(f'[paths]\nworkdir = "{tmp / "work"}"\n')
        common = ["--rows", str(tmp / "q.json"), "--target", "t", "--since", "2026-12-01", "--until", "2026-12-02",
                  "--allow-no-identity"]
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(common + ["--set", str(tmp / "set")]), 0)
        self.assertTrue((tmp / "work" / "logs" / "candidates.jsonl").is_file())
        # With no set there is no workdir to default to: refused, never a shared temp folder.
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(s.main(common), 1)
        self.assertIn("Fix: pass --set <set-dir>", err.getvalue())


if __name__ == "__main__":
    unittest.main()
