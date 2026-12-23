"""set_store.py: a set goes into rows and comes back the same, and the
revision, split, selection and review rules hold.

  cd skills/eval-loop/scripts && python3 -m unittest set_store_test
"""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import set_store  # noqa: E402

CASES = [
    {"qid": "t-scalar", "question": "How many?", "questionSha": "s1", "split": "dev", "state": "selected",
     "source": "authored", "tags": ["count"], "paraphrases": ["how many"], "goldenRevision": 2,
     "golden": {"kind": "scalar", "value": {"n": 3}, "status": "verified", "canonicalQuery": "run: a",
                "mustState": "3", "verification": {"verifyQuery": "run: b", "primaryAxis": "x", "variesAxis": "y"},
                "verifiedBy": "verify_goldens.py --promote"}},
    {"qid": "t-rows", "question": "Which?", "split": "holdout", "weight": 2,
     "expectedEntities": {"required": ["dimension:s:x"]},
     "golden": {"kind": "rows", "value": [{"a": 1}, {"a": 2}], "status": "provisional", "canonicalQuery": "run: c"}},
    {"qid": "t-gap", "question": "In 2030?", "split": "test", "sourceNote": "not answerable",
     "golden": {"kind": "unanswerable", "status": "verified", "rubric": "says no",
                "evidence": [{"query": "q1", "result": "r"}, {"query": "q2", "result": "r"}]}},
    {"qid": "t-bare", "question": "Best?", "split": "dev", "sourceNote": "two readings"},
]
RECORD = {"qid": "t-scalar", "truthQuery": "run: a", "verifyQuery": "run: b", "truthRows": [{"n": 3}],
          "verifyRows": [{"n": 3}], "agreement": {"agree": True, "note": "same"},
          "derivedAt": "2026-12-01T00:00:00Z", "truthPackage": "t-opt"}


def make_set(d: pathlib.Path) -> None:
    (d / "gold").mkdir(parents=True)
    (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
    (d / "gold" / "t-scalar.json").write_text(json.dumps(RECORD))
    (d / "set.json").write_text(json.dumps({"name": "t-quality", "targetPackage": "t", "conventions": ["c"]}))


class RoundTrip(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_set_comes_back_the_same(self):
        make_set(self.tmp / "a")
        rows = set_store.rows_from_set(self.tmp / "a", "t", "w", "2026-12-02T00:00:00")
        self.assertEqual((len(rows["case"]), len(rows["golden"]), len(rows["set_meta"])), (4, 3, 1))
        counts = set_store.write_set("t", rows, self.tmp / "b")
        self.assertEqual((counts["cases"], counts["goldens"]), (4, 3))
        back = {c["qid"]: c for c in set_store.read_cases(self.tmp / "b")}
        for c in CASES:
            got = dict(back[c["qid"]])
            got.pop("caseRevision")
            if "goldenRevision" not in c:
                got.pop("goldenRevision", None)
            if "state" not in c:
                self.assertEqual(got.pop("state"), "selected")
            self.assertEqual(got, c)
        self.assertEqual(json.loads((self.tmp / "b" / "gold" / "t-scalar.json").read_text()), RECORD)
        self.assertFalse((self.tmp / "b" / "gold" / "t-rows.json").exists())
        self.assertEqual(json.loads((self.tmp / "b" / "set.json").read_text())["conventions"], ["c"])
        sl = json.loads((self.tmp / "b" / "slices.json").read_text())
        self.assertEqual(sorted(sl["half-a"]["qids"] + sl["half-b"]["qids"]), sorted(c["qid"] for c in CASES))

    def test_a_record_of_another_query_comes_back_saying_so(self):
        """The record's truthQuery was dropped when stored and read back as the golden's current one, so a record of
        an older query came back as evidence of the new one (verify_goldens.promotion_blocker)."""
        for query in ("run: older", None):
            make_set(self.tmp / "a")
            rec = {k: v for k, v in {**RECORD, "truthQuery": query}.items() if v is not None}
            (self.tmp / "a" / "gold" / "t-scalar.json").write_text(json.dumps(rec))
            set_store.write_set("t", set_store.rows_from_set(self.tmp / "a", "t", "w", "2026-12-02T00:00:00"),
                                self.tmp / "b")
            back = json.loads((self.tmp / "b" / "gold" / "t-scalar.json").read_text())
            self.assertEqual(back.get("truthQuery"), query)
            shutil.rmtree(self.tmp / "a"), shutil.rmtree(self.tmp / "b")

    def test_a_stored_qid_that_would_leave_the_set_is_refused(self):
        make_set(self.tmp / "a")
        rows = set_store.rows_from_set(self.tmp / "a", "t", "w", "2026-12-02T00:00:00")
        for r in rows["case"] + rows["golden"]:
            if r["qid"] == "t-scalar":
                r["qid"] = "../../escaped"
        with self.assertRaises(SystemExit) as e:
            set_store.write_set("t", rows, self.tmp / "b" / "set")
        self.assertIn("Invalid qid '../../escaped'", str(e.exception))
        self.assertFalse((self.tmp / "escaped.json").exists())

    def test_the_sets_own_slices_are_kept(self):
        make_set(self.tmp / "a")
        rows = set_store.rows_from_set(self.tmp / "a", "t", "w", "2026-12-02T00:00:00")
        b = self.tmp / "b"
        b.mkdir()
        mine = {"hard": {"qids": ["t-scalar"]}}
        (b / "slices.json").write_text(json.dumps(mine))
        set_store.write_set("t", rows, b)
        self.assertEqual(json.loads((b / "slices.json").read_text()), mine)

    def test_the_held_out_keys_are_sealed_and_read_back(self):
        make_set(self.tmp / "a")
        (self.tmp / "a" / "gold" / "t-gap.json").write_text(json.dumps({"qid": "t-gap", "truthQuery": "run: g"}))
        rows = set_store.rows_from_set(self.tmp / "a", "t", "w", "2026-12-02T00:00:00")
        b = self.tmp / "b"
        set_store.write_set("t", rows, b)
        working = {json.loads(l)["qid"]: json.loads(l) for l in (b / "cases.jsonl").read_text().splitlines()}
        # The working copy holds every question, and the dev goldens only.
        self.assertEqual(sorted(working), sorted(c["qid"] for c in CASES))
        self.assertIn("golden", working["t-scalar"])
        for q in ("t-rows", "t-gap"):
            self.assertNotIn("golden", working[q])
            self.assertTrue(working[q]["keySealed"])
            self.assertEqual(working[q]["question"], next(c["question"] for c in CASES if c["qid"] == q))
        self.assertNotIn("says no", (b / "cases.jsonl").read_text())
        self.assertTrue((b / "gold" / "t-scalar.json").is_file())
        self.assertFalse((b / "gold" / "t-gap.json").exists())
        self.assertTrue((b / "held-out" / "gold" / "t-gap.json").is_file())
        self.assertIn("says no", (b / "held-out" / "cases.jsonl").read_text())
        # A reader that scores puts them back, and the set's version is the
        # unsealed file's.
        back = {c["qid"]: c for c in set_store.read_cases(b)}
        self.assertEqual(back["t-gap"]["golden"]["rubric"], "says no")
        self.assertNotIn("keySealed", back["t-gap"])
        self.assertEqual(set_store.ledger.gold_record(b, "t-gap"), b / "held-out" / "gold" / "t-gap.json")
        unsealed = "".join(set_store.ledger.json.dumps(c, ensure_ascii=False) + "\n" for c in set_store.read_cases(b))
        plain = self.tmp / "plain"
        plain.mkdir()
        (plain / "cases.jsonl").write_text(unsealed)
        shutil.copy(b / "set.json", plain / "set.json")
        self.assertEqual(set_store.ledger.dataset_sha(b), set_store.ledger.dataset_sha(plain))
        # Sealing again changes nothing.
        before = (b / "cases.jsonl").read_bytes()
        self.assertEqual(set_store.ledger.seal_set(b), 0)
        self.assertEqual((b / "cases.jsonl").read_bytes(), before)

    def test_sealing_a_hand_written_set_keeps_its_version(self):
        d = self.tmp / "hand"
        d.mkdir()
        (d / "set.json").write_text('{"name": "s"}')
        # Written by hand: spaced, keys in no particular order, non-ASCII escaped.
        text = ('{ "qid":"d1", "split":"dev", "question":"caf\\u00e9?", "golden":{"value":1} }\n'
                '{"golden": {"value": 2}, "question": "how many?", "split": "holdout", "qid": "h1"}\n')
        (d / "cases.jsonl").write_text(text)
        led = set_store.ledger
        before = led.dataset_sha(d)
        self.assertGreater(led.seal_set(d), 0)
        self.assertNotIn('"value": 2', (d / "cases.jsonl").read_text())
        self.assertEqual(led.dataset_sha(d), before)
        self.assertEqual(led.seal_set(d), 0)
        self.assertEqual(led.dataset_sha(d), before)

    def test_an_empty_field_does_not_change_the_version(self):
        def sha(golden=None, **case):
            (self.tmp / "cases.jsonl").write_text(json.dumps({
                "qid": "q", "question": "?", "split": "dev", **case,
                "golden": {"kind": "scalar", "status": "verified", **(golden or {})}}))
            return set_store.ledger.dataset_sha(self.tmp)
        plain = sha()
        for case in ({"tags": []}, {"patterns": []}, {"source": ""}, {"golden": {"verification": {}}},
                     {"golden": {"verification": {"verifyQuery": ""}}}, {"golden": {"value": None}},
                     {"golden": {"mustState": ""}}):
            self.assertEqual(sha(**case), plain, case)
        # 0, false and "no rows" are values.
        for case in ({"weight": 0}, {"weight": False}, {"golden": {"value": 0}}, {"golden": {"value": []}},
                     {"golden": {"strict": False}}):
            self.assertNotEqual(sha(**case), plain, case)

    def test_a_held_out_question_moved_to_dev_gets_its_key_back(self):
        make_set(self.tmp / "a")
        (self.tmp / "a" / "gold" / "t-gap.json").write_text(json.dumps({"qid": "t-gap", "truthQuery": "run: g"}))
        b = self.tmp / "b"
        set_store.write_set("t", set_store.rows_from_set(self.tmp / "a", "t", "w", "x"), b)
        (b / "held-out" / "goldens").mkdir()
        (b / "held-out" / "goldens" / "t-gap.json").write_text("[]")
        lines = [json.loads(l) for l in (b / "cases.jsonl").read_text().splitlines()]
        for c in lines:
            if c["qid"] == "t-gap":
                c["split"] = "dev"
        keys = [json.loads(l) for l in (b / "held-out" / "cases.jsonl").read_text().splitlines()]
        for k in keys:
            if k["qid"] == "t-gap":
                k["golden"]["path"] = "goldens/t-gap.json"
        (b / "held-out" / "cases.jsonl").write_text("".join(json.dumps(k) + "\n" for k in keys))
        (b / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in lines))
        self.assertGreater(set_store.ledger.seal_set(b), 0)
        working = {json.loads(l)["qid"]: json.loads(l) for l in (b / "cases.jsonl").read_text().splitlines()}
        self.assertEqual(working["t-gap"]["golden"]["rubric"], "says no")
        self.assertNotIn("keySealed", working["t-gap"])
        self.assertTrue((b / "gold" / "t-gap.json").is_file())
        self.assertFalse((b / "held-out" / "gold" / "t-gap.json").exists())
        self.assertTrue((b / "goldens" / "t-gap.json").is_file())
        self.assertNotIn("t-gap", (b / "held-out" / "cases.jsonl").read_text())
        # t-rows is still held out and still sealed.
        self.assertTrue(working["t-rows"]["keySealed"])
        self.assertIn("t-rows", (b / "held-out" / "cases.jsonl").read_text())

    def test_a_sealed_key_a_working_line_still_names_is_never_dropped(self):
        make_set(self.tmp / "a")
        b = self.tmp / "b"
        set_store.write_set("t", set_store.rows_from_set(self.tmp / "a", "t", "w", "x"), b)
        # A dev line that still says keySealed and also carries a golden of its
        # own: the sealed golden it named stays where it is.
        lines = [json.loads(l) for l in (b / "cases.jsonl").read_text().splitlines()]
        for c in lines:
            if c["qid"] == "t-gap":
                c["split"] = "dev"
                c["golden"] = {"kind": "unanswerable", "status": "provisional", "rubric": "other"}
        (b / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in lines))
        set_store.ledger.seal_set(b)
        self.assertIn("says no", (b / "held-out" / "cases.jsonl").read_text())

    def test_eval_toml_is_kept(self):
        make_set(self.tmp / "a")
        (self.tmp / "b").mkdir()
        (self.tmp / "b" / "eval.toml").write_text("[model]\n")
        set_store.write_set("t", set_store.rows_from_set(self.tmp / "a", "t", "w", "x"), self.tmp / "b")
        self.assertEqual((self.tmp / "b" / "eval.toml").read_text(), "[model]\n")

    def test_an_unknown_golden_status_is_refused(self):
        # `suspect` is the judge's doubt about a golden, not a golden status.
        with self.assertRaises(ValueError):
            set_store.golden_row({"qid": "x", "golden": {"status": "suspect"}}, None, "t", "w", "x")

    def test_every_status_a_file_may_carry_is_stored(self):
        # Storage once refused ambiguous, invalid and verified_wrong, which a
        # set's files allow, so storing such a set failed.
        from boxes.golden_rules import STATUSES
        for st in STATUSES:
            row = set_store.golden_row({"qid": "x", "golden": {"status": st}}, None, "t", "w", "x")
            self.assertEqual(row["status"], st)

    def test_a_key_that_needs_review_says_why(self):
        row = set_store.golden_row({"qid": "x", "golden": {"status": "provisional", "value": 1}}, None, "t", "w",
                                   "x", "needs_review", "disagreed")
        self.assertEqual((row["needs_review_because"], row["golden_json"]), ("disagreed", ""))
        # Read back, the case carries it as the set file writes it.
        self.assertEqual(set_store.to_case({"qid": "x"}, row, [], "dev")["golden"]["needsReviewBecause"], "disagreed")
        with self.assertRaises(ValueError):
            set_store.golden_row({"qid": "x", "golden": {}}, None, "t", "w", "x", "needs_review", "guess")

    def test_no_set_meta_is_refused_with_a_fix(self):
        with self.assertRaises(SystemExit) as e:
            set_store.write_set("t", {"case": [], "golden": [], "set_meta": []}, self.tmp / "b")
        self.assertIn("Fix:", str(e.exception))


class Rules(unittest.TestCase):
    def rows(self):
        meta = [{"target": "t", "revision": 1, "set_json": json.dumps({"name": "n"})}]
        return {"set_meta": meta, "case": [], "golden": [], "review": []}

    def case(self, qid, rev, **kw):
        return {"target": "t", "qid": qid, "revision": rev, "question": f"{qid} r{rev}", "split": "dev",
                "state": "selected", **kw}

    def golden(self, qid, rev, status, value):
        return {"target": "t", "qid": qid, "revision": rev, "kind": "scalar", "status": status,
                "value_json": json.dumps(value)}

    def written(self, rows):
        d = pathlib.Path(tempfile.mkdtemp())
        counts = set_store.write_set("t", rows, d)
        cases = {json.loads(l)["qid"]: json.loads(l) for l in (d / "cases.jsonl").read_text().splitlines()}
        shutil.rmtree(d)
        return counts, cases

    def test_the_highest_revision_wins_in_any_order(self):
        r = self.rows()
        r["case"] = [self.case("a", 2), self.case("a", 1), self.case("a", 3), self.case("a", 1)]
        r["golden"] = [self.golden("a", 2, "verified", {"n": 2}), self.golden("a", 1, "verified", {"n": 1})]
        _, cases = self.written(r)
        self.assertEqual(cases["a"]["question"], "a r3")
        self.assertEqual((cases["a"]["golden"]["value"], cases["a"]["goldenRevision"]), ({"n": 2}, 2))

    def test_a_split_moves_only_from_held_out_to_working(self):
        r = self.rows()
        # holdout to test: not a move a split may make.
        r["case"] = [self.case("a", 2, split="test"), self.case("a", 1, split="holdout"),
                     # holdout to working, as a new revision: kept; then back: ignored.
                     self.case("b", 1, split="holdout"), self.case("b", 2, split="dev"),
                     self.case("b", 3, split="holdout"),
                     # working never moves out.
                     self.case("c", 1, split="dev"), self.case("c", 2, split="test")]
        _, cases = self.written(r)
        self.assertEqual({q: c["split"] for q, c in cases.items()}, {"a": "holdout", "b": "dev", "c": "dev"})

    def test_only_selected_cases_are_written(self):
        r = self.rows()
        r["case"] = [self.case("a", 1), self.case("b", 1, state="candidate"), self.case("c", 1),
                     self.case("c", 2, state="retired")]
        counts, cases = self.written(r)
        self.assertEqual((set(cases), counts["not_selected"]), ({"a"}, 2))

    def test_another_targets_rows_are_not_read(self):
        r = self.rows()
        r["case"] = [self.case("a", 1), {**self.case("b", 1), "target": "other"}]
        _, cases = self.written(r)
        self.assertEqual(set(cases), {"a"})

    def test_a_repaired_key_is_scored_until_a_review_rejects_it(self):
        r = self.rows()
        r["case"] = [self.case(q, 1) for q in "abc"]
        r["golden"] = [self.golden(q, 1, "repaired", 1) for q in "abc"]
        r["review"] = [{"target": "t", "qid": "b", "revision": 1, "decision": "accept", "at": "1"},
                       {"target": "t", "qid": "c", "revision": 1, "decision": "reject", "at": "1"}]
        _, cases = self.written(r)
        self.assertEqual({q: c["golden"]["status"] for q, c in cases.items()},
                         {"a": "repaired", "b": "verified", "c": "invalid"})

    def test_a_review_counts_only_for_the_content_it_saw(self):
        r = self.rows()
        r["case"] = [self.case(q, 1) for q in "ab"]
        r["golden"] = [{**self.golden(q, 1, "needs_review", 1), "content_sha": "new"} for q in "ab"]
        r["review"] = [{"target": "t", "qid": "a", "revision": 1, "decision": "accept", "at": "1", "golden_sha": "old"},
                       {"target": "t", "qid": "b", "revision": 1, "decision": "accept", "at": "1", "golden_sha": "new"}]
        _, cases = self.written(r)
        self.assertEqual({q: c["golden"]["status"] for q, c in cases.items()}, {"a": "needs_review", "b": "verified"})
        self.assertEqual(cases["b"]["goldenSha"], "new")

    def test_a_key_that_needs_review_is_scored_only_after_an_accept(self):
        r = self.rows()
        r["case"] = [self.case(q, 1) for q in "abcd"]
        r["golden"] = [self.golden("a", 1, "needs_review", 1), self.golden("b", 1, "needs_review", 1),
                       self.golden("c", 2, "needs_review", 1), self.golden("d", 1, "needs_review", 1)]
        r["review"] = [{"target": "t", "qid": "b", "revision": 1, "decision": "accept", "at": "1"},
                       # an accept of an older revision does not carry to a new one
                       {"target": "t", "qid": "c", "revision": 1, "decision": "accept", "at": "1"},
                       {"target": "t", "qid": "d", "revision": 1, "decision": "accept", "at": "1"},
                       {"target": "t", "qid": "d", "revision": 1, "decision": "reject", "at": "2"}]
        counts, cases = self.written(r)
        self.assertEqual({q: c["golden"]["status"] for q, c in cases.items()},
                         {"a": "needs_review", "b": "verified", "c": "needs_review", "d": "invalid"})
        self.assertEqual((counts["needs_review"], counts["verified"], counts["invalid"]), (2, 1, 1))

    def test_a_tie_goes_to_the_row_read_last(self):
        self.assertEqual(set_store.latest([{"target": "t", "qid": "a", "revision": 1, "v": "stored"},
                                           {"target": "t", "qid": "a", "revision": 1, "v": "local"}])
                         [("t", "a")]["v"], "local")

    def test_set_json_is_written_as_stored(self):
        # No reading of an older per-target history package: a set stored
        # that way is converted once, not read around.
        import record  # it imports check_contamination's HISTORY_PACKAGE
        self.assertEqual(set_store.HISTORY_PACKAGE, record.HISTORY_PACKAGE)
        sj = {"name": "n", "truthPackage": "optimization", "truthModel": "truth/t/truth.malloy"}
        meta = [{"target": "t", "revision": 1, "set_json": json.dumps(sj)}]
        with tempfile.TemporaryDirectory() as d:
            set_store.write_set("t", {"set_meta": meta, "case": [], "golden": [], "review": []}, pathlib.Path(d))
            self.assertEqual(json.loads((pathlib.Path(d) / "set.json").read_text()), sj)


class DanglingHashesTest(unittest.TestCase):
    def test_every_member_and_answer_hash_names_a_stored_row(self):
        rows = {"case": [{"target": "t", "qid": "a", "content_sha": "c1"}],
                "golden": [{"target": "t", "qid": "a", "content_sha": "g1"},
                           {"target": "u", "qid": "b", "content_sha": "g2"}],
                "set_member": [{"target": "t", "set_sha": "s1", "qid": "a", "case_sha": "c1", "golden_sha": "g1"},
                               {"target": "t", "set_sha": "s1", "qid": "b", "case_sha": "c2", "golden_sha": "g2"}],
                "answer": [{"target": "t", "run_id": "r1", "qid": "a", "case_sha": "c1", "golden_sha": ""},
                           {"target": "t", "run_id": "r1", "qid": "b", "case_sha": "c2", "golden_sha": "g2"}]}
        missing = set_store.dangling_hashes(rows)
        # g2 is stored for another target, so it does not resolve b's in t.
        self.assertEqual([(m["table"], m["column"], m["qid"], m["sha"], m["by"]) for m in missing], [
            ("answer", "case_sha", "b", "c2", "r1"), ("answer", "golden_sha", "b", "g2", "r1"),
            ("set_member", "case_sha", "b", "c2", "s1"), ("set_member", "golden_sha", "b", "g2", "s1")])
        self.assertEqual(set_store.dangling_lines(missing), [
            "t/b: case_sha c2 named by answer r1; golden_sha g2 named by answer r1; "
            "case_sha c2 named by set_member s1; golden_sha g2 named by set_member s1"])
        self.assertEqual(set_store.dangling_hashes({**rows, "set_member": rows["set_member"][:1],
                                                    "answer": rows["answer"][:1]}), [])


class SetBehindTest(unittest.TestCase):
    def test_older_content_and_a_missing_question_are_behind_and_a_local_change_is_not(self):
        g = {"kind": "scalar", "status": "verified", "value": {"n": 1}}
        file_cases = [{"qid": "same", "question": "q", "split": "dev", "golden": g},
                      {"qid": "old", "question": "q", "split": "dev", "golden": g},
                      {"qid": "local", "question": "q", "split": "dev", "goldenRevision": 3,
                       "golden": {**g, "value": {"n": 7}}},
                      {"qid": "stamped", "question": "q", "split": "dev", "goldenSha": "s9",
                       "golden": {**g, "status": "invalid"}}]
        at = "2026-12-01T00:00:00+00:00"
        row = lambda c, rev, **over: {**set_store.golden_row({**c, "goldenRevision": rev}, None, "t", "w", at),  # noqa: E731
                                      **over}
        stored = {"golden": [row(file_cases[0], 4),              # the same content, renumbered: current
                             row(file_cases[1], 1), row({**file_cases[1], "golden": {**g, "value": {"n": 2}}}, 2),
                             row(file_cases[2], 2, value_json="{}"),   # the file's revision 3 is newer
                             row(file_cases[0], 5, qid="stamped", content_sha="s9")],
                  "case": [set_store.case_row({"qid": "gone", "question": "q", "split": "dev"}, "t", "w", at)]}
        with tempfile.TemporaryDirectory() as d:
            d = pathlib.Path(d)
            (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in file_cases))
            got = set_store.set_behind(d, "t", stored)
        self.assertEqual([(m["qid"], m["table"], m["why"], m["file_revision"], m["stored_revision"]) for m in got],
                         [("gone", "case", "missing", None, 1), ("old", "golden", "older", 1, 2)])

    def test_a_golden_with_no_status_compares_as_the_row_storage_wrote(self):
        """Storage writes a statusless golden as provisional. The file was
        rebuilt as needs_review, so its content matched no stored row, and
        the set read as behind on its revision number."""
        g = {"kind": "scalar", "value": {"n": 2}}
        c = {"qid": "q1", "question": "q", "split": "dev", "golden": g}
        at = "2026-12-01T00:00:00+00:00"
        stored = {"golden": [set_store.golden_row({**c, "goldenRevision": 1, "golden": {**g, "value": {"n": 1}}},
                                                  None, "t", "w", at),
                             set_store.golden_row({**c, "goldenRevision": 2}, None, "t", "w", at)]}
        self.assertEqual(stored["golden"][1]["status"], "provisional")
        with tempfile.TemporaryDirectory() as d:
            d = pathlib.Path(d)
            (d / "cases.jsonl").write_text(json.dumps({**c, "goldenRevision": 1}) + "\n")
            self.assertEqual(set_store.set_behind(d, "t", stored), [])


class ShippedSets(unittest.TestCase):
    """Every set shipped under examples/ seeds an empty store from its file
    alone: each caseSha and goldenSha stamp names the row the file makes."""

    def test_each_stamp_names_the_row_its_set_file_makes(self):
        import record
        root = pathlib.Path(__file__).resolve().parents[3] / "examples"
        sets = sorted(p.parent for p in root.glob("*/**/set.json") if (p.parent / "cases.jsonl").is_file())
        self.assertIn(root / "feederwatch-evals" / "quality", sets)
        stale, n = [], 0
        for d in sets:
            rows = set_store.rows_from_set(d, "t", "", "")
            cases = {c["qid"]: c for c in set_store.read_cases(d)}
            for t, stamp in (("case", "caseSha"), ("golden", "goldenSha")):
                for r in rows[t]:
                    want = cases[r["qid"]].get(stamp)
                    n += bool(want)
                    if want and want != record.content_sha(r):
                        stale.append(f"{d.name}/{r['qid']} {stamp}")
        self.assertEqual(stale, [])
        self.assertEqual(n, 6)


if __name__ == "__main__":
    unittest.main()
