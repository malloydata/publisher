"""convert_set.py: an old set turned into the go-forward shape, marking what
needs a judgement instead of guessing it."""
import json
import pathlib
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "eval-answer" / "scripts"))

import convert_set  # noqa: E402
import ledger  # noqa: E402

OLD = [
    {"qid": "a", "question": "Summer sales?", "split": "dev", "expectedEntities": {"required": ["measure:o:s"]},
     "golden": {"kind": "scalar", "value": {"s": 1.5}, "status": "verified", "rubric": "Correct if about 1.5.",
                "mustState": "about 1.5"}},
    {"qid": "b", "question": "Best customers?", "split": "dev",
     "golden": {"kind": "criteria", "status": "verified", "rubric": "Says best is undefined."}},
    {"qid": "c", "question": "Orders?", "split": "holdout",
     "golden": {"kind": "scalar", "value": {"n": 3}, "status": "verified", "rubric": "Correct if 3."}},
    {"qid": "d", "question": "No golden yet?", "split": "dev"},
]


class Convert(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.set = pathlib.Path(t.name)
        (self.set / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": 1, "conventions": [
            "\"Summer\" means 25 May to 15 September. Applies to questions about summer."]}))
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in OLD))
        ledger.seal_set(self.set)

    def test_it_says_what_is_left_without_writing(self):
        before = (self.set / "cases.jsonl").read_text()
        res = convert_set.convert(self.set)
        self.assertEqual(res["marked"], {q: ["authority", "definitions", "rubric"] for q in "abc"})
        self.assertIn("convention 'summer'", res["conventions"][0])
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)

    def test_it_converts_what_needs_no_judgement_and_marks_the_rest(self):
        convert_set.convert(self.set, write=True)
        cases = {c["qid"]: c for c in ledger.read_cases(self.set)}
        a = cases["a"]["golden"]
        self.assertEqual(a["rubric"], {"notes": "Correct if about 1.5.",
                                       "readings": [{"reading": "the golden's value", "value": {"s": 1.5}}]})
        self.assertEqual(a["toSupply"], ["authority", "definitions", "rubric"])
        self.assertNotIn("authority", a)                 # never guessed
        self.assertEqual((a["value"], cases["a"]["question"], a["status"]), ({"s": 1.5}, "Summer sales?", "verified"))
        self.assertEqual(cases["b"]["golden"]["rubric"], {"notes": "Says best is undefined."})
        self.assertNotIn("golden", cases["d"])
        # The held-out golden is converted and sealed again.
        self.assertEqual(cases["c"]["golden"]["rubric"]["notes"], "Correct if 3.")
        self.assertNotIn("Correct if 3.", (self.set / "cases.jsonl").read_text())
        [conv] = json.loads((self.set / "set.json").read_text())["conventions"]
        self.assertEqual((conv["id"], conv["term"], conv["questions"]), ("summer", "Summer", []))
        self.assertNotIn("source", conv)

    def test_a_route_beside_a_missing_definition_becomes_the_values_derivation(self):
        # The old shape (paid run 7's base lines): a hand-built route beside `missing`.
        route = {"query": "run: o -> { where: d ? @2025-06 to @2025-09; aggregate: s is total }", "reading": 0,
                 "why": "w", "source": "o", "view": "", "joins": [], "fields": ["d", "total"],
                 "needs": ["dimension:o:d", "measure:o:total"], "state": "reproduces", "note": ""}
        old = [{"qid": "a", "model": "m1", "state": "reproduces", "routes": [route],
                "missing": [{"term": "summer", "why": "no season field"}]},
               {"qid": "b", "model": "m1", "state": "reproduces", "routes": [route], "missing": []},
               {"qid": "d", "model": "m1", "state": "nothing_to_find", "routes": [], "missing": [{"term": "x"}]}]
        (self.set / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in old))
        (self.set / "held-out").mkdir(exist_ok=True)
        (self.set / "held-out" / "routes.jsonl").write_text(json.dumps({**old[0], "qid": "c"}) + "\n")
        # `b` holds a route that says of itself nowhere where it came from: it was the golden agent's.
        self.assertEqual(convert_set.convert(self.set)["routes"], ["a", "b", "c"])
        self.assertEqual(ledger.read_jsonl(self.set / "routes.jsonl"), old)        # nothing written yet
        convert_set.convert(self.set, write=True)
        a, b, d = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual((a["routes"], a["state"], [m["term"] for m in a["missing"]]),
                         ([], "nothing_to_find", ["summer"]))
        self.assertEqual(a["derivation"], [{"query": route["query"], "reading": 0, "why": "w",
                                            "state": "reproduces", "note": ""}])
        self.assertEqual((b, d), ({**old[1], "routes": [{**route, "origin": "golden_agent"}]}, old[2]))
        [c] = ledger.read_jsonl(self.set / "held-out" / "routes.jsonl")
        self.assertEqual((c["routes"], len(c["derivation"])), ([], 1))
        # Converted once, it is left as it is.
        self.assertEqual(convert_set.convert(self.set, write=True)["routes"], [])

    def test_a_route_s_copies_become_routes_and_every_route_says_where_it_came_from(self):
        route = {"query": "run: o -> { aggregate: s is total }", "reading": 0, "why": "w", "source": "o", "view": "",
                 "joins": [], "fields": ["total"], "needs": ["measure:o:total"], "state": "reproduces", "note": "",
                 "copies": [{"source": "ov", "model_path": "index.malloy", "query": "run: ov -> { aggregate: s is total }",
                             "state": "reproduces", "note": "", "built": "extend"},
                            {"source": "app", "model_path": "index.malloy", "query": "run: app -> { aggregate: s is total }",
                             "state": "differs", "note": "s differ", "built": "query"}]}
        (self.set / "routes.jsonl").write_text(json.dumps({"qid": "a", "model": "m1", "state": "reproduces",
                                                           "routes": [route], "missing": []}) + "\n")
        self.assertEqual(convert_set.convert(self.set, write=True)["routes"], ["a"])
        [a] = ledger.read_jsonl(self.set / "routes.jsonl")
        self.assertEqual([(r["source"], r["origin"], r.get("from"), r["state"], r["needs"]) for r in a["routes"]],
                         [("o", "golden_agent", None, "reproduces", ["measure:o:total"]),
                          ("ov", "copy", "o", "reproduces", ["measure:ov:total"]),
                          ("app", "copy", "o", "differs", ["measure:app:total"])])
        self.assertNotIn("copies", a["routes"][0])
        self.assertEqual((a["routes"][2]["built"], a["routes"][2]["model_path"], a["routes"][2]["note"]),
                         ("query", "index.malloy", "s differ"))
        self.assertEqual(convert_set.convert(self.set, write=True)["routes"], [])

    def test_a_converted_set_is_left_as_it_is(self):
        convert_set.convert(self.set, write=True)
        once = (self.set / "cases.jsonl").read_text(), (self.set / "set.json").read_text()
        convert_set.convert(self.set, write=True)
        self.assertEqual(((self.set / "cases.jsonl").read_text(), (self.set / "set.json").read_text()), once)

    def test_a_stamp_from_storage_names_the_row_the_converted_golden_makes(self):
        cases = ledger.read_cases(self.set)
        cases[0]["goldenSha"] = "stale"
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        convert_set.convert(self.set, write=True)
        import record_io
        import set_store
        c = ledger.read_cases(self.set)[0]
        self.assertEqual(c["goldenSha"], record_io.content_sha(set_store.golden_row(c, None, "t", "", "")))

    def test_a_supplied_part_is_no_longer_marked(self):
        convert_set.convert(self.set, write=True)
        cases = ledger.read_cases(self.set)
        cases[0]["golden"].update(authority="data", definitions=[])
        cases[0]["golden"]["toSupply"] = ["rubric"]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        res = convert_set.convert(self.set, write=True)
        self.assertEqual(res["marked"]["a"], ["rubric"])


if __name__ == "__main__":
    unittest.main()
