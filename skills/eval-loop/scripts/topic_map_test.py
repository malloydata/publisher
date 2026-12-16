"""topic_map.py: the held-out questions' text and topics, never their goldens.

  cd skills/eval-loop/scripts && python3 -m unittest topic_map_test
"""
import contextlib
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import topic_map  # noqa: E402

CASES = [
    {"qid": "d1", "question": "Orders last week?", "split": "dev", "tags": ["orders"],
     "golden": {"kind": "scalar", "status": "verified", "value": {"n": 12}}},
    {"qid": "h1", "question": "Orders by region?", "split": "holdout", "tags": ["orders", "region"],
     "golden": {"kind": "rows", "status": "verified", "value": [{"region": "North", "n": 4711931}]}},
    {"qid": "t1", "question": "Returns this year?", "split": "test", "tags": ["returns"],
     "golden": {"kind": "scalar", "status": "verified", "rubric": "Says 8806 returns."}},
]


class TopicMapTest(unittest.TestCase):
    def setUp(self):
        self.set = pathlib.Path(tempfile.mkdtemp())
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
        topic_map.ledger.seal_set(self.set)

    def tearDown(self):
        shutil.rmtree(self.set, ignore_errors=True)

    def test_held_out_questions_and_their_topics(self):
        m = topic_map.topic_map(self.set)
        self.assertEqual(m["topics"]["orders"], {"dev": 1, "holdout": 1, "test": 0})
        self.assertEqual(m["topics"]["returns"], {"dev": 0, "holdout": 0, "test": 1})
        self.assertEqual([(h["qid"], h["question"], h["covered"]) for h in m["held_out"]],
                         [("h1", "Orders by region?", True), ("t1", "Returns this year?", False)])

    def test_it_prints_no_key(self):
        for flags in ([], ["--json"]):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(topic_map.main(["--set", str(self.set), *flags]), 0)
            for secret in ("4711931", "8806", "North"):
                self.assertNotIn(secret, out.getvalue())
        self.assertIn("t1 [test] returns  NOT COVERED: Returns this year?",
                      topic_map.render(topic_map.topic_map(self.set)))


if __name__ == "__main__":
    unittest.main()
