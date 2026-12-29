"""Finishing a Measurement measures only the items with no result, and makes a new Measurement that names the old."""
import dataclasses
import pathlib
import shutil
import tempfile
import unittest
from unittest import mock

import boxes  # noqa: F401
from boxes import answer_fixtures as F
from boxes import finish, fixtures, measure_answer, measure_search, pin
from boxes.store import Store

import agent_harness  # noqa: E402
import run_baseline as rb  # noqa: E402


def mended(args):
    """The fixture server, now answering the search that failed."""
    if args["search_targets"][0].get("search_text") == "fails":
        return fixtures.response(fixtures.SALES, text="fails")
    return fixtures.send(args)


class Search(unittest.TestCase):
    def test_only_the_failed_item_is_measured_again(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            w = pin.workload(fixtures.write_set(root))
            old = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send, settings={"timeout": 5})
            todo = finish.unfinished(old, w)
            self.assertEqual([it["qid"] for it in todo], ["broken"])
            sent = []
            part = measure_search.measure(todo, fixtures.SUBJECT, w.id, lambda x: sent.append(x) or mended(x),
                                          settings={"timeout": 5})
            new = finish.finish(old, part, w)
            self.assertEqual(len(sent), 1)
            self.assertEqual((new.finished, new.finishes, new.parents()[-1]), (True, old.id, old.id))
            self.assertNotEqual(new.id, old.id)
            self.assertEqual(new.items[:3], old.items[:3])
            self.assertEqual([i["qid"] for i in new.items], ["found", "missed", "nogolden", "broken"])
            st = Store(root / "record", "p")
            st.write_measurement(old, fixtures.SUBJECT, w)
            st.write_measurement(new, fixtures.SUBJECT, w)
            self.assertEqual(st.measurement(new.id), new)
            self.assertEqual(st.lineage(old.id), [("measurement", new.id)])
            # A release the server did not say the first time is unknown, not another setting; another one is.
            on = lambda m, r: dataclasses.replace(m, settings={**m.settings, "serverRelease": r})  # noqa: E731
            got = finish.finish(old, on(part, "0.31.0"), w)
            self.assertEqual((got.finishes, got.settings["serverRelease"]), (old.id, "0.31.0"))
            with self.assertRaisesRegex(finish.FinishRefused, "another settings"):
                finish.finish(on(old, "0.30.0"), on(part, "0.31.0"), w)

    def test_items_measured_another_way_do_not_finish_it(self):
        with tempfile.TemporaryDirectory() as t:
            w = pin.workload(fixtures.write_set(pathlib.Path(t)))
            old = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send, settings={"timeout": 5})
            part = measure_search.measure(finish.unfinished(old, w), fixtures.SUBJECT, w.id, mended,
                                          settings={"timeout": 60})
            with self.assertRaises(finish.FinishRefused) as e:
                finish.finish(old, part, w)
            self.assertEqual(str(e.exception), "Refused: the new items were measured with another settings ({'scope': "
                             "{'environment': 'e', 'package': 'p', 'model_path': 'm.malloy'}, 'timeout': 60}, not "
                             "{'scope': {'environment': 'e', 'package': 'p', 'model_path': 'm.malloy'}, 'timeout': 5}), "
                             f"so they do not finish measurement {old.id}. Fix: measure them as it was measured.")


class Answer(unittest.TestCase):
    """The answer run from saved files: a transcript that was missing is read once it is there. No model call."""

    def test_a_transcript_saved_later_finishes_the_measurement(self):
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        set_dir = F.write_set(root)
        run = F.make_run(root / "run", {"fix": "match", "fix2": "no_match", "keep": "match", "held": "match"})
        F.finish(run, set_dir, "m1")
        w = pin.workload(set_dir)
        kept = run / "artifacts" / "fix2" / "answerer.jsonl"
        saved = kept.read_text()
        kept.unlink()
        with mock.patch.object(agent_harness, "claude", side_effect=AssertionError("a model was called")):
            old = measure_answer.measure_run(run, w.items, F.subject("m1"), w.id, set_dir)
            self.assertEqual([(i["qid"], i["error"]) for i in old.items if i["error"]],
                             [("fix2", "no saved transcript")])
            kept.write_text(saved)
            todo = finish.unfinished(old, w)
            part = measure_answer.measure_run(run, todo, F.subject("m1"), w.id, set_dir)
        new = finish.finish(old, part, w)
        self.assertEqual(([it["qid"] for it in todo], new.finished, new.finishes), (["fix2"], True, old.id))
        self.assertEqual(next(i for i in new.items if i["qid"] == "fix2")["event"]["answer_text"], "It is 5 for fix2.")


if __name__ == "__main__":
    unittest.main()
