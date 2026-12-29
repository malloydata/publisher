"""Tests for boxes/pin_rules.py: Pin's rules, each with one home."""
import itertools
import json
import pathlib
import tempfile
import unittest

from boxes import pin_rules as P

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent


def run(replies, **kw):
    """`ready` over scripted probe replies, on a clock that moves 10 s a read."""
    it = iter(replies)
    calls = []

    def probe():
        calls.append(1)
        r = next(it)
        if isinstance(r, Exception):
            raise r
        return r
    clock = itertools.count(0, 10)
    out = P.ready(probe, clock=lambda: next(clock), sleep=lambda _s: None, **kw)
    return out, len(calls)


class Ready(unittest.TestCase):
    def test_two_semantic_answers_in_a_row(self):
        self.assertEqual(run([("indexing", "1/9"), ("semantic", None), ("indexing", "2/9"),
                              ("semantic", None), ("semantic", None)]),
                         ((True, "semantic retrieval ready (2 consecutive probes, 5 total)", "semantic"), 5))

    def test_no_provider_is_ready_as_lexical(self):
        self.assertEqual(run([(None, None)])[0][0::2], (True, "lexical"))

    def test_what_waiting_cannot_change_stops_at_once(self):
        for reply, said in ((("error", "too-many-entities"), "Upgrade Publisher"),
                            (("lexical", "credential-withheld"), "no embedding key for now"),
                            (("bm25", None), "unrecognised retrieval value 'bm25'"),
                            (P.AuthRequired(401, "http://h/mcp"), "refused the probe's sign-in")):
            (ok, msg, mode), calls = run([reply])
            self.assertEqual((ok, mode, calls), (False, None, 1), reply)
            self.assertIn(said, msg)

    def test_a_build_that_stops_moving_fails_after_the_stall_window(self):
        (ok, msg, _), calls = run([("indexing", "3/9")] * 100)
        self.assertFalse(ok)
        self.assertTrue(msg.startswith("no progress for 120s"), msg)
        self.assertLess(calls, 20)

    def test_answers_read_elsewhere_count_first(self):
        self.assertEqual(run([], seen=[("semantic", None)] * 2)[1], 0)
        self.assertEqual(run([("semantic", None)], seen=[("semantic", None)])[1], 1)

    def test_a_stale_model_is_refused_and_only_the_override_lets_it_through(self):
        stale = {"read": True, "stale": True, "message": "compile failed"}
        ok, said, _ = P.ready(None, model=stale, where=("http://p", "e", "pk"), stale_override="Pass --x.")
        self.assertFalse(ok)
        self.assertIn("serves package pk in e stale", said)
        self.assertTrue(said.endswith("Pass --x."))
        self.assertTrue(P.ready(None, model=stale, allow_stale=True)[0])
        self.assertEqual(P.ready(None, model={"read": False, "stale": None}), (True, "no search to check", None))


class IndexReading(unittest.TestCase):
    def test_each_status_reads_as_a_search_answer_would(self):
        self.assertEqual([P.index_reading(i) for i in (
            {"status": "ready"}, {"status": "indexing", "embeddedRows": 2, "totalRows": 9},
            {"status": "lexical"}, {"status": "lexical", "reason": "credential-withheld"},
            {"status": "lexical", "reason": "vectors-rebuilding"},
            {"status": "error", "reason": "provider-error"}, None)],
            [("semantic", None), ("indexing", "2/9"), (None, None), ("lexical", "credential-withheld"),
             ("indexing", None), ("error", "provider-error"), (None, None)])


class Items(unittest.TestCase):
    def test_an_unscorable_key_is_left_out_unless_every_one_is(self):
        cases = [{"qid": "a", "golden": {"status": "verified"}}, {"qid": "b", "golden": {"status": "provisional"}},
                 {"qid": "c"}, {"qid": "d", "golden": {"value": 1}}]
        kept, left = P.items(cases)
        # A golden with no status is Golden's provisional (golden_rules.status_of), so it is left out too.
        self.assertEqual(([c["qid"] for c in kept], left),
                         (["a"], {"b": "golden_provisional", "c": "golden_missing", "d": "golden_provisional"}))
        every = [{"qid": "b", "golden": {"status": "provisional"}}, {"qid": "c"}]
        self.assertEqual(P.items(every), (every, {}))


class WritePins(unittest.TestCase):
    def test_every_runner_writes_the_same_core(self):
        out = pathlib.Path(tempfile.mkdtemp())
        pins = {k: None for k in P.PIN_KEYS} | {"runId": "r", "target": "local", "answererModel": None,
                                                "phase": "replay", "started": "t"}
        P.write_pins(out, pins)
        self.assertEqual(set(json.loads((out / "run.json").read_text())), set(pins))
        del pins["servedRevision"]
        with self.assertRaises(ValueError) as e:
            P.write_pins(out, pins)
        self.assertIn("run.json would lack servedRevision", str(e.exception))

    def test_each_runner_calls_it(self):
        for name in ("run_baseline.py", "retrieval_replay.py", "query_replay.py"):
            src = (SCRIPTS / name).read_text()
            self.assertIn("pin_rules.write_pins(", src, name)
            self.assertNotIn('"run.json").write_text(json.dumps(ledger.run_config', src, name)


class SetAudit(unittest.TestCase):
    """Pin says whether a set may be measured: R begin and eval.py check ask it."""

    def test_the_gaps_that_stop_a_run_and_the_ones_growing_closes(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(d, ignore_errors=True))
        (d / "cases.jsonl").write_text("".join(json.dumps({"qid": f"q{i}", "question": f"how many {i}",
                                                           "split": "dev"}) + "\n" for i in range(3)))
        r, stop = P.set_audit(d)
        self.assertEqual(stop, r["gaps"])
        self.assertTrue(stop)
        _, growing = P.set_audit(d, growing=True)
        from boxes.collect_rules import GAPS_GROWING_FIXES
        self.assertEqual(growing, [g for g in r["gaps"] if g["check"] not in GAPS_GROWING_FIXES])

    def test_an_unreadable_set_is_not_passed(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(d, ignore_errors=True))
        (d / "cases.jsonl").write_text("[1]\n")
        with self.assertRaises(ValueError):
            P.set_audit(d)

    def test_no_caller_applies_the_stop_rule_itself(self):
        for f in ("record.py", "check_set.py"):
            self.assertNotIn("stopping_gaps", (SCRIPTS / f).read_text(), f)


def built(**parts):
    """An embedding-index object as main's server gives it once built (engine_state.fcjStatusOf, under `fcj`),
    with a whole build of 281 rows unless `parts` say otherwise."""
    build = {"catalog": {}, "summaries": {"stored": 6, "sources": 6},
             "docParts": {"longDocs": 12, "byModel": 12, "byRules": 0},
             "questions": {"nodes": 68, "written": 0, "reused": 68, "missing": 0},
             "vectors": {"rows": 281, "embedded": 0, "reused": 281, "deleted": 0, "charsEmbedded": 0, "dims": 1536},
             "keywordDocs": 281, "ms": 14200}
    for part, value in parts.items():
        build[part] = value if not isinstance(value, dict) else {**build.get(part, {}), **value}
    return {"status": "ready", "totalRows": 281, "embeddedRows": 281, "totalEntities": 77, "embeddedEntities": 77,
            "fcj": {"engine": "fcj", "status": "ready", "build": build}}


class TheIndexAMeasurementRanOn(unittest.TestCase):
    """Paid run 10: one server built its search index 22 times, and checks ran against whatever index they met:
    281 rows, 131 with most questions missing, or 77 with no model output and no vectors. Each measurement keeps
    the build's report as the server gave it and a few counts, and none is made on an index that is not whole."""

    def test_an_index_rebuilt_on_the_same_content_holds_the_same(self):
        from boxes import pin_rules as P
        a = P.index_counts(built())
        b = P.index_counts(built(questions={"written": 68, "reused": 0}, ms=9100,
                                 vectors={"embedded": 281, "reused": 0, "charsEmbedded": 9000}))
        self.assertNotEqual(P.index_line(a), P.index_line(b))
        self.assertEqual(P.index_identity(a), P.index_identity(b))
        self.assertEqual(P.index_identity(a)["questions"], {"nodes": 68, "missing": 0})
        other = built()
        other["totalEntities"] = 76
        self.assertNotEqual(P.index_identity(P.index_counts(other)), P.index_identity(a))
        # The chat model split the long docs otherwise: the same docs, so the same index.
        split = P.index_counts(built(docParts={"byModel": 9, "byRules": 3}))
        self.assertEqual(P.index_identity(split), P.index_identity(a))
        self.assertNotEqual(P.index_identity(P.index_counts(built(docParts={"longDocs": 11}))), P.index_identity(a))
        skipped = P.index_counts(built(questions={"skipped": "the per-sync LLM call limit ran out"}))
        self.assertNotEqual(P.index_identity(skipped), P.index_identity(a))

    def test_the_counts_r_prints_are_read_by_presence(self):
        from boxes import pin_rules as P
        c = P.index_counts(built())
        self.assertEqual((c["status"], c["embeddedRows"], c["totalRows"], c["questions"], c["vectors"]["dims"]),
                         ("ready", 281, 281, {"nodes": 68, "written": 0, "reused": 68, "missing": 0}, 1536))
        self.assertEqual(P.index_line(c), "the search index is ready: 281 of 281 rows hold a vector (1536 dims); "
                         "questions: 0 written, 68 reused, 0 missing of 68 fields; long docs: 12 split by the "
                         "model, 0 by rules; built in 14.2 s")
        # A server that says less says less, and nothing is made up: the report's fields are changing.
        self.assertEqual(P.index_counts({"status": "ready"}), {"status": "ready"})
        self.assertEqual(P.index_line({"status": "ready"}), "the search index is ready")
        self.assertEqual(P.index_counts(None), {})
        self.assertEqual(P.index_line({}), "")
        # What a measurement stores: the object as the server gave it, and those counts.
        raw = built()
        kept = P.index_record(raw)
        self.assertEqual((kept["report"], kept["counts"], kept["line"]), (raw, c, P.index_line(c)))
        self.assertIsNone(P.index_record(None))

    def test_a_whole_index_is_measured_on(self):
        from boxes import pin_rules as P
        self.assertIsNone(P.index_not_whole(built(), "semantic+model"))
        # Every question written again is whole: it is another index, and the check says its counts.
        self.assertIsNone(P.index_not_whole(built(questions={"written": 68, "reused": 0}), "semantic+model"))
        # A server with no model and no embeddings builds neither: that is its mode, not a partial index.
        plain = built(questions={"nodes": 68, "written": 0, "reused": 0, "missing": 68, "skipped": "no LLM is configured"},
                      vectors={"rows": 0, "dims": 0, "skipped": "no embedding provider"})
        self.assertIsNone(P.index_not_whole({**plain, "status": "lexical"}, "lexical"))
        # An object with no engine report at all (an older server) cannot be judged, and is not refused.
        self.assertIsNone(P.index_not_whole({"status": "ready"}, "semantic+model"))
        self.assertIsNone(P.index_not_whole(None, "semantic+model"))

    def test_an_index_that_is_not_whole_is_refused_with_what_it_lacks(self):
        from boxes import pin_rules as P
        # The paid run's three bad states, and a step that failed or was capped.
        missing = built(questions={"written": 9, "reused": 0, "missing": 59},
                        vectors={"rows": 131, "deleted": 150})
        self.assertEqual(P.index_not_whole(missing, "semantic+model"), "59 of its 68 fields have no question written")
        bare = built(questions={"nodes": 68, "written": 0, "reused": 0, "missing": 68, "skipped": "no LLM is configured"},
                     docParts={"byModel": 0, "byRules": 12, "skipped": "no LLM is configured: split by rules"},
                     vectors={"rows": 77, "embedded": 0, "reused": 0, "dims": 0, "skipped": "no embedding provider"})
        why = P.index_not_whole(bare, "semantic+model")
        self.assertIn("it holds no vectors, and this run ranks by embeddings (no embedding provider)", why)
        self.assertIn("no question was written, and this run's server has a model (no LLM is configured)", why)
        self.assertIn("its long docs were not split by the model (no LLM is configured: split by rules)", why)
        self.assertEqual(P.index_not_whole(built(questions={"failure": "429 from the provider"}), "semantic"),
                         "its questions step failed: 429 from the provider")
        self.assertEqual(P.index_not_whole({**built(), "keyphraseProgress": {"done": 3, "total": 9, "capped": True}},
                                           "semantic"), "its keyphraseProgress step was capped before it finished")
        self.assertEqual(P.index_not_whole({**built(), "embeddedRows": 120}, "semantic"),
                         "120 of its 281 rows hold a vector")
        engine = {"status": "ready", "fcj": {"engine": "fcj", "status": "error", "lastError": {"message": "boom"}}}
        self.assertEqual(P.index_not_whole(engine, "semantic"), "its build failed: boom")
        self.assertEqual(P.index_not_whole({"status": "ready", "fcj": {"status": "indexing"}}, "semantic"),
                         "its build has not finished")

    def test_a_question_step_the_build_skipped_is_not_a_field_with_no_question(self):
        """The server counts every field as `missing` when it skips the question step whole
        (index_build.ts: `missing: questionNodes.length` beside `skipped`), with a model or without. That
        is a step not run, not a build that stopped part way: read as missing fields it refused every
        measurement on a server with embeddings and no model, and `--index-as-is` never passed it."""
        from boxes import pin_rules as P
        off = {"nodes": 68, "written": 0, "reused": 0, "missing": 68}
        # A server with no model: that is its mode.
        no_model = built(questions={**off, "skipped": "no LLM is configured"},
                         docParts={"byModel": 0, "byRules": 12, "skipped": "no LLM is configured: split by rules"})
        self.assertIsNone(P.index_not_whole(no_model, "semantic"))
        self.assertEqual(P.index_faults(no_model, "semantic"), {"broken": [], "skipped": []})
        # A server with a model, set to write no questions: a person's reason passes it.
        set_off = built(questions={**off, "skipped": "retrieval.fcj.questions is false"})
        self.assertEqual(P.index_not_whole(set_off, "semantic+model"),
                         "no question was written, and this run's server has a model (retrieval.fcj.questions is false)")
        self.assertIsNone(P.index_not_whole(set_off, "semantic+model", reason_given=True))
        # A step that ran and stopped part way is still broken, whatever it says of why, and no reason passes it.
        capped = built(questions={"nodes": 68, "written": 9, "reused": 0, "missing": 59,
                                  "skipped": "the per-sync LLM call limit ran out"})
        for mode in ("semantic", "semantic+model"):
            self.assertEqual(P.index_not_whole(capped, mode, reason_given=True),
                             "59 of its 68 fields have no question written")
        # So is one that ran out of calls before its first question: it wrote nothing, and it did run.
        stopped = built(questions={**off, "skipped": P.QUESTIONS_CAPPED})
        self.assertEqual(P.index_not_whole(stopped, "semantic+model", reason_given=True),
                         "68 of its 68 fields have no question written")

    def test_an_engine_still_building_reads_as_indexing(self):
        from boxes import pin_rules as P
        self.assertEqual(P.index_reading({"status": "ready", "fcj": {"engine": "fcj", "status": "indexing"}})[0],
                         "indexing")
        self.assertEqual(P.index_reading(built())[0], "semantic")


class ServerRelease(unittest.TestCase):
    """The release of the server is read from the server, before and after a measurement."""

    def test_the_release_a_measurement_ran_on(self):
        import publisher_rest
        from unittest import mock
        from boxes import fixtures
        with tempfile.TemporaryDirectory() as td:
            m0 = fixtures.chain(pathlib.Path(td))[1]
        for said, want in ((["1.0", "1.0"], "1.0"), (["1.0", "1.1"], "1.0 then 1.1"), ([None, "1.1"], "1.1"),
                           (["1.0", None], "1.0"), ([None, None], None)):
            with self.subTest(said), mock.patch.object(publisher_rest, "server_version",
                                                                lambda base, it=iter(said): next(it)):
                m = P.on_release("http://p", lambda: m0)
                self.assertEqual(m.settings, {**m0.settings, **({"serverRelease": want} if want else {})})


if __name__ == "__main__":
    unittest.main()
