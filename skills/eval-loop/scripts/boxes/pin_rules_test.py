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


class OneHome(unittest.TestCase):
    """A second copy of a Pin rule fails here."""

    def test_the_old_copies_are_gone(self):
        rb = (SCRIPTS / "run_baseline.py").read_text()
        for gone in ("def retrieval_of(", "class AuthRequired(", "STALL_WINDOW_SECONDS = 120",
                     "seen >= confirmations"):
            self.assertNotIn(gone, rb, gone)
        record = (SCRIPTS / "record.py").read_text()
        for gone in ("INDEX_WAIT_S", "INDEX_POLL_S", "golden_refusal(c.get"):
            self.assertNotIn(gone, record, gone)
        qr = (SCRIPTS / "query_replay.py").read_text()
        self.assertNotIn('got.get("loadErrors")', qr)
        serve = (SCRIPTS / "serve.py").read_text()
        self.assertNotIn("time.sleep(2)", serve)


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


if __name__ == "__main__":
    unittest.main()
