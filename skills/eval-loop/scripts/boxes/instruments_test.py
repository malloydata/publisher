"""Each instrument declares itself once, and box.py runs a box through that declaration alone."""
import contextlib
import dataclasses
import io
import json
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, instruments, measure_search, pin
from boxes.store import Store

import box as box_cli  # noqa: E402


class Registry(unittest.TestCase):
    def test_each_instrument_is_its_score_modules_declaration(self):
        import importlib
        for n in instruments.NAMES:
            spec, mod = instruments.get(n), importlib.import_module(f"boxes.score_{n}")
            self.assertEqual((spec.name, list(spec.statuses)), (n, mod.STATUSES))
        self.assertEqual(instruments.measuring(), ["search", "answer", "replay"])
        self.assertEqual([instruments.get(n).loop for n in instruments.NAMES],
                         ["quality", "quality", "latency", "latency"])
        with self.assertRaises(SystemExit) as e:
            instruments.get("vibes")
        self.assertEqual(str(e.exception), "Refused: no instrument 'vibes'. Fix: one of search, answer, replay, "
                                           "simulation.")

    def test_box_py_scores_one_measurement_two_ways_and_compares_them(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            rec = root / "record"
            st = Store(rec, "p")
            w = pin.workload(set_dir)
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
            st.write_workload(w)
            st.write_subject(fixtures.SUBJECT)
            st.write_measurement(m, fixtures.SUBJECT, w)

            def box(*args):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    code = box_cli.main([args[0], "--record", str(rec), *args[1:]])
                return code, out.getvalue()
            # With no routes for this model version, nothing can be judged; with Golden's routes stored, it can.
            _, a = box("score", "--set", str(set_dir), "--measurement", m.id)
            self.assertTrue(a.endswith("for 0 of 0 questions (0 on the first source returned). 0 more needed a "
                                       "second search, 0 a listing, 0 never got it. 0 questions have no field to "
                                       "search for. 4 could not be judged. Searches were ranked by: not recorded.\n"), a)
            st.write_routes(fixtures.routes(w))
            _, b = box("score", "--set", str(set_dir), "--measurement", m.id)
            self.assertTrue(b.startswith("scored sc-") and b.endswith(
                "for 1 of 2 questions (1 on the first source returned). 0 more needed a second search, 0 a listing, "
                "1 never got it. 0 questions have no field to search for. 2 could not be judged. Searches were "
                "ranked by: lexical, top hits only (no model picked the fields).\n"), b)
            sa, sb = a.split()[1].rstrip(":"), b.split()[1].rstrip(":")
            self.assertNotEqual(sa, sb)
            code, said = box("compare", "--base", sa, "--candidate", sb)
            self.assertEqual(code, 0, said)


    def test_a_route_of_another_set_s_question_under_the_same_id_is_not_scored_from(self):
        """The newest routes of the model version were read whichever set they were for: with the same id and the
        same golden, a question was scored by the fields another question needs."""
        import golden_routes
        with tempfile.TemporaryDirectory() as t:
            root, st = pathlib.Path(t), Store(pathlib.Path(t) / "record", "p")
            set_dir = fixtures.write_set(root)
            w = pin.workload(set_dir)
            other = dataclasses.replace(w, set_name="other", items=[
                {**it, "question": "Another?"} if it["qid"] == "missed" else {**it, "tags": ["b"]} for it in w.items])
            theirs = fixtures.routes(other)
            self.assertEqual({x["golden_sha"] for x in theirs.items} - {x["golden_sha"] for x in w.shas}, set())
            st.write_subject(fixtures.SUBJECT)
            st.write_routes(theirs)
            read = lambda: {it["qid"] for it in pin.routes_now(st, set_dir, w, fixtures.SUBJECT).items}  # noqa: E731
            # The record does not hold the set they are for: nothing says which questions they answer.
            self.assertEqual(read(), set())
            st.write_workload(other)
            self.assertEqual(read(), set(fixtures.ROUTE_NEEDS) - {"missed"})
            # The set's own line is read for the question the other set does not ask.
            case = next(json.loads(x) for x in (set_dir / "cases.jsonl").read_text().splitlines() if '"missed"' in x)
            (set_dir / golden_routes.ROUTES_FILE).write_text(json.dumps(
                {"qid": "missed", "model": fixtures.SUBJECT.content_hash, "state": "reproduces",
                 "routes": [{"query": "run: own", "state": "reproduces"}],
                 "goldenSha": golden_routes.golden_sha(set_dir, case)}) + "\n")
            got = {it["qid"]: it for it in pin.routes_now(st, set_dir, w, fixtures.SUBJECT).items}
            self.assertEqual(got["missed"]["routes"][0]["query"], "run: own")

    def test_a_route_checked_against_a_golden_repaired_since_is_not_scored_from(self):
        """The stored routes were read by model version alone, so a repaired golden was scored by the fields
        the old one needed."""
        import datetime
        import itertools
        import json
        from unittest import mock
        import golden_routes
        import record_io
        from boxes import chain, redo, score_search, values
        # Each write a second apart: written in one second, which Routes is the newest is chance.
        start = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
        clock = (start + datetime.timedelta(seconds=n) for n in itertools.count())
        with tempfile.TemporaryDirectory() as t, mock.patch.object(record_io, "utcnow", lambda: next(clock)):
            set_dir, st = fixtures.write_set(pathlib.Path(t)), Store(pathlib.Path(t) / "record", "p")
            old = pin.workload(set_dir)
            m = measure_search.measure(old.items, fixtures.SUBJECT, old.id, fixtures.send)
            st.write_subject(fixtures.SUBJECT)
            st.write_routes(fixtures.routes(old))
            cases = [json.loads(x) for x in (set_dir / "cases.jsonl").read_text().splitlines()]
            case = next(c for c in cases if c["qid"] == "missed")
            case["golden"] = {**(case.get("golden") or {}), "value": 987654}
            (set_dir / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
            w = pin.workload(set_dir)
            self.assertEqual(w.id, old.id)

            def scored(named=None):
                sc = score_search.score_cli(st, m, w, score_search.scorer(), {"set": str(set_dir), "routes_id": named})
                return {v["qid"]: v["status"] for v in sc.items}
            before = {v["qid"]: v["status"] for v in score_search.score(
                m, score_search.goldens(set_dir, old.id), old, routes=fixtures.routes(old)).items}
            for named in (None, fixtures.routes(old).id):
                got = scored(named)
                self.assertNotEqual(got["missed"], before["missed"])
                self.assertEqual({q: x for q, x in got.items() if q != "missed"},
                                 {q: x for q, x in before.items() if q != "missed"})
            # Checked again against the golden it holds now, the set's own line is read.
            route = fixtures.routes(old, {"missed": [fixtures.SPEND]}).items[0]["routes"]
            (set_dir / golden_routes.ROUTES_FILE).write_text(json.dumps(
                {"qid": "missed", "model": fixtures.SUBJECT.content_hash, "state": "reproduces", "routes": route,
                 "goldenSha": golden_routes.golden_sha(set_dir, case)}) + "\n")
            self.assertEqual(scored(), before)
            now = st.routes_of(None, fixtures.SUBJECT.id)
            self.assertEqual({x["qid"]: x["golden_sha"] for x in now.items},
                             {x["qid"]: x["golden_sha"] for x in w.shas if x["qid"] in fixtures.ROUTE_NEEDS})
            self.assertIsInstance(now, values.Routes)
            # A Scorecard stored by accept.py holds the Routes it read, so it can be made again (box.py redo).
            st = Store(pathlib.Path(t) / "again", "p")
            st.write_routes(fixtures.routes(old))
            by = score_search.scorer()
            sc = score_search.score(m, score_search.goldens(set_dir, w.id), w, by,
                                    pin.routes_now(st, set_dir, w, fixtures.SUBJECT))
            chain.keep_scorecard(st, m, sc, by, fixtures.SUBJECT, w, "run")
            self.assertEqual(st.routes(sc.routes_id).id, sc.routes_id)
            self.assertEqual(redo.rescore(st, sc, lambda *_: by)[1].id, sc.id)
            # Scored before a question had a route, and made again after one was written: the same Scorecard.
            few = fixtures.routes(w, {q: n for q, n in fixtures.ROUTE_NEEDS.items() if q != "missed"})
            st.write_routes(few)
            sc = score_search.score(m, score_search.goldens(set_dir, w.id), w, by, few)
            st.write_scorecard(sc)
            self.assertEqual(redo.rescore(st, sc, lambda *_: by)[1].id, sc.id)

    def test_a_search_measure_of_a_set_with_no_search_targets_says_so_once(self):
        import json
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            (set_dir / "cases.jsonl").write_text("".join(
                json.dumps({k: v for k, v in c.items() if k != "searchTargets"}) + "\n" for c in fixtures.CASES))
            rec = root / "record"
            st = Store(rec, "p")
            w = pin.workload(set_dir)
            st.write_workload(w)
            st.write_subject(fixtures.SUBJECT)
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = box_cli.main(["measure", "--record", str(rec), "--instrument", "search", "--workload", w.id,
                                     "--subject", fixtures.SUBJECT.id])
            self.assertEqual(code, 1)
            self.assertEqual(out.getvalue(), (
                f"Refused: no question of workload {w.id} carries search targets, so the search check has "
                f"nothing to send (4 skipped, none an error).\nFix: add them from an answer run's get_context "
                f"calls: python3 skills/eval-import/scripts/targets_from_run.py --run <run-dir> --set <set-dir> "
                f"--write, then pin again.\n"))


if __name__ == "__main__":
    unittest.main()
