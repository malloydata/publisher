"""Every value the record stores reads back equal."""
import dataclasses
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, fixtures, values
from boxes.store import Store


class RoundTrip(unittest.TestCase):
    def test_a_route_that_only_runs_is_stored(self):
        """A route may `run` with no value to reproduce: a question the data does not cover in full, and a
        right answer's route that rests on the judges. The record took only the states of a copy, so
        storing either was refused (live: "Invalid route.state ... got 'runs'")."""
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t) / "record", "p")
            route = lambda state, **kw: {"query": "run: s", "reading": 0, "source": "s", "view": "", "joins": [],  # noqa: E731
                                         "fields": ["total"], "needs": ["measure:s:total"], "state": state, "note": "",
                                         "origin": "golden_agent", **kw}
            r = values.Routes(workload_id="wl-1", subject_id=fixtures.SUBJECT.id, content_hash="c0ffee", items=[
                {"qid": "answered", "golden_sha": "", "state": "reproduces", "missing": [], "routes": [
                    route("reproduces"), route("runs", origin="answer", attested_by="judges", **{"from": "q-1a"})]},
                {"qid": "period", "golden_sha": "", "state": "runs", "missing": [], "routes": [route("runs")]}])
            st.write_routes(r)
            self.assertEqual(st.routes(r.id), r)

    def test_a_search_check_s_trace_is_stored_a_row_a_candidate(self):
        """The owner asked to see, in the app, each candidate of a failed search with its scores and what cut
        it. The check asks the server for its trace, and the record keeps it: one row per candidate."""
        import json
        from boxes import measure_search
        fx = json.loads((pathlib.Path(__file__).parent / "trace_fixture.json").read_text())
        item = {"qid": "q", "searchTargets": [{"target_type": "measure", "search_text": "average number of feeders"},
                                               {"target_type": "dimension", "search_text": "season 2023-24"}]}
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t) / "record", "p")
            w, _, _, _ = fixtures.chain(pathlib.Path(t))
            m = measure_search.measure([item], fixtures.SUBJECT, w.id, lambda args: fx["no_model"])
            st.write_measurement(m, fixtures.SUBJECT, w)
            rows = st.rows("search_candidate", run_id=m.id)
            self.assertEqual(len(rows), 12)   # two targets, the fixture's six candidates each
            # What the check cost is stored with its Scorecard: the model calls its answers reported.
            sc = fixtures.scorecard([("q", "never", 0.0)], measurement_id=m.id,
                                    totals={"items": 1, "model_calls": 9, "model_tokens_in": 150, "model_tokens_out": 10})
            st.write_scorecard(sc)
            (card,) = st.rows("scorecard", scorecard_id=sc.id)
            self.assertEqual((card["model_calls"], card["model_tokens_in"], card["model_tokens_out"]), (9, 150, 10))
            # And each call's own count is on its event, so Score can add them up.
            calls = measure_search.events_of(m.items[0])
            self.assertEqual([c["model_use"]["model_calls"] for c in calls], [0])
            from boxes import score_search
            self.assertEqual(score_search.model_use(m)["model_calls"], 0)
            need = next(r for r in rows if r["entity_id"] == "measure:sites:avg_feeders")
            self.assertEqual((need["qid"], need["attempt"], need["seq"], need["target_index"], need["target_type"],
                              need["target_text"], need["picking"]),
                             ("q", 1, 1, 0, "measure", "average number of feeders", "unjudged"))
            self.assertEqual((need["fused_rank"], need["kind"], need["source"], need["field"], need["cosine"], need["facet"],
                              need["cosine_rank"], need["bm25"], need["keyword_rank"]),
                             (3, "measure", "sites", "avg_feeders", 0.6976, "derived", 1, 1.9788, 5))
            self.assertEqual((need["kept"], need["served"], need["for_target"], need["picked_by_model"], need["cut_by"]),
                             (True, False, False, None, "top_hits"))
            # A server that sends no trace: the check is stored, with no candidate row.
            st2 = Store(pathlib.Path(t) / "record2", "p")
            m2 = measure_search.measure([item], fixtures.SUBJECT, w.id, lambda args: {"retrieval": "lexical", "sources": []})
            st2.write_measurement(m2, fixtures.SUBJECT, w)
            self.assertEqual(st2.rows("search_candidate", run_id=m2.id), [])

    def test_each_value_written_reads_back_equal(self):
        with tempfile.TemporaryDirectory() as t:
            w, m, _, sc = fixtures.chain(pathlib.Path(t))
            st = Store(pathlib.Path(t) / "record", "p")
            s = fixtures.SUBJECT
            cand = values.Candidate(base_subject_id=s.id, diff="--- a\n+++ b\n-x\n+y\n", aims=["missed"], title="t")
            c = compare.compare(sc, sc)
            d = decide.decide(c, decide.SEARCH_RULE, cand.aims, cand.id, at="2026-12-11T00:00:00Z")
            st.write_workload(w)
            st.write_subject(s)
            st.write_measurement(m, s, w)
            st.write_scorecard(sc)
            st.write_candidate(cand)
            st.write_comparison(c)
            st.write_decision(d, c)
            self.assertEqual(st.workload(w.id), w)
            self.assertEqual(st.subject(s.id), s)
            self.assertEqual(st.measurement(m.id), m)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.candidate(cand.id), cand)
            # An edit's kind and its attested source are stored with it, and an edit stored before
            # either existed keeps its id.
            define = dataclasses.replace(cand, edit_kind="define", attested_source="the finance handbook")
            st.write_candidate(define)
            self.assertEqual(st.candidate(define.id), define)
            self.assertNotEqual(define.id, cand.id)
            self.assertEqual(dataclasses.replace(cand, edit_kind="").id, cand.id)
            # A define edit with no attested source is stored flagged, with why it went ahead.
            flagged = dataclasses.replace(cand, edit_kind="define", unattested_why="the owner said so in chat")
            st.write_candidate(flagged)
            row = st.rows("candidate", candidate_id=flagged.id)[0]
            self.assertEqual((row["gates"], row["why"], row["attested_source"]),
                             ("source_missing", "the owner said so in chat", ""))
            self.assertEqual(st.candidate(flagged.id), flagged)
            self.assertEqual(st.comparison(c.id), c)
            self.assertEqual(st.decision(d.id), d)
            self.assertEqual(st.decision(d.id).id, d.id)
            # "dropped" is stored in the decision table's own word.
            self.assertEqual(st.rows("decision", decision_id=d.id)[0]["result"], "dropped")
            from boxes import diagnose_search
            fs = diagnose_search.diagnose(sc, m, at="2026-12-11T00:00:00Z")
            st.write_findings(sc.id, fs)
            self.assertEqual(st.findings(sc.id), fs)

    def test_a_value_read_by_its_id_keeps_that_id_when_its_stored_fields_have_changed(self):
        """A stored value's fields are not always the ones its id was made from: the converter rewrites an
        old record's fields to today's and keeps each id, and R writes its own columns over a row. Every
        row that names the value names the stored id, so a value read by an id is that value. A reader
        that made the id again from what it read broke the join: `box.py diagnose` stored a converted
        Scorecard's findings under an id no scorecard row had."""
        import json
        import record_schema
        with tempfile.TemporaryDirectory() as t:
            w, m, _, sc = fixtures.chain(pathlib.Path(t))
            st = Store(pathlib.Path(t) / "record", "p")
            s = fixtures.SUBJECT
            cand = values.Candidate(base_subject_id=s.id, diff="--- a\n+++ b\n-x\n+y\n", aims=["missed"], title="t")
            c = compare.compare(sc, sc)
            d = decide.decide(c, decide.SEARCH_RULE, cand.aims, cand.id, at="2026-12-11T00:00:00Z")
            r = fixtures.routes(w)
            g = values.Agreement(a_scorecard_id=sc.id, b_scorecard_id=sc.id, a_instrument="search", b_instrument="search",
                                 a_reading="x", b_reading="y", items=[],
                                 counts=dict.fromkeys(("both_pass", "both_fail", "only_a", "only_b", "undecided_a",
                                                       "undecided_b"), 0), agree_share=1.0)
            scorer = values.Scorer(instrument="search", settings={"a": 1})
            from boxes import diagnose_search
            fs = diagnose_search.diagnose(sc, m, at="2026-12-11T00:00:00Z")
            self.assertTrue(fs)
            st.write_workload(w)
            st.write_subject(s)
            st.write_measurement(m, s, w)
            st.write_routes(r)
            st.write_scorecard(sc)
            st.write_candidate(cand)
            st.write_comparison(c)
            st.write_decision(d, c)
            st.write_agreement(g)
            st.write_scorer(scorer)
            st.write_findings(sc.id, fs)
            # One field of each value's row, changed as a converter would change it, under the same id.
            changes = (("workload", "workload_id", w.id, "set_name", "another name"),
                       ("subject", "subject_id", s.id, "package", "another-package"),
                       ("route", "routes_id", r.id, "content_hash", "another-hash"),
                       ("scorecard", "scorecard_id", sc.id, "totals_json", json.dumps({**sc.totals, "new_key": 1})),
                       ("candidate", "candidate_id", cand.id, "title", "another title"),
                       ("comparison", "comparison_id", c.id, "search_mode", "another-mode"),
                       ("decision", "decision_id", d.id, "detail", "another reason"),
                       ("agreement", "agreement_id", g.id, "a_reading", "another reading"),
                       ("scorer", "scorer_id", scorer.id, "settings_json", json.dumps({"a": 2})),
                       ("finding", "finding_id", fs[0].id, "cause", "another cause"))
            for table, col, vid, field, new in changes:
                rows = st.rows(table, **{col: vid})
                self.assertTrue(rows, table)
                batch = sc.id if table == "finding" else vid
                own = set(record_schema.columns(table)[1:])   # all but the row key the record adds
                st.put(table, batch, [{**{k: v for k, v in x.items() if k in own}, field: new}
                                      for x in (st.rows(table, scorecard_id=sc.id) if table == "finding" else rows)])
            read = {"workload": st.workload(w.id), "subject": st.subject(s.id), "route": st.routes(r.id),
                    "scorecard": st.scorecard(sc.id), "candidate": st.candidate(cand.id),
                    "comparison": st.comparison(c.id), "decision": st.decision(d.id),
                    "agreement": st.agreement(g.id), "scorer": st.scorer(scorer.id)}
            for table, col, vid, field, new in changes[:-1]:
                self.assertEqual(read[table].id, vid, table)
            # The change was read: these are not the values that were written.
            self.assertEqual((read["subject"].package, read["scorecard"].totals["new_key"], read["candidate"].title),
                             ("another-package", 1, "another title"))
            self.assertEqual([f.id for f in st.findings(sc.id)], [f.id for f in fs])
            self.assertEqual(st.findings(sc.id)[0].cause, "another cause")
            self.assertEqual(st.routes_of(None, s.id).id, r.id)
            self.assertEqual(st.run_scorecard(m.id), None)
            # A changed copy of a value read is a new value, with an id of its own.
            self.assertNotEqual(dataclasses.replace(read["scorecard"], totals={}).id, sc.id)

    def test_a_search_check_of_searched_items_reads_back_with_its_id(self):
        """R's search check sends the searches a run sent, so each item says whose they are
        (searches_from). It was not stored, so box.py diagnose refused the scorecard R show named."""
        import dataclasses
        from boxes import measure_search
        with tempfile.TemporaryDirectory() as t:
            w, _, _, _ = fixtures.chain(pathlib.Path(t))
            w = dataclasses.replace(w, items=[{**it, "searchesFrom": "run"} for it in w.items])
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
            self.assertTrue(any(i.get("searches_from") for i in m.items))
            st = Store(pathlib.Path(t) / "record", "p")
            st.write_workload(w)
            st.write_measurement(m, fixtures.SUBJECT, w)
            self.assertEqual(st.measurement(m.id).id, m.id)

    def test_two_scorecards_of_one_measurement_keep_their_own_needs(self):
        """Needs are keyed by the Scorecard, so a second Scorecard of a Measurement keeps the first's."""
        from boxes import score_search
        with tempfile.TemporaryDirectory() as t:
            w, m, k, sc = fixtures.chain(pathlib.Path(t))
            # The same measurement scored with other routes: "missed" now needs what came back.
            sc2 = score_search.score(m, k, w, routes=fixtures.routes(w, {**fixtures.ROUTE_NEEDS,
                                                                       "missed": [fixtures.SALES]}))
            st = Store(pathlib.Path(t) / "record", "p")
            st.write_scorecard(sc)
            st.write_scorecard(sc2)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.scorecard(sc2.id), sc2)
            self.assertEqual([v["status"] for v in st.scorecard(sc.id).items if v["qid"] == "missed"], ["never"])
            self.assertEqual([v["status"] for v in st.scorecard(sc2.id).items if v["qid"] == "missed"], ["first_search"])


class OneRule(unittest.TestCase):
    """The stored facts a page reads for a run (measurement.scorecard_id, measurement.routes_id) are the Store's
    own answers, by the one rule each (PR #2686 review: facts.py and the history model each kept a copy)."""

    def test_the_stored_scorecard_and_routes_are_the_store_s(self):
        import record_io
        from boxes import facts
        with tempfile.TemporaryDirectory() as t:
            out = pathlib.Path(t) / "record"
            st = Store(out, "p")
            st.put("measurement", "q-1a", [{"run_id": "q-1a", "measurement_id": "ms-1", "target": "p",
                                            "kind": "quality", "instrument": "answer", "subject_id": "sj-1",
                                            "started_at": "2030-01-01T00:00:00+00:00"}])
            # The later Scorecard is written first: the one that counts is the first made, not the first read.
            card = {"target": "p", "measurement_id": "ms-1", "subject_id": "sj-1", "instrument": "answer"}
            st.put("scorecard", "sc-b", [{**card, "scorecard_id": "sc-b", "at": "2030-01-01T00:05:00+00:00",
                                          "routes_id": "rt-old"}])
            st.put("scorecard", "sc-a", [{**card, "scorecard_id": "sc-a", "at": "2030-01-01T00:01:00+00:00",
                                          "routes_id": "rt-files"}])
            # Score read routes from the set's files ("rt-files", never stored), and nothing says whether the stored
            # ones are of the same questions and goldens: the page reads none (pin_rules.routes_read).
            for rid, wl, at in (("rt-old", "wl-1", "2030-01-01T00:00:00+00:00"),
                                ("rt-new", "wl-2", "2030-01-02T00:00:00+00:00")):
                st.put("routes", rid, [{"routes_id": rid, "target": "p", "workload_id": wl, "subject_id": "sj-1",
                                        "at": at}])
            got = facts.derive(lambda tb: record_io.read_rows(out, tb))["measurement"][("q-1a",)]
            self.assertEqual(got["scorecard_id"], st.run_scorecard_row("q-1a")["scorecard_id"])
            self.assertEqual(got["scorecard_id"], "sc-a")
            self.assertIsNone(got["routes_id"])
            # When the routes Score read are stored, they are the ones, not the newest.
            st.put("scorecard", "sc-a", [{**card, "scorecard_id": "sc-a", "at": "2030-01-01T00:01:00+00:00",
                                          "routes_id": "rt-old"}])
            got = facts.derive(lambda tb: record_io.read_rows(out, tb))["measurement"][("q-1a",)]
            self.assertEqual(got["routes_id"], "rt-old")


if __name__ == "__main__":
    unittest.main()


class CutOff(unittest.TestCase):
    """A write cut off between two of its tables (PR #2686 review): what a reader finds then."""

    def cut_at(self, st: Store, n: int):
        """Make the store's `n`th put from now raise, as a process killed there would stop."""
        from unittest import mock
        real, calls = Store.put, []

        def put(self, table, batch, rows):
            calls.append(table)
            if len(calls) == n:
                raise KeyboardInterrupt("cut off")
            return real(self, table, batch, rows)
        return mock.patch.object(Store, "put", put)

    def test_routes_cut_off_before_their_row_are_not_found(self):
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t) / "record", "p")
            r = values.Routes(workload_id="wl-1", subject_id=fixtures.SUBJECT.id, content_hash="c0ffee", items=[
                {"qid": "q1", "golden_sha": "", "state": "reproduces", "missing": [], "routes": []}])
            with self.cut_at(st, 2), self.assertRaises(KeyboardInterrupt):
                st.write_routes(r)
            self.assertIsNone(st.routes_of("wl-1", fixtures.SUBJECT.id))
            st.write_routes(r)
            self.assertEqual(st.routes_of("wl-1", fixtures.SUBJECT.id), r)

    def test_a_run_set_aside_and_cut_off_is_copied_whole_by_the_next_try(self):
        import record_io
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t) / "record", "p")
            label, first = "q-w-1a", "2030-01-01T00:00:00+00:00"
            st.put("measurement", label, [{"run_id": label, "measurement_id": "ms-1", "target": "p", "kind": "quality",
                                           "instrument": "answer", "started_at": first, "status": "incomplete"}])
            st.put("measurement_item", label, [{"run_id": label, "qid": q, "target": "p"} for q in ("q1", "q2")])
            st.put("replay_call", label, [{"run_id": label, "qid": "q1", "seq": 1, "target": "p"}])
            with self.cut_at(st, 2), self.assertRaises(KeyboardInterrupt):
                st.keep_replaced(label, "ms-2", "2031-01-01T00:00:00+00:00")
            self.assertEqual(st.keep_replaced(label, "ms-2", "2031-01-01T00:00:00+00:00"), f"{label}-1")
            self.assertEqual({r["qid"] for r in record_io.read_rows(st.out, "measurement_item", run_id=f"{label}-1")},
                             {"q1", "q2"})
            # A replay's calls are what it measured: they go with it too.
            self.assertEqual([r["qid"] for r in record_io.read_rows(st.out, "replay_call", run_id=f"{label}-1")], ["q1"])
