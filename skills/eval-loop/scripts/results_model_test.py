"""The results page's numbers beside the loop's own: which table the page names as the best, and what a day costs with it.
Malloy as a real Publisher runs it gives the page's side (history_server.py says which server, and when this is skipped)."""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import history_server  # noqa: E402
import loop  # noqa: E402
import loop_golden  # noqa: E402
import loop_host_local  # noqa: E402
import loop_speed  # noqa: E402

QUERIES = {"slow": 10, "often": 500}          # runs a day
BY = {"bytes": {"usd_per_tib": 5.0, "store_usd_per_gb_month": 0.02}, "time": {"usd_per_compute_hour": 3.0},
      "copy": {"usd_per_compute_hour": 3.0, "store_usd_per_compute_hour": 2.0}}
# What each table makes of the queries: (ms, bytes). Table 1 saves the most time. Table 2 is no clear gain in time, and reads less.
# Table 3 has only a gain that is not clearly one, on the query that runs often.
TABLES = {1: {"slow": (500, 9 * 10 ** 9)}, 2: {"often": (580, 10 ** 7)}, 3: {"often": (590, 5 * 10 ** 9)}}
# (what the golden holds, how far the model answers it)
GOLDENS = [({"golden_value": "1", "golden_query": "q", "query_gives": "the approved value"}, "the model alone"),
           ({"golden_value": "1", "golden_query": "q", "query_gives": "the approved value", "own_logic": "a / b"}, "logic in the query"),
           ({"golden_value": "1", "golden_query": "q", "query_gives": "the approved value", "logic": json.dumps([{"part": "a > 1", "home": "model", "why": "w"}])}, "logic in the query"),
           ({"golden_value": "1", "golden_query": "q", "query_gives": "the approved value", "logic": json.dumps([{"part": "a > 1", "home": "query", "why": "w"}])}, "the model alone"),
           ({"golden_value": "1", "golden_query": "q", "query_gives": "another value: 1 and 2", "own_logic": "a / b"}, "another value"),
           ({"golden_value": "1", "golden_query": "q", "query_gives": "nothing: it does not run: no field x"}, "no query"),
           ({"golden_value": "1"}, "no query"),
           ({"scoring_notes": "{}"}, "only a rubric")]
NOW = {"slow": (20_000, 10 ** 10), "often": (600, 5 * 10 ** 9)}


class ResultsModel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        history_server.need_server(cls)
        cls.tmp = pathlib.Path(tempfile.mkdtemp())
        cls.addClassCleanup(shutil.rmtree, cls.tmp, ignore_errors=True)
        host = loop_host_local.Host(cls.tmp, {"repo": ".", "publisher": "http://localhost:1", "environment": "e", "package": "p"}, loop.schema())
        cls.runs, cls.candidates, cls.changes = {}, [], {}
        for goal in ("cost", "faster"):
            for by, prices in BY.items():
                r = f"{goal}-{by}"
                cls.runs[r] = {**dict.fromkeys(loop.schema()["run"]["columns"]), "run_id": r, "kind": "improve_latency", "target": r, "goal": goal, **prices,
                               "status": "waiting_for_person", "base_model_version": "m", "started_at": "2026-01-01T00:00:00Z", "ended_at": "2026-01-01T01:00:00Z"}
                for n, helped in TABLES.items():
                    cls.candidates.append({"run_id": r, "candidate_n": n, "kind": "table", "base_model_version": "m", "title": f"t{n}", "table_source": "s",
                                           "table_spec": f'{{"kind": "{"extract" if by == "copy" else "rollup"}"}}', "stored_bytes": 10 ** 9, "build_bytes": 10 ** 10, "build_ms": 20_000,
                                           "refreshes_per_day": 1})
                    cls.changes[r, n] = [{"run_id": r, "candidate_n": n, "query_id": f"{r}-{q}", "base_ms": ms, "base_bytes": size, "move": "not_measured",
                                          "predicted_ms": helped.get(q, (None, None))[0], "predicted_bytes": helped.get(q, (None, None))[1]} for q, (ms, size) in NOW.items()]
        cls.goldens = [{**dict.fromkeys(loop.schema()["golden"]["columns"]), "question_id": f"q{i}", "version": 1, "status": "approved", **g} for i, (g, _) in enumerate(GOLDENS)]
        host.load("golden", [*cls.goldens, {**cls.goldens[0], "version": 0, "status": "replaced"}, {**cls.goldens[0], "question_id": "retired"}], by_a_person=True)
        host.load("question", [{"question_id": g["question_id"], "target": "t", "question_text": "?", "split": "holdout" if g["question_id"] == "q0" else "working",
                                "status": "active"} for g in cls.goldens] + [{"question_id": "retired", "target": "t", "question_text": "?", "split": "working", "status": "retired"}])
        for q, status in (("cost-bytes", "retired"), ("faster-bytes", "active")):        # each with a golden nobody approved
            host.load("question", [{"question_id": q, "target": q, "question_text": "?", "split": "working", "status": status}])
            host.load("golden", [{**cls.goldens[0], "question_id": q, "status": "proposed"}], by_a_person=True)
        host.load_all({"run": [*cls.runs.values()], "candidate": cls.candidates, "query_change": [x for rows in cls.changes.values() for x in rows],
                       "query": [{"query_id": f"{r}-{q}", "target": r, "query_text": f"run: s -> {q}", "runs_per_day": n} for r in cls.runs for q, n in QUERIES.items()]})
        # Two runs with two edits kept on search, which the third row stands for on answers, then an edit of the answer stage.
        cls.edits = {"better": ("kept", "ended"), "worse": ("dropped", "ended"), "asks": ("waits", "waiting_for_person"), "cut": (None, "failed"), "going": (None, "running")}
        for r, (together, status) in cls.edits.items():
            rows = [(1, "search", "a", "m", "kept"), (2, "search", "b", "a", "kept"), (3, "search", "c", "b", "dropped")]
            rows += [(4, "answer", "b", "m", together), (5, "answer", "d", "b", "kept")] if together else []
            host.load_all({"run": [{**cls.runs["cost-bytes"], "run_id": r, "target": r, "kind": "improve_quality", "goal": None, "status": status}],
                           "candidate": [{"run_id": r, "candidate_n": n, "kind": "edit", "stage": stage, "model_version": to, "base_model_version": of, "title": "t", "diff": f"+{n}"}
                                         for n, stage, to, of, _ in rows],
                           "decision": [{"run_id": r, "candidate_n": n, "result": got} for n, *_, got in rows]})
        # Two search edits taken out, and the first handed in again alone and kept. A third is dropped on search and kept on answers, on
        # another model, so with other lines around it. The last two are one edit, which waits the first time.
        def diff(line, near):
            return f"diff --git a/m b/m\n--- a/m\n+++ b/m\n@@ -{near} +{near} @@\n near {near}\n+{line}\n"
        again = [(1, "search", "a", "m", "kept", diff("one", 1)), (2, "search", "ab", "a", "kept", diff("two", 1)), (3, "search", "abc", "ab", "dropped", diff("three", 1)),
                 (4, "answer", "ab", "m", "dropped", "both"), (5, "answer", "a", "m", "kept", diff("one", 1)), (6, "answer", "ac", "a", "kept", diff("three", 22)),
                 (7, "answer", "ad", "ac", "waits", diff("four", 1)), (8, "answer", "ae", "ac", "dropped", diff("four", 1))]
        host.load_all({"run": [{**cls.runs["cost-bytes"], "run_id": "again", "target": "again", "kind": "improve_quality", "goal": None, "status": "ended"}],
                       "candidate": [{"run_id": "again", "candidate_n": n, "kind": "edit", "stage": stage, "model_version": to, "base_model_version": of, "title": "t", "diff": d}
                                     for n, stage, to, of, _, d in again],
                       "decision": [{"run_id": "again", "candidate_n": n, "result": got} for n, *_, got, _ in again]})
        package = cls.tmp / "results"
        shutil.copytree(pathlib.Path(__file__).resolve().parent.parent / "templates" / "results-package", package)
        shutil.copytree(host.where, package / "data")
        cls.server = history_server.Served(cls.tmp / "server", package)
        cls.addClassCleanup(cls.server.stop)
        cls.page = {(x["run_id"], x["candidate_n"]): x for x in cls.server.rows(
            "run: changes -> { where: kind = 'table'; select: run_id, candidate_n, is_best_proposed, est_usd_per_day_saved; limit: 100 }")}

    def saved(self, r: str, n: int) -> float:
        """What a table saves a day, as the loop counts it: the low figure of the range."""
        s = mock.Mock(run=self.runs[r], queries={f"{r}-{q}": {"runs_per_day": runs} for q, runs in QUERIES.items()})
        [table], rows = [c for c in self.candidates if (c["run_id"], c["candidate_n"]) == (r, n)], self.changes[r, n]
        return loop_speed.day(s, rows)["usd"][0] - loop_speed.day(s, rows, [(table, rows)], r.endswith("copy"))["usd"][0]

    def test_the_goldens_the_model_answers_are_counted_as_the_loop_counts_them(self):
        page = {x["answered_by"]: x["golden_count"] for x in self.server.rows("run: goldens -> by_answered + { where: target = 't' }")}
        self.assertEqual([loop_golden.answered(g) for g in self.goldens], [kind for _, kind in GOLDENS])
        self.assertEqual(page, {"the model alone": 2, "logic in the query": 2, "another value": 1, "no query": 2, "only a rubric": 1})
        self.assertEqual(loop_golden.counts(self.goldens), "What the queries of 7 goldens give on this model: the approved value from the model alone: 2. The approved value with "
                         "logic the query writes itself: 2. Another value: 1. No query that runs: 2. Goldens with only a rubric: 1.")

    def test_a_retired_question_s_golden_does_not_wait_for_approval(self):
        waiting = {x["run_id"]: x["goldens_to_approve"] for x in self.server.rows("run: runs -> { select: run_id, goldens_to_approve }")}
        self.assertEqual({r: n for r, n in waiting.items() if n}, {"faster-bytes": 1})

    def test_each_edit_counts_once_with_what_became_of_it(self):
        want = {"better": "kept", "worse": "taken_out", "asks": "waits", "cut": "taken_out", "going": "undecided"}
        rows = self.server.rows("run: changes -> { where: kind = 'edit' and is_counted; select: run_id, candidate_n, result; order_by: run_id, candidate_n; limit: 100 }")
        for r, (together, _) in self.edits.items():
            self.assertEqual([(x["candidate_n"], x["result"]) for x in rows if x["run_id"] == r],
                             [(1, want[r]), (2, want[r]), (3, "dropped"), *([(5, "kept")] if together else [])], r)
        kept = {x["run_id"]: (x["kept_count"], x["taken_out_count"], x["dropped_count"], x["open_count"]) for x in self.server.rows(
            "run: changes -> { where: kind = 'edit' and run_id != 'again'; group_by: run_id; aggregate: kept_count, taken_out_count, dropped_count, open_count }")}
        self.assertEqual(kept, {"better": (3, 0, 1, 0), "worse": (1, 2, 1, 0), "asks": (1, 0, 1, 2), "cut": (0, 2, 1, 0), "going": (0, 0, 1, 2)})

    def test_an_edit_handed_in_again_counts_once_and_says_nothing_of_the_others(self):
        rows = self.server.rows("run: changes -> { where: run_id = 'again'; select: candidate_n, result, is_search_edits_together, handed_in_again_as, is_counted; order_by: candidate_n }")
        self.assertEqual([(x["candidate_n"], x["result"], x["handed_in_again_as"]) for x in rows],
                         [(1, "taken_out", 5), (2, "taken_out", None), (3, "dropped", 6), (4, "dropped", None), (5, "kept", None), (6, "kept", None), (7, "waits", None), (8, "dropped", None)])
        self.assertEqual(([x["candidate_n"] for x in rows if x["is_search_edits_together"]], [x["candidate_n"] for x in rows if x["is_counted"]]), ([4], [2, 5, 6, 7, 8]))

    def test_the_best_table_is_the_one_that_the_goal_of_the_run_asks_for(self):
        best = {r: n for (r, n), x in self.page.items() if x["is_best_proposed"]}
        self.assertEqual(best, {r: 2 if r == "cost-bytes" else 1 for r in self.runs})
        for r in ("cost-bytes", "cost-time", "cost-copy"):
            self.assertEqual(best[r], max(TABLES, key=lambda n: self.saved(r, n)))

    def test_a_table_saves_a_day_what_the_loop_says(self):
        for (r, n), x in self.page.items():
            self.assertAlmostEqual(x["est_usd_per_day_saved"], self.saved(r, n), 9, f"{r} table {n}")


if __name__ == "__main__":
    unittest.main()
