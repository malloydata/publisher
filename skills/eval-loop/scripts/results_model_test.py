"""The results page's numbers beside the loop's own: which table the page names as the best, and what a day costs with it.
Malloy as a real Publisher runs it gives the page's side (history_server.py says which server, and when this is skipped)."""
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
import loop_host_local  # noqa: E402
import loop_speed  # noqa: E402

QUERIES = {"slow": 10, "often": 500}          # runs a day
BY = {"bytes": {"usd_per_tib": 5.0, "store_usd_per_gb_month": 0.02}, "time": {"usd_per_compute_hour": 3.0},
      "copy": {"usd_per_compute_hour": 3.0, "store_usd_per_compute_hour": 2.0}}
# What each table makes of the queries: (ms, bytes). Table 1 saves the most time. Table 2 is no clear gain in time, and reads less.
# Table 3 has only a gain that is not clearly one, on the query that runs often.
TABLES = {1: {"slow": (500, 9 * 10 ** 9)}, 2: {"often": (580, 10 ** 7)}, 3: {"often": (590, 5 * 10 ** 9)}}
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
        host.load_all({"run": [*cls.runs.values()], "candidate": cls.candidates, "query_change": [x for rows in cls.changes.values() for x in rows],
                       "query": [{"query_id": f"{r}-{q}", "target": r, "query_text": f"run: s -> {q}", "runs_per_day": n} for r in cls.runs for q, n in QUERIES.items()]})
        package = cls.tmp / "history"        # the name Served asks for
        shutil.copytree(pathlib.Path(__file__).resolve().parent.parent / "templates" / "results-package", package)
        shutil.copytree(host.where, package / "data")
        cls.server = history_server.Served(cls.tmp / "server", {}, package=package)
        cls.addClassCleanup(cls.server.stop)
        with mock.patch.object(cls.server, "use"):
            cls.page = {(x["run_id"], x["candidate_n"]): x for x in cls.server.rows(
                "", "run: changes -> { select: run_id, candidate_n, is_best_proposed, est_usd_per_day_saved; limit: 100 }", "index.malloy")}

    def saved(self, r: str, n: int) -> float:
        """What a table saves a day, as the loop counts it: the low figure of the range."""
        s = mock.Mock(run=self.runs[r], queries={f"{r}-{q}": {"runs_per_day": runs} for q, runs in QUERIES.items()})
        [table], rows = [c for c in self.candidates if (c["run_id"], c["candidate_n"]) == (r, n)], self.changes[r, n]
        return loop_speed.day(s, rows)["usd"][0] - loop_speed.day(s, rows, [(table, rows)], r.endswith("copy"))["usd"][0]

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
