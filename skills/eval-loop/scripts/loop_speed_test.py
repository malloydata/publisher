#!/usr/bin/env python3
"""The speed part of the small loop (loop_speed.py): the rules that decide a result, and where its queries go.
Stdlib only, no server: `python3 -m unittest loop_speed_test`, a second in all."""
from __future__ import annotations

import itertools
import json
import pathlib
import tempfile
import unittest
from typing import Any
from unittest import mock

import loop
import loop_speed
import publisher_client
import simulate

LIVE = ("http://there", "live", "sales", "1.2.0")


def times(*ms: float, h: str | None = "h", table: bool = False, error: str | None = None) -> list[dict[str, Any]]:
    return [{"ms": m, "bytes": 10, "rows_hash": h, "served_from": "stored_table" if table else "database", "error": error} for m in ms]


class Decide(unittest.TestCase):
    def decide(self, **pairs):
        got = {q: loop_speed.query_result(b, a) for q, (b, a) in pairs.items()}
        return loop_speed.decide(got)["result"], {q: r["move"] for q, r in got.items()}

    def test_a_faster_query_with_the_same_rows_is_kept(self):
        self.assertEqual(self.decide(a=(times(900, 910, 920), times(90, 95, 99, table=True)), b=(times(500, 505, 510), times(500, 505, 510))),
                         ("kept", {"a": "faster", "b": "same"}))

    def test_a_difference_inside_the_spread_of_the_times_is_noisy_and_no_keep(self):
        self.assertEqual(self.decide(a=(times(600, 1000, 1500), times(500, 700, 900, table=True))), ("dropped", {"a": "noisy"}))

    def test_slower_is_never_a_keep(self):
        fast = (times(900, 910, 920), times(90, 95, 99, table=True))
        self.assertEqual(self.decide(a=fast, b=(times(100, 101, 102), times(400, 401, 402, table=True)))[0], "dropped")
        self.assertEqual(self.decide(a=fast, b=(times(100, 101, 102), times(400, 401, 402)))[0], "waits")

    def test_different_rows_are_never_a_keep(self):
        other = (times(900, 910, 920), times(90, 95, 99, h="other", table=True))
        self.assertEqual(self.decide(a=other)[0], "dropped")
        # no table answered b, so its rows changed with the data: the table is not to blame, and not proven
        self.assertEqual(self.decide(a=other, b=(times(5, 5, 5), times(5, 5, 5, h="other")))[0], "waits")
        self.assertEqual(self.decide(a=(times(900, 910, 920), times(90, 95, 99, h=None, table=True)))[0], "waits")

    def test_a_table_that_answered_nothing_waits_and_a_query_it_broke_drops_it(self):
        self.assertEqual(self.decide(a=(times(900, 910, 920), times(100, 101, 102)))[0], "waits")
        self.assertEqual(self.decide(a=(times(900, 910, 920), [{**times(0)[0], "ms": None, "error": "HTTP 400"}]))[0], "dropped")


class Host:
    """The rows in memory, and a model no step may ask for unless the test says so."""

    def __init__(self, folder: pathlib.Path):
        self.folder, self.repo, self.schema, self.tables = folder, folder, loop.schema(), {}
        self.settings = {"target": "sales", "publisher": "http://here", "environment": "draft", "package": "sales", "model_path": "m.malloy",
                         "repo": str(folder), "speed": {"publisher": LIVE[0], "environment": LIVE[1], "version": LIVE[3], "queries": "q.jsonl"}}
        (folder / "q.jsonl").write_text('{"query": "run: s -> a", "count": 9}\n"run: s -> b"\n')

    def rows(self, table, **where):
        return [dict(r) for r in self.tables.get(table, {}).values() if all(r.get(k) == v for k, v in where.items())]

    def load_all(self, tables):
        for table, rows in tables.items():
            self.load(table, rows)

    def load(self, table, rows):
        for r in rows:
            self.tables.setdefault(table, {})[tuple(r[k] for k in self.schema[table]["key"])] = {**dict.fromkeys(self.schema[table]["columns"]), **r}


class Steps(unittest.TestCase):
    """The steps against a stand-in place. `self.asked` is every place anything was asked of."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.host, self.asked, self.model, self.table, self.options = Host(pathlib.Path(tmp.name)), [], "m1", False, []
        test = self

        def get(package, path="", timeout=60):
            if not test.model:
                raise publisher_client.CannotAsk("did not answer")
            test.asked.append((package.base, package.environment, package.package, path.partition("versionId=")[2]))
            return {"sourceContentSha": test.model}

        def timed(base, environment, package, model, malloy, timeout=0, givens=None, version=None, sign_in=""):
            test.asked.append((base, environment, package, version))
            by = {"kind": "rollup", "tableId": "t"} if test.table else {"kind": "live"}
            return {"rows": [{"n": 1}], "error": None, "executionTimeMs": 50 if test.table else 900, "servedFrom": "storage" if test.table else None,
                    "queryCostBytes": 5, "path": {"query": {"sourceName": "s"}, "servedBy": by}, "queryCorrelationId": None, "roundTripMs": 901, "rowsCapped": None}

        def simulated(argv):
            at = pathlib.Path(argv[argv.index("--set") + 1])
            said = (at / "eval.toml").read_text()
            test.asked.append(tuple(next(json.loads(x.split(" = ")[1]) for x in said.splitlines() if x.startswith(k + " ="))
                                    for k in ("publisher", "environment", "package")) + (argv[argv.index("--target-version") + 1],))
            qids = [json.loads(x)["qid"] for x in (at / "work/runs/timed/results.jsonl").read_text().splitlines()]
            out = at / "work/simulations/tables/options.json"
            out.parent.mkdir(parents=True)
            out.write_text(json.dumps({"options": test.options, "predictions": [
                {"option": o["option"], "qid": q, "covered": True, "cannot_tell": None, "before_ms": 900, "predicted_ms": 60, "bytes": 1, "why_not": None}
                for o in test.options for q in qids]}))

        for target, name, stub in ((publisher_client.Package, "get", get), (simulate, "main", simulated),
                                   (publisher_client.Package, "server", lambda p: {"version": "1"})):
            patch = mock.patch.object(target, name, stub)
            patch.start()
            self.addCleanup(patch.stop)
        clock = itertools.count(10)
        for patch in (mock.patch.object(loop_speed, "now", lambda: f"2026-01-01T00:00:{next(clock)}Z"),
                      mock.patch.object(loop_speed.measure_replay, "timed_query", timed)):
            patch.start()
            self.addCleanup(patch.stop)

    def next(self, n: int = 1) -> str:
        for _ in range(n):
            said = loop_speed.cmd_next(self.host, None)
        return said

    def submit(self, **given: Any) -> str:
        (self.host.folder / "given.json").write_text(json.dumps(given))
        return loop_speed.cmd_submit(self.host, self.host.folder / "given.json")

    def offer(self) -> None:
        self.options = [{"option": "o1", "feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_bytes": 1,
                         "refreshes_per_day": 1, "tables": [{"kind": "rollup", "source": "s", "grain": ["g"], "measures": ["n"]}]}]

    def picked(self) -> None:
        self.offer()
        self.assertIn("PICK", self.next(3))
        self.assertIn("DRAFT", self.submit(pick=1, picked_by="the owner"))
        self.host.load("candidate", [{**self.host.rows("candidate")[0], "diff": "+#(rollup)"}])

    def run_row(self) -> dict[str, Any]:
        return loop_speed.State(self.host).run

    def test_a_table_goes_from_its_prediction_to_a_keep_and_every_step_asks_the_one_place(self):
        self.picked()
        self.assertIn("PUBLISH", self.next())           # still the old model: nothing is timed
        self.model, self.table = "m2", True
        self.assertIn("keep the table", self.next(3))   # the host has no draft methods, so a step that asked for one fails
        self.assertEqual(set(self.asked), {LIVE})
        self.assertEqual((self.host.rows("decision")[0]["result"], self.run_row()["status"]), ("kept", "ended"))
        self.assertEqual({r["status"] for r in self.host.rows("run")}, {"ended"})
        self.assertEqual({(r["predicted_ms"], r["candidate_ms"], r["move"]) for r in self.host.rows("query_change")}, {(60, 50, "faster")})

    def test_a_sign_in_header_goes_only_to_the_server_it_was_named_for(self):
        here = {**self.host.settings, "sign_in": "HERE"}
        self.assertEqual(loop_speed.Place(here).sign_in, "")
        self.assertEqual(loop_speed.Place({**here, "speed": {"environment": "live"}}).sign_in, "HERE")

    def test_one_slow_moment_does_not_change_which_tables_are_listed(self):
        def option(name, *grains):
            return {**self.options[0], "option": name, "tables": [{**self.options[0]["tables"][0], "grain": list(g)} for g in grains]}
        listed = []
        for best in (("a", "b"), ("ab",)):              # the simulator's own best set moves with the times
            self.offer()
            self.options = [option("cheapest", *best), option("one", "a"), option("two", "b"), option("three", "ab")]
            self.host.tables.clear()
            self.next(3)
            listed.append([c["title"] for c in self.host.rows("candidate")])
        self.assertEqual(sorted(set(listed[0])), sorted(set(listed[1])))
        self.assertEqual(len(listed[0]), 3)

    def test_nothing_helps_ends_the_run_and_says_so(self):
        self.assertIn("nothing to do", self.next(3))
        self.assertEqual((self.run_row()["status"], self.host.rows("candidate")), ("ended", []))

    def test_a_place_that_does_not_answer_ends_the_run_with_its_reason(self):
        self.model = None
        with self.assertRaisesRegex(loop.Stop, "did not answer"):
            self.next()
        self.assertEqual(self.run_row()["status"], "failed")
        self.model = "m1"
        self.next()
        self.model = None                               # it went away between the start and the first query
        self.assertIn("nothing could be timed", self.next())
        self.assertEqual(self.run_row()["status"], "failed")

    def test_a_step_cut_short_goes_on_from_its_saved_rows(self):
        self.offer()
        self.next(2)
        first = self.host.rows("query_time")[0]["query_id"]
        self.host.tables["query_time"] = {k: r for k, r in self.host.tables["query_time"].items() if r["query_id"] == first}
        self.assertIn("Timed 1 queries", self.next())
        with mock.patch.object(self.host, "load_all", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.next()                                 # stopped as the options were being saved
        self.assertIn("PICK", self.next())
        self.assertEqual(len(self.host.rows("candidate")), 1)

    def test_a_command_is_for_speed_when_the_kind_or_the_newest_run_says_so(self):
        self.assertFalse(loop.about_speed(self.host, "next", None))
        self.assertTrue(loop.about_speed(self.host, "next", "improve_latency"))
        self.next()
        self.assertTrue(loop.about_speed(self.host, "next", None))
        self.assertFalse(loop.about_speed(self.host, "next", "improve_quality"))
        self.next(2)                                    # nothing helps, so it ended
        self.assertEqual([loop.about_speed(self.host, c, None) for c in ("next", "status")], [False, True])

    def test_only_a_person_settles_and_never_for_a_slower_table(self):
        self.picked()
        self.model = "m2"
        self.assertIn("not decided", self.next(3))      # published, and no table answers
        with self.assertRaisesRegex(loop.Stop, "picked_by"):
            self.submit(keep="fine")
        change = self.host.rows("query_change")[0]
        self.host.load("query_change", [{**change, "move": "slower"}])
        with self.assertRaisesRegex(loop.Stop, "cannot be kept"):
            self.submit(keep="fine", picked_by="the owner")
        self.submit(reject="not worth it", picked_by="the owner")
        self.assertIn("GO BACK", self.next())           # it is still in the served model
        self.model = "m3"
        self.assertIn("started", self.next())


if __name__ == "__main__":
    unittest.main()
