#!/usr/bin/env python3
"""The small loop (loop.py) and its local host. Stdlib only.

  python3 -m unittest loop_test                  # the rules, in a second
  python3 -m unittest loop_test.WholeRun         # one run with stand-in agents, stopped at every write

WholeRun starts a real model server and answers with testdata/loop_stand_ins/fake_claude.py, so its searches,
queries and edits are real and no model is paid for. It needs the server built and the DuckDB CLI, and is
skipped without them (history_server.need_server).
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import pathlib
import shutil
import tempfile
import unittest
from typing import Any
from unittest import mock

import history_server
import loop
import loop_end_to_end_test as stand_in
import loop_host_local
from boxes import fixtures  # noqa: F401  (quiet_git)

R3, W3, R0 = (3, 0, 3), (0, 3, 3), (2, 1, 3)


def split(*qids: str, holdout: tuple[str, ...] = ()) -> dict[str, str]:
    return {**{q: "working" for q in qids}, **{q: "holdout" for q in holdout}}


class Schema(unittest.TestCase):
    def test_every_table_is_read_with_its_key(self):
        s = loop.schema()
        self.assertEqual((len(s), sum(len(t["columns"]) for t in s.values())), (14, 139))
        for name, t in s.items():
            self.assertLessEqual(set(t["key"]), set(t["columns"]), name)

    def test_a_question_has_one_golden_in_force(self):
        def g(version, status):
            return {"question_id": "a", "version": version, "status": status}
        self.assertEqual(loop.current_goldens([g(1, "replaced"), g(2, "approved")])["a"]["version"], 2)
        with self.assertRaisesRegex(loop.Stop, "two goldens in force"):
            loop.current_goldens([g(1, "approved"), g(2, "approved")])


class DecideAnswers(unittest.TestCase):
    def decide(self, base, cand, aims=("a",), holdout=(), **more):
        return loop.decide_answers(split(*(q for q in base if q not in holdout), holdout=holdout), base, cand, list(aims), **more)

    def test_a_gain_with_nothing_lost_is_kept(self):
        got = self.decide({"a": W3, "b": R3}, {"a": R3, "b": R3})
        self.assertEqual((got["result"], got["gained"], got["lost"], got["explain"]), ("kept", 1, 0, {}))

    def test_a_tie_is_dropped(self):
        self.assertEqual(self.decide({"a": W3, "b": R3}, {"a": R3, "b": W3})["result"], "dropped")

    def test_a_flaky_question_is_gained_only_when_right_every_time_and_never_lost(self):
        self.assertEqual(self.decide({"a": R0, "b": R3}, {"a": R3, "b": R3})["gained"], 1)
        got = self.decide({"a": W3, "b": R0}, {"a": R3, "b": W3})
        self.assertEqual((got["result"], got["gained"], got["lost"]), ("kept", 1, 0))

    def test_a_kept_edit_that_lost_a_question_asks_for_a_reason(self):
        got = self.decide({"a": W3, "b": W3, "c": R3}, {"a": R3, "b": R3, "c": W3})
        self.assertEqual((got["result"], got["explain"]["easy_lost"]), ("kept", ["c"]))

    def test_a_held_out_question_that_broke_drops_it_and_is_not_named(self):
        got = self.decide({"a": W3, "secret": R3}, {"a": R3, "secret": W3}, holdout=("secret",))
        self.assertEqual(got["result"], "dropped")
        self.assertNotIn("secret", got["reason"])

    def test_doubts_that_do_not_change_the_result_stop_nothing(self):
        base, cand = {q: W3 for q in "abcde"}, {q: R3 for q in "abcde"}
        self.assertEqual(self.decide(base, cand, doubted=["b", "c", "d", "e"])["result"], "kept")

    def test_a_result_that_rests_on_a_doubted_golden_waits_for_a_person(self):
        got = self.decide({"a": W3, "b": R3}, {"a": R3, "b": R3}, doubted=["a"])
        self.assertEqual(got["result"], "waits")
        self.assertIn("without them dropped", got["reason"])

    def test_a_question_with_one_judged_try_is_not_compared(self):
        self.assertEqual(self.decide({"a": W3, "b": R3}, {"a": R3, "b": (0, 1, 1)})["lost"], 0)

    def test_undoing_an_earlier_kept_change_asks_for_a_reason(self):
        earlier = [{"question_id": "b", "candidate_n": 1, "move": "gained"}]
        got = self.decide({"a": W3, "c": W3, "b": R3}, {"a": R3, "c": R3, "b": (1, 2, 3)}, earlier=earlier)
        self.assertEqual(got["explain"]["flip"], ["b"])


class DecideSearch(unittest.TestCase):
    def test_more_gained_than_lost_is_kept_with_a_reason_for_each_loss(self):
        got = loop.decide_search(split("a", "b", "c"), {"a": W3, "b": W3, "c": R3}, {"a": R3, "b": (1, 2, 3), "c": R0})
        self.assertEqual((got["result"], got["gained"], got["lost"], got["explain"]), ("kept", 2, 1, {"movement": ["c"]}))

    def test_as_many_lost_as_gained_is_dropped(self):
        self.assertEqual(loop.decide_search(split("a", "b"), {"a": W3, "b": R3}, {"a": R3, "b": W3})["result"], "dropped")

    def test_descriptions_that_lose_nothing_go_on_to_the_answers(self):
        same = {"a": W3}
        self.assertEqual(loop.decide_search(split("a"), same, same, only_descriptions=True)["result"], "kept")
        self.assertEqual(loop.decide_search(split("a"), same, same)["result"], "dropped")

    def test_a_held_out_loss_is_counted_and_not_named(self):
        got = loop.decide_search(split("a", "b", holdout=("secret",)), {"a": W3, "b": W3, "secret": R3}, {"a": R3, "b": R3, "secret": W3})
        self.assertEqual((got["lost"], got["explain"]), (1, {"movement": []}))
        self.assertNotIn("secret", got["reason"])


def call(*ids: str, error: str | None = None) -> dict[str, Any]:
    """One get_context call as an answer run records it."""
    return {"kind": "tool_call", "tool": "get_context", "targets": ["x"], "scopes": [], "error": error,
            "search_targets": [{"target_type": "dimension", "search_text": "x"}],
            "rankedSummary": None if error else {"entityIds": list(ids), "hits": [], "resultCount": len(ids)}}


class Searches(unittest.TestCase):
    def rows(self, needs, *calls):
        return loop.search_rows({}, list(calls), [{"n": n} for n in range(len(calls))], needs, None, "agent")

    def test_missing_is_what_the_try_still_lacked_after_each_search(self):
        got = self.rows("orders.total, orders.day", call("measure:orders:total"), call("dimension:orders:day", "view:orders:by_day"))
        self.assertEqual([(r["found"], r["missing"]) for r in got], [("orders.total", "orders.day"), ("orders.day", None)])
        self.assertEqual(json.loads(got[1]["returned"]), ["orders.day", "orders.by_day"])
        self.assertIn("on a later search", loop.search_said(got, "orders.total, orders.day"))

    def test_any_one_way_to_the_answer_is_enough(self):
        (got,) = self.rows("orders.total | daily.total", call("measure:daily:total"))
        self.assertIsNone(got["missing"])

    def test_the_same_name_on_another_source_does_not_count(self):
        (got,) = self.rows("orders.total", call("measure:returns:total"))
        self.assertEqual((got["found"], got["missing"]), (None, "orders.total"))

    def test_a_failed_search_says_nothing_came_back_that_is_known(self):
        (got,) = self.rows("orders.total", call(error="timed out"))
        self.assertIsNone(got["returned"])


class Transcript(unittest.TestCase):
    def test_it_reads_back_as_it_was_with_the_results_of_two_calls_in_order(self):
        def said(who, *blocks):
            return {"type": who, "message": {"content": list(blocks)}}

        def use(i, q):
            return {"type": "tool_use", "id": i, "name": "mcp__publisher__execute_query", "input": {"query": q}}

        def result(i, text):
            return {"type": "tool_result", "tool_use_id": i, "content": [{"type": "text", "text": text}]}
        steps = loop.steps_of([said("assistant", {"type": "text", "text": "looking"}, use("1", "a"), use("2", "b")),
                               said("user", result("2", "rows of b")), said("user", result("1", "rows of a")),
                               said("assistant", {"type": "text", "text": "done"})])
        self.assertEqual([(r["step_n"], r["kind"], r["text"]) for r in steps][3:],
                         [(4, "tool_result", "rows of a"), (5, "tool_result", "rows of b"), (6, "said", "done")])
        self.assertEqual(loop.steps_of(loop.transcript_of(steps)), steps)


class Diffs(unittest.TestCase):
    """The host's diff and put-back, against git itself."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.top = pathlib.Path(tmp.name).resolve()
        self.repo = self.top / "repo" / "pkg"
        self.repo.mkdir(parents=True)
        (self.repo / "m.malloy").write_text("one\ntwo\nthree")   # no newline at the end
        (self.repo / "old.md").write_text("old\n")
        with open(self.top / "loop.toml", "w") as f:
            f.write("".join(f'{k} = "x"\n' for k in loop_host_local.NEEDED if k != "repo") + f'repo = "{self.repo}"\n')
        self.host = loop_host_local.open_host(self.top, loop.schema())
        for words in (["init", "-q"], ["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "m"]):
            self.host._git(*words, cwd=self.repo.parent)   # the package is a folder inside the checkout

    def test_an_edit_over_a_kept_one_is_put_back_alone(self):
        (self.repo / "m.malloy").write_text("one\n2\nthree")
        first = loop.diff_of(self.host.changed([]))
        (self.repo / "m.malloy").write_text("one\n2\nthree\nfour\n")
        (self.repo / "new.malloy").write_text("new\n")
        (self.repo / "old.md").unlink()
        second = loop.diff_of(self.host.changed([first]))
        self.assertNotIn("-two", second)
        self.host.put_back(second)
        self.assertEqual((self.repo / "m.malloy").read_text(), "one\n2\nthree")
        self.assertEqual(sorted(p.name for p in self.repo.iterdir() if p.is_file()), ["m.malloy", "old.md"])
        self.assertEqual(self.host.changed([first]), [])

    def test_a_row_saved_twice_is_one_row(self):
        row = {"question_id": "a", "target": "x", "question_text": "it's \"quoted\"\nand long", "split": "working", "status": "active"}
        self.host.load("question", [row])
        self.host.load("question", [{**row, "status": "retired"}])
        (got,) = self.host.rows("question", target="x")
        self.assertEqual((got["status"], got["question_text"]), ("retired", row["question_text"]))
        self.host.load("verdict", [{"run_id": "r", "model_version": "m", "question_id": "a", "try_n": 1, "doubt": False}])
        self.assertIs(self.host.rows("verdict")[0]["doubt"], False)
        self.assertEqual(self.host.rows("finding"), [])
        with self.assertRaisesRegex(loop.Stop, "no column"):
            self.host.load("question", [{"question_id": "b", "colour": "red"}])

    def test_rows_made_from_another_schema_are_refused(self):
        self.host.sql("alter table question drop column source;")
        with self.assertRaisesRegex(loop.Stop, "question .*not as schema.sql"):
            loop_host_local.open_host(self.top, loop.schema())


class Stopped(BaseException):
    """What a killed process is to the code: nothing catches it."""


class StoppingHost(loop_host_local.Host):
    """The local host, which dies at the write (or put-back) it is told to."""
    left: int | None = None      # writes still allowed; None is no limit
    stops = 0

    def spend(self) -> None:
        if self.left == 0:
            self.stops += 1
            raise Stopped
        self.left = None if self.left is None else self.left - 1

    def load(self, table, rows):
        self.spend()
        super().load(table, rows)

    def put_back(self, diff):
        self.spend()
        super().put_back(diff)


SUMMER, COUNT = stand_in.SUMMER, "storefront-tour-customer-count-basis"
HELD = "storefront-tour-top-category"


class WholeRun(unittest.TestCase):
    """Both stages, with stand-in agents: a search edit that helps, answered and kept; an answer edit that does
    not, dropped and put back. The test is the conducting agent, and reads only what the commands print."""

    @classmethod
    def setUpClass(cls):
        history_server.need_server(cls)
        cls.tmp = tempfile.TemporaryDirectory(prefix="small-loop-")
        cls.addClassCleanup(cls.tmp.cleanup)
        home = pathlib.Path(cls.tmp.name).resolve()
        cls.bench = bench = stand_in.Loop(home, stand_in.ImproveQuality.QUESTIONS)
        cls.addClassCleanup(lambda: bench.EVAL("serve", "model", "--set", bench.set, "--stop"))
        bench.EVAL("serve", "model", "--set", bench.set, "--watch-env", "examples")
        at = stand_in.tomllib.loads((bench.set / "eval.toml").read_text())["model"]
        cls.toml = "".join(f"{k} = {json.dumps(v)}\n" for k, v in {
            "target": "storefront", "environment": "examples", "package": "storefront", "model_path": "storefront.malloy",
            "repo": str(bench.model), "publisher": f"http://localhost:{at['port']}", "mcp_url": f"http://localhost:{at['mcp_port']}/mcp",
            "answerer": "sonnet", "judge": "sonnet"}.items())
        cls.edit = json.loads((stand_in.STAND_INS / "storefront-planted.json").read_text())["edit"]
        env = mock.patch.dict(os.environ, bench.env, clear=True)
        env.start()
        cls.addClassCleanup(env.stop)
        cls.plain, cls.plain_said = cls.run_of(home / "plain", stopping=False)
        cls.stopped, cls.stopped_said = cls.run_of(home / "stopped", stopping=True)

    @classmethod
    def run_of(cls, folder: pathlib.Path, stopping: bool) -> tuple[StoppingHost, list[str]]:
        """One whole run in a rows folder of its own. With `stopping`, every command is first stopped before its
        first write, then before its second, and so on until it gets through, and each time the folder it worked in
        is deleted."""
        model = cls.bench.model / cls.edit["file"]
        folder.mkdir()
        (folder / "loop.toml").write_text(cls.toml)
        host = StoppingHost(folder, stand_in.tomllib.loads(cls.toml), loop.schema())
        loop_host_local.import_set(host, cls.bench.set, "the set's owner")
        held = next(q for q in host.rows("question") if q["question_id"] == HELD)
        host.load("question", [{**held, "split": "holdout"}])
        # The field the edit adds is what a right answer to the summer question reads.
        golden = next(g for g in host.rows("golden") if g["question_id"] == SUMMER)
        host.load("golden", [{**golden, "needs": "order_items.is_summer_season"}])
        was, said = model.read_text(), []
        work = folder / "work"

        def do(*command: Any) -> str:
            cap = 0
            while True:
                work.mkdir(exist_ok=True)
                host.left, out = (cap if stopping else None), io.StringIO()
                try:
                    with mock.patch.object(tempfile, "tempdir", str(work)), contextlib.redirect_stdout(out):
                        try:
                            text = loop.cmd_submit(host, *command) if command else loop.cmd_next(host, "improve_quality")
                        except loop.Stop as e:
                            text = f"STOP {e}"
                    said.append(text)
                    return text
                except Stopped:
                    cap += 1
                finally:
                    host.left = None
                    shutil.rmtree(work, ignore_errors=True)

        def submit(**given: Any) -> str:
            (folder / "in.json").write_text(json.dumps(given))
            return do(folder / "in.json")
        try:
            proposals = 0
            for _ in range(60):
                text = do()
                if text.startswith("DIAGNOSE"):
                    asked = [x[3:] for x in text.splitlines() if x.startswith("## ")]
                    submit(findings=[{"question_id": q, "cause": "UNDEFINED-TERM", "owner": "model", "evidence": "the model has no such term"}
                                     for q in asked])
                elif text.startswith("PROPOSE"):
                    proposals += 1
                    if proposals == 1:
                        model.write_text(model.read_text().replace(cls.edit["after"], cls.edit["after"] + cls.edit["insert"]))
                        submit(edit={"title": "define the summer sales season", "aims": [SUMMER]})
                    elif proposals == 2:
                        model.write_text(model.read_text() + "\n// a note that changes no answer\n")
                        submit(edit={"title": "a note", "aims": [COUNT]})
                    else:
                        submit(no_edit="what a customer is cannot be settled by one more edit here")
                elif text.startswith("The run is over"):
                    break
                elif text.startswith("STOP"):
                    raise AssertionError(text)
            cls.after = model.read_text()
            return host, said
        finally:
            model.write_text(was)
            host.wait_served(not_this="")
            end = stand_in.time.monotonic() + 60
            while host.changed([]) or host.served() != host.rows("run")[0]["base_model_version"]:
                if stand_in.time.monotonic() > end:
                    raise AssertionError("the server did not go back to the first model")
                stand_in.time.sleep(0.3)

    def decisions(self, host) -> list[tuple]:
        got = {d["candidate_n"]: d for d in host.rows("decision")}
        return [(c["stage"], c["title"][:30], got[c["candidate_n"]]["result"], got[c["candidate_n"]]["gained"], got[c["candidate_n"]]["lost"])
                for c in host.rows("candidate")]

    def test_search_first_then_answers_decide(self):
        self.assertEqual(self.decisions(self.plain), [
            ("search", "define the summer sales season", "kept", 1, 0),
            ("answer", "the kept search edits, answere", "kept", 1, 0),
            ("answer", "a note", "dropped", 0, 0),
            ("answer", "no edit", "dropped", 0, 0)])

    def test_stopped_at_every_write_it_reaches_the_same_decisions(self):
        self.assertGreater(self.stopped.stops, 40)
        self.assertEqual(self.decisions(self.stopped), self.decisions(self.plain))
        for table in ("answer", "verdict", "search_result", "transcript_step", "finding", "question_change"):
            key = [k for k in loop.schema()[table]["key"] if k != "run_id"]
            self.assertEqual(*([[r[k] for k in key] for r in h.rows(table)] for h in (self.plain, self.stopped)), table)
        self.assertEqual(*([(r["question_id"], r["outcome"]) for r in h.rows("verdict")] for h in (self.plain, self.stopped)))

    def test_the_search_stage_asked_no_agent(self):
        edited = self.plain.rows("candidate")[0]["model_version"]
        sent = self.plain.rows("search_result", sent_by="loop")
        self.assertTrue(sent)
        self.assertEqual({r["model_version"] for r in sent}, {edited})
        first = self.plain.rows("search_result", sent_by="agent", question_id=SUMMER, try_n=1)
        again = [r for r in sent if r["question_id"] == SUMMER and r["try_n"] == 1]
        self.assertEqual([r["targets"] for r in again], [r["targets"] for r in first][:len(again)])
        self.assertIsNone(again[-1]["missing"])

    def test_the_dropped_edit_is_out_of_the_files_and_the_kept_one_is_in(self):
        self.assertIn("is_summer_season", self.after)
        self.assertNotIn("a note that changes no answer", self.after)

    def test_no_held_out_question_is_named_and_the_run_ends_with_its_scores(self):
        text = "\n".join(self.plain_said)
        self.assertNotIn(HELD, text)
        self.assertNotIn("Outerwear", text)
        self.assertIn("Before: 1 of 3 working questions right on every try, 1 of 1 held out.", self.plain_said[-1])
        self.assertIn("Now: 2 of 3 working questions right on every try, 1 of 1 held out.", self.plain_said[-1])

    def test_the_folder_an_agent_is_started_from_holds_no_golden(self):
        seen = []

        def look(argv):
            folder = pathlib.Path(argv[argv.index("--set") + 1])
            seen.append((folder, [json.loads(x) for x in (folder / "cases.jsonl").read_text().splitlines()], sorted(os.listdir(folder))))
            raise SystemExit("looked")
        s = loop.State(self.plain)
        s.run = s.last
        with mock.patch.object(loop.run_baseline, "main", look), self.assertRaisesRegex(loop.Stop, "looked"):
            loop.answer(s, s.best(), 1, list(s.questions))
        (folder, cases, files), = seen
        self.assertEqual(files, ["cases.jsonl", "set.json"])
        self.assertEqual({k for c in cases for k in c}, {"qid", "question", "split", "tags"})
        self.assertFalse(folder.exists())

    def test_agents_that_could_not_run_leave_no_row_and_are_asked_again(self):
        s, saved = loop.State(self.plain), {}
        s.run = s.last
        down = {q: {"attempt": [{"run_error": "a usage limit"}]} for q in list(s.questions)[:2]}
        fine = {q: {"attempt": [{"answer_text": "42"}], "score": [{"verdict": "match"}]} for q in list(s.questions)[2:]}
        with mock.patch.object(loop, "harness", lambda *a: ({**down, **fine}, {"packageSha": self.plain.served()})), \
                mock.patch.object(self.plain, "load", lambda table, rows: saved.setdefault(table, rows)):
            with self.assertRaisesRegex(loop.Stop, "2 of 4 agents could not run"):
                loop.answer(s, self.plain.served(), 1, list(s.questions))
            s.verdicts = []
            with self.assertRaisesRegex(loop.Stop, "2 of 4 answers of try 1 got no verdict"):
                loop.judge(s, s.last["base_model_version"])
        self.assertEqual({r["question_id"] for r in saved["answer"]}, set(fine))
        self.assertEqual({r["question_id"] for r in saved["verdict"]}, set(fine))

    def test_only_a_doubt_that_is_left_with_the_edit_in_the_model_counts(self):
        s = loop.State(self.plain)
        c = next(c for c in s.candidates if c["diff"])
        s.verdicts = [{"question_id": q, "model_version": c[side], "doubt": True}
                      for q, side in (("before", "base_model_version"), ("after", "model_version"))]
        self.assertEqual(loop.doubted(s, c), {"after"})

    def test_an_edit_that_holds_an_answer_is_refused(self):
        s = loop.State(self.plain)
        s.run = s.last
        value = json.loads(s.goldens[SUMMER]["golden_value"])
        while not isinstance(value, (int, float)):
            value = next(iter(value.values() if isinstance(value, dict) else value))
        text = "source: x is y extend {}\n"
        with mock.patch.object(self.plain, "changed", lambda kept: [("m.malloy", text, text + f"// summer sales were {value}\n")]), \
                self.assertRaisesRegex(loop.Stop, "holds the answer to"):
            loop.take_edit(s, "answer", [SUMMER], {"title": "t", "aims": [SUMMER]})


if __name__ == "__main__":
    unittest.main()
