#!/usr/bin/env python3
"""The evaluation loop's real commands, end to end, for nothing. Stdlib only.

  python3 -m unittest loop_end_to_end_test                                   # all of it
  python3 -m unittest loop_end_to_end_test.MeasureQuality                    # one workflow, about a minute

Each class starts the servers `eval.py serve` starts, over a copy of the storefront example, and runs the
commands a workflow names, each as its own process, on the Python that runs this test. Two things are stood
in for, both in testdata/loop_stand_ins/: the `claude` command (recorded and planted replies, whose tool
calls really go to the server) and the loader of a stored record (`[storage] kind = "command"`), which
refuses a load the table cannot hold, as a warehouse does. Publisher itself is never stood in for: it
compiles, searches and answers every query, and the assertions read the stored rows through the history
model it serves.

It needs the server built (`bun run build`) and the DuckDB CLI; without them it is skipped, or fails where
HISTORY_SERVER_REQUIRED=1 (history_server.need_server). LOOP_PORTS is "<model>,<its mcp>,<truth>,<its mcp>"
and HISTORY_PORTS "<rest>,<mcp>" (default: free ports).
"""
from __future__ import annotations

import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest
from typing import Any

import history_server
import record

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[2]
STAND_INS = HERE / "testdata" / "loop_stand_ins"
EXAMPLES = REPO / "examples"
# What a person's shell may hold that would change a run: another server's settings, a provider's key, a
# conductor's own session.
NOT_OURS = ("PUBLISHER_", "EMBEDDING_", "CLAUDE", "ANTHROPIC_", "GOOGLE_", "R_", "EVAL_", "FAKE_CLAUDE_")


class Loop:
    """One set, its model and truth servers, and the folder R stores its rows in, all in a folder of its own."""

    def __init__(self, home: pathlib.Path, questions: tuple[str, ...] = ()):
        self.home = home
        self.model = home / "repo" / "storefront"
        self.set, self.work, self.out = home / "set", home / "work", home / "work" / "opt"
        self.stored, self.calls = home / "stored", home / "claude.log"
        shutil.copytree(EXAMPLES / "storefront", self.model)
        shutil.copytree(EXAMPLES / "storefront-tour-truth", home / "truth")
        shutil.copytree(EXAMPLES / "storefront-evals" / "storefront-tour", self.set)
        if questions:
            self.keep(questions)
        git = ["git", "-C", str(home / "repo"), "-c", "user.name=test", "-c", "user.email=test@example.com"]
        for step in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "the model as it is"]):
            subprocess.run([*git, *step], check=True, capture_output=True)
        self.command("claude", f'"{STAND_INS / "fake_claude.py"}"')
        self.command("python3", "")   # every script a script starts runs on this Python too
        # The tables somebody made, empty: the loader never makes one.
        record.local_load(self.stored, [])
        given = os.environ.get("LOOP_PORTS")
        ports = [int(p) for p in given.split(",")] if given else [history_server.free_port() for _ in range(4)]
        for port in ports:
            history_server.port_free(port)
        loader = f"{sys.executable} {STAND_INS / 'keyed_loader.py'} --store {self.stored}"
        (self.set / "eval.toml").write_text(f"""\
[model]
environment = "examples"
package = "storefront"
repo = "{self.model}"
port = {ports[0]}
mcp_port = {ports[1]}

[truth]
environment = "truth"
package_dir = "{home / 'truth'}"
port = {ports[2]}
mcp_port = {ports[3]}

[paths]
publisher_dir = "{history_server.SERVER.parents[1]}"
workdir = "{self.work}"

[storage]
kind = "command"
append = "{loader} {{database}} {{table}} {{parquet}} --key {{key}}"
""")
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(NOT_OURS)}
        self.env.update(PATH=f"{home / 'bin'}{os.pathsep}{os.environ['PATH']}", CLAUDE_CONFIG_DIR=str(home / "claude"),
                        R_REFUSE_UNKNOWN_COLUMNS="1", FAKE_CLAUDE_CASES=str(self.set / "cases.jsonl"),
                        FAKE_CLAUDE_LOG=str(self.calls))

    def keep(self, questions: tuple[str, ...]) -> None:
        """Only these questions of the set, for a test that needs a few."""
        for name in ("cases.jsonl", "routes.jsonl"):
            lines = (self.set / name).read_text().splitlines()
            (self.set / name).write_text("".join(x + "\n" for x in lines if json.loads(x)["qid"] in questions))

    def command(self, name: str, script: str) -> None:
        f = self.home / "bin" / name
        f.parent.mkdir(exist_ok=True)
        f.write_text(f'#!/bin/sh\nexec "{sys.executable}" {script} "$@"\n')
        f.chmod(0o755)

    def run(self, *words: object, exits: int = 0) -> str:
        """One command as a person types it; its whole output. Any other exit is the failure."""
        p = subprocess.run([str(w) for w in words], cwd=self.home, env=self.env, capture_output=True, text=True,
                           timeout=300)
        said = p.stdout + p.stderr
        if p.returncode != exits:
            raise AssertionError(f"exit {p.returncode}, not {exits}: {' '.join(map(str, words))}\n{said[-6000:]}")
        return said

    def EVAL(self, verb: str, *words: object) -> str:
        return self.run(sys.executable, HERE / "eval.py", verb, *words)

    def R(self, verb: str, *words: object, exits: int = 0) -> str:
        return self.run(sys.executable, HERE / "record.py", verb, "--set", self.set, "--out", self.out,
                        "--env-file", self.home / "env.sh", *words, exits=exits)

    def serve(self, *model: str) -> None:
        self.EVAL("serve", "model", "--set", self.set, *model)
        self.EVAL("serve", "truth", "--set", self.set)

    def stop(self) -> None:
        for role in ("model", "truth"):
            self.EVAL("serve", role, "--set", self.set, "--stop")

    def agents(self, words: str) -> list[str]:
        """The lines the stand-in for `claude` wrote that hold `words`."""
        return [x for x in self.calls.read_text().splitlines() if words in x] if self.calls.exists() else []


class EndToEnd(unittest.TestCase):
    """One class is one workflow run: a class's tests read what its setUpClass ran."""
    QUESTIONS: tuple[str, ...] = ()
    MODEL_SERVER: tuple[str, ...] = ()

    @classmethod
    def setUpClass(cls) -> None:
        if cls is EndToEnd:
            raise unittest.SkipTest("the shared parts of the workflow tests")
        history_server.need_server(cls)
        tmp = tempfile.TemporaryDirectory(prefix="loop-")
        cls.addClassCleanup(tmp.cleanup)
        cls.loop = Loop(pathlib.Path(tmp.name).resolve(), cls.QUESTIONS)
        cls.addClassCleanup(cls.loop.stop)
        cls.loop.serve(*cls.MODEL_SERVER)
        cls.workflow(cls.loop)

    @classmethod
    def workflow(cls, loop: Loop) -> None:
        raise NotImplementedError

    def rows(self, query: str) -> list[dict[str, Any]]:
        """`query` over what the run stored, through the history model as the app reads it."""
        return history_server.model_rows(self.loop.stored, query, refill=False)

    def test_no_agent_was_asked_for_that_nothing_stands_in_for(self):
        self.assertEqual(self.loop.agents("UNPLAYED ROLE"), [])


class MeasureQuality(EndToEnd):
    """workflows/measure-quality.md, from `R begin` to `R end`, then `R push`."""

    @classmethod
    def workflow(cls, loop: Loop) -> None:
        cls.begun = loop.R("begin", "--task", "measure-quality", "--target", "storefront")
        loop.R("measure")
        loop.R("measure")
        cls.checked = loop.R("check")
        cls.judged = loop.R("judge-check")
        cls.ended = loop.R("end")
        cls.refused_push(loop)
        cls.pushed = loop.R("push")

    @classmethod
    def refused_push(cls, loop: Loop) -> None:
        """A push into a table made before the record had the column `flips`."""
        table = loop.stored / "check.parquet"
        made = table.read_bytes()
        cls.duck(f"copy (select * exclude (flips) from read_parquet('{table}')) to '{table}.new' (format parquet)")
        old = pathlib.Path(f"{table}.new").read_bytes()
        pathlib.Path(f"{table}.new").replace(table)
        cls.refused = loop.R("push", exits=1)
        cls.left_alone = table.read_bytes() == old
        table.write_bytes(made)

    @staticmethod
    def duck(sql: str) -> None:
        subprocess.run(["duckdb", "-c", sql], check=True, capture_output=True)

    def test_every_answer_came_from_the_served_model(self):
        played = self.loop.agents("answerer: ")
        self.assertEqual(len(played), 30)   # 15 questions, twice
        for line in played:
            self.assertRegex(line, r"played back with [1-9]\d* live MCP call")

    def test_the_stored_run_holds_what_was_measured(self):
        (run,) = self.rows("run: workflows -> run_row")
        self.assertEqual({k: run[k] for k in ("quality_right_every", "quality_out_of", "checks_valid", "checks_total",
                                              "measurements_taken", "flip_total", "steps_stopped")},
                         {"quality_right_every": 13, "quality_out_of": 15, "checks_valid": 1, "checks_total": 1,
                          "measurements_taken": 2, "flip_total": 0, "steps_stopped": 0})

    def test_the_run_ended_done(self):
        (run,) = self.rows("run: workflows -> run_row")
        self.assertEqual([(k["kind"], k["status"]) for k in run["kinds"]], [("measure_quality", "done")])
        self.assertIn("measure-quality ended done", self.ended)

    def test_the_two_wrong_answers_are_the_two_the_example_expects(self):
        wrong = self.rows("run: answers -> { where: passed = false; group_by: qid }")
        self.assertEqual(sorted(r["qid"] for r in wrong),
                         ["storefront-tour-customer-count-basis", "storefront-tour-summer-sales-2025"])

    def test_the_judge_was_checked_against_itself(self):
        self.assertRegex(self.judged, r"0 of \d+ sure verdicts changed")

    def test_a_load_with_a_column_the_table_does_not_have_is_refused(self):
        self.assertIn("opt.check has no column flips", self.refused)
        self.assertTrue(self.left_alone, "the refused load changed the table")

    def test_the_refused_batch_is_loaded_by_the_next_push(self):
        self.assertRegex(self.pushed, r"load(ed)? into opt\.check\b")
        self.assertEqual(self.rows("run: checks -> { group_by: verdict, flips }"), [{"verdict": "VALID", "flips": 0}])


if __name__ == "__main__":
    unittest.main()
