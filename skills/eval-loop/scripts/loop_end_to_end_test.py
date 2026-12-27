#!/usr/bin/env python3
"""The evaluation loop's real commands, end to end, for nothing. Stdlib only.

  python3 -m unittest loop_end_to_end_test                                   # all of it, about four minutes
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
import time
import tomllib
import unittest
import urllib.request
from collections.abc import Callable
from typing import Any

import history_server
import publish
import record
from boxes import fixtures  # noqa: F401  (quiet_git)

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

    def exec(self, verb: str, *words: object) -> str:
        """`R exec -- EVAL <verb> --set <set> ...`: a paid step, behind R's gates."""
        return self.R("exec", "--", sys.executable, HERE / "eval.py", verb, "--set", self.set, *words)

    def serve(self, *model: str) -> None:
        self.EVAL("serve", "model", "--set", self.set, *model)
        self.EVAL("serve", "truth", "--set", self.set)

    def content(self) -> str | None:
        """The hash of the model files the model server answers from."""
        config = tomllib.loads((self.set / "eval.toml").read_text())["model"]
        url = (f"http://localhost:{config['port']}/api/v0/environments/{config['environment']}/packages/"
               f"{config['package']}/status")
        with urllib.request.urlopen(url, timeout=30) as r:
            return json.load(r).get("sourceContentSha")

    def until(self, served: Callable[[str | None], bool]) -> None:
        """Wait for the watching server to load a saved edit: `simulate` reads what is served, and
        does not wait for it as `R measure` does."""
        end = time.monotonic() + 60
        while not served(self.content()):
            if time.monotonic() > end:
                raise AssertionError("the model server did not load the edit in 60 s")
            time.sleep(0.2)

    def stop(self) -> None:
        for role in ("model", "truth"):
            self.EVAL("serve", role, "--set", self.set, "--stop")

    def runs(self) -> list[pathlib.Path]:
        return sorted((self.work / "runs").iterdir())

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

    def test_every_answer_s_query_was_run_again_on_the_served_model(self):
        """The judge reads the rows of a query run again, not the agent's word for them. A run that could not tell
        what a watching server serves skipped that, and only its run.json said so."""
        for run in (r for r in self.loop.runs() if (r / "artifacts").is_dir()):
            with self.subTest(run=run.name.split("-", 2)[-1]):
                said = json.loads((run / "run.json").read_text())
                done = said["reExecution"]
                self.assertIs(said["predictionsReExecuted"], True)
                self.assertEqual((done["ok"] > 0, done["notReExecuted"], done["failed"]), (True, 0, 0), done)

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


SUMMER = "storefront-tour-summer-sales-2025"


class ImproveQuality(EndToEnd):
    """workflows/improve-quality.md, one candidate: the base check, its diagnosis, the edit (this test makes
    it, as the conductor), the candidate's own check and `R decide`. Four questions, two of them wrong on the model as it is; the edit
    defines one of the two terms the model lacks."""
    QUESTIONS = (SUMMER, "storefront-tour-customer-count-basis", "storefront-tour-top-category",
                 "storefront-tour-orders-per-customer")
    MODEL_SERVER = ("--watch-env", "examples")

    @classmethod
    def workflow(cls, loop: Loop) -> None:
        loop.R("begin", "--task", "improve-quality", "--target", "storefront", "--skip-set-audit",
               "four questions of the set are enough for one candidate, and a set this small has gaps")
        loop.R("measure")
        loop.R("measure")
        loop.R("check")
        loop.R("judge-check")
        loop.R("measure", "--search")
        a, b = [r for r in loop.runs() if r.name.startswith("q-")]
        loop.exec("diagnose", "--run", a, "--compare-run", b, "--both-arms", "--verdicts", "no_match",
                  "--only", f"{SUMMER},storefront-tour-customer-count-basis")
        loop.R("candidate", "--targets", SUMMER, "--title", "define the summer sales season",
               "--edit-kind", "define", "--attested-by", "summer",
               "--why", "what the first search missed is not what made the answer wrong")
        edit = json.loads((STAND_INS / "storefront-planted.json").read_text())["edit"]
        model = loop.model / edit["file"]
        was = model.read_text()
        assert was.count(edit["after"]) == 1, "the line the edit goes after moved"
        model.write_text(was.replace(edit["after"], edit["after"] + edit["insert"]))
        # Straight after the edit: R waits for the watching server to serve it before it pays for an answer.
        loop.R("measure")
        loop.R("measure")
        cls.checked = loop.R("check")
        cls.decided = loop.R("decide")
        # One term of the run has no definition: R end names R definitions first, then ends the run without it.
        loop.R("end", exits=1)
        cls.ended = loop.R("end")
        loop.R("push")

    def test_the_candidate_is_kept_and_says_why(self):
        """One question gained on two tries is not enough to decide, so `R decide` runs it again on both models
        and keeps the change on the second round."""
        got = self.rows("run: decisions -> by_round")
        self.assertEqual([{k: d[k] for k in ("round", "result", "gained", "lost", "failed_rules")} for d in got],
                         [{"round": 0, "result": "undecided", "gained": 1, "lost": 0, "failed_rules": None},
                          {"round": 1, "result": "kept", "gained": 1, "lost": 0, "failed_rules": None}])
        self.assertIn(f"solved: {SUMMER}", self.decided)

    def test_the_stored_candidate_holds_the_edit_and_who_attested_it(self):
        (c,) = self.rows("run: candidates -> candidate_row")
        self.assertEqual((c["status"], c["edit_kind"], c["target_qids"]), ("kept", "define", SUMMER))
        self.assertIn("summer", c["attested_source"])
        (e,) = self.rows("run: model_edits -> every")
        self.assertIn("is_summer_season", e["diff"])

    def test_the_right_answer_came_from_the_edited_model(self):
        after = self.rows(f"run: answers -> {{ where: qid = '{SUMMER}', passed; group_by: final_query }}")
        self.assertTrue(after)
        for r in after:
            self.assertIn("is_summer_season", r["final_query"])

    def test_the_run_ends_done_with_the_kept_edit_in_the_model(self):
        (run,) = self.rows("run: workflows -> run_row")
        self.assertEqual([(k["kind"], k["status"]) for k in run["kinds"]], [("improve_quality", "done")])
        self.assertIn("is_summer_season", (self.loop.model / "storefront.malloy").read_text())


class ImproveLatency(EndToEnd):
    """workflows/improve-latency.md, two runs, each to an ending that builds no table. In the first every query
    is fast already, so the fastest option is the model as it is. The second writes an option down as a real
    edit, has the server dry-run it, and ends with its forecast. No agent is asked for anything."""
    QUESTIONS = ("storefront-tour-top-category",)
    MODEL_SERVER = ("--watch-env", "examples")
    WORKLOAD = {"by_category": 9, "top_brands": 6, "sales_by_month": 4, "sales_by_region": 3}
    OPTION = "rollup-order_items-category"
    MEASURE = "    #(doc) Total revenue\n"

    @classmethod
    def workflow(cls, loop: Loop) -> None:
        (loop.set / "workload.jsonl").write_text("".join(json.dumps(
            {"qid": q, "count": n, "query": f"run: order_items -> {q}", "modelPath": "storefront.malloy"}) + "\n"
            for q, n in cls.WORKLOAD.items()))
        # A change under a second is not worth a table, so how fast this machine is never picks the option.
        with (loop.set / "eval.toml").open("a") as f:
            f.write('\n[performance]\nserving = "warehouse"\nmin_delta_ms = 1000\n')
        cls.begin(loop)
        cls.chosen = cls.options(loop)
        loop.R("end", "--reason", "nothing_to_do")

        cls.begin(loop)
        cls.options(loop)
        # Opened to walk an edit through, not because the forecast chose it: it did not.
        loop.R("candidate", "--option", cls.OPTION, "--title", "a rollup of revenue by category")
        model = loop.model / "storefront.malloy"
        text, as_it_was = model.read_text(), loop.content()
        assert text.count(cls.MEASURE) == 1, "the example's measure moved"
        model.write_text(text.replace(cls.MEASURE, cls.MEASURE + '    #(rollup) grain=["category"] freshness.window="24h"\n'))
        loop.until(lambda sha: sha not in (None, as_it_was))
        base = cls.base(loop)
        cls.dry_run = loop.exec("simulate", "--from", base, "--candidate", loop.model, "--count-rows")
        said = json.loads((loop.work / "simulations" / f"sim-{base.name}" / "options.json").read_text())
        (cls.forecast,) = [o for o in said["options"] if o["option"] == cls.OPTION]
        loop.R("predict", "--metric", "p95_ms", "--before", cls.forecast["p95_before_ms"],
               "--after", cls.forecast["p95_after_ms"], "--basis", "predicted", "--dry-run", "serves")
        cls.ended = loop.R("end")
        loop.R("push")

    @staticmethod
    def begin(loop: Loop) -> None:
        loop.R("begin", "--task", "improve-latency", "--target", "storefront")
        loop.R("measure")
        loop.R("measure")

    @staticmethod
    def base(loop: Loop) -> pathlib.Path:
        """The newest replay of the unchanged model."""
        return max((r for r in loop.runs() if r.name.startswith("l-")), key=lambda r: r.stat().st_mtime)

    @classmethod
    def options(cls, loop: Loop) -> str:
        base = cls.base(loop)
        loop.exec("simulate", "--from", base, "--count-rows")
        return loop.R("options", "--simulation", loop.work / "simulations" / f"sim-{base.name}")

    def test_every_replay_is_stored_with_every_query_answered(self):
        got = self.rows("run: measurements -> { group_by: run_id, queries, failed }")
        self.assertEqual([(r["queries"], r["failed"]) for r in got], [(4, 0)] * 4)

    def test_the_fastest_option_is_the_model_as_it_is(self):
        self.assertIn("fastest is the model as it is", self.chosen)
        self.assertEqual(self.rows("run: options -> { where: `option` = 'fastest'; group_by: kind, covered, build_ms }"),
                         [{"kind": "none", "covered": 0, "build_ms": 0}])

    def test_a_run_with_nothing_to_do_ends_done_and_says_so(self):
        self.assertEqual(self.rows("run: steps -> { where: reason is not null; group_by: status, reason }"),
                         [{"status": "done", "reason": "nothing_to_do"}])

    def test_the_server_says_the_edit_s_table_would_serve(self):
        self.assertIn("dry run: its tables would serve", self.dry_run)

    def test_the_run_with_a_forecast_ends_done_with_its_candidate_predicted(self):
        self.assertIn("improve-latency ended done", self.ended)
        (c,) = self.rows("run: candidates -> candidate_row")
        self.assertEqual({k: c[k] for k in ("status", "option_id", "target_qids", "predicted_metric", "effect_before",
                                            "effect_after")},
                         {"status": "predicted", "option_id": self.OPTION, "target_qids": "by_category",
                          "predicted_metric": "p95_ms", "effect_before": self.forecast["p95_before_ms"],
                          "effect_after": self.forecast["p95_after_ms"]})

    def test_nothing_was_built(self):
        self.assertEqual(self.rows("run: built_tables -> { group_by: candidate_id }"), [])


class GatedSource(EndToEnd):
    """workflows/improve-latency.md, "When an access gate blocks the tables". The run names the gate and is refused a
    source of its own. A person then merges one, and a replay measures it, over a table Publisher really builds before
    NORTH had a row."""
    QUESTIONS = ("storefront-tour-top-category",)
    MODEL_SERVER = ("--watch-env", "examples")
    MODEL = """
given: AREAS :: string[]
#(access_filter) area in $AREAS
source: visits is duckdb.table('data/visits.csv') extend { measure: total is n.sum() }
source: visits_here is visits extend {}
"""
    EDIT = """
#(materialize) freshness.window="24h" freshness.max="24h"
#(access_filter) area in $AREAS
source: visits_by_area is duckdb.table('data/visits.csv') -> { group_by: area aggregate: n is n.sum() } extend {
  measure: total is n.sum()
}
"""
    # A rollup a person committed: it serves through other.malloy, and not through the target, which lacks an import.
    OTHER = {"visits_base.malloy": "source: visits_base is duckdb.table('data/visits.csv') extend { where: n > 0 }\n",
             "visits_mid.malloy": 'import "visits_base.malloy"\nsource: visits_mid is visits_base extend {\n'
                                  '  #(rollup) grain=["site"] freshness.window="24h"\n  measure: seen is n.sum()\n}\n',
             "other.malloy": 'import "visits_base.malloy"\nimport "visits_mid.malloy"\n'}
    COUNTS = "  #(doc) Distinct products\n"
    ROLLUP = '  #(rollup) grain=["category"] freshness.window="24h"\n'
    ROWS = "area,site,n\nEAST,a,1\nEAST,b,2\nWEST,a,4\n"
    OLD, NEW = ("run: %s -> { group_by: area aggregate: total }" % s for s in ("visits_here", "visits_by_area"))

    @classmethod
    def workload(cls, loop: Loop, name: str, **line: str) -> pathlib.Path:
        path = loop.set / name
        path.write_text("".join(json.dumps({"qid": q, "count": 1, "modelPath": "storefront.malloy",
                                            "givens": {"AREAS": [q.upper()]}, **line}) + "\n" for q in ("east", "north")))
        return path

    @classmethod
    def workflow(cls, loop: Loop) -> None:
        data, model = loop.model / "data" / "visits.csv", loop.model / "storefront.malloy"
        data.write_text(cls.ROWS + "NORTH,a,8\n")
        model.write_text('##! experimental.givens\nimport "visits_mid.malloy"\n' + model.read_text() + cls.MODEL)
        for name, text in cls.OTHER.items():
            (loop.model / name).write_text(text)
        git = ["git", "-C", str(loop.model), "-c", "user.name=test", "-c", "user.email=test@example.com"]
        subprocess.run([*git, "add", "-A"], check=True)
        subprocess.run([*git, "commit", "-qm", "gated visits"], check=True)
        cls.workload(loop, "workload.jsonl", query=cls.OLD)
        with (loop.set / "eval.toml").open("a") as f:
            f.write('\n[performance]\nserving = "warehouse"\nslow_query_ms = 0.01\n')
        as_it_was = loop.content()
        loop.until(lambda sha: sha != as_it_was or "visits_here" in model.read_text())
        ImproveLatency.begin(loop)
        base = ImproveLatency.base(loop)
        cls.simulated = loop.exec("simulate", "--from", base, "--count-rows")
        cls.said = loop.R("options", "--simulation", loop.work / "simulations" / f"sim-{base.name}")
        cls.ended = loop.R("end", "--reason", "nothing_to_do")
        as_it_was, before = loop.content(), model.read_text()
        model.write_text(before.replace(cls.COUNTS, cls.ROLLUP + cls.COUNTS))
        cls.beside = loop.EVAL("simulate", "--set", loop.set, "--from", base, "--candidate", loop.model)
        model.write_text(before)
        loop.until(lambda sha: sha == as_it_was)
        model.write_text(before + cls.EDIT)
        loop.until(lambda sha: sha not in (None, as_it_was))
        try:
            loop.EVAL("simulate", "--set", loop.set, "--from", base, "--candidate", loop.model, "--count-rows")
        except AssertionError as exc:
            cls.refused = str(exc)
        # A person merges the same source: the run after that measures it.
        subprocess.run([*git, "commit", "-qam", "a source by area"], check=True)
        cls.dry_run = loop.EVAL("simulate", "--set", loop.set, "--from", base, "--candidate", loop.model, "--count-rows")
        data.write_text(cls.ROWS)
        port = tomllib.loads((loop.set / "eval.toml").read_text())["model"]["port"]
        cls.built = publish.build(f"http://localhost:{port}", "examples", "storefront", None)
        data.write_text(cls.ROWS + "NORTH,a,8\n")
        whole = cls.workload(loop, "whole.jsonl", query=cls.NEW, when_empty=cls.OLD)
        cls.merged = loop.EVAL("query-replay", "--set", loop.set, "--queries", whole, "--label", "merged", "--baseline",
                               base, "--rewritten", "east,north", "--cold")
        cls.merged_run = loop.work / "runs" / "merged"
        loop.R("push")

    def test_the_options_name_the_gate_s_field_and_the_section(self):
        self.assertIn("visits_here: 2 slow queries (", self.simulated)
        self.assertIn("100% of the slow runs; the gate reads area; it inherits the row filter of visits", self.simulated)
        self.assertIn("an access gate (it reads area) blocks every table", self.said)
        self.assertIn('which a person writes (improve-latency.md, "When an access gate blocks the tables")', self.said)
        self.assertIn("blocks every table", self.ended)

    def test_the_run_is_refused_a_source_of_its_own_and_not_one_a_person_merged(self):
        self.assertIn("a person must write this: the package has an access gate", self.refused)
        self.assertIn("dry run: its tables would serve", self.dry_run)

    def test_a_table_that_was_there_and_lacks_an_import_stops_no_other_edit(self):
        self.assertIn("a rollup on visits_mid inherits the where: of visits_base", self.beside)
        self.assertIn('This was already here, so leave it as it is; a person should add `import "visits_base.malloy"`', self.beside)
        self.assertIn("dry run: its tables would serve", self.beside)

    def test_a_merged_source_is_measured_with_the_old_query_behind_it(self):
        self.assertIn("the new text returned the old text's rows for 2 of 2: east, north", self.merged)
        self.assertIn("1 of 2 queries with a when_empty returned no rows, so their old text ran too: north", self.merged)
        got = {r["qid"]: r for r in map(json.loads, (self.merged_run / "results.jsonl").read_text().splitlines())}
        self.assertEqual(json.loads((self.merged_run / "rows" / "north.json").read_text()), [{"area": "NORTH", "total": 8}])
        self.assertEqual((got["east"]["served_by"]["kind"], got["north"]["served_by"]["kind"]), ("materialized", "live"))


if __name__ == "__main__":
    unittest.main()
