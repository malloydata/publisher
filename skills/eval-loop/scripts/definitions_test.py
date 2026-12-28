"""R definitions: what a run proposes for the terms nobody defined, and that nothing measured, served or
recorded holds a proposal. On a real git repository; the model server's answers are read off the files.

  cd skills/eval-loop/scripts && python3 -m unittest definitions_test
"""
from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import definitions  # noqa: E402
import optimize  # noqa: E402
import optimize_test  # noqa: E402
import record  # noqa: E402
import refusals  # noqa: E402

VALUE = "4711931"           # a working golden's value, and no one may show it
HELD = "how many are zz-held-out?"
FIELD = re.compile(r"^(dimension|measure|view): (\w+)", re.M)


def define(term, field, **more):
    return {"term": term, "rule": f"{term} means a visit in the last 90 days", "readings": ["ever signed up"],
            "evidence": [{"kind": "data", "where": "run: s", "says": "most are recent"},
                         {"kind": "docs", "where": "guide.md", "says": "active is 90 days"}],
            "edit": [{"file": "m.malloy", "old": "source: s\n",
                      "new": f"source: s\n#(doc) {term}: a visit in the last 90 days\ndimension: {field}\n"}], **more}


class DefinitionsTest(optimize_test.GitOptimizeBase):
    def setUp(self):
        super().setUp()
        self.fake.finding_code = "MISSING"  # a definition the model lacks
        self.git("checkout", "-q", "-b", "work")
        for name, text in (("m.malloy", "source: s\n// base\n"), ("guide.md", "Here,  active is\n90 days.\n")):
            (self.repo / name).write_text(text)
        self.git("add", "-A")
        self.git("commit", "-qm", "model")
        self.head = self.git("rev-parse", "HEAD")
        rows = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        rows[1]["golden"] = {**rows[1]["golden"], "definitions": [{"term": "active user", "source": "nobody"},
                                                                 {"term": "churn", "source": "nobody"}]}
        rows[2]["golden"] = {**rows[2]["golden"], "value": {"n": int(VALUE)}}
        # R begin seals this one: a run reads it, and no agent and no output may.
        rows[9].update(split="holdout", question=HELD, golden={
            **optimize_test.GOLD, "definitions": [{"term": "zz-term", "source": "nobody"}]})
        (self.set / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        (self.set / "workload.jsonl").write_text("".join(json.dumps(r) + "\n" for r in (
            {"qid": "w1", "query": "run: s -> { where: active_user = 1 }", "count": 7},
            {"qid": "w2", "query": f"run: s -> {{ where: active_user = {VALUE} }}"},
            {"qid": "q9", "query": "run: s -> { where: active_user = 2 }"})))
        self.reply = [define("active user", "is_active"), {"term": "churn", "question": "When has a user churned?"}]
        self.served: list[str] = []
        record.reload_target = lambda *_: self.served.append(self.text())
        for name, fn in (("compile_errors", lambda a: ["m.malloy:3: no"] if "broken" in self.text() else []),
                         ("model_fields", lambda a: [{"source": "s", "name": n, "kind": k}
                                                     for k, n in FIELD.findall(self.text())]),
                         ("search", self.search)):
            p = mock.patch.object(definitions, name, fn)
            p.start()
            self.addCleanup(p.stop)
        repo = self.repo
        type(self.fake).serving = property(
            lambda w: "candidate" if "edit\n" in (repo / "m.malloy").read_text() else "baseline", lambda w, v: None)

    def git(self, *args):
        return subprocess.run(["git", "-C", str(self.repo), *args], capture_output=True, text=True,
                              check=True).stdout.strip()

    def text(self):
        return (self.repo / "m.malloy").read_text()

    def search(self, R, a, st, term, kinds, givens=None):
        return [f"{k}:s:{n}" for k, n in FIELD.findall(self.text()) if not n.startswith("hidden")], None

    def agent(self, words):
        flag = lambda f: pathlib.Path(words[words.index(f) + 1])  # noqa: E731
        req = json.loads(flag("--request").read_text())
        if req.get("task") == "define":
            self.agent_calls.append(req)
            self.copy = {f.name: f.read_text() for f in pathlib.Path(req["files"]).rglob("*") if f.is_file()}
            self.measured_before = len(self.fake.calls)
            resp = {"terms": self.reply, "cost_usd": 0.7}
        elif req.get("task") == "candidate" and not any(r.get("task") == "candidate" for r in self.agent_calls):
            (self.repo / "m.malloy").write_text("source: s\n// edit\n")
            self.agent_calls.append(req)
            resp = {"action": "edit", "targets": self.edit_targets, "title": "say what q1 counts", "kind": "describe"}
        else:
            return super().agent(words)
        flag("--transcript").write_text("")
        flag("--response").write_text(json.dumps(resp))
        return 0

    def defined(self):
        return [r for r in self.agent_calls if r.get("task") == "define"]

    def pr(self):
        return (self.out / definitions.PR_TEXT).read_text()

    def test_a_definition_is_a_commit_beside_the_kept_edit_and_in_nothing_else(self):
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        st = self.state()
        d, wf = st["definitions"], st["workflow"]
        self.assertEqual([p["term"] for p in d["proposed"]], ["active user"], self.err)
        # The branch: the kept edits, then the definition, each its own commit. Nothing else moved.
        self.assertEqual(d["branch"], f"eval/{wf}")
        new, kept, start = self.git("rev-list", "-3", d["branch"]).split()
        self.assertEqual((new, kept, start), (d["proposed"][0]["commit"], d["kept_commit"], self.head))
        self.assertEqual(self.git("show", f"{kept}:m.malloy"), "source: s\n// edit")
        self.assertIn("dimension: is_active", self.git("show", f"{new}:m.malloy"))
        self.assertEqual((self.git("rev-parse", "HEAD"), self.git("branch", "--show-current")), (self.head, "work"))
        # It was served for its checks, and the kept model is what the run leaves in the files and on the server.
        self.assertTrue([t for t in self.served if "is_active" in t])
        self.assertEqual((self.text(), self.served[-1]), ("source: s\n// edit\n",) * 2)
        # Nothing was measured with it, and the record's model of the kept edit is without it.
        self.assertEqual([c for c in self.fake.calls[self.measured_before:] if c[:1] == ["EVAL"]], [])
        [edit] = self.rows("opt_model_edit__")
        self.assertEqual(edit["commit"], kept)
        for f in self.out.glob("*.csv"):
            self.assertNotIn("is_active", f.read_text(), f.name)
        # Its cost counts, and R end lists it apart from the kept edit.
        self.assertEqual(st["definitions_usd"], 0.7)
        self.assertIn("new definition to approve, not measured: active user (q1)", self.err)
        self.assertIn("question for a person: churn (q1): When has a user churned?", self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["definitions"],
                         {"proposed": ["active user"], "open": ["churn", "season"], "failed": []})

    def killed(self, when):
        """The unattended run, killed (SIGKILL, so nothing it holds runs) while its proposal is checked."""
        pid = os.fork()
        if pid == 0:
            die = lambda *_: os.kill(os.getpid(), signal.SIGKILL) if "is_active" in self.text() else None  # noqa: E731
            if when == "served":
                record.reload_target = die
            else:
                definitions.compile_errors = die
            try:
                self.optimize()
            finally:
                os._exit(1)
        self.assertTrue(os.WIFSIGNALED(os.waitpid(pid, 0)[1]))
        self.assertIn("is_active", self.text())

    KEPT = "source: s\n// edit\n"

    def back(self):
        self.assertEqual((self.text(), self.served[-1], self.state().get("owed")), (self.KEPT, self.KEPT, None), self.err)

    def test_a_kill_as_a_definition_is_served_leaves_it_out_of_the_next_ones_kept_model(self):
        self.killed("served")
        self.R("definitions")
        self.back()
        self.assertEqual(self.git("show", f"{self.state()['definitions']['kept_commit']}:m.malloy"), self.KEPT.strip())

    def test_a_kill_as_a_definition_is_checked_is_put_right_by_r_end(self):
        self.killed("checked")
        self.R("end")
        self.back()

    def test_a_run_begun_after_a_kill_starts_from_the_kept_model(self):
        self.killed("checked")
        self.R("begin", "--task", "improve-quality", "--target", optimize_test.TARGET, "--new")
        self.assertEqual((self.text(), self.served[-1]), (self.KEPT, self.KEPT))

    def test_a_kill_with_no_edit_kept_puts_the_first_model_back_or_begins_nothing(self):
        self.edit_targets = ["no-such-question"]
        self.killed("checked")
        (self.repo / "m.malloy").write_text("source: s\n// mine\n")   # an edit made since: never written over
        begin = ("begin", "--task", "improve-quality", "--target", optimize_test.TARGET, "--new")
        with self.assertRaises(refusals.Refused) as e:
            self.R(*begin)
        self.assertIn("the model's files have changed since", str(e.exception))
        self.git("checkout", "--", "m.malloy")
        self.R(*begin)
        self.assertEqual((self.text(), self.state().get("owed")), ("source: s\n// base\n", None))

    def test_a_kill_between_two_files_is_put_back_by_the_next_command(self):
        (self.repo / "n.malloy").write_text("source: z\n")
        self.git("add", "-A")
        self.git("commit", "-qm", "n")
        two = define("active user", "is_active")
        two["edit"].append({"file": "n.malloy", "old": "source: z\n", "new": "source: z\n#(doc) z\ndimension: zz\n"})
        self.reply = [two, {"term": "churn"}]
        pid = os.fork()
        if pid == 0:
            real = os.replace

            def move(src, dst):
                if str(dst).endswith("n.malloy"):
                    os.kill(os.getpid(), signal.SIGKILL)
                return real(src, dst)
            os.replace = move
            try:
                self.optimize()
            finally:
                os._exit(1)
        self.assertTrue(os.WIFSIGNALED(os.waitpid(pid, 0)[1]))
        self.assertIn("is_active", self.text())
        self.assertNotIn("zz", (self.repo / "n.malloy").read_text())
        self.R("definitions")
        self.back()

    def test_what_the_agent_and_the_pull_request_are_told(self):
        self.optimize()
        [req] = self.defined()
        self.assertEqual([(t["term"], [q["qid"] for q in t["questions"]]) for t in req["terms"]],
                         [("active user", ["q1"]), ("churn", ["q1"]), ("season", ["q1", "q2"])])  # season: a finding
        # The logged queries that use the term: not one that holds a golden's value, nor a held-out question's.
        self.assertEqual([(q["id"], q["ran"]) for q in req["terms"][0]["queries"]], [("w1", 7)])
        self.assertEqual(set(self.copy), {"m.malloy", "guide.md"})
        told = optimize.prompt("conductor", req)
        text = self.pr()
        for secret in (VALUE, HELD, "zz-term", "q9"):
            self.assertNotIn(secret, told)
            self.assertNotIn(secret, text)
        self.assertNotIn(str(self.set), told)
        fixes, new = text.split("## New definitions to approve")
        self.assertIn("say what q1 counts", fixes)
        self.assertRegex(fixes, r"answers right on every try, working questions: \d+ of \d+")
        self.assertIn("After (check 2)", fixes)
        for words in ("The numbers above do not include them", "Merging approves them", "drop the commit",
                      "### active user", "a visit in the last 90 days", "ever signed up", "Questions it affects: q1",
                      "the package's own documents (`guide.md`): active is 90 days", "When has a user churned?"):
            self.assertIn(words, new)
        self.assertNotIn(definitions.propose_rules.WEAK_WORDS, new)

    def test_a_definition_that_fails_a_check_is_listed_and_not_committed(self):
        cases = {"broken": "does not compile", "hidden_one": "does not return the field it adds"}
        for field, why in cases.items():
            self.reply = [define("active user", field), {"term": "churn"}]
            with self.subTest(field=field):
                self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
                d = self.state()["definitions"]
                self.assertEqual((d["proposed"], d["branch"]), ([], None))
                self.assertIn(why, d["failed"][0]["why"])
                self.assertIn(why, self.pr())
                self.assertEqual(self.git("branch", "--list", "eval/*"), "")
                self.assertNotIn(field, self.text())
            self.agent_calls.clear()
            self.git("checkout", "-q", "--", ".")

    def test_which_figures_and_words_of_a_definition_state_an_answer(self):
        """golden_leak.redact's rules over every golden, but for what the package or a question says already."""
        rows = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        rows[2]["golden"]["value"] = {"n": 847, "rate": 0.12, "days": 90, "kind": "Outerwear", "state": "Active"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        a = record.argparse.Namespace(out=self.out, set_dir=self.set)
        known = definitions.known_text(record, a)   # guide.md: "Here,  active is\n90 days."
        for text, states in (("one of the 847", True), ("about 12% of them", True), ("an Outerwear buyer", True),
                             ("seen in 90 days, so active", False), ("the last 30 days", False),
                             ({"edit": [{"new": "x\n847"}]}, True), ("847 days", True), ("90% of them", True)):
            self.assertEqual(definitions.leaked(a, text, known=known), states, text)

    def test_a_definition_that_states_a_golden_is_not_shown(self):
        self.reply = [define("active user", "is_active", rule=f"active user is one of the {VALUE}"), {"term": "churn"}]
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.state()["definitions"]["proposed"], [])
        self.assertNotIn(VALUE, self.pr() + self.err + json.dumps(self.state()["definitions"]))
        self.assertIn("definition left out: active user: its text states an answer of the set", self.err)

    def test_no_undefined_term_asks_no_agent(self):
        self.edit_targets = ["q1", "q2"]  # the kept edit closes the diagnosed one
        (self.set / "cases.jsonl").write_text((self.set / "cases.jsonl").read_text().replace('"nobody"', '"model"'))
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.defined(), [])
        self.assertIn("nothing to propose, and no agent was asked", self.err)

    def test_a_budget_reached_leaves_the_run_as_it_ended(self):
        with mock.patch.object(definitions, "DEFINE_USD", 1e6):
            self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        self.assertEqual(self.defined(), [])
        self.assertIn("no definition proposed: Refused: proposing definitions", self.err)

    def test_the_kept_model_that_cannot_be_served_again_stops_the_run(self):
        def reload(*_):
            self.served.append(self.text())
            return "the server is down" if any("is_active" in t for t in self.served) \
                and "is_active" not in self.text() else None
        record.reload_target = reload
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertEqual(json.loads((self.out / "optimize.json").read_text())["reason"], "blocked")
        self.assertEqual(self.text(), "source: s\n// edit\n")

    def test_definitions_with_no_kept_edit_are_a_pull_request_of_their_own(self):
        self.edit_targets = ["no-such-question"]  # never opened, so the files go back to the base
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        d = self.state()["definitions"]
        self.assertEqual(self.git("rev-list", f"{self.head}..{d['branch']}"), d["proposed"][0]["commit"])
        self.assertIn("This run kept no fix", self.pr())
        # Its edits were refused, and it says so, though it ends well for the definition it proposed.
        summary = json.loads((self.out / "optimize.json").read_text())
        self.assertIn("This run opened no edit at all.", summary["refused"])
        self.assertIn("The run still leaves 0 kept edit(s) and 1 proposed definition(s).", self.err)
        self.R("pr", "--url", "https://example.com/pull/7")
        self.assertEqual(self.state()["definitions"]["pr_url"], "https://example.com/pull/7")
        # A second call lists them again and asks nobody.
        self.assertEqual(len(self.defined()), 1)

    def test_refused_edits_and_no_definition_proposed_stop_the_run(self):
        self.edit_targets = ["no-such-question"]
        self.reply = [{"term": "active user", "question": "Who is active?"}, {"term": "churn"}]  # questions, no proposal
        self.assertEqual(self.optimize(), optimize.EXIT_REFUSED, self.err)
        self.assertEqual(len(self.defined()), 1)  # it was asked, and defined nothing
        self.assertIn("This run opened no edit at all.", self.err)

    def test_a_person_s_agent_runs_the_same_command_after_the_last_decision(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("still open", self.refused("definitions"))
        self.R("reject", "--reason", "other")
        a = record.argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.assertIn("R definitions", record.end_steps(a, record.State.load(self.out), "done")[0])
        # R end names it first, once, while the step it needs is open; nothing is recorded.
        self.assertIn("R definitions comes before R end", self.refused("end"))
        self.assertEqual(self.state()["step"]["task"], "improve-quality")
        self.R("definitions")
        self.assertIn("a pull request of branch eval/", record.end_steps(a, record.State.load(self.out), "done")[0])
        # What it cost is R definitions' own (a real run called it eval.py optimize's, which never ran).
        steps = dict(record.spend_by_step(a, record.State.load(self.out)))
        self.assertEqual(steps.get("R definitions"), 0.7)
        self.assertFalse([k for k in steps if "optimize" in k])
        self.assertEqual(self.text(), "source: s\n// base\n")
        self.assertIn("tries no more", self.refused("candidate", "--targets", "q1", "--title", "t"))
        self.assertEqual(self.R("end")[0], 0, self.err)

    def test_an_end_with_a_candidate_open_does_not_ask_for_definitions(self):
        """R end named R definitions, which refuses while a candidate is open."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertEqual(self.R("end")[0], 0, self.err)

    def test_a_run_may_end_without_its_definitions_and_then_proposes_none(self):
        """R definitions after R end refused with "no step is open", and its Fix was to begin another run."""
        self.baseline()
        self.refused("end")
        self.assertEqual(self.R("end")[0], 0, self.err)
        said = self.refused("definitions")
        self.assertIn("this run has ended", said)
        self.assertNotIn("R begin", said)

    def test_an_edit_made_after_the_last_confirmed_one_is_not_put_on_the_branch(self):
        """The run began on clean files and kept an edit, so the files' other change went out as measured."""
        self.assertEqual(self.optimize(), optimize.EXIT_DONE, self.err)
        kept, st = self.text(), record.State.load(self.out)
        a = record.argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        repo = definitions.Repo(record, a)

        def model():
            return definitions.kept_model(record, a, st, repo, record.snapshot_tree(a), self.git("rev-parse", "HEAD"))
        self.assertEqual(model()[0], "candidate")
        for name, text in (("m.malloy", kept + "// later\n"), ("other.malloy", "source: o\n")):
            with self.subTest(name):
                was = (self.repo / name).read_text() if (self.repo / name).exists() else None
                (self.repo / name).write_text(text)
                with self.assertRaises(refusals.Refused) as e:
                    model()
                self.assertIn(name, str(e.exception))
                self.assertIn("no answer check confirmed", str(e.exception))
                # Committed, it is still a change nothing measured.
                self.git("add", "-A")
                self.git("commit", "-qm", "later")
                self.assertRaises(refusals.Refused, model)
                self.git("reset", "-q", "--soft", "HEAD~1")
                self.git("reset", "-q")
                (self.repo / name).unlink() if was is None else (self.repo / name).write_text(was)
        self.assertEqual(model()[0], "candidate")

    def test_what_is_committed_beside_the_model_refuses_no_definition(self):
        """The model may be a folder of its repository, with the set in it: git ran at the top, where the
        set's path named nothing, so committing the set during a run read as a change to the model."""
        top = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, top, True)
        git = lambda *w: subprocess.run(["git", "-C", str(top), "-c", "user.name=t", "-c", "user.email=t@t", *w],  # noqa: E731
                                        check=True, capture_output=True, text=True).stdout.strip()
        model, evals = top / "pkg", top / "pkg/evals/s"
        evals.mkdir(parents=True)
        (model / "m.malloy").write_text("source: s\n")
        (evals / "cases.jsonl").write_text("{}\n")
        (evals / "eval.toml").write_text(f'[model]\nenvironment = "e"\npackage = "p"\nrepo = "{model}"\n')
        git("init", "-q")
        git("add", "-A")
        git("commit", "-qm", "model")
        a = record.argparse.Namespace(set_dir=evals, env_file=None)
        base = {"base_commit": git("rev-parse", "HEAD"), "base_tree": git("rev-parse", "HEAD^{tree}")}
        (model / "m.malloy").write_text("source: s\n// kept\n")
        st = mock.Mock(cands=lambda: {"1": {"id": "c1", "kind": "quality", "last": "kept",
                                            "cand_tree": record.snapshot_tree(a), **base}})
        st.cands = lambda got=st.cands(): got
        (evals / "cases.jsonl").write_text("{}\n{}\n")
        (top / "README.md").write_text("a note\n")
        git("add", "README.md", "pkg/evals")
        git("commit", "-qm", "the set")

        def model_now():
            return definitions.kept_model(record, a, st, definitions.Repo(record, a), record.snapshot_tree(a),
                                          git("rev-parse", "HEAD"))
        with mock.patch.object(record, "confirm_due", lambda st: []):
            self.assertEqual(model_now(), ("candidate", "c1"))
            (model / "n.malloy").write_text("source: n\n")
            with self.assertRaises(refusals.Refused) as e:
                model_now()
            self.assertIn("n.malloy", str(e.exception))

    def test_files_that_hold_another_change_are_not_put_on_the_branch(self):
        self.baseline()
        (self.repo / "m.malloy").write_text("source: s\nsomebody's work\n")
        self.assertIn("not committed", self.refused("definitions"))
        self.assertEqual((self.defined(), self.git("branch", "--list", "eval/*")), ([], ""))


class SearchCheckTest(unittest.TestCase):
    def test_the_search_check_asks_the_server_for_the_term_s_words(self):
        import run_baseline
        from boxes import pin
        sent = []

        def mcp_call(url, tool, args, timeout=None, headers=None):
            sent.append((url, tool, args))
            return optimize_test.record_test.search_response(["dimension:s:is_active"], args)
        server = record.argparse.Namespace(mcp_url="http://m/mcp", environment="e", package="p", mcp_headers={})
        with mock.patch.object(pin, "server_of", lambda d: server), \
                mock.patch.object(run_baseline, "mcp_call", mcp_call), \
                mock.patch.object(record, "wait_for_index", lambda a, st: True):
            got = definitions.search(record, record.argparse.Namespace(set_dir=None), {}, "active user", ["dimension"])
        self.assertEqual(sent, [("http://m/mcp", "get_context", {
            "search_targets": [{"target_type": "dimension", "search_text": "active user"}],
            "scopes": [{"environment": "e", "package": "p"}]})])
        self.assertIn("dimension:s:is_active", got[0])
        self.assertIsNone(got[1])

    def test_the_search_sends_the_givens_of_a_question_that_uses_the_term(self):
        import run_baseline
        from boxes import pin
        sent = []
        server = record.argparse.Namespace(mcp_url="http://m/mcp", environment="e", package="p", mcp_headers={})
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(pin, "server_of", lambda d: server), \
                mock.patch.object(run_baseline, "mcp_call", lambda url, tool, args, **k: sent.append(args)), \
                mock.patch.object(record, "wait_for_index", lambda a, st: True):
            d = pathlib.Path(tmp)
            (d / "cases.jsonl").write_text(json.dumps({"qid": "q", "givens": {"STORES": ["north"]}}) + "\n")
            a = record.argparse.Namespace(set_dir=d)
            definitions.search(record, a, {}, "active user", ["dimension"], definitions._givens(a, {"questions": ["q"]}))
        self.assertEqual(sent[0]["givens"], {"STORES": ["north"]})


if __name__ == "__main__":
    unittest.main()
