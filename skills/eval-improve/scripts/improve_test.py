#!/usr/bin/env python3
"""Tests for the golden audit improve runs after an edit.

The audit is the gate this step is built around, and nothing exercised the call
itself: the verifier was invoked without the `--set` it declares required, so it
exited 2 every time and the acceptance check reported BLOCKED for every cluster
that made an edit. These tests run the real verifier through the real command
builder, so a missing required argument fails here rather than in a run."""
import argparse
import contextlib
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import improve  # noqa: E402

VERIFIER = HERE.parent.parent / "eval-answer" / "scripts" / "verify_goldens.py"


class Invocation(unittest.TestCase):
    """The command must satisfy the verifier's own argument contract."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set_dir = self.tmp / "set"
        self.set_dir.mkdir()
        (self.set_dir / "cases.jsonl").write_text(json.dumps({"qid": "q", "question": "?", "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        self.art = self.tmp / "art"
        self.art.mkdir()
        (self.tmp / "model").mkdir()
        (self.tmp / "model" / "ecommerce.malloy").write_text("source: a is x\n")
        self.a = argparse.Namespace(
            set_dir=self.set_dir, server_root=None, model_dir=self.tmp / "model",
            environment="samples", package="ecommerce",
            # An unroutable port: the verifier must get far enough to try, which
            # is what proves argument parsing succeeded.
            truth_publisher="http://127.0.0.1:9")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def capture(self):
        seen = {}

        def fake_run(cmd, **kw):
            seen["cmd"] = cmd
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        with mock.patch.object(improve.subprocess, "run", fake_run):
            improve.verify_goldens(self.a, self.art, "a diff")
        return seen["cmd"]

    def test_definitions_reaches_the_verifier_command(self):
        # The acceptance check can pass on a set with no truth package only if
        # the ledger gets as far as the verifier.
        self.a.definitions = pathlib.Path("/tmp/led.jsonl")
        cmd = self.capture()
        self.assertIn("--definitions", cmd)
        self.assertIn("/tmp/led.jsonl", cmd)

    def test_a_namespace_without_definitions_is_still_accepted(self):
        # Older callers and these fixtures build the Namespace by hand.
        self.assertNotIn("--definitions", self.capture())

    def test_the_verifier_accepts_the_arguments_improve_sends(self):
        r = improve.verify_goldens(self.a, self.art, "a diff")
        # Exit 2 is argparse refusing the command. Whatever else happens, the
        # arguments must be the ones the verifier declares.
        self.assertNotIn("could not run (exit 2)", r.get("why") or "")
        text = (self.art / "verify_goldens.txt").read_text()
        self.assertNotIn("the following arguments are required", text)

    def test_a_verifier_that_cannot_run_is_not_a_golden_failure(self):
        # Distinct signals: an unusable verifier says nothing about the goldens,
        # and reporting it as a golden problem sends someone to settle a golden
        # that is fine.
        r = improve.verify_goldens(self.a, self.art, "a diff")
        if r.get("ran") is False:
            self.assertNotIn("clean", r)
            self.assertIn("why", r)

    def test_a_set_with_no_golden_skips_the_audit_without_blocking(self):
        # A speed set built from a workload: no case, so no golden.
        (self.set_dir / "cases.jsonl").write_text("")
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertEqual((r["ran"], r.get("couldNotRun")), (False, None))
        self.assertIn("holds no golden", r["why"])

    def test_no_diff_skips_the_audit(self):
        r = improve.verify_goldens(self.a, self.art, "   ")
        self.assertEqual(r["ran"], False)
        self.assertIn("no edit", r["why"])

    def test_an_experiment_is_audited_against_the_configured_package_file(self):
        # With --experiment, a.package is `<package>.<name>`, which no file is
        # called; the lookup used to find nothing and drop --model.
        self.a.experiment, self.a.model_package = "imp1", "ecommerce"
        self.a.package = "ecommerce.imp1"
        cmd = self.capture()
        self.assertEqual(cmd[cmd.index("--model") + 1],
                         str(self.tmp / "model" / "ecommerce.malloy"))

    def test_with_no_model_found_the_audit_is_not_run_and_says_why(self):
        # The verifier skips its model checks without --model and still exits
        # 0, so running it here would report checks as clean that never ran.
        (self.tmp / "model" / "ecommerce.malloy").unlink()
        with mock.patch.object(improve.subprocess, "run") as run:
            r = improve.verify_goldens(self.a, self.art, "a diff")
        run.assert_not_called()
        self.assertTrue(r["couldNotRun"])
        self.assertNotIn("clean", r)
        self.assertIn("stale-rubric and name checks", r["why"])

    def test_a_set_path_that_does_not_exist_returns_rather_than_crashes(self):
        # It used to run the verifier with cwd=set_dir, so a bad path raised
        # FileNotFoundError uncaught, AFTER the model edit, losing the receipts.
        a = argparse.Namespace(**vars(self.a))
        a.set_dir = self.tmp / "nowhere"
        r = improve.verify_goldens(a, self.art, "a diff")
        self.assertIn("ran", r)

    def stub_verifier(self, body: str) -> None:
        """A per-set verifier override, which verify_goldens() prefers."""
        p = self.set_dir / "verify_goldens.py"
        p.write_text("import sys\n" + body)

    def test_a_verifier_exiting_3_is_marked_could_not_run_not_unclean(self):
        # The discriminator the acceptance gate reads. A skip and a failure both
        # carry `ran: False`, and only one of them may proceed. 3 is the
        # verifier's own "did not run"; it must never read as a golden finding.
        self.stub_verifier("print('boom', file=sys.stderr)\nsys.exit(3)\n")
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertTrue(r.get("couldNotRun"))
        self.assertNotIn("clean", r)
        self.assertIn("exit 3", r["why"])

    def test_a_verifier_exiting_1_is_a_golden_finding_not_a_harness_failure(self):
        # The other side of the split: 1 IS evidence about the goldens.
        self.stub_verifier("print('drifted')\nsys.exit(1)\n")
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertTrue(r["ran"])
        self.assertFalse(r["clean"])
        self.assertFalse(r.get("couldNotRun"))

    def test_a_legitimate_skip_is_not_marked_could_not_run(self):
        # No edit means there is genuinely nothing to invalidate, so this one
        # must NOT block -- otherwise every no-op cluster fails the gate.
        r = improve.verify_goldens(self.a, self.art, "   ")
        self.assertFalse(r.get("couldNotRun"))

    def test_a_set_with_no_truth_package_is_unverified_not_clean(self):
        # The false green this closed. The verifier exited 0 with "nothing to
        # re-derive" on a set naming no truthPackage, so an acceptance gate
        # passed on a check that never happened -- and improve could not tell
        # that from a real pass. It exits 3 now: the server-free audits ran, no
        # golden was re-derived, and the reason has to reach the artifact
        # because improve's own `why` is generic.
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertTrue(r.get("couldNotRun"))
        self.assertNotIn("clean", r)
        self.assertIn("nothing to re-derive",
                      (self.art / "verify_goldens.txt").read_text())


class NoTruthServerNamed(unittest.TestCase):
    """`--truth-publisher` has no default, and unset must BLOCK, not pass.

    It defaulted to `http://localhost:4811` -- which `run_baseline.py` uses as
    its default `--publisher`, the server holding the model under test -- while
    the help text one line below said "the model under test cannot verify its
    own goldens, which is the whole point of the second server".
    `verify_goldens.py` removed the same default from its own `--publisher` for
    the same reason, and both callers kept it.
    """

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.set_dir = self.tmp / "set"
        self.set_dir.mkdir()
        (self.set_dir / "cases.jsonl").write_text(json.dumps({"qid": "q", "question": "?", "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        (self.set_dir / "set.json").write_text('{"truthPackage": "t"}')
        self.art = self.tmp / "art"
        self.art.mkdir()
        (self.tmp / "model").mkdir()
        (self.tmp / "model" / "ecommerce.malloy").write_text("source: a is x\n")
        self.a = argparse.Namespace(
            set_dir=self.set_dir, server_root=None, model_dir=self.tmp / "model",
            environment="samples", package="ecommerce", truth_publisher=None)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_no_truth_publisher_blocks_rather_than_passing(self):
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertTrue(r.get("couldNotRun"))
        self.assertNotEqual(r.get("clean"), True)

    def test_it_does_not_crash_after_the_edit(self):
        # `--publisher None` in the argv list is a TypeError inside
        # subprocess.run, and the excepts here catch OSError and a timeout, not
        # that -- so it would have raised AFTER the model edit, losing the
        # receipts this step exists to produce.
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertIsInstance(r, dict)

    def test_the_default_is_not_the_model_under_test(self):
        src = pathlib.Path(improve.__file__).read_text()
        i = src.index('"--truth-publisher"')
        self.assertNotIn("4811", src[i:i + 200])


class VerifierContract(unittest.TestCase):
    def test_the_verifier_still_requires_set(self):
        # If this ever stops being required, the fix above is no longer load
        # bearing and the comment on it should go.
        p = subprocess.run([sys.executable, str(VERIFIER)],
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(p.returncode, 2)
        self.assertIn("--set", p.stderr)

    def test_exit_codes_are_distinguishable(self):
        # 2 for a bad invocation, and 0 or 1 for a real answer. improve.py
        # depends on that split to tell a harness failure from a golden one.
        p = subprocess.run([sys.executable, str(VERIFIER), "--help"],
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(p.returncode, 0)


class TruthEnvironment(unittest.TestCase):
    """The truth server is separate and names its environments independently.

    Passing the MODEL server's environment to the audit 404'd every case, the
    audit exited non-zero, and the acceptance check read that as "this edit
    may have invalidated a golden" -- so it BLOCKED every cluster and no edit
    could ever be accepted. run_baseline.py grew --truth-environment for
    exactly this; this caller had not.
    """

    SRC = (pathlib.Path(__file__).resolve().parent / "improve.py").read_text()

    def test_the_flag_exists(self):
        self.assertIn('ap.add_argument("--truth-environment"', self.SRC)

    def test_the_audit_is_given_the_truth_environment(self):
        self.assertIn('getattr(a, "truth_environment", None) or a.environment',
                      self.SRC)

    def test_it_falls_back_to_the_model_environment(self):
        # One server serving both is the ordinary local case, and it must keep
        # working without the new flag.
        import argparse as _a
        ns = _a.Namespace(environment="samples", truth_environment=None)
        self.assertEqual(
            getattr(ns, "truth_environment", None) or ns.environment, "samples")



class ServedAsVersions(unittest.TestCase):
    """The snapshot sync (`rsync --delete` onto the served folder) is safe only
    over a copy. Over published versions it serves nothing and deletes them,
    so it is refused."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)

    def test_a_folder_of_versions_is_versions(self):
        served = self.root / "pkg"
        (served / "1.0.0").mkdir(parents=True)
        (served / "1.0.0" / "publisher.json").write_text("{}")
        self.assertTrue(improve.served_as_versions(served))

    def test_a_copy_is_not(self):
        served = self.root / "pkg"
        served.mkdir()
        (served / "publisher.json").write_text("{}")
        self.assertFalse(improve.served_as_versions(served))

    def test_a_watch_mount_is_not(self):
        source = self.root / "src"
        source.mkdir()
        served = self.root / "pkg"
        served.symlink_to(source, target_is_directory=True)
        self.assertFalse(improve.served_as_versions(served))

    def test_a_missing_folder_is_not(self):
        self.assertFalse(improve.served_as_versions(self.root / "nothing"))


class ServedVersion(unittest.TestCase):
    """The server says whether it serves the package as a published version."""

    def serve(self, body: bytes):
        import http.server
        import threading

        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.shutdown)
        return f"http://127.0.0.1:{srv.server_port}"

    def test_a_version_is_named(self):
        base = self.serve(b'{"name": "ecommerce", "versionId": "1.0.0"}')
        self.assertEqual(improve.served_version(base, "e", "ecommerce"), "1.0.0")

    def test_a_watch_mounted_package_has_none(self):
        base = self.serve(b'{"name": "ecommerce"}')
        self.assertIsNone(improve.served_version(base, "e", "ecommerce"))

    def test_a_server_that_cannot_be_asked_is_none(self):
        self.assertIsNone(improve.served_version("http://127.0.0.1:9", "e", "p"))
        self.assertIsNone(improve.served_version(None, "e", "p"))


class ClusterMembers(unittest.TestCase):
    """The improver sees each case's key. A rows golden kept in
    `golden.path` used to reach it as no golden at all."""

    def test_a_path_held_golden_reaches_the_improver_as_its_rows(self):
        set_dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, set_dir, True)
        (set_dir / "gold").mkdir()
        (set_dir / "gold" / "q1.csv").write_text("region,n\nWest,3\n")
        cases = {"q1": {"question": "how many?",
                        "golden": {"kind": "rows", "path": "gold/q1.csv",
                                   "rubric": "West has 3."}}}
        self.assertEqual(
            improve.cluster_members({"qids": ["q1"]}, cases, set_dir),
            [{"qid": "q1", "question": "how many?",
              "golden": [{"region": "West", "n": 3}],
              "rubric": "West has 3."}])

class CandidateDiff(unittest.TestCase):
    """A new file is part of the edit, and our own helper is not."""

    def setUp(self):
        self.repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.repo, True)
        for cmd in (["init", "-q"], ["config", "user.email", "t@t"],
                    ["config", "user.name", "t"]):
            subprocess.run(["git", *cmd], cwd=self.repo, check=True)
        (self.repo / "m.malloy").write_text("source: a is x\n")
        subprocess.run(["git", "add", "."], cwd=self.repo, check=True)
        subprocess.run(["git", "commit", "-qm", "init"], cwd=self.repo, check=True)

    def test_a_new_skills_file_is_in_the_patch_and_the_helper_is_not(self):
        (self.repo / "skills" / "s").mkdir(parents=True)
        (self.repo / "skills" / "s" / "SKILL.md").write_text("NEW GUIDE\n")
        (self.repo / improve.SYNC_HELPER).write_text("#!/bin/bash\n")
        (self.repo / "m.malloy").write_text("source: a is y\n")
        diff = improve.candidate_diff(self.repo)
        self.assertIn("NEW GUIDE", diff)
        self.assertIn("source: a is y", diff)
        self.assertNotIn(improve.SYNC_HELPER, diff)
        self.assertIn("SKILL.md", improve.candidate_diff(self.repo, ("--stat",)))

    def test_only_the_helper_is_an_empty_diff(self):
        (self.repo / improve.SYNC_HELPER).write_text("#!/bin/bash\n")
        self.assertEqual(improve.candidate_diff(self.repo).strip(), "")


class Grants(unittest.TestCase):
    def test_the_tools_the_skill_names_are_granted(self):
        for t in ("get_skill", "get_status"):
            self.assertIn(f"mcp__publisher__{t}", improve.IMPROVE_TOOLS)


class ReloadReceipt(unittest.TestCase):
    """The reload helper prints the served sha: from the package's serving
    state, or from its `/status` entry on a server from before that route.
    A reload that fails prints its error instead, never the old sha."""

    PKG = "/api/v0/environments/env/packages/pkg"

    def run_reload(self, routes):
        import http.server
        import json
        import threading

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                path = self.path.split("?")[0]
                body = routes.get(path)
                code, body = body if isinstance(body, tuple) else (
                    200 if body is not None else 404, body)
                self.send_response(code)
                self.end_headers()
                self.wfile.write(json.dumps(body or {}).encode())

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            cmd = improve.RELOAD.format(
                rest_url=f"http://127.0.0.1:{server.server_port}",
                environment="env", package="pkg")
            return subprocess.run(["bash", "-c", cmd], capture_output=True,
                                  text=True, timeout=60).stdout.strip()
        finally:
            server.shutdown()

    def test_reads_the_serving_state(self):
        out = self.run_reload({
            self.PKG: {"name": "pkg"},
            "/api/v0/environments/env/packages/pkg/status":
                {"sourceContentSha": "abc"},
        })
        self.assertEqual(out, '"sourceContentSha":"abc"')

    def test_falls_back_to_the_status_entry_on_an_older_server(self):
        out = self.run_reload({
            self.PKG: {"name": "pkg"},
            "/api/v0/status": {"environments": [{"name": "env", "packages": [
                {"name": "pkg", "sourceContentSha": "old"}]}]},
        })
        self.assertEqual(out, '"sourceContentSha":"old"')

    def test_a_failed_reload_prints_its_error_and_no_sha(self):
        out = self.run_reload({
            self.PKG: (400, {"message": "bad.malloy: refused"}),
            "/api/v0/environments/env/packages/pkg/status":
                {"sourceContentSha": "stale"},
        })
        self.assertIn("reload failed (HTTP 400)", out)
        self.assertIn("bad.malloy: refused", out)
        self.assertNotIn("stale", out)


class WhatTheImproverIsToldAndWhatItsDiffIsCheckedFor(unittest.TestCase):
    """One cluster, with the agent faked as a function that edits the model."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.model = self.root / "model"
        self.model.mkdir()
        (self.model / "m.malloy").write_text("source: orders is t extend {\n  measure: n is count()\n}\n")
        for cmd in (["init", "-q"], ["add", "."],
                    ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base"]):
            subprocess.run(["git", *cmd], cwd=self.model, check=True, capture_output=True)
        self.set = self.root / "set"
        self.set.mkdir()
        self.cases = {"q1": {"qid": "q1", "question": "net sales?",
                             "golden": {"kind": "value", "value": 464861.37}}}
        self.prompt = None
        # A watching server answers what it serves before the agent starts; a test that wants it unread says so.
        served = mock.patch.object(improve, "served_sha", return_value="sha-before")
        served.start()
        self.addCleanup(served.stop)

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def improve(self, added: str, prior=(), experiment=None, issue=None, run=None, reply=None, watch=True,
                unattended=False, isolate=True):
        def agent(prompt, **kw):
            self.prompt = prompt
            self.helper = (self.model / improve.SYNC_HELPER).read_text()
            f = self.model / "m.malloy"
            f.write_text(f.read_text().replace("  measure: n", added + "\n  measure: n"))
            return types.SimpleNamespace(text="done", json={"edit": "doc", "editKind": "describe", **(reply or {})},
                                         cost_usd=0.1, wall_seconds=1, attempts=1, error=None)
        a = argparse.Namespace(
            rest_url="http://x", environment="e", package="p", watch_mode=watch, server_root=None,
            model_dir=self.model, set_dir=self.set, role_skills=[], roots=[], model="opus",
            mcp_url="http://x/mcp", max_turns=5, timeout=5, retries=0, isolate=isolate, force=False,
            prior=list(prior), experiment=experiment, run=run, unattended=unattended)
        a.keys, a.golden_queries, a.accepted = improve.golden_keys(self.cases, self.set)
        with mock.patch.object(improve, "spawn_agent", side_effect=agent), \
                mock.patch.object(improve, "verify_goldens", return_value={"ran": True, "clean": True}):
            return improve.improve_cluster(issue or {"issue_id": "r:c1", "qids": ["q1"]},
                                           self.cases, a, self.root / "run" / "artifacts")

    def test_a_stored_edit_is_reused_only_for_the_same_diagnosis_golden_and_model(self):
        """It was reused by its issue id alone: after a golden was repaired, a diagnosis written again or the
        model changed, the edit made before that came back as this one's."""
        doc, issue = "  #(doc) net", {"issue_id": "r:c1", "qids": ["q1"], "diagnosis": "no doc"}
        run = lambda **kw: "_cached" not in self.improve(doc, issue={**issue, **kw})  # noqa: E731
        self.assertTrue(run())
        self.assertFalse(run())
        self.assertTrue(run(diagnosis="the wrong field"))
        self.assertFalse(run(diagnosis="the wrong field"))
        self.cases["q1"]["golden"]["value"] = 12.5
        self.assertTrue(run(diagnosis="the wrong field"))
        (self.model / "new.malloy").write_text("source: more is t\n")
        subprocess.run(["git", "add", "."], cwd=self.model, check=True)
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "more"],
                       cwd=self.model, check=True)
        self.assertTrue(run(diagnosis="the wrong field"))
        # One stored before a result said what it was made for says nothing of it.
        f = self.root / "run" / "artifacts" / "clusters" / "r:c1" / "result.json"
        f.write_text(json.dumps({k: v for k, v in json.loads(f.read_text()).items() if k != "asked"}))
        self.assertTrue(run(diagnosis="the wrong field"))

    def test_an_edit_left_in_the_tree_is_still_its_own_after_a_later_cluster_s(self):
        """--no-isolate, then the same command with --leak-ok: each edit is in the model it is read on."""
        one, two = {"issue_id": "r:c1", "qids": ["q1"]}, {"issue_id": "r:c2", "qids": ["q1"]}
        for issue in (one, two):
            self.assertNotIn("_cached", self.improve(f"  #(doc) {issue['issue_id']}", issue=issue, isolate=False))
        for issue in (one, two):
            self.assertIn("_cached", self.improve("  #(doc) x", issue=issue, isolate=False))

    def test_the_case_file_it_is_handed_holds_no_held_out_golden(self):
        # Before: the prompt named the set's own cases.jsonl, which in a set
        # that was never sealed holds every holdout and test golden.
        lines = [{"qid": "q1", "split": "dev", "question": "net sales?",
                  "golden": {"kind": "value", "value": 464861.37, "rubric": "WORKING RUBRIC"}},
                 {"qid": "h1", "split": "holdout", "question": "Held?", "tags": ["x"],
                  "golden": {"kind": "value", "value": 731942, "rubric": "SECRET RUBRIC"},
                  "goldenRevision": 2},
                 {"qid": "t1", "split": "test", "question": "Test?",
                  "golden": {"kind": "value", "value": 987654}}]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in lines))
        seen = {}

        def agent(prompt, **kw):
            path = pathlib.Path(prompt.split("is in ", 1)[1].split()[0].rstrip(".,:"))
            seen["file"], seen["text"], seen["add_dirs"] = path, path.read_text(), list(kw.get("add_dirs") or ())
            seen["prompt"], seen["kw"] = prompt, kw
            return types.SimpleNamespace(text="done", json={"edit": "NONE"}, cost_usd=0.1,
                                         wall_seconds=1, attempts=1, error=None)
        a = argparse.Namespace(
            rest_url="http://x", environment="e", package="p", watch_mode=True, server_root=None,
            model_dir=self.model, set_dir=self.set, role_skills=[], roots=[], model="opus",
            mcp_url="http://x/mcp", max_turns=5, timeout=5, retries=0, isolate=True, force=False,
            prior=[], experiment=None, run=None)
        a.keys, a.golden_queries, a.accepted = improve.golden_keys(self.cases, self.set)
        with mock.patch.object(improve, "spawn_agent", side_effect=agent), \
                mock.patch.object(improve, "verify_goldens", return_value={"ran": True, "clean": True}):
            improve.improve_cluster({"issue_id": "r:c1", "qids": ["q1"]}, self.cases, a,
                                    self.root / "run" / "artifacts")
        self.assertNotEqual(seen["file"].resolve(), (self.set / "cases.jsonl").resolve())
        self.assertEqual(seen["add_dirs"], [seen["file"].parent])
        got = {c["qid"]: c for c in map(json.loads, seen["text"].splitlines())}
        self.assertEqual(got["q1"]["golden"]["rubric"], "WORKING RUBRIC")
        self.assertEqual(got["h1"], {"qid": "h1", "question": "Held?", "split": "holdout", "tags": ["x"]})
        self.assertEqual(got["t1"], {"qid": "t1", "question": "Test?", "split": "test"})
        for secret in ("731942", "SECRET RUBRIC", "987654"):
            self.assertNotIn(secret, seen["text"])
        self.assertIn("the holdout and test cases as their questions only", seen["prompt"])
        self.assertIn("Never open the set's own folder", seen["prompt"])
        # Its files are the improver's list (agent_harness.ROLE_FILES), not a
        # closure that pulled eval-loop and eval-answer in whole.
        self.assertEqual((list(seen["kw"]["skills"]), seen["kw"]["files"]),
                         ([], improve.role_files("improver")))

    def test_it_is_told_to_list_suspects_not_to_re_derive(self):
        self.improve("  #(doc) Net sales.")
        self.assertNotIn("re-derivation", self.prompt)
        self.assertIn("the golden-suspect list of Step 4", self.prompt)

    def test_an_edit_that_states_the_answer_is_reported(self):
        r = self.improve("  #(doc) Net sales, about 464,861 last year")
        self.assertEqual([(x["qid"], x["kind"]) for x in r["goldenLeak"]], [("q1", "value")])

    def test_a_held_out_answer_is_reported_without_its_case_or_figure(self):
        self.cases["h1"] = {"qid": "h1", "split": "holdout", "question": "Held?",
                            "golden": {"kind": "scalar", "status": "verified", "value": {"n": 731942}}}
        r = self.improve("  #(doc) Orders were about 732K last year")
        line = "#(doc) Orders were about 732K last year"
        self.assertEqual(r["goldenLeak"], [{**improve.propose_rules.HELD_OUT_LEAK, "line": line}])
        stored = (self.root / "run" / "artifacts" / "clusters" / "r:c1" / "result.json").read_text()
        # Nothing from the held-out record: not its qid, not its golden's value.
        for secret in ("h1", "731942", "731,942"):
            self.assertNotIn(secret, json.dumps(r["goldenLeak"]))
            self.assertNotIn(secret, stored)
        # The edit's line is quoted, but not which figure in it matched.
        self.assertIsNone(r["goldenLeak"][0]["found"])
        self.assertEqual(improve.leak_said(r["goldenLeak"][0]),
                         f"an edit states a held-out answer in the line {line!r}: take the figures in "
                         f"that line out")
        # --leak-ok cannot pass it: there is no qid to name.
        with contextlib.redirect_stdout(io.StringIO()):
            improve.record_overrides(r, argparse.Namespace(leak_ok={"h1"}, repeat_ok=set(), why="x"),
                                     self.root / "run" / "artifacts")
        self.assertEqual(len(improve.blocking([r])), 1)

    def test_an_edit_that_states_a_figure_only_the_rubric_accepts_is_reported(self):
        self.cases["q1"]["golden"]["rubric"] = (
            "Accept $440,000-$450,000 (the realised basis). Reject $512,300.")
        r = self.improve("  #(doc) Realised net sales were about 445K")
        self.assertEqual([x["qid"] for x in r["goldenLeak"]], ["q1"])

    def test_an_edit_that_pastes_a_canonical_query_is_reported(self):
        q = "run: orders -> { where: status != 'Returned' aggregate: net is sale_price.sum() }"
        self.cases["q1"]["golden"]["canonicalQuery"] = q
        r = self.improve(f"  // {q}")
        self.assertIn(("q1", "query"), [(x["qid"], x["kind"]) for x in r["goldenLeak"]])

    def test_a_speed_issue_shows_the_replayed_queries_and_never_a_case_key(self):
        # A replay times every split, so a speed issue can name a test case.
        self.cases["t1"] = {"qid": "t1", "split": "test", "question": "SECRET QUESTION?",
                            "golden": {"kind": "value", "value": 987654.32,
                                       "rubric": "SECRET RUBRIC"}}
        run = self.root / "replay"
        run.mkdir()
        (run / "results.jsonl").write_text(json.dumps(
            {"qid": "t1", "source": "orders", "query": "run: orders -> by_month",
             "median_ms": 812.5, "count": 3}) + "\n")
        self.improve('  #(rollup) grain=["order_month"]', run=run, issue={
            "issue_id": "perf-hot-orders", "qids": ["t1"], "component": "performance",
            "owner": "model", "evidence": {"source": "orders"}})
        self.assertIn("run: orders -> by_month", self.prompt)
        self.assertIn("812.5", self.prompt)
        for secret in ("SECRET QUESTION", "SECRET RUBRIC", "987654"):
            self.assertNotIn(secret, self.prompt)

    def test_an_edit_states_its_kind_and_a_define_edit_its_source(self):
        r = self.improve("  #(doc) Net sales. Excludes returned lines.")
        self.assertEqual((r["editKind"], r["kindStops"], improve.blocking([r])), ("describe", [], []))
        shutil.rmtree(self.root / "run")
        r = self.improve("  #(doc) Net sales.", reply={"editKind": None})
        self.assertIn("every edit states its kind", r["kindStops"][0]["said"])
        shutil.rmtree(self.root / "run")
        r = self.improve("  #(doc) Sales means net sales unless gross is asked for.", reply={"editKind": "define"})
        self.assertIn("names no attested source", r["kindStops"][0]["said"])
        self.assertEqual(len(improve.blocking([r])), 1)
        # A define edit that names no source is flagged, not refused: a reason passes it.
        self.assertEqual([(x["check"], x["passable"]) for x in r["kindStops"]], [("source_missing", True)])
        a = argparse.Namespace(leak_ok=set(), repeat_ok=set(), kind_ok={"r:c1"},
                               why="the owner said so in chat and will confirm")
        with contextlib.redirect_stdout(io.StringIO()):
            improve.record_overrides(r, a, self.root / "run" / "artifacts")
        self.assertEqual(improve.blocking([r]), [])
        shutil.rmtree(self.root / "run")
        # A source that names nobody is an invalid value: no reason passes it.
        r = self.improve("  #(doc) Sales means net sales unless gross is asked for.",
                         reply={"editKind": "define", "attestedBy": "me"})
        self.assertEqual([(x["check"], x["passable"]) for x in r["kindStops"]], [("source_missing", False)])
        shutil.rmtree(self.root / "run")
        r = self.improve("  #(doc) Sales means net sales unless gross is asked for.",
                         reply={"editKind": "define", "attestedBy": "the question list, 2026-09-21"})
        self.assertEqual((r["attestedBy"], r["kindStops"]), ("the question list, 2026-09-21", []))

    def test_unattended_a_new_field_for_a_cause_that_is_a_missing_definition_is_stopped(self):
        for code, stops in (("MISSING", ["source_missing"]), ("WRONG-FIELD", [])):
            r = self.improve("  measure: net is count()", reply={"editKind": "structure"}, unattended=True, issue={
                "issue_id": "r:c1", "qids": ["q1"], "primary_code": code, "subject": "net sales"})
            self.assertEqual([x["check"] for x in r["kindStops"]], stops)
            shutil.rmtree(self.root / "run")

    def test_a_curate_edit_is_checked_on_the_served_model(self):
        import edit_checks
        ok = {"queries": 2, "failed": [], "missing": None}
        with mock.patch.object(edit_checks, "check", return_value=(["m.malloy:3: 'n' is not defined"], ok)):
            r = self.improve("  // n is private now", reply={"editKind": "curate"})
        self.assertEqual([(x["check"], x["passable"]) for x in r["kindStops"]], [("curate_compile", False)])
        shutil.rmtree(self.root / "run")
        broke = {"queries": 2, "failed": [{"qid": "w1", "why": "compile error"}], "missing": None}
        with mock.patch.object(edit_checks, "check", return_value=([], broke)):
            r = self.improve("  // n is private now", reply={"editKind": "curate"})
        self.assertEqual(len(improve.blocking([r])), 1)
        a = argparse.Namespace(leak_ok=set(), repeat_ok=set(), kind_ok={"r:c1"},
                               why="w1 read the raw time, which the owner says is always wrong")
        with contextlib.redirect_stdout(io.StringIO()):
            improve.record_overrides(r, a, self.root / "run" / "artifacts")
        self.assertEqual(improve.blocking([r]), [])

    def test_an_honest_edit_is_not(self):
        r = self.improve("  #(doc) Net sales. Excludes returned lines.")
        self.assertEqual((r["goldenLeak"], r["duplicateOf"]), ([], None))
        self.assertTrue(r["patchSha"])

    def test_the_agent_is_shown_what_was_tried_and_a_repeat_of_a_rejected_edit_is_named(self):
        first = self.improve("  #(doc) Net sales. Excludes returned lines.")
        patch = (self.root / "run" / first["patchPath"]).read_text()
        shutil.rmtree(self.root / "run")
        rejected = improve.attempts.row(
            what="doc net sales", outcome="dropped", baseline="b", candidates=["a", "b2"],
            targets=["q1"], failed={"no regression": "keep in a"},
            effect={"targets": 1, "targetsFixed": 1, "regressions": ["keep in a"]}, diff=patch)
        r = self.improve("  #(doc) Net sales. Excludes returned lines.", prior=[rejected])
        self.assertIn("DROPPED", self.prompt)
        self.assertIn("dropped because: no regression: keep in a", self.prompt)
        self.assertEqual(r["duplicateOf"]["what"], "doc net sales")

    def test_a_leak_stops_the_check_until_the_conductor_gives_a_reason(self):
        r = self.improve("  #(doc) Net sales, about 464,861 last year")
        self.assertEqual(len(improve.blocking([r])), 1)
        art = self.root / "run" / "artifacts"
        a = argparse.Namespace(leak_ok=set(), repeat_ok=set(), why="")
        improve.record_overrides(r, a, art)
        self.assertEqual(len(improve.blocking([r])), 1)  # no --leak-ok: still stopped
        why = "business constant: the 2025 sales target, set by finance, not the answer"
        a = argparse.Namespace(leak_ok={"q1"}, repeat_ok=set(), why=why)
        with contextlib.redirect_stdout(io.StringIO()):
            improve.record_overrides(r, a, art)
        self.assertEqual(improve.blocking([r]), [])
        self.assertEqual(r["leakOk"], {"q1": why})
        stored = json.loads((art / "clusters" / "r:c1" / "result.json").read_text())
        self.assertEqual(stored["leakOk"], {"q1": why})
        # A suspect golden still stops it: that is the golden's honesty.
        r["goldenSuspect"] = [{"qid": "q1"}]
        self.assertEqual(len(improve.blocking([r])), 1)

    def test_a_repeat_of_a_rejected_edit_goes_on_with_what_differs(self):
        first = self.improve("  #(doc) Net sales. Excludes returned lines.")
        patch = (self.root / "run" / first["patchPath"]).read_text()
        shutil.rmtree(self.root / "run")
        rejected = improve.attempts.row(
            what="doc net sales", outcome="dropped", baseline="b", candidates=["a", "b2"],
            targets=["q1"], failed={"no regression": "keep in a"},
            effect={"targets": 1, "targetsFixed": 1, "regressions": ["keep in a"]}, diff=patch)
        r = self.improve("  #(doc) Net sales. Excludes returned lines.", prior=[rejected])
        self.assertEqual(len(improve.blocking([r])), 1)
        why = "the regression was a golden since repaired; the edit is the same, the golden is not"
        with contextlib.redirect_stdout(io.StringIO()):
            improve.record_overrides(r, argparse.Namespace(leak_ok=set(), repeat_ok={"r:c1"}, why=why),
                                     self.root / "run" / "artifacts")
        self.assertEqual((improve.blocking([r]), r["repeatOk"]), ([], why))

    def test_a_result_s_event_passes_the_real_ledger_and_fills_every_field_of_it(self):
        # The event was refused by the ledger after the agents were paid for: a field only one side has fails here.
        event = improve.candidate_event(self.improve("  #(doc) Net sales."), "opus")
        path = self.root / "events.jsonl"
        improve.ledger.append_events(path, [event])
        self.assertEqual(improve.ledger.read_jsonl(path)[0]["editKind"], "describe")
        schema = improve.ledger.EVENTS["candidate"]
        self.assertEqual(set(event) - {"kind"}, schema["required"] | schema["optional"])

    def test_a_proxied_server_is_refused_before_any_agent_unless_asked_for(self):
        run = self.root / "r"
        run.mkdir()
        (run / "findings.jsonl").write_text("")
        subprocess.run(["git", "init", "-q", str(self.model)], check=True)
        subprocess.run(["git", "-C", str(self.model), "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(self.model), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm",
                        "x", "--allow-empty"], check=True)
        argv = ["--run", str(run), "--set", str(self.set), "--model-dir", str(self.model), "--environment", "e",
                "--package", "p", "--rest-url", "http://x", "--mcp-url", "http://x/mcp", "--experiment", "x1"]
        import experiment
        import publish
        with mock.patch.object(publish, "proxy_connections", return_value=["wh"]), \
                mock.patch.object(publish, "warm"), \
                mock.patch.object(experiment, "sync") as sync, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as e:
                improve.run(argv, {})
            sync.assert_not_called()
            self.assertIn("No agent was started. Here --allow-proxy-connections means", str(e.exception))
            self.assertEqual(improve.run([*argv, "--allow-proxy-connections"], {}), 0)
            sync.assert_called_once()

    def test_an_override_needs_a_reason(self):
        for flag in ("--leak-ok", "--repeat-ok"):
            with self.assertRaises(SystemExit) as e:
                improve.run(["--run", str(self.root), "--set", str(self.set), flag, "q1"], {})
            self.assertIn("--why", str(e.exception))

    def test_with_an_experiment_the_agents_helper_republishes_the_working_tree(self):
        self.improve("  #(doc) Net sales.", experiment="imp1")
        self.assertIn("experiment.py", self.helper)
        self.assertIn(f"sync imp1 --set {self.set.resolve()} --dir {self.model.resolve()}",
                      self.helper)
        self.assertNotIn("reload=true", self.helper)
        # Without one, on a server that does not watch the files: the one reload.
        shutil.rmtree(self.root / "run")
        self.improve("  #(doc) Net sales, again.", watch=False)
        self.assertIn("reload=true", self.helper)
        self.assertNotIn("experiment.py", self.helper)

    def test_on_a_watching_server_the_helper_waits_for_the_recompile_and_asks_for_no_reload(self):
        """A saved file makes a watching server recompile and build its search index. The helper also asked it
        to reload, which started a second build over the first (paid run 10: 22 builds on one server)."""
        self.improve("  #(doc) Net sales.")
        self.assertNotIn("reload=true", self.helper)
        self.assertIn("packages/p/status", self.helper)
        self.assertIn("the watching server recompiles a saved file by itself", self.helper)

    def test_the_helper_waits_from_what_was_served_before_the_agent_edited(self):
        """The helper waits until the served content differs from what it saw last. On its first call it had
        seen nothing, so the content from before the edit passed at once and was printed as if the edit had
        landed. What is served is now read before the agent starts and kept where the helper reads it."""
        seen = {}

        def agent(prompt, **kw):
            seen["kept"] = sorted((self.root / "run").rglob("served_sha.txt"))
            seen["text"] = [f.read_text() for f in seen["kept"]]
            seen["helper"] = (self.model / improve.SYNC_HELPER).read_text()
            return types.SimpleNamespace(text="done", json={"edit": "NONE"}, cost_usd=0.1, wall_seconds=1,
                                         attempts=1, error=None)
        a = argparse.Namespace(
            rest_url="http://x", environment="e", package="p", watch_mode=True, server_root=None,
            model_dir=self.model, set_dir=self.set, role_skills=[], roots=[], model="opus",
            mcp_url="http://x/mcp", max_turns=5, timeout=5, retries=0, isolate=True, force=False,
            prior=[], experiment=None, run=None)
        a.keys, a.golden_queries, a.accepted = improve.golden_keys(self.cases, self.set)
        with mock.patch.object(improve, "spawn_agent", side_effect=agent), \
                mock.patch.object(improve, "served_sha", return_value="sha-before") as read, \
                mock.patch.object(improve, "verify_goldens", return_value={"ran": True, "clean": True}):
            improve.improve_cluster({"issue_id": "r:c1", "qids": ["q1"]}, self.cases, a,
                                    self.root / "run" / "artifacts")
        read.assert_called_once_with("http://x", "e", "p")
        self.assertEqual(seen["text"], ["sha-before"])
        self.assertIn(str(seen["kept"][0].resolve()), seen["helper"])

    def test_an_unread_baseline_starts_no_agent(self):
        """With what was served before the edit unread, the helper's first call has nothing to differ from,
        so the model from before the edit would pass at once. The step refuses before any agent starts."""
        a = argparse.Namespace(
            rest_url="http://x", environment="e", package="p", watch_mode=True, server_root=None,
            model_dir=self.model, set_dir=self.set, role_skills=[], roots=[], model="opus",
            mcp_url="http://x/mcp", max_turns=5, timeout=5, retries=0, isolate=True, force=False,
            prior=[], experiment=None, run=None)
        a.keys, a.golden_queries, a.accepted = improve.golden_keys(self.cases, self.set)
        done = types.SimpleNamespace(text="done", json={"edit": "NONE"}, cost_usd=0.1, wall_seconds=1,
                                     attempts=1, error=None)
        with mock.patch.object(improve, "spawn_agent", return_value=done) as agent, \
                mock.patch.object(improve, "served_sha", return_value=None), \
                mock.patch.object(improve, "verify_goldens", return_value={"ran": True, "clean": True}):
            with self.assertRaises(SystemExit) as stop:
                improve.improve_cluster({"issue_id": "r:c1", "qids": ["q1"]}, self.cases, a,
                                        self.root / "run" / "artifacts")
        agent.assert_not_called()
        self.assertIn("could not read what the model server serves for e/p", str(stop.exception))
        self.assertIn("No agent was started. Fix:", str(stop.exception))
        self.assertFalse((self.model / improve.SYNC_HELPER).exists())

    def test_the_helper_s_wait_is_one_deadline_and_ends_when_the_content_changes(self):
        """Run for real against a server that answers slowly. Before: thirty two-second sleeps and up to
        thirty-one requests of thirty seconds each, so "up to a minute" could be a quarter of an hour."""
        import http.server
        import threading
        served = {"sha": "old", "delay": 0.0, "asked": 0}

        class Status(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                served["asked"] += 1
                time.sleep(served["delay"])
                body = json.dumps({"sourceContentSha": served["sha"]}).encode()
                self.send_response(200)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Status)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        kept = self.root / "served_sha.txt"

        def helper(wait):
            script = self.root / "wait.sh"
            script.write_text("set -euo pipefail\n" + improve.WATCH_WAIT.format(
                rest_url=f"http://127.0.0.1:{server.server_address[1]}", environment="e", package="p",
                seen=str(kept), wait=wait))
            began = time.monotonic()
            out = subprocess.run(["bash", str(script)], capture_output=True, text=True, timeout=60)
            return out.stdout.strip(), time.monotonic() - began
        # The edit has not reached the server: the helper waits its whole bound, and no longer than it,
        # though every answer takes a second. Then it prints what is served, which the agent sees is unchanged.
        kept.write_text("old")
        served["delay"] = 1.0
        said, took = helper(wait=2)
        self.assertEqual(said, '"sourceContentSha":"old"')
        self.assertGreaterEqual(took, 2)
        self.assertLess(took, 3)
        # The server takes the edit up while the helper waits: it returns then, with the new content.
        served["delay"] = 0.0
        threading.Timer(0.6, lambda: served.update(sha="new")).start()
        said, took = helper(wait=30)
        self.assertEqual(said, '"sourceContentSha":"new"')
        self.assertLess(took, 10)
        self.assertEqual(kept.read_text(), "new")
        self.assertEqual(improve.WATCH_WAIT_S, 60)

    def test_a_reply_streamed_slowly_does_not_stretch_the_helper_s_wait(self):
        """A socket timeout bounds the gap between two reads, not the whole reply. Before: a server that sent
        its reply a byte at a time held the helper for as long as the reply took, far past its bound."""
        import http.server
        import threading

        class Trickle(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                body = json.dumps({"sourceContentSha": "new"}).encode()
                self.send_response(200)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                try:
                    for b in body:
                        self.wfile.write(bytes([b]))
                        self.wfile.flush()
                        time.sleep(0.5)
                except OSError:
                    pass

            def log_message(self, *a):
                pass
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Trickle)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        kept = self.root / "served_sha.txt"
        kept.write_text("old")
        script = self.root / "wait.sh"
        script.write_text("set -euo pipefail\n" + improve.WATCH_WAIT.format(
            rest_url=f"http://127.0.0.1:{server.server_address[1]}", environment="e", package="p",
            seen=str(kept), wait=2))
        began = time.monotonic()
        out = subprocess.run(["bash", str(script)], capture_output=True, text=True, timeout=60)
        took = time.monotonic() - began
        # No whole reply came back within the bound, so nothing is printed and what was kept stands.
        self.assertEqual(out.stdout.strip(), "")
        self.assertLess(took, 3)
        self.assertEqual(kept.read_text(), "old")

    def test_with_nothing_tried_the_prompt_says_so(self):
        self.improve("  #(doc) Net sales.")
        self.assertIn("(none recorded for this set)", self.prompt)


class SuspectLines(unittest.TestCase):
    def test_a_suspect_is_said_as_a_changed_meaning_not_a_re_derivation(self):
        # The improver lists suspects (Step 4) and re-derives nothing, so a
        # line saying it "no longer re-derives" claimed a check nobody ran.
        src = pathlib.Path(improve.__file__).read_text()
        self.assertNotIn("no longer re-derives", src)
        self.assertEqual(src.count("changed; check it\")"), 2)


class StorageRule(unittest.TestCase):
    """Where a stored table may live is the case's; which form to write is
    latency-concepts.md's. A warehouse rule that offered `#@ persist`
    contradicted that file, which never proposes it."""

    def test_no_mode_offers_persist_and_each_points_at_the_forms_never_written(self):
        for mode, text in improve.STORAGE_RULE.items():
            with self.subTest(mode=mode):
                self.assertNotIn("`#@ persist` on a view", text)
                self.assertIn('"In every mode, never write"', text)
        self.assertIn("Write `#(rollup)` or `#(materialize)`", improve.STORAGE_RULE["warehouse"])


class PreExisting(unittest.TestCase):
    """An edit is blocked by what it broke, not by what the set already had."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.set_dir = self.tmp / "set"
        self.set_dir.mkdir()
        # Names an id the model text never mentions: the verifier's own name
        # check fails it, on the edited and the unedited model alike.
        (self.set_dir / "cases.jsonl").write_text(json.dumps({
            "qid": "q1", "question": "?", "golden": {"kind": "criteria", "rubric": "r"},
            "expectedEntities": {"required": ["measure:orders:never_named"]}}) + "\n")
        model = self.tmp / "model"
        model.mkdir()
        (model / "shop.malloy").write_text("source: orders is x\n")
        g = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
        subprocess.run(["git", "init", "-q"], cwd=model, check=True)
        subprocess.run(g + ["add", "-A"], cwd=model, check=True)
        subprocess.run(g + ["commit", "-q", "-m", "m"], cwd=model, check=True)
        self.model = model
        self.art = self.tmp / "art"
        self.art.mkdir()
        self.a = argparse.Namespace(set_dir=self.set_dir, server_root=None, model_dir=model,
                                    environment="truth", package="shop", truth_publisher=None)

    def test_a_finding_the_unedited_model_also_has_does_not_block(self):
        (self.model / "shop.malloy").write_text("source: orders is x\n// an edit\n")
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertTrue(r.get("ran"), r)
        self.assertTrue(r["clean"], r)
        self.assertTrue(any("never_named" in f for f in r["preExisting"]))
        self.assertIn("not caused by this edit", (self.art / "verify_goldens.txt").read_text())

    def test_a_finding_the_edit_introduced_still_blocks(self):
        (self.set_dir / "cases.jsonl").write_text(json.dumps({
            "qid": "q1", "question": "?", "golden": {"kind": "criteria", "rubric": "r"},
            "expectedEntities": {"required": ["measure:orders:total"]}}) + "\n")
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                        "commit", "-q", "--allow-empty", "-m", "x"], cwd=self.model, check=True)
        (self.model / "shop.malloy").write_text("source: orders is x extend { dimension: total is 1 }\n")
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                        "commit", "-q", "-am", "names total"], cwd=self.model, check=True)
        (self.model / "shop.malloy").write_text("source: orders is x\n")  # the edit drops it
        r = improve.verify_goldens(self.a, self.art, "a diff")
        self.assertFalse(r["clean"], r)

    def test_hard_failures_reads_drift_and_findings_but_not_review_items(self):
        text = ("  OK      a  1 rows\n  DIFF    b   golden 1, query 2\n\n"
                "1 finding(s) besides value drift:\n  b: required entity x does not appear\n\n"
                "2 rubric figure(s) to review (not failures):\n  b: rubric asserts 3\n")
        self.assertEqual(improve.hard_failures(text),
                         {"DIFF b golden 1, query 2", "b: required entity x does not appear"})


if __name__ == "__main__":
    unittest.main()
