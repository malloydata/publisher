"""Pin records what it takes to serve a Subject's model again, and the steps read only the record."""
import os
import pathlib
import subprocess
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, pin, values
from boxes.store import Store


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


class QuietGit(unittest.TestCase):
    def test_a_commit_in_a_test_starts_no_background_maintenance(self):
        """Git tidied a test's repository after its commit, while the test deleted the folder: 'maintenance.lock'."""
        with tempfile.TemporaryDirectory() as t:
            git(t, "init", "-q")
            said = subprocess.run(["git", "-C", t, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x",
                                   "--allow-empty"], check=True, capture_output=True, text=True,
                                  env={**os.environ, "GIT_TRACE": "1"}).stderr
            self.assertIn("commit", said)
            self.assertNotIn("maintenance run", said)
            self.assertNotIn("gc --auto", said)


class Rebuild(unittest.TestCase):
    def test_a_dirty_tree_is_its_commit_its_change_and_its_untracked_files(self):
        with tempfile.TemporaryDirectory() as t:
            repo = pathlib.Path(t) / "model"
            repo.mkdir()
            git(repo, "init", "-q")
            (repo / "m.malloy").write_text("source: a is duckdb.table('a')\n")
            (repo / "evals").mkdir()
            (repo / "evals" / "cases.jsonl").write_text("{}\n")
            git(repo, "add", ".")
            git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")
            (repo / "m.malloy").write_text("source: a is duckdb.table('b')\n")
            (repo / "evals" / "cases.jsonl").write_text('{"changed": true}\n')   # the set, not the model
            (repo / "new.malloy").write_text("x\n")
            s = pin.with_model(fixtures.SUBJECT, repo, repo / "evals")
            commit = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True,
                                    text=True).stdout.strip()
            self.assertEqual((s.model_commit, s.model_untracked, s.id), (commit, ["new.malloy"], fixtures.SUBJECT.id))
            self.assertIn("+source: a is duckdb.table('b')", s.model_diff)
            self.assertNotIn("changed", s.model_diff)
            cand = values.Candidate(base_subject_id=s.id, diff="+y\n", aims=[])
            self.assertEqual(pin.rebuild_steps(s, cand), [
                f"1. In a clone of {repo.resolve()}: git checkout {commit}",
                f"2. Apply the uncommitted change pinned with it (sha {s.model_diff_sha}): git apply "
                "<the diff: box.py subject --diff-out FILE>",
                "3. Add by hand the files git did not track when it was pinned; the record names them and does not "
                "keep them: new.malloy",
                f"4. Apply candidate {cand.id}'s diff: git apply <box.py subject --candidate {cand.id} --diff-out FILE>",
                "5. Serve e/p from that tree with Publisher",
                "6. Pin it (box.py pin): its content hash is the new Subject's"])
            st = Store(pathlib.Path(t) / "record", "p")
            st.write_subject(s)
            self.assertEqual(st.subject(s.id), s)
            self.assertEqual(st.subject(s.id).model_diff, s.model_diff)
            # The diff applies to the commit: base commit and the stored change rebuild the model.
            git(repo, "checkout", "-q", "--", ".")
            (pathlib.Path(t) / "d.diff").write_text(s.model_diff)
            git(repo, "apply", str(pathlib.Path(t) / "d.diff"))
            self.assertEqual((repo / "m.malloy").read_text(), "source: a is duckdb.table('b')\n")

    def test_a_subject_with_no_commit_says_it_cannot_be_rebuilt(self):
        self.assertEqual(pin.rebuild_steps(fixtures.SUBJECT), [
            f"Not rebuildable from the record: subject {fixtures.SUBJECT.id} was pinned without a model commit (no "
            "[model] repo in eval.toml, or not a git repository). Only its content hash c0ffee names the model."])


if __name__ == "__main__":
    unittest.main()


class TheSearchModeIsPinned(unittest.TestCase):
    """Pin reads how the server searches off its own answer, and who picks the fields is part of it: a
    server set up with a chat model is another Subject than the same model served with none. So a run
    whose server changes mode is refused as any other change of the Subject is."""

    def subject(self, answer):
        import argparse
        from unittest import mock
        import run_baseline as rb
        from boxes import pin_rules
        server = argparse.Namespace(mcp_url="http://m/mcp", publisher="http://p", environment="e", package="p",
                                    model_path="m.malloy", model_repo=None)
        with mock.patch.object(rb, "mcp_call", lambda url, tool, args, timeout=None, headers=None: answer), \
             mock.patch.object(pin_rules, "model_state", lambda *a: {"read": True, "stale": False}), \
             mock.patch.object(pin, "served_hash", lambda server: "c0ffee"), \
             mock.patch.object(pin.publisher_rest, "package_version", lambda *a: {"id": None}):
            return pin.subject(server, pause=0)

    def test_a_server_whose_model_picks_is_pinned_as_that(self):
        on = self.subject({"retrieval": "semantic", "judge_model": "vertex/a-chat-model", "ranking": "relevance",
                           "retrieval_model": "an-embedding-model", "sources": []})
        off = self.subject({"retrieval": "semantic", "judge_model": "off", "retrieval_model": "an-embedding-model",
                            "sources": []})
        self.assertEqual((on.search_mode, off.search_mode), ("semantic+model", "semantic"))
        self.assertNotEqual(on.id, off.id)

    def test_a_server_with_no_embedding_provider_and_a_model_is_lexical_with_the_model(self):
        s = self.subject({"retrieval": "lexical", "judge_model": "vertex/a-chat-model", "ranking": "relevance",
                          "sources": []})
        self.assertEqual(s.search_mode, "lexical+model")
        self.assertEqual(self.subject({"retrieval": "lexical", "judge_model": "off", "sources": []}).search_mode,
                         "lexical")

    def test_the_pin_is_what_the_server_is_set_to_do_not_what_one_probe_got(self):
        # One probe whose picking step did not answer does not unpin the model: each measurement says what
        # its own answers got (measure_rules.search_mode_said).
        s = self.subject({"retrieval": "semantic", "judge_model": "vertex/a-chat-model", "ranking": "search",
                          "retrieval_model": "an-embedding-model", "sources": []})
        self.assertEqual(s.search_mode, "semantic+model")

    def test_one_probe_says_how_the_server_searches_now(self):
        # What R pins when a run begins, and reads again before each measurement.
        import argparse
        from unittest import mock
        import run_baseline as rb
        server = argparse.Namespace(mcp_url="http://m/mcp", publisher="http://p", environment="e", package="p")
        def mode(answer):
            with mock.patch.object(rb, "mcp_call", lambda url, tool, args, timeout=None, headers=None: answer):
                return pin.search_mode(server)
        self.assertEqual(mode({"retrieval": "semantic", "judge_model": "vertex/a-chat-model", "retrieval_model": "m", "sources": []}),
                         "semantic+model")
        self.assertEqual(mode({"retrieval": "lexical", "judge_model": "off", "sources": []}), "lexical")
        # Still building its index: nothing to read yet.
        self.assertIsNone(mode({"retrieval": "indexing", "retrieval_progress": {"embedded": 1, "total": 9}}))
