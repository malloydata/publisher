"""Pin records what it takes to serve a Subject's model again, and the steps read only the record."""
import pathlib
import subprocess
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, pin, values
from boxes.store import Store


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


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
