#!/usr/bin/env python3
"""Tests for eval.py: how `--label` names the run a verb reads."""
import contextlib
import io
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import eval as entry  # noqa: E402


def a_set() -> tuple[pathlib.Path, pathlib.Path]:
    d = pathlib.Path(tempfile.mkdtemp(prefix="eval-set-")).resolve()
    work = d / "work"
    (d / "eval.toml").write_text(f'[paths]\nworkdir = "{work}"\n')
    return d, work


class Label(unittest.TestCase):
    def test_a_label_becomes_the_run_under_the_workdir(self):
        d, work = a_set()
        for label in (["--label", "b1"], ["--label=b1"]):
            with self.subTest(label=label):
                got = entry.run_dir_from_label(["--set", str(d), *label])
                self.assertEqual(got, ["--set", str(d), "--run",
                                       str(work / "runs" / "b1")])

    def test_run_wins_and_the_label_is_dropped(self):
        d, _ = a_set()
        got = entry.run_dir_from_label(
            ["--set", str(d), "--label", "b1", "--run", "/r"])
        self.assertEqual(got, ["--set", str(d), "--run", "/r"])

    def test_an_empty_or_missing_label_is_refused(self):
        d, _ = a_set()
        for args in (["--label="], ["--label"]):
            with self.subTest(args=args):
                with self.assertRaises(SystemExit) as e:
                    entry.run_dir_from_label(["--set", str(d), *args])
                self.assertIn("Invalid --label: expected a run name",
                              str(e.exception))

    def test_a_second_label_is_refused_not_dropped(self):
        with self.assertRaises(SystemExit) as e:
            entry.run_dir_from_label(["--set", "s", "--label", "a", "--label", "b"])
        self.assertIn("expected one run name, got 2", str(e.exception))
        self.assertIn("--run", str(e.exception))

    def test_a_run_name_from_r_check_becomes_its_folder(self):
        # improve-quality.md: --run <base run a> --compare-run <base run b>,
        # as R check prints them; diagnose read them as paths and failed.
        d, work = a_set()
        for name in ("q-1a", "q-1b"):
            (work / "runs" / name).mkdir(parents=True)
        got = entry.run_dir_from_label(
            ["--set", str(d), "--run", "q-1a", "--compare-run", "q-1b", "--both-arms"])
        self.assertEqual(got, ["--set", str(d), "--run", str(work / "runs" / "q-1a"),
                               "--compare-run", str(work / "runs" / "q-1b"), "--both-arms"])

    def test_a_run_name_after_an_equals_sign_becomes_its_folder_too(self):
        d, work = a_set()
        (work / "runs" / "q-1a").mkdir(parents=True)
        got = entry.run_dir_from_label(["--set", str(d), "--run=q-1a", "--compare-run=q-1a"])
        self.assertEqual(got, ["--set", str(d), f"--run={work / 'runs' / 'q-1a'}",
                               f"--compare-run={work / 'runs' / 'q-1a'}"])

    def test_a_name_with_no_run_is_left_as_given(self):
        d, _ = a_set()
        got = entry.run_dir_from_label(["--set", str(d), "--run", "nothing-here"])
        self.assertEqual(got, ["--set", str(d), "--run", "nothing-here"])

    def test_no_label_passes_through(self):
        self.assertEqual(entry.run_dir_from_label(["--set", "s", "--run", "/r"]),
                         ["--set", "s", "--run", "/r"])


class Help(unittest.TestCase):
    def test_a_verb_s_help_is_the_script_s_own(self):
        # It once needed --set first, so no script's flags were reachable.
        import contextlib
        import io
        for verb in (["run"], ["replay"], ["serve"], ["serve", "truth"], ["check"], ["history"], ["runs"]):
            with self.subTest(verb=verb):
                out = io.StringIO()
                with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as e:
                    entry.main([*verb, "--help"])
                self.assertEqual(e.exception.code, 0)
                self.assertIn("--set", out.getvalue())


    def test_hosted_history_says_it_comes_from_the_host_s_skill(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = entry.main(["hosted-history", "--set", "x"])
        self.assertEqual(code, 2)
        self.assertIn("hosted history comes from your host's skill", err.getvalue())
        self.assertIn("eval.py ingest", err.getvalue())



class UnreadableConfig(unittest.TestCase):
    def test_a_malformed_set_json_exits_3_not_1(self):
        """1 from verify says a golden drifted; nothing was checked here."""
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            (pathlib.Path(d) / "set.json").write_text('{"truthPackage": ')
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = entry.main(["verify", "--set", d])
        self.assertEqual(code, 3)
        self.assertIn("set.json is not valid JSON", err.getvalue())


class ReadsTheTeamsRuns(unittest.TestCase):
    """`runs`, `versions` and `history` pull what the store holds before they list."""

    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.set = self.root / "set"
        self.set.mkdir()
        (self.set / "set.json").write_text('{"name": "s"}')
        (self.set / "cases.jsonl").write_text('{"qid": "a"}\n')
        (self.set / "eval.toml").write_text(
            f'[paths]\nworkdir = "{self.root / "w"}"\n[store]\npath = "{self.root / "store"}"\n')
        shared = self.root / "store" / "s" / "runs" / "theirs"
        shared.mkdir(parents=True)
        (shared / "run.json").write_text('{"status": "complete", "started": "2026-11-01"}')
        (shared / "events.jsonl").write_text('{"kind": "attempt", "qid": "a"}\n')

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_runs_lists_a_run_only_the_store_held(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = entry.dispatch(["runs", "--set", str(self.set)])
        self.assertEqual(code, 0)
        self.assertIn("theirs", out.getvalue())
        self.assertTrue((self.root / "w" / "runs" / "theirs" / "run.json").exists())

    def test_a_store_that_cannot_be_read_is_said_and_the_local_runs_still_list(self):
        (self.set / "eval.toml").write_text(
            f'[paths]\nworkdir = "{self.root / "w"}"\n[store]\npull = "false"\nlist = "false"\n')
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = entry.dispatch(["runs", "--set", str(self.set)])
        self.assertEqual(code, 0)
        self.assertIn("the store was not read", err.getvalue())


if __name__ == "__main__":
    unittest.main()
