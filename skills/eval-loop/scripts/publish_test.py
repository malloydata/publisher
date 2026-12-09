#!/usr/bin/env python3
"""Tests for publish.py and experiment.py, with the server's replies stubbed."""
import json
import os
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import experiment  # noqa: E402
import publish  # noqa: E402


def replies(table):
    """A stub for publish.send: (method, path prefix) -> (status, body)."""
    def send(base, method, path, body=None, timeout=300):
        for (m, prefix), reply in table.items():
            if m == method and path.startswith(prefix):
                return reply
        return 200, {}
    return send


class Publish(unittest.TestCase):
    def setUp(self):
        self.pkg = pathlib.Path(tempfile.mkdtemp())
        (self.pkg / "publisher.json").write_text('{"name": "p", "version": "1.2.0"}')

    def tearDown(self):
        shutil.rmtree(self.pkg, ignore_errors=True)

    def test_a_changed_package_under_a_published_version_names_the_fix(self):
        table = {("POST", "api/v0/environments/e/packages"):
                 (409, {"code": "VERSION_CONFLICT", "message": "x"})}
        with mock.patch.object(publish, "send", side_effect=replies(table)):
            with self.assertRaises(SystemExit) as e:
                publish.publish("http://s", "e", "p", self.pkg, versioned=True)
        self.assertIn("bump `version`", str(e.exception))
        self.assertIn("1.2.0", str(e.exception))

    def test_a_package_serving_an_older_model_is_refused(self):
        table = {("GET", "api/v0/status"): (200, {"loadErrors": [
            {"environment": "e", "package": "p", "stale": True, "message": "line 3: oops"}]})}
        with mock.patch.object(publish, "send", side_effect=replies(table)):
            with self.assertRaises(SystemExit) as e:
                publish.publish("http://s", "e", "p", self.pkg, versioned=False)
        self.assertIn("older model", str(e.exception))

    def test_nothing_to_build_starts_no_build(self):
        calls = []
        def send(base, method, path, body=None, timeout=300):
            calls.append((method, path))
            return 200, {"sources": {}, "refusedSources": {}}
        with mock.patch.object(publish, "send", side_effect=send):
            self.assertIsNone(publish.build("http://s", "e", "p", None))
        self.assertFalse(any(m == "POST" for m, _ in calls))

    def test_an_experiment_package_name_holds_no_double_dash(self):
        # Publisher refuses `--` in a DuckDB file path, and the served directory is
        # named after the package.
        self.assertEqual(publish.experiment_package("nyc-taxi", "tip-fix"), "nyc-taxi.tip-fix")


class ProxyConnections(unittest.TestCase):
    """A local speed loop predicts; it never builds through a host's proxy."""

    CONNS = {("GET", "api/v0/environments/e/connections"): (200, [
        {"name": "bq", "type": "publisher"}, {"name": "duckdb", "type": "duckdb"}])}

    def setUp(self):
        self.set = pathlib.Path(tempfile.mkdtemp())
        pkg = self.set / "pkg"
        pkg.mkdir()
        (pkg / "publisher.json").write_text('{"name": "p", "version": "1.0.0"}')
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "pkg"\n'
                                            'publisher = "http://h"\n')

    def tearDown(self):
        shutil.rmtree(self.set, ignore_errors=True)

    def test_publish_and_experiment_start_refuse_a_proxy_with_the_fix(self):
        with mock.patch.object(publish, "send", side_effect=replies(self.CONNS)):
            for run in (lambda: publish.main(["--set", str(self.set)]),
                        lambda: experiment.main(["start", "x", "--set", str(self.set)])):
                with self.assertRaises(SystemExit) as e:
                    run()
                msg = str(e.exception)
                self.assertIn("bq", msg)
                self.assertIn("Fix:", msg)
                self.assertIn("--allow-proxy-connections", msg)

    def test_the_flag_or_direct_connections_let_it_through(self):
        with mock.patch.object(publish, "send", side_effect=replies(self.CONNS)):
            publish.refuse_proxies("http://h", "e", allow=True)
        direct = {("GET", "api/v0/environments/e/connections"): (200, [{"name": "d", "type": "duckdb"}])}
        with mock.patch.object(publish, "send", side_effect=replies(direct)):
            publish.refuse_proxies("http://h", "e", allow=False)

    def test_an_unreadable_connection_list_is_refused_unless_allowed(self):
        unread = {("GET", "api"): (500, "x")}
        with mock.patch.object(publish, "send", side_effect=replies(unread)):
            with self.assertRaises(SystemExit) as e:
                publish.refuse_proxies("http://h", "e", allow=False)
            self.assertIn("could not be read", str(e.exception))
            publish.refuse_proxies("http://h", "e", allow=True)

    def test_experiment_sync_refuses_a_proxy_before_it_publishes(self):
        with mock.patch.object(publish, "send", side_effect=replies(self.CONNS)), \
                mock.patch.object(experiment, "sync") as sync:
            with self.assertRaises(SystemExit) as e:
                experiment.main(["sync", "x", "--set", str(self.set), "--dir", str(self.set / "pkg")])
            self.assertIn("bq", str(e.exception))
            sync.assert_not_called()


class Experiment(unittest.TestCase):
    def test_names_that_would_put_a_double_dash_in_a_path_are_refused(self):
        cfg = mock.Mock()
        for bad in ("a--b", "-a", "a b", "a__b"):
            with self.subTest(bad), self.assertRaises(SystemExit):
                experiment.start(cfg, bad, None, None, build=False)

    def test_a_snapshot_copies_small_files_and_links_data(self):
        src, dst = pathlib.Path(tempfile.mkdtemp()), pathlib.Path(tempfile.mkdtemp()) / "x"
        try:
            (src / "m.malloy").write_text("source: s is duckdb.table('data/t.parquet')")
            (src / "data").mkdir()
            (src / "data" / "t.parquet").write_bytes(b"0" * (experiment.LINK_OVER_BYTES + 1))
            experiment.snapshot(src, dst)
            self.assertFalse((dst / "m.malloy").is_symlink())
            # A hard link, a real file inside the copy: Publisher refuses to
            # read data through a symlink that leaves the package.
            got = dst / "data" / "t.parquet"
            self.assertFalse(got.is_symlink())
            self.assertEqual(got.stat().st_ino, (src / "data" / "t.parquet").stat().st_ino)
            self.assertNotEqual((dst / "m.malloy").stat().st_ino, (src / "m.malloy").stat().st_ino)
        finally:
            shutil.rmtree(src, ignore_errors=True)
            shutil.rmtree(dst.parent, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
