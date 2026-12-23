#!/usr/bin/env python3
"""Tests for publish.py, with the server's replies stubbed."""
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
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

    def test_publish_refuses_a_proxy_with_the_fix(self):
        with mock.patch.object(publish, "send", side_effect=replies(self.CONNS)):
            with self.assertRaises(SystemExit) as e:
                publish.main(["--set", str(self.set)])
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


if __name__ == "__main__":
    unittest.main()
