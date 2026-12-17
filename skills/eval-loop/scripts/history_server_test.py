"""history_server.py: the Publisher the model's tests read through is the one they started.

No server is started here: the check comes before one would be.
"""
from __future__ import annotations

import http.server
import json
import os
import pathlib
import shutil
import tempfile
import threading
import unittest
from unittest import mock

import history_server


class AnotherServer(http.server.BaseHTTPRequestHandler):
    """Some other Publisher on the port: it says it is serving, and serves other rows."""

    def do_GET(self) -> None:
        body = json.dumps({"operationalState": "serving"}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


class PortTaken(unittest.TestCase):
    def test_a_port_another_server_holds_is_refused_before_anything_starts(self):
        """A server already on the port answers "serving" for a package of its own. Taking its answer
        as ours sends every query to it: on a shared machine a whole run read empty rows and called
        it 94 failures. The port must be free, or the run stops and says which port and why."""
        ports = os.environ.get("HISTORY_PORTS")
        rest, mcp = (int(p) for p in ports.split(",")) if ports else (history_server.free_port(),
                                                                       history_server.free_port())
        other = http.server.HTTPServer(("127.0.0.1", rest), AnotherServer)
        threading.Thread(target=other.serve_forever, daemon=True).start()
        self.addCleanup(other.server_close)
        self.addCleanup(other.shutdown)
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        with mock.patch.dict(os.environ, {"HISTORY_PORTS": f"{rest},{mcp}"}), \
                mock.patch.object(history_server, "build_package", side_effect=lambda home: home), \
                mock.patch.object(history_server.subprocess, "Popen") as popen:
            with self.assertRaises(AssertionError) as caught:
                history_server.Served(root)
        popen.assert_not_called()
        self.assertIn(f"port {rest} is already in use", str(caught.exception))
        self.assertIn("HISTORY_PORTS", str(caught.exception))


class ServerStops(unittest.TestCase):
    def test_a_server_that_does_not_load_is_stopped(self):
        import subprocess
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        started = []
        real = subprocess.Popen

        def popen(cmd, **kw):
            started.append(real(["sleep", "60"], stdout=kw.get("stdout"), stderr=kw.get("stderr")))
            return started[-1]

        def refuse(self, seconds=0):
            raise AssertionError("A package did not load")
        with mock.patch.object(history_server, "build_package", lambda home: home), \
                mock.patch.object(history_server.subprocess, "Popen", popen), \
                mock.patch.object(history_server.Served, "wait", refuse), \
                mock.patch.dict("os.environ", {"HISTORY_PORTS": ""}):
            with self.assertRaisesRegex(AssertionError, "did not load"):
                history_server.Served(d / "server")
        self.assertIsNotNone(started[0].poll(), "the server was left running")


if __name__ == "__main__":
    unittest.main()
