#!/usr/bin/env python3
"""`dlt_sync.py check` end to end, as a user runs it: the example source, a type mismatch reported as `sync` reports it, and no write
anywhere but its own temporary directory. Needs dlt and pyarrow at their pins; without them every test skips.

    uv run --with dlt==1.33.0 --with pyarrow==26.0.1 python -m unittest dlt_check_test
"""
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import dlt_sync
from source_mocks.installed import install
from source_mocks.served import Served

try:
    import dlt
    import pyarrow

    # Another version runs the 1.33.0-specific assertions and fails them, so it skips instead.
    DLT_AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS
except ImportError:
    DLT_AT_PINS = False

SCRIPT = Path(__file__).resolve().parent / "dlt_sync.py"
EXAMPLE = f"{SCRIPT.parents[1] / 'assets' / 'example_source.py'}:shop"
# Runs the script as `__main__`; a mock of an upstream on loopback is reachable.
DIRECT = "import runpy, sys\nsys.argv = sys.argv[1:]\nrunpy.run_path(sys.argv[0], run_name='__main__')\n"
# The same with every connect refused: `check` loads into no catalog, so it reaches nothing, a Publisher included.
NO_NETWORK = (
    "import socket\n"
    "def refuse(*args, **kwargs):\n"
    "    raise OSError('check opened a connection')\n"
    "socket.socket.connect = socket.socket.connect_ex = refuse\n"
) + DIRECT
# The script with `check`'s 8 GiB staging budget lowered to 1 MiB.
SMALL_BUDGET = (
    "import importlib.util, sys\n"
    "spec = importlib.util.spec_from_file_location('dlt_sync_small', sys.argv[1])\n"
    "module = importlib.util.module_from_spec(spec)\n"
    "sys.modules['dlt_sync_small'] = module\n"
    "spec.loader.exec_module(module)\n"
    "module.CHECK_MAX_BYTES = 1 << 20\n"
    "sys.exit(module.main(sys.argv[2:]))\n"
)
# The same, with `requests` answering every GET with the bytes of the file at $URL_FIXTURE: a built-in runs offline.
SERVED_FILE = (
    "import os, requests\n"
    "class Reply:\n"
    "    status_code, headers, is_redirect = 200, {}, False\n"
    "    def __init__(self): self.body = open(os.environ['URL_FIXTURE'], 'rb').read(); self.raw = type('Raw', (), {'tell': lambda s, n=len(self.body): n})()\n"
    "    def __enter__(self): return self\n"
    "    def __exit__(self, *exc): return False\n"
    "    def iter_content(self, size): yield self.body\n"
    "requests.adapters.HTTPAdapter.send = lambda self, request, **kwargs: Reply()\n"
) + NO_NETWORK
MISMATCH = "The staged data does not match the declared type."


def scratch_dirs(root):
    """A cwd, HOME and TMPDIR for one `check`, so what it leaves behind is visible."""
    dirs = {name: Path(root) / name for name in ("cwd", "home", "tmp")}
    for directory in dirs.values():
        directory.mkdir()
    return dirs


def run_check(dirs, args, bootstrap=NO_NETWORK, env=None):
    """`dlt_sync.py check <args>` in `dirs`: its exit code, stdout and stderr."""
    env = {**os.environ, "HOME": str(dirs["home"]), "TMPDIR": str(dirs["tmp"]), **(env or {})}
    done = subprocess.run([sys.executable, "-c", bootstrap, str(SCRIPT), "check", *args], env=env, cwd=dirs["cwd"], capture_output=True, text=True, timeout=300)
    return done.returncode, done.stdout, done.stderr


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class CheckTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="dlt-check-")).resolve()
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.dirs = scratch_dirs(self.root)

    def check(self, *args, bootstrap=NO_NETWORK, **env):
        return run_check(self.dirs, args, bootstrap, env)

    def rows(self, out, stream):
        """The rows each range of `stream` reported."""
        block = out.split(f"stream {stream}: merge" if f"stream {stream}: merge" in out else f"stream {stream}: replace")[-1]
        block = re.split(r"\nstream ", block)[0]
        return [int(n) for n in re.findall(r"^  range \d+ \S+ to \S+: (\d+) rows", block, re.M)]

    def test_the_example_source_plans_stages_and_type_checks_every_stream(self):
        code, out, err = self.check(EXAMPLE)
        self.assertEqual((code, err), (0, ""), out)
        self.assertIn("stream orders: merge, key id, cursor updated_at, 8 range(s)", out)
        self.assertIn("stream products: replace, key sku, 1 range(s)", out)
        self.assertEqual(sum(self.rows(out, "orders")), 10)
        self.assertEqual(sum(self.rows(out, "products")), 5)
        self.assertIn("types id number, customer string, status string, total number, lines string, updated_at timestamptz", out)
        self.assertIn("columns id double, customer string", out)  # the staged types: `number` is a double

    def test_it_leaves_nothing_behind_and_opens_no_connection(self):
        self.assertEqual(self.check(EXAMPLE)[0], 0)  # a connection would have raised, and a stream would have failed
        for name, directory in self.dirs.items():
            self.assertEqual(sorted(directory.iterdir()), [], f"{name} is not empty")

    def test_a_value_that_breaks_its_declared_type_is_reported_as_sync_reports_it(self):
        code, out, err = self.check(EXAMPLE, "--type", "orders.customer=number")
        self.assertEqual(code, 1)
        self.assertIn(f"error: stream orders: type-mismatch: {MISMATCH}", err)
        self.assertIn("'customer_0' is not a number", err)
        self.assertEqual(sum(self.rows(out, "products")), 5)  # the other stream goes on
        self.assertEqual(self.sync_code("customer"), "type-mismatch")

    def test_a_cursor_declared_a_type_that_cannot_be_one_is_a_type_mismatch(self):
        code, _, err = self.check(EXAMPLE, "--type", "orders.updated_at=string")
        self.assertEqual(code, 1)
        self.assertIn(f"error: stream orders: type-mismatch: {MISMATCH}", err)
        self.assertIn("does not fit the stream's cursor type", err)

    def test_a_bad_bound_or_type_flag_is_refused_before_anything_is_pulled(self):
        for flags, said in ((("--start", "garbage"), "is not a bound"), (("--type", "customer=number"), "is not <stream>.<column>=<type>")):
            code, out, err = self.check(EXAMPLE, *flags)
            self.assertEqual((code, out), (1, ""), flags)
            self.assertIn(said, err)

    def test_a_field_that_snake_case_renames_is_reported_with_its_column(self):
        source = self.root / "renames.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='renames')\n"
            "def renames():\n"
            "    @dlt.resource(name='things', write_disposition='replace')\n"
            "    def things():\n"
            "        yield {'Order Id': 1}\n"
            "    return things\n"
        )
        code, out, err = self.check(f"{source}:renames")
        self.assertEqual((code, err), (0, ""), out)
        self.assertIn("stream things: field 'Order Id' is column order_id", out)
        self.assertIn("stream things: types order_id number", out)

    def test_a_refused_column_name_prints_its_cause_above_the_hosts_fixed_text(self):
        source = self.root / "reserved.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='reserved')\n"
            "def reserved():\n"
            "    @dlt.resource(name='things', write_disposition='replace')\n"
            "    def things():\n"
            "        yield {'id': 1, 'rowid': 2}\n"
            "    return things\n"
        )
        code, _, err = self.check(f"{source}:reserved")
        self.assertEqual(code, 1)
        cause = "stream things: Refusal: column 'rowid' is a name Publisher's keyed merge reserves (fix: rename the field in the source)"
        self.assertIn(f"{cause}\nerror: stream things: type-mismatch: {MISMATCH}", err)

    def test_a_built_in_with_a_check_of_its_settings_gets_past_it(self):
        (self.root / "orders.csv").write_bytes(b"id,name\n1,a\n2,b\n")
        code, out, err = self.check("builtin:url", bootstrap=SERVED_FILE, URL_FIXTURE=str(self.root / "orders.csv"), SOURCES__URL__URL="https://example.test/orders.csv", SOURCES__URL__FORMAT="csv")
        self.assertEqual((code, err), (0, ""), out)
        self.assertIn("stream file: replace, keyless, 1 range(s)", out)
        self.assertEqual(self.rows(out, "file"), [2])

    def test_a_built_in_the_settings_refuse_prints_an_error_line_and_no_traceback(self):
        code, out, err = self.check("builtin:url", SOURCES__URL__URL="http://127.0.0.1:1/orders.csv", SOURCES__URL__FORMAT="csv")
        self.assertEqual((code, out), (1, ""))
        self.assertNotIn("Traceback", err)
        self.assertIn("error: the source could not be built: a url source needs an https url", err)
        self.assertIn("fix:", err)

    def test_a_bug_in_an_authors_source_is_reported_with_its_file_and_line(self):
        source = self.root / "broken.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='broken')\n"
            "def broken():\n"
            "    return missing_name\n"
        )
        code, out, err = self.check(f"{source}:broken")
        self.assertEqual((code, out), (1, ""))
        self.assertNotIn("Traceback", err)
        self.assertIn("NameError", err)
        self.assertIn(f"{source}:4", err)

    def test_a_bug_an_authors_source_hits_inside_a_library_is_reported_at_the_authors_own_line(self):
        source = self.root / "library.py"
        source.write_text(
            "import dlt, json\n"
            "@dlt.source(name='library')\n"
            "def library():\n"
            "    return json.loads(123)\n"
        )
        code, out, err = self.check(f"{source}:library")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("TypeError", err)
        self.assertIn(f"({source}:4)", err)

    def test_a_type_override_applies_to_the_inference_pull_too(self):
        source = self.root / "mixed.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='mixed')\n"
            "def mixed():\n"
            "    @dlt.resource(name='rows', write_disposition='replace')\n"
            "    def rows():\n"
            "        yield {'id': 1, 'label': 'a'}\n"
            "        yield {'id': 'ten', 'label': 'b'}\n"
            "    return rows\n"
        )
        code, out, err = self.check(f"{source}:mixed", "--type", "rows.id=string")
        self.assertEqual((code, err), (0, ""), out)
        self.assertIn("stream rows: types id string, label string", out)

    def test_the_inference_pull_is_held_to_the_staging_budget(self):
        source = self.root / "bulky.py"
        source.write_text(
            "import dlt, os\n"
            "@dlt.source(name='bulky')\n"
            "def bulky():\n"
            "    @dlt.resource(name='rows', write_disposition='replace')\n"
            "    def rows():\n"
            "        for i in range(3000):\n"
            "            yield {'id': i, 'blob': os.urandom(1000).hex()}\n"
            "    return rows\n"
        )
        code, out, err = self.check(f"{source}:bulky", bootstrap=SMALL_BUDGET)  # the probe's own output alone is past 1 MiB
        self.assertEqual(code, 1, out)
        self.assertIn("error: stream rows: staging-full", err)
        self.assertNotIn("types", out)

    def test_a_configured_secret_an_exception_carries_is_redacted_from_check_too(self):
        source = self.root / "leaky.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='leaky')\n"
            "def leaky(token: str = dlt.secrets.value):\n"
            "    @dlt.resource(name='rows', write_disposition='replace')\n"
            "    def rows():\n"
            "        raise RuntimeError(f'upstream refused {token}')\n"
            "        yield {}\n"
            "    return rows\n"
        )
        code, out, err = self.check(f"{source}:leaky", SOURCES__LEAKY__TOKEN="CONFIGURED-TOKEN-VALUE")
        self.assertEqual(code, 1, out)
        self.assertNotIn("CONFIGURED-TOKEN-VALUE", out + err)
        self.assertIn("upstream refused ***", err)

    def test_a_source_sync_refuses_at_derivation_is_refused_by_check_and_its_secret_never_printed(self):
        source = self.root / "dropped.py"
        source.write_text(
            "import dlt, os\n"
            "from typing import Callable\n"
            "@dlt.source(name='dropped')\n"
            "def dropped(token: Callable = dlt.secrets.value):\n"
            "    raise RuntimeError('built with ' + os.environ['SOURCES__DROPPED__TOKEN'])\n"
        )
        code, out, err = self.check(f"{source}:dropped", SOURCES__DROPPED__TOKEN="DROPPED-TOKEN-VALUE")
        self.assertEqual(code, 1, out)
        self.assertIn("the parameter 'token' of the source function cannot be set by a sync", err)
        self.assertNotIn("DROPPED-TOKEN-VALUE", out + err)

    def local_source(self, answers):
        """A source that GETs a server on loopback, which answers `answers` as JSON: its source file's path."""

        served = Served(lambda *_: (200, {}, json.dumps(answers).encode()))
        self.addCleanup(served.stop)
        source = self.root / "local.py"
        source.write_text(
            "import dlt, requests\n"
            "@dlt.source(name='local')\n"
            "def local():\n"
            "    @dlt.resource(name='rows', write_disposition='replace')\n"
            f"    def rows():\n        yield requests.get('{served.base}/', timeout=5).json()\n"
            "    return rows\n"
        )
        return f"{source}:local"

    def test_the_default_network_is_public_and_refuses_a_loopback_source_naming_the_flag(self):
        code, out, err = self.check(self.local_source([{"id": 1}]), bootstrap=DIRECT)
        self.assertEqual(code, 1, out)
        self.assertIn(
            "error: 127.0.0.1 is not a public address; under `network: public` (a build runner, `role: build`) the child reaches only public addresses. "
            "A self-hosted Publisher runs the child with `network: any`: rerun with `--network any`.",
            err,
        )
        self.assertIn("error: stream rows: source-error:", err)

    def test_network_any_reads_the_same_loopback_source(self):
        code, out, err = self.check(self.local_source([{"id": 1}, {"id": 2}]), "--network", "any", bootstrap=DIRECT)
        self.assertEqual((code, err), (0, ""), out)
        self.assertEqual(self.rows(out, "rows"), [2])

    def test_under_any_a_proxy_is_not_asked_to_reach_a_metadata_address_which_the_guard_then_refuses(self):
        proxy = socket.socket()
        proxy.bind(("127.0.0.1", 0))
        proxy.listen(4)
        self.addCleanup(proxy.close)
        code = (
            "import requests, dlt_sync\n"
            "dlt_sync.apply_network('any')\n"
            "try:\n"
            "    requests.get('http://169.254.169.254/latest/meta-data/', timeout=3)\n"
            "    print('reached')\n"
            "except requests.exceptions.ConnectionError as error:\n"
            "    print('refused' if '169.254.169.254 is a link-local' in str(error) else repr(error))\n"
        )
        env = {**os.environ, "HTTP_PROXY": f"http://127.0.0.1:{proxy.getsockname()[1]}", "NO_PROXY": "corp.internal"}
        done = subprocess.run([sys.executable, "-c", code], cwd=SCRIPT.parent, env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.stdout.strip(), "refused", done.stderr)
        proxy.settimeout(0.2)
        with self.assertRaises(TimeoutError):  # nothing connected to the proxy
            proxy.accept()

    def test_network_takes_public_or_any_and_nothing_else(self):
        code, out, err = self.check(EXAMPLE, "--network", "private")
        self.assertEqual((code, out), (2, ""))
        self.assertIn("invalid choice: 'private'", err)

    def test_two_resources_on_one_stream_are_refused_naming_both(self):
        twins = self.root / "twins.py"
        twins.write_text(
            "import dlt\n"
            "@dlt.source(name='twins')\n"
            "def twins():\n"
            "    @dlt.resource(name='orders_a', table_name='orders', write_disposition='replace')\n"
            "    def a():\n"
            "        yield {'id': 1}\n"
            "    @dlt.resource(name='orders_b', table_name='orders', write_disposition='replace')\n"
            "    def b():\n"
            "        yield {'id': 2}\n"
            "    return a, b\n"
        )
        code, _, err = self.check(f"{twins}:twins")
        self.assertEqual(code, 1)
        self.assertIn("'orders_a' and 'orders_b' are both the stream orders", err)

    def cursor_source(self, name, cursor, initial, row):
        source = self.root / f"{name}.py"
        source.write_text(
            "import dlt\n"
            "from datetime import date, datetime\n"
            f"@dlt.source(name='{name}')\n"
            f"def {name}():\n"
            "    @dlt.resource(name='events', write_disposition='merge', primary_key='id')\n"
            f"    def events(at=dlt.sources.incremental('{cursor}', initial_value={initial})):\n"
            f"        yield {row}\n"
            "    return events\n"
        )
        return f"{source}:{name}"

    def test_a_date_cursor_is_checked_over_a_date_window(self):
        code, out, err = self.check(self.cursor_source("days", "day", "date(2025, 1, 1)", "{'id': 1, 'day': date(2025, 1, 2)}"))
        self.assertEqual((code, err), (0, ""), out)
        self.assertIn("stream events: types id number, day date", out)
        self.assertNotIn("make the cursor a datetime", err)

    def test_an_int_cursor_with_no_initial_value_is_rescued_by_its_type(self):
        source = self.cursor_source("seqs", "seq", "None", "{'id': 1, 'seq': 1_700_000_000}")
        code, _, err = self.check(source)
        self.assertEqual(code, 1)
        self.assertNotIn("make the cursor a datetime", err)
        code, out, err = self.check(source, "--type", "events.seq=number")
        self.assertEqual((code, err), (0, ""), out)

    def test_a_type_for_a_stream_that_is_not_run_is_refused_before_anything_is_pulled(self):
        code, out, err = self.check(EXAMPLE, "--streams", "orders", "--type", "products.sku=string")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("products", err)
        self.assertIn("not run", err)

    def sync_code(self, column):
        """The code the `sync` child gives the example's orders stream when `column` is declared a number and the rest as `check` infers them."""
        staging = self.root / "staging"
        for directory in (staging, staging / "out", staging / "dlt"):
            directory.mkdir()
        types = {"id": "number", "customer": "string", "status": "string", "total": "number", "lines": "string", "updated_at": "timestamptz", column: "number"}
        run = {
            "runId": "run-1",
            "asOf": "2026-12-01T00:00:00Z",
            "protocol": 3,
            "network": "any",
            "planOnly": False,
            "source": "builtin:shop",
            "settings": {},
            "secrets": {},
            "staging": {"dir": str(staging), "maxBytes": 1 << 30},
            "streams": [
                {
                    "name": "orders",
                    "type": [{"name": name, "type": kind} for name, kind in types.items()],
                    "cursorType": None,
                    "boundary": None,
                }
            ],
        }
        site = self.root / "site"
        install(site, "shop_dlt", "1", {"shop": "shop_mod:shop"}, {"shop_mod": Path(EXAMPLE.rpartition(":")[0]).read_text()})
        env = {**os.environ, "PYTHONPATH": str(site)}  # the child finds an operator's source as an installed package
        child = subprocess.Popen([sys.executable, str(SCRIPT), "sync"], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        try:
            stdout, _ = child.communicate(json.dumps(run) + "\n", timeout=120)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate()
            self.fail("the child neither finished nor left within 120s")
        events = [json.loads(line) for line in stdout.splitlines()]
        failed = [event for event in events if event["type"] == "stream_failed"]
        self.assertEqual([event["code"] for event in failed], ["type-mismatch"], events)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, events)  # one stream's failure is not the run's
        return failed[0]["code"]


if __name__ == "__main__":
    unittest.main()
