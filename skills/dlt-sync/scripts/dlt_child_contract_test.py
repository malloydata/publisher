#!/usr/bin/env python3
"""The dlt child against docs/dlt-child-protocol.yaml: `dlt_sync.py sync` is started from outside, as Publisher starts it,
and every line it writes is validated against the contract's schemas. Needs dlt and pyarrow at their pins (and uv, when
present, to start the script from its own header); without them every test skips.

    uv run --with dlt==1.33.0 --with pyarrow==26.0.1 python -m unittest dlt_child_contract_test
"""
import contextlib
import io
import json
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.request
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import unittest.mock

import dlt_sync
from source_mocks import mock_github, mock_stripe
from source_mocks.installed import SOURCE as INSTALLED_SOURCE
from source_mocks.installed import install
from source_mocks.served import Served

try:
    import dlt
    import pyarrow
    import pyarrow.parquet as pq
    import yaml

    # Another version runs the 1.33.0-specific assertions and fails them, so it skips instead.
    DLT_AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS
except ImportError:
    DLT_AT_PINS = False

SCRIPTS = Path(__file__).resolve().parent
SCRIPT = SCRIPTS / "dlt_sync.py"
CONTRACT = SCRIPTS.parents[2] / "docs" / "dlt-child-protocol.yaml"
UTC = timezone.utc
ENV_ALLOWLIST = ("PATH", "HOME", "LANG", "LC_ALL", "UV_CACHE_DIR", "XDG_CACHE_HOME", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")

SHOP = '''
from datetime import datetime, timedelta, timezone

import dlt

BASE = datetime(2000, 1, 2, tzinfo=timezone.utc)


@dlt.source(name="shop")
def shop(count: int = 12, step_days: int = 5, token: str = dlt.secrets.value):
    @dlt.resource(name="orders", write_disposition="merge", primary_key="id")
    def orders(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
        for i in range(count):
            yield {"id": i + 1, "note": f"t={token}", "updated_at": BASE + timedelta(days=i * step_days)}

    @dlt.resource(name="products", write_disposition="replace")
    def products():
        for i in range(3):
            yield {"sku": f"sku_{i}", "price": 1.5 + i}

    return orders, products
'''

REACH = '''
import socket
from datetime import datetime, timezone

import dlt


@dlt.source(name="reach")
def reach(port: int = 0):
    @dlt.resource(name="probe", write_disposition="replace")
    def probe():
        try:
            socket.create_connection(("127.0.0.1", port), timeout=5).close()
            outcome = "connected"
        except PermissionError:
            outcome = "refused"
        yield {"outcome": outcome}

    return probe
'''

BOOM = '''
import dlt


class Rejected(Exception):
    pass


@dlt.source(name="boom")
def boom(token: str = dlt.secrets.value):
    @dlt.resource(name="things", write_disposition="replace")
    def things():
        error = Rejected(f"the api said no to {token}")
        error.response = type("Response", (), {"status_code": 401})()
        raise error
        yield {}

    return things
'''

CHATTY = '''
import dlt

print("a source that prints to stdout")


@dlt.source(name="chatty")
def chatty():
    @dlt.resource(name="things", write_disposition="replace")
    def things():
        print("and again while pulling")
        yield {"id": 1}

    return things
'''

TYPED = '''
from datetime import datetime, timedelta, timezone

import dlt
import pyarrow as pa

BASE = datetime(2000, 1, 2, tzinfo=timezone.utc)


@dlt.source(name="typed")
def typed(arrow: bool = False, bad_id: int = 0, count: int = 12):
    @dlt.resource(name="items", write_disposition="merge", primary_key="id")
    def items(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE, lag=7200)):
        rows = [
            {
                "id": i + 1,
                "qty": "ten" if i + 1 == bad_id else i + 1,
                "ssn": "123-45-6789",
                "updated_at": BASE + timedelta(days=i * 5),
                "seen": datetime(2000, 1, 2, 3, 4, 5) + timedelta(days=i * 5),
            }
            for i in range(count)
        ]
        if arrow:
            yield pa.table(
                {
                    "id": pa.array([r["id"] for r in rows], pa.int64()),
                    "qty": pa.array([str(r["qty"]) for r in rows]) if bad_id else pa.array([r["qty"] for r in rows], pa.int64()),
                    "ssn": pa.array([r["ssn"] for r in rows]),
                    "updated_at": pa.array([r["updated_at"] for r in rows], pa.timestamp("us", tz="UTC")),
                    "seen": pa.array([r["seen"] for r in rows], pa.timestamp("us")),
                }
            )
        else:
            yield from rows

    return items
'''

DATED = '''
from datetime import date

import dlt


@dlt.source(name="dated")
def dated(lag: int = None):
    @dlt.resource(name="days", write_disposition="merge", primary_key="id")
    def days(day=dlt.sources.incremental("day", initial_value=date(2000, 1, 1), lag=lag)):
        for i, d in enumerate((date(2000, 1, 9), date(2000, 1, 10), date(2000, 1, 11), date(2000, 1, 8), date(2000, 1, 7))):
            yield {"id": i + 1, "day": d}

    return days
'''

KEYLESS = '''
from datetime import datetime, timezone

import dlt


@dlt.source(name="keyless")
def keyless():
    @dlt.resource(name="events", write_disposition="merge")
    def events(updated_at=dlt.sources.incremental("updated_at", initial_value=datetime(2000, 1, 1, tzinfo=timezone.utc))):
        raise AssertionError("a keyless cursor stream is refused before any pull")
        yield {}

    return events


@dlt.source(name="plain")
def plain():
    @dlt.resource(name="events", write_disposition="replace")
    def events():
        yield {"id": 1}

    return events
'''

VAULT = '''
import dlt


@dlt.source(name="vault")
def vault(token: str = dlt.secrets.value):
    @dlt.resource(name="things", write_disposition="replace")
    def things():
        yield {"note": token}

    return things
'''

STUCK = '''
import threading

import dlt


@dlt.source(name="stuck")
def stuck(fifo: str = ""):
    @dlt.resource(name="things", write_disposition="replace")
    def things():
        with open(fifo, "w") as ready:  # the test reads this once the child is mid-pull
            ready.write("x")
        threading.Event().wait(120)
        yield {"id": 1}

    return things
'''

NESTED = '''
import dlt
import pyarrow as pa


@dlt.source(name="nested")
def nested(arrow: bool = False):
    @dlt.resource(name="docs", write_disposition="replace")
    def docs():
        if arrow:
            yield pa.table(
                {
                    "id": pa.array([1, 2], pa.int64()),
                    "meta": pa.array([{"a": 1, "b": [1, 2]}, {"a": 2, "b": []}]),
                    "tags": pa.array([["x", "y"], []]),
                }
            )
        else:
            yield {"id": 1, "meta": {"a": 1, "b": [1, 2]}, "tags": ["x", "y"]}
            yield {"id": 2, "meta": {"a": 2, "b": []}, "tags": []}

    return docs
'''

BULKY = '''
import os

import dlt


@dlt.source(name="bulky")
def bulky(count: int = 30000):
    @dlt.resource(name="things", write_disposition="replace")
    def things():
        for i in range(count):
            yield {"id": i, "blob": os.urandom(200).hex()}

    return things
'''

KINDS = '''
import types

import dlt


@dlt.source(name="kinds")
def kinds(kind: str = "meta", bad: bool = False):
    @dlt.resource(name="rows", write_disposition="replace")
    def rows():
        flag = 5 if bad else True
        if kind == "meta":
            yield dlt.mark.with_table_name({"id": 1, "flag": flag, "extra": "undeclared"}, "rows")
        elif kind == "hints":
            yield dlt.mark.with_hints({"id": 1, "flag": flag}, dlt.mark.make_hints(table_name="rows"))
        else:
            yield types.SimpleNamespace(id=1, flag=flag)

    return rows
'''

TEMPDIR = '''
import os
import tempfile

import dlt


@dlt.source(name="tempdir")
def tempdir():
    @dlt.resource(name="where", write_disposition="replace")
    def where():
        yield {"path": tempfile.gettempdir(), "mode": oct(os.stat(tempfile.gettempdir()).st_mode & 0o777), "installers": os.environ.get("UV_OFFLINE", "") + os.environ.get("PIP_NO_INDEX", ""), "home": os.environ.get("HOME", ""), "cwd": os.getcwd(), "project": os.environ.get("DLT_PROJECT_DIR", "")}

    return where
'''

VMPROBE = '''
import dlt


@dlt.source(name="vmprobe")
def vmprobe():
    @dlt.resource(name="probe", write_disposition="replace")
    def probe():
        with open("/proc/self/status") as status:
            yield {"vm": next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmSize:"))}

    return probe
'''

KEYED = '''
import dlt


@dlt.source(name="keyed")
def keyed(owner: str = dlt.config.value, token: str = dlt.secrets.value):
    @dlt.resource(name="rows", write_disposition="replace")
    def rows():
        yield {"id": 1}

    return rows
'''

MIDWAY = '''
import dlt


@dlt.source(name="midway")
def midway():
    @dlt.resource(name="rows", write_disposition="replace")
    def rows():
        yield {"id": 1}
        raise ValueError("a bad row")

    return rows
'''

# The sources the harness runs, each an entry point of one installed distribution, as an operator's own sources are: name to (module text, function).
FIXTURES = {
    "shop": (SHOP, "shop"),
    "reach": (REACH, "reach"),
    "boom": (BOOM, "boom"),
    "chatty": (CHATTY, "chatty"),
    "typed": (TYPED, "typed"),
    "dated": (DATED, "dated"),
    "vault": (VAULT, "vault"),
    "stuck": (STUCK, "stuck"),
    "nested": (NESTED, "nested"),
    "bulky": (BULKY, "bulky"),
    "kinds": (KINDS, "kinds"),
    "keyless": (KEYLESS, "keyless"),
    "keyless_plain": (KEYLESS, "plain"),
    "tempdir": (TEMPDIR, "tempdir"),
    "vmprobe": (VMPROBE, "vmprobe"),
    "keyed": (KEYED, "keyed"),
    "midway": (MIDWAY, "midway"),
}


def install_fixtures(site: Path) -> None:
    """The fixture distribution under `site`: a module for each distinct text, an entry point for each source."""
    modules = {}
    entries = {}
    for name, (text, function) in FIXTURES.items():
        module = "fx_" + next(key for key, (other, _) in FIXTURES.items() if other == text)
        modules[module] = text
        entries[name] = f"{module}:{function}"
    install(site, "fixtures_dlt", "1", entries, modules)


# The declared types of each built-in stream: what the source yields for its fixture, under convert_value's lossless rule.
STRIPE_COLUMNS = {
    "charges": [("id", "string"), ("created", "number"), ("amount", "number"), ("amount_captured", "number"), ("currency", "string"), ("status", "string"), ("paid", "boolean"), ("livemode", "boolean"), ("description", "string"), ("failure_code", "string"), ("billing_details", "string"), ("metadata", "string"), ("outcome", "string"), ("refunds", "string"), ("payment_method_details", "string")],
}
REPO_COLUMNS = {
    "issues": [("id", "number"), ("number", "number"), ("title", "string"), ("state", "string"), ("comments", "number"), ("user", "string"), ("labels", "string"), ("created_at", "timestamp"), ("updated_at", "timestamptz"), ("closed_at", "timestamptz")],
    "pull_requests": [("id", "number"), ("number", "number"), ("title", "string"), ("draft", "boolean"), ("merged_at", "timestamp"), ("created_at", "timestamptz"), ("head", "string")],
    "commits": [("sha", "string"), ("committed_at", "timestamptz"), ("commit", "string"), ("author", "string")],
}
REPO_BASE = datetime(2024, 1, 1, tzinfo=timezone.utc)


def repo_stamp(hours):
    return (REPO_BASE + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def repo_fixture():
    """Rows shaped like the forge's: nested objects, null timestamps, and pull requests inside the issues listing."""
    issues = [
        {
            "id": 1000 + i, "number": i, "title": f"issue {i}", "state": "closed" if i % 3 == 0 else "open", "comments": i % 4,
            "user": {"login": "octo", "id": 7}, "labels": [{"name": "bug"}] if i % 2 else [],
            "created_at": repo_stamp(i), "updated_at": repo_stamp(i + 1), "closed_at": repo_stamp(i + 2) if i % 3 == 0 else None,
            **({"pull_request": {"url": "u"}} if i % 5 == 4 else {}),
        }
        for i in range(30)
    ]
    pulls = [
        {"id": 2000 + i, "number": i, "title": f"pull {i}", "draft": i % 2 == 0, "merged_at": repo_stamp(i) if i % 3 == 0 else None, "created_at": repo_stamp(i), "head": {"ref": f"b{i}"}}
        for i in range(12)
    ]
    commits = [
        {"sha": f"{i:040x}", "commit": {"message": f"change {i}", "committer": {"name": "octo", "date": repo_stamp(i * 3)}}, "author": {"login": "octo"} if i % 4 else None}
        for i in range(25)
    ]
    return {"issues": issues, "pulls": pulls, "commits": commits}


SCHEMAS = {}


def schemas():
    if not SCHEMAS:
        SCHEMAS.update(yaml.safe_load(CONTRACT.read_text())["components"]["schemas"])
    return SCHEMAS


def is_type(value, kind):
    if kind == "null":
        return value is None
    if kind == "boolean":
        return isinstance(value, bool)
    if kind in ("integer", "number"):
        return isinstance(value, (int, float) if kind == "number" else int) and not isinstance(value, bool)
    return isinstance(value, {"string": str, "object": dict, "array": list}[kind])


def violations(schema, value, path="$"):
    """The contract's schema, as far as it uses JSON Schema: $ref, oneOf, if/then, const, enum, type, pattern, minimum, minItems, required, properties, items."""
    if "$ref" in schema:
        return violations(schemas()[schema["$ref"].rsplit("/", 1)[1]], value, path)
    if "oneOf" in schema:
        matches = [option for option in schema["oneOf"] if not violations(option, value, path)]
        return [] if len(matches) == 1 else [f"{path}: matches {len(matches)} of {len(schema['oneOf'])} alternatives"]
    found = []
    if "const" in schema and not (value == schema["const"] and type(value) is type(schema["const"])):
        found.append(f"{path}: is not {schema['const']!r}")
    if "enum" in schema and value not in schema["enum"]:
        found.append(f"{path}: {value!r} is not one of {schema['enum']}")
    if "type" in schema:
        kinds = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(is_type(value, kind) for kind in kinds):
            return found + [f"{path}: {value!r} is not {kinds}"]
    if isinstance(value, str) and "pattern" in schema and not re.search(schema["pattern"], value):
        found.append(f"{path}: {value!r} does not match {schema['pattern']}")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and "minimum" in schema and value < schema["minimum"]:
        found.append(f"{path}: {value} is below {schema['minimum']}")
    if isinstance(value, dict):
        found += [f"{path}: lacks {name}" for name in schema.get("required", []) if name not in value]
        for name, sub in schema.get("properties", {}).items():
            if name in value:
                found += violations(sub, value[name], f"{path}.{name}")
    if isinstance(value, list) and len(value) < schema.get("minItems", 0):
        found.append(f"{path}: has fewer than {schema['minItems']} items")
    if isinstance(value, list) and "items" in schema:
        for index, item in enumerate(value):
            found += violations(schema["items"], item, f"{path}[{index}]")
    if "if" in schema and not violations(schema["if"], value, path):
        found += violations(schema.get("then", {}), value, path)
    return found


@unittest.skipUnless(os.environ.get("DLT_CONTRACT_REQUIRED") == "1", "CI sets DLT_CONTRACT_REQUIRED=1, so that skipping the rest is a failure")
class RequiredTests(unittest.TestCase):
    def test_the_contract_tests_can_run(self):
        self.assertTrue(DLT_AT_PINS, "dlt, pyarrow and PyYAML at the script's pins must be importable")
        self.assertIsNotNone(shutil.which("uv"), "uv must be on PATH, so the child starts from its own header")
        for name in ("pydantic", "pandas", "openpyxl"):
            self.assertTrue(importable(name), f"{name} must be importable, so the item-kind and built-in tests run")
        self.assertIsNotNone(shutil.which("openssl"), "openssl must be on PATH, so the url built-in has a TLS mock")


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class ContractSchemaTests(unittest.TestCase):
    def test_a_finished_event_carries_a_code_exactly_when_it_failed(self):
        def found(event):
            return violations({"$ref": "#/components/schemas/RunEvent"}, event)

        self.assertEqual(found({"type": "finished", "outcome": "done"}), [])
        self.assertEqual(found({"type": "finished", "outcome": "cancelled"}), [])
        self.assertEqual(found({"type": "finished", "outcome": "failed", "code": "source-error"}), [])
        self.assertNotEqual(found({"type": "finished", "outcome": "failed"}), [])

    def test_a_stream_declares_at_least_one_field(self):
        stream = {"name": "products", "type": [], "cursorType": "number", "boundary": None}
        found = violations({"$ref": "#/components/schemas/RunInputStream"}, stream)
        self.assertEqual(found, ["$.type: has fewer than 1 items"])


# An installed source whose one setting is pattern-checked, and which leaves a mark when its function is called.
CHECKED_SETTING_SOURCE = '''
import dlt

MANIFEST = {{"settings": {{"base_url": {{"pattern": "^https://[a-z.]+$"}}}}, "streams": [{{"name": "items", "mode": "replace", "key": None, "cursor": None}}]}}


@dlt.source(name="fixture")
def fixture(base_url: str = dlt.config.value):
    open({marker!r}, "w").close()

    @dlt.resource(name="items", write_disposition="replace")
    def items():
        yield {{"id": 1}}

    return items
'''


# An installed source with an optional, pattern-checked setting that has a default, which it writes to its marker when its function is called.
DEFAULTED_SETTING_SOURCE = '''
import dlt

MANIFEST = {{"settings": {{"region": {{"pattern": "^(us|eu)$"}}}}, "streams": [{{"name": "items", "mode": "replace", "key": None, "cursor": None}}]}}


@dlt.source(name="fixture")
def fixture(region: str = "us"):
    open({marker!r}, "w").write(region)

    @dlt.resource(name="items", write_disposition="replace")
    def items():
        yield {{"id": 1}}

    return items
'''


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class ChildContractTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="dlt-contract-")).resolve()
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.staging = self.root / "staging"
        self.out = self.staging / "out"  # what the host collects; dlt's own files are in staging/dlt, both made by the host
        self.home = self.root / "home"  # the child's HOME: the supervisor's empty per-run directory, which the child must leave as it is
        self.outside = self.root / "cwd"
        for directory in (self.staging, self.out, self.staging / "dlt", self.home, self.outside):
            directory.mkdir()
        for directory in (self.staging, self.out, self.staging / "dlt"):
            directory.chmod(0o775)  # the host makes staging group-writable whatever its own umask
        self.child_env = {}  # what a test adds to the child's allowlisted environment

    # --- helpers

    def leftovers(self):
        """What the child left in staging besides what it reported: anything in `dlt/` (which it empties) or beside `dlt/` and `out/`."""
        return sorted([p.name for p in (self.staging / "dlt").iterdir()] + [p.name for p in self.staging.iterdir() if p.name not in ("dlt", "out")])

    def stream(self, name="orders", **over):
        columns = {
            "orders": [("id", "number"), ("note", "string"), ("updated_at", "timestamptz")],
            "products": [("sku", "string"), ("price", "number")],
        }.get(name, [("id", "number")])
        entry = {
            "name": name,
            "type": [{"name": n, "type": t} for n, t in columns],
            "cursorType": None,
            "boundary": None,
        }
        return {**entry, **over}

    def run_input(self, source="builtin:shop", streams=None, **over):
        run = {
            "runId": "run-1",
            "asOf": "2000-03-01T00:00:00Z",
            "protocol": 3,
            "network": "any",
            "planOnly": False,
            "source": source,
            "settings": {},
            "secrets": {"token": "SEKRET-VALUE"} if source == "builtin:shop" else {},
            "staging": {"dir": str(self.staging), "maxBytes": 1 << 30},
            "streams": streams if streams is not None else [self.stream(), self.stream("products")],
        }
        return {**run, **over}

    def fixture_site(self):
        """The directory holding the fixture distribution, made on first use: the child finds the sources through `PYTHONPATH`, which Publisher's own allowlisted environment never carries."""
        site = self.root / "fixtures"
        if not site.exists():
            install_fixtures(site)
        return str(site)

    @staticmethod
    def kill_group(child):
        """SIGKILL to the child's process group: `uv run` may leave python as its own child."""
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def start(self, run, home=None):
        env = {name: os.environ[name] for name in ENV_ALLOWLIST if name in os.environ}
        env.update(self.child_env)
        if run["source"].removeprefix("builtin:") in FIXTURES:
            env["PYTHONPATH"] = os.pathsep.join(filter(None, [self.fixture_site(), env.get("PYTHONPATH")]))
        # As the host does: each secret's value goes in the child's environment, and the request names its variable.
        values = run["secrets"]
        names = {name: f"DLT_SECRET_{i}" for i, name in enumerate(sorted(values))}
        env.update({names[name]: value for name, value in values.items()})
        run = {**run, "secrets": names}
        self.assertEqual(violations({"$ref": "#/components/schemas/RunInput"}, run), [], "the test's own input")
        for value in values.values():
            self.assertNotIn(value, json.dumps(run), "a secret's value is never on stdin")
        if home is not None:  # uv's own cache is under the real HOME, so it is pinned before HOME is swapped
            if shutil.which("uv") and "UV_CACHE_DIR" not in env:
                env["UV_CACHE_DIR"] = subprocess.run(["uv", "cache", "dir"], capture_output=True, text=True).stdout.strip()
            env["HOME"] = str(home)
        argv = ["uv", "run", str(SCRIPT), "sync"] if shutil.which("uv") else [sys.executable, str(SCRIPT), "sync"]
        child = subprocess.Popen(argv, cwd=self.outside, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        watchdog = threading.Timer(180, self.kill_group, [child])  # a hung child fails the test instead of the job
        watchdog.start()
        self.addCleanup(watchdog.cancel)
        for pipe in (child.stdin, child.stdout, child.stderr):
            self.addCleanup(pipe.close)
        self.addCleanup(self.kill_group, child)
        errors = []  # drained as it comes, so a chatty child can never block on a full pipe
        exited_read, exited_write = os.pipe()  # readable once the child's stderr is closed, so a wait on the child can end when it does
        child.exited = exited_read
        self.addCleanup(os.close, exited_read)
        self.addCleanup(os.close, exited_write)

        def drain():
            errors.append(child.stderr.read())
            with contextlib.suppress(OSError):
                os.write(exited_write, b"x")

        reader = threading.Thread(target=drain, daemon=True)
        reader.start()
        child.stderr_text = lambda: (reader.join(30), b"".join(errors).decode())[1]
        child.stdin.write(json.dumps(run).encode() + b"\n")
        child.stdin.flush()
        return child

    def events(self, child, until=("finished",)):
        """Lines up to and including the first of `until`, each validated against the contract."""
        found = []
        for raw in child.stdout:
            self.assertTrue(raw.endswith(b"\n"), "every line ends with a newline")
            self.assertLessEqual(len(raw), 1 << 20)
            self.assertNotIn(b'"message"', raw, "an event carries no free text")
            event = json.loads(raw)
            self.assertEqual(violations({"$ref": "#/components/schemas/RunEvent"}, event), [], raw)
            found.append(event)
            if event["type"] in until:
                break
        return found

    def await_pull(self, child, fifo, seconds=60):
        """Waits until the `stuck` source says it is mid-pull; fails with the child's stderr when the child exits first or says nothing in `seconds`."""
        ready = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)  # opening for read blocks until a writer comes, which a child that already left never is
        self.addCleanup(os.close, ready)
        readable, _, _ = select.select([ready, child.exited], [], [], seconds)
        if ready not in readable:
            self.kill_group(child)
            child.wait(10)
            self.fail(("the child exited before it reached the pull" if readable else f"the child was not mid-pull after {seconds}s") + f": {child.stderr_text()}")
        self.assertEqual(os.read(ready, 1), b"x")

    def run_to_end(self, run, home=None):
        child = self.start(run, home)
        child.stdin.close()  # the host closes it right after the request, so a child that took end of input for a cancel would end `cancelled`
        events = self.events(child)
        child.wait(30)
        return events, child.stderr_text()

    def objects(self, events):
        return [(e, o) for e in events if e["type"] == "range_complete" for o in e["objects"]]

    # --- the contract

    def test_the_first_line_is_the_protocol_and_the_last_is_done(self):
        events, _ = self.run_to_end(self.run_input(planOnly=True))
        self.assertEqual(events[0], {"type": "started", "version": 3})
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def test_plan_only_plans_each_stream_and_stages_nothing(self):
        events, _ = self.run_to_end(self.run_input(planOnly=True))
        self.assertEqual([(e["type"], e.get("stream")) for e in events], [("started", None), ("planned", "orders"), ("planned", "products"), ("finished", None)])
        orders, products = events[1], events[2]
        self.assertEqual((orders["mode"], orders["cursor"], orders["key"]), ("merge", "updated_at", ["id"]))
        self.assertEqual(len(orders["ranges"]), 8)
        self.assertEqual(orders["ranges"][0]["from"], "2000-01-01T00:00:00Z")
        self.assertEqual(orders["ranges"][-1]["to"], "2000-03-01T00:00:00Z")
        self.assertEqual((products["mode"], products["cursor"], products["key"]), ("replace", None, None))
        self.assertEqual(len(products["ranges"]), 1)
        self.assertEqual(list(self.out.iterdir()), [])
        self.assertEqual(self.leftovers(), [])

    def test_a_pull_stages_every_row_once_inside_its_range_as_parquet_under_staging(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream()]))
        planned = events[1]
        completes = [e for e in events if e["type"] == "range_complete"]
        self.assertEqual([c["range"] for c in completes], list(range(8)))
        self.assertEqual([(c["from"], c["to"]) for c in completes], [(r["from"], r["to"]) for r in planned["ranges"]])
        ids = []
        for complete, obj in self.objects(events):
            path = Path(obj["path"])
            self.assertTrue(path.is_absolute() and path.parent == self.out, path)
            self.assertEqual(obj["bytes"], path.stat().st_size)
            table = pq.read_table(path)
            self.assertEqual(table.num_rows, obj["rows"])
            self.assertNotIn("_dlt_id", table.column_names)
            low = datetime.fromisoformat(complete["from"].replace("Z", "+00:00"))
            high = datetime.fromisoformat(complete["to"].replace("Z", "+00:00"))
            for row in table.to_pylist():
                self.assertTrue(low <= row["updated_at"] < high, (row, low, high))
                ids.append(row["id"])
        self.assertEqual(sorted(ids), list(range(1, 13)))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def test_only_parquet_lands_in_staging_group_writable_and_one_level_deep(self):
        events, _ = self.run_to_end(self.run_input())
        staged = sorted(self.out.rglob("*"))
        self.assertTrue(staged)
        for path in staged:
            self.assertEqual(path.parent, self.out, f"{path}: dlt's own directories live in staging/dlt")
            self.assertEqual(path.suffix, ".parquet")
            self.assertTrue(path.stat().st_mode & 0o020, f"{path} is not group-writable")
        self.assertEqual({Path(o["path"]) for _, o in self.objects(events)}, set(staged))
        self.assertEqual(self.leftovers(), [], "the child empties dlt's directory")

    def test_a_boundary_within_a_week_is_one_range_and_the_replace_stream_is_one_range(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream(boundary="2000-02-26T01:00:00Z", cursorType="timestamptz"), self.stream("products")]))
        orders, products = [e for e in events if e["type"] == "planned"]
        self.assertEqual(orders["ranges"], [{"range": 0, "from": "2000-02-26T00:00:00Z", "to": "2000-03-01T00:00:00Z"}])
        self.assertEqual(len(products["ranges"]), 1)
        rows = {c["stream"]: sum(o["rows"] for o in c["objects"]) for c in events if c["type"] == "range_complete"}
        self.assertEqual(rows["products"], 3)
        self.assertEqual(rows["orders"], 1)  # only id 12, at 2000-02-26T00:00:00Z, is in the window; its start is inclusive

    def test_the_boundary_less_the_lag_and_the_run_clock_bound_the_pull_exactly(self):
        events, _ = self.run_to_end(self.run_input(asOf="2000-01-20T00:00:00Z", streams=[self.stream(boundary="2000-01-10T00:00:00Z")]))
        self.assertEqual([r["from"] for r in events[1]["ranges"]][0], "2000-01-09T23:00:00Z")
        self.assertEqual(events[1]["ranges"][-1]["to"], "2000-01-20T00:00:00Z")
        ids = sorted(row["id"] for _, o in self.objects(events) for row in pq.read_table(o["path"]).to_pylist())
        self.assertEqual(ids, [3, 4])  # the rows of 2000-01-12 and 2000-01-17

    def test_a_stream_the_source_lacks_fails_alone_and_the_run_goes_on(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream("ghost"), self.stream("products")]))
        self.assertEqual(events[1], {"type": "stream_failed", "stream": "ghost", "range": None, "code": "stream-unknown"})
        self.assertEqual([e["type"] for e in events[2:]], ["planned", "range_complete", "finished"])

    def test_a_cursor_the_declared_type_lacks_is_a_type_mismatch(self):
        orders = self.stream(type=[{"name": "id", "type": "number"}])
        events, _ = self.run_to_end(self.run_input(streams=[orders]))
        self.assertEqual((events[1]["type"], events[1]["code"]), ("stream_failed", "type-mismatch"))
        self.assertEqual(events[1]["code"], "type-mismatch")

    def test_the_staging_limit_stops_the_stream_before_it_is_passed(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream()]))
        total = sum(o["bytes"] for _, o in self.objects(events))
        for path in self.out.iterdir():
            path.unlink()
        limit = total // 2
        staging = {"dir": str(self.staging), "maxBytes": limit}
        events, _ = self.run_to_end(self.run_input(streams=[self.stream()], staging=staging))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([f["code"] for f in failure], ["staging-full"])
        self.assertLessEqual(sum(p.stat().st_size for p in self.out.iterdir()), limit)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def test_a_credential_the_source_rejects_is_reported_by_code_and_the_secret_goes_nowhere(self):
        run = self.run_input(source="builtin:boom", streams=[self.stream("things")], secrets={"token": "SEKRET-VALUE"})
        events, stderr = self.run_to_end(run)
        failure = events[-2]
        self.assertEqual((failure["type"], failure["code"]), ("stream_failed", "credential-rejected"))
        self.assertNotIn("SEKRET-VALUE", json.dumps(events) + stderr)

    def test_every_planned_event_carries_the_code_version_in_the_digests_grammar(self):
        events, stderr = self.run_to_end(self.run_input(planOnly=True))
        planned = [e for e in events if e["type"] == "planned"]
        self.assertTrue(planned, stderr)
        for event in planned:
            self.assertRegex(event["codeVersion"], r"^[0-9a-f]{64}$")

    def test_a_source_that_is_not_a_builtin_fails_the_run_config_rejected_whatever_file_it_names(self):
        (self.root / "evil.py").write_text(SHOP)
        for source in ("shop.py:shop", "../evil.py:shop", str(self.root / "evil.py") + ":shop", "shop"):
            events, stderr = self.run_to_end(self.run_input(source=source))
            self.assertEqual(events, [{"type": "started", "version": 3}, {"type": "finished", "outcome": "failed", "code": "config-rejected"}], source)
            self.assertIn("RunInput.source", stderr)

    def test_a_request_that_still_carries_sources_is_refused_though_the_rest_is_valid(self):
        run = self.run_input(planOnly=True)
        run["sources"] = {"dir": str(self.root)}
        events, stderr = self.run_to_end(run)
        self.assertEqual(events, [{"type": "started", "version": 3}, {"type": "finished", "outcome": "failed", "code": "source-error"}])
        self.assertIn("RunInput.sources", stderr)

    def test_a_source_that_prints_cannot_break_the_ndjson(self):
        events, stderr = self.run_to_end(self.run_input(source="builtin:chatty", streams=[self.stream("things")]))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertIn("a source that prints to stdout", stderr)

    def test_the_public_network_refuses_a_local_connect_and_any_allows_it(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(4)
            port = listener.getsockname()[1]
            outcomes = {}
            for network in ("any", "public"):
                events, _ = self.run_to_end(self.run_input(source="builtin:reach", network=network, settings={"port": port}, streams=[self.stream("probe", type=[{"name": "outcome", "type": "string"}])]))
                self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, network)
                (_, obj), = self.objects(events)
                outcomes[network] = pq.read_table(obj["path"]).to_pylist()[0]["outcome"]
                Path(obj["path"]).unlink()
        self.assertEqual(outcomes, {"any": "connected", "public": "refused"})

    def typed_run(self, **settings):
        columns = [("id", "number"), ("qty", "number"), ("updated_at", "timestamptz"), ("seen", "timestamp")]
        stream = self.stream("items", type=[{"name": n, "type": t} for n, t in columns])
        return self.run_input(source="builtin:typed", settings=settings, streams=[stream])

    def staged_tables(self, events):
        return [pq.read_table(o["path"]) for _, o in self.objects(events)]

    def test_only_the_declared_fields_are_staged_hinted_to_their_declared_types(self):
        for arrow in (False, True):
            for path in self.out.iterdir():
                path.unlink()
            events, _ = self.run_to_end(self.typed_run(arrow=arrow))
            self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, arrow)
            tables = self.staged_tables(events)
            self.assertTrue(tables)
            for table in tables:
                self.assertEqual(sorted(table.column_names), ["id", "qty", "seen", "updated_at"], f"ssn is undeclared (arrow={arrow})")
                self.assertEqual(str(table.schema.field("id").type), "double", arrow)
                self.assertEqual(str(table.schema.field("qty").type), "double", "an int declared number is staged as double")
                self.assertEqual(str(table.schema.field("seen").type), "timestamp[us]", "a timestamp declared without a zone stays naive")
                self.assertEqual(str(table.schema.field("updated_at").type), "timestamp[us, tz=UTC]")
            self.assertEqual(sorted(v for t in tables for v in t.column("id").to_pylist()), [float(i) for i in range(1, 13)])

    def test_a_value_that_does_not_fit_its_declared_type_fails_that_range_and_the_earlier_ranges_stand(self):
        for arrow in (False, True):
            events, _ = self.run_to_end(self.typed_run(bad_id=7, arrow=arrow))
            failure = [e for e in events if e["type"] == "stream_failed"]
            self.assertEqual(len(failure), 1, (arrow, events))
            self.assertEqual(failure[0]["code"], "type-mismatch", (arrow, events))
            failed_at = failure[0]["range"]
            self.assertIsNotNone(failed_at)
            self.assertGreater(failed_at, 0, "the rows before the bad one are in earlier ranges")
            self.assertEqual([e["range"] for e in events if e["type"] == "range_complete"], list(range(failed_at)))
            self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
            for path in self.out.iterdir():
                path.unlink()

    def test_the_incrementals_own_lag_sets_the_start_of_the_range(self):
        stream = self.stream("items", type=[{"name": "id", "type": "number"}, {"name": "updated_at", "type": "timestamptz"}], boundary="2000-02-26T12:00:00Z")
        events, _ = self.run_to_end(self.run_input(source="builtin:typed", planOnly=True, streams=[stream]))
        self.assertEqual(events[1]["ranges"][0]["from"], "2000-02-26T10:00:00Z")

    def test_a_row_dated_on_the_boundarys_day_is_pulled_again_by_a_date_cursor(self):
        stream = self.stream("days", type=[{"name": "id", "type": "number"}, {"name": "day", "type": "date"}], boundary="2000-01-10T09:00:00Z")
        events, _ = self.run_to_end(self.run_input(source="builtin:dated", asOf="2000-01-12T00:00:00Z", streams=[stream]))
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": "2000-01-10T08:00:00Z", "to": "2000-01-12T00:00:00Z"}])
        ids = sorted(row["id"] for table in self.staged_tables(events) for row in table.to_pylist())
        self.assertEqual(ids, [2.0, 3.0], "the 10th (the boundary's day) and the 11th, not the 9th")

    def test_a_timestamp_cursor_with_no_key_is_refused_before_any_range_is_pulled(self):
        stream = self.stream("events", type=[{"name": "id", "type": "number"}, {"name": "updated_at", "type": "timestamptz"}])
        events, _ = self.run_to_end(self.run_input(source="builtin:keyless", streams=[stream]))
        self.assertEqual([e["type"] for e in events], ["started", "stream_failed", "finished"])
        self.assertEqual((events[1]["range"], events[1]["code"]), (None, "type-mismatch"))
        self.assertEqual(events[1]["code"], "type-mismatch")

    def test_a_keyless_replace_still_runs(self):
        events, _ = self.run_to_end(self.run_input(source="builtin:keyless_plain", streams=[self.stream("events")]))
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])
        self.assertEqual(events[1]["key"], None)

    def test_a_date_cursors_lag_is_in_days(self):
        stream = self.stream("days", type=[{"name": "id", "type": "number"}, {"name": "day", "type": "date"}], boundary="2000-01-10T09:00:00Z")
        run = self.run_input(source="builtin:dated", settings={"lag": 2}, asOf="2000-01-12T00:00:00Z", streams=[stream])
        events, _ = self.run_to_end(run)
        self.assertEqual(events[1]["ranges"][0]["from"], "2000-01-08T09:00:00Z")
        ids = sorted(row["id"] for table in self.staged_tables(events) for row in table.to_pylist())
        self.assertEqual(ids, [1.0, 2.0, 3.0, 4.0], "the 8th, two days before the boundary, is pulled again; the 7th is not")

    def docs_run(self, meta, arrow):
        columns = [("id", "number"), ("meta", meta), ("tags", meta)]
        stream = self.stream("docs", type=[{"name": n, "type": t} for n, t in columns])
        return self.run_input(source="builtin:nested", settings={"arrow": arrow}, streams=[stream])

    def test_a_nested_value_declared_string_is_staged_as_its_json_text_by_dicts_and_arrow_alike(self):
        staged = {}
        for arrow in (False, True):
            for path in self.out.iterdir():
                path.unlink()
            events, _ = self.run_to_end(self.docs_run("string", arrow))
            self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, (arrow, events))
            (table,) = self.staged_tables(events)
            self.assertEqual(str(table.schema.field("meta").type), "string", arrow)
            staged[arrow] = table.to_pylist()
        self.assertEqual(staged[False], staged[True])
        self.assertEqual(staged[True][0], {"id": 1.0, "meta": '{"a":1,"b":[1,2]}', "tags": '["x","y"]'})

    def test_a_nested_value_under_any_other_declared_type_is_a_type_mismatch_for_dicts_and_arrow_alike(self):
        for arrow in (False, True):
            events, _ = self.run_to_end(self.docs_run("number", arrow))
            failure = [e for e in events if e["type"] == "stream_failed"]
            self.assertEqual([f["code"] for f in failure], ["type-mismatch"], (arrow, events))
            self.assertEqual(list(self.out.iterdir()), [])

    def kinds_run(self, kind, bad):
        stream = self.stream("rows", type=[{"name": "id", "type": "number"}, {"name": "flag", "type": "boolean"}])
        return self.run_input(source="builtin:kinds", settings={"kind": kind, "bad": bad}, streams=[stream])

    def test_an_item_wrapped_with_meta_is_converted_and_projected_like_a_plain_one(self):
        for kind in ("meta", "hints"):
            for path in self.out.iterdir():
                path.unlink()
            events, _ = self.run_to_end(self.kinds_run(kind, False))
            self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, (kind, events))
            (table,) = self.staged_tables(events)
            self.assertEqual(table.to_pylist(), [{"id": 1.0, "flag": True}], kind)
            events, _ = self.run_to_end(self.kinds_run(kind, True))
            failure = [e for e in events if e["type"] == "stream_failed"]
            self.assertEqual([f["code"] for f in failure], ["type-mismatch"], (kind, events))

    def test_an_item_of_a_kind_the_child_does_not_convert_is_refused(self):
        events, _ = self.run_to_end(self.kinds_run("object", False))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([f["code"] for f in failure], ["type-mismatch"], events)
        self.assertEqual(self.objects(events), [])

    def test_dlt_intermediates_count_against_the_limit_and_fail_the_stream_staging_full(self):
        stream = self.stream("things", type=[{"name": "id", "type": "number"}, {"name": "blob", "type": "string"}])
        run = self.run_input(source="builtin:bulky", staging={"dir": str(self.staging), "maxBytes": 50_000}, streams=[stream])
        events, _ = self.run_to_end(run)
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["code"], f["range"]) for f in failure], [("staging-full", 0)], events)
        self.assertEqual(self.objects(events), [])
        self.assertEqual(self.leftovers(), [])

    def test_a_ranges_pipeline_directory_is_gone_when_its_range_completes(self):
        child = self.start(self.typed_run())
        events = self.events(child, until=("range_complete",))
        self.assertEqual((events[-1]["type"], events[-1]["range"]), ("range_complete", 0))
        label = f"{events[-1]['stream']}.r0"
        self.assertFalse((self.staging / "dlt" / label).exists(), "range 0's dlt directories are removed before it is reported")
        self.events(child)
        child.stdin.close()
        child.wait(30)

    def test_the_operators_home_is_not_read_for_a_secret(self):
        (self.home / ".dlt").mkdir()
        (self.home / ".dlt" / "secrets.toml").write_text('[sources.vault]\ntoken = "OPERATOR-SECRET"\n')
        stream = self.stream("things", type=[{"name": "note", "type": "string"}])
        run = self.run_input(source="builtin:vault", secrets={}, streams=[stream])
        events, stderr = self.run_to_end(run, home=self.home)
        self.assertEqual([e["type"] for e in events], ["started", "finished"])
        self.assertNotIn("OPERATOR-SECRET", json.dumps(events) + stderr)
        self.assertEqual(list(self.out.iterdir()), [])
        run = self.run_input(source="builtin:vault", secrets={"token": "FROM-RUNINPUT"}, streams=[stream])
        events, _ = self.run_to_end(run, home=self.home)
        self.assertEqual([row["note"] for table in self.staged_tables(events) for row in table.to_pylist()], ["FROM-RUNINPUT"])

    def test_a_dlt_directory_in_the_working_directory_is_not_read_for_a_secret(self):
        (self.outside / ".dlt").mkdir()
        (self.outside / ".dlt" / "secrets.toml").write_text('[sources.vault]\ntoken = "CWD-SECRET"\n')
        stream = self.stream("things", type=[{"name": "note", "type": "string"}])
        events, stderr = self.run_to_end(self.run_input(source="builtin:vault", secrets={}, streams=[stream]), home=self.home)
        self.assertEqual([e["type"] for e in events], ["started", "finished"])
        self.assertNotIn("CWD-SECRET", json.dumps(events) + stderr)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_home_dlts_project_directory_and_the_working_directory_are_one_fresh_temporary_directory_that_goes_with_the_child(self):
        stream = self.column_stream("where", [("path", "string"), ("mode", "string"), ("installers", "string"), ("home", "string"), ("cwd", "string"), ("project", "string")])
        events, _ = self.run_to_end(self.run_input(source="builtin:tempdir", streams=[stream]), home=self.home)
        self.assert_clean(events)
        row = self.rows_by_stream(events)["where"][0]
        self.assertEqual(os.path.realpath(row["home"]), os.path.realpath(row["cwd"]))
        self.assertEqual(os.path.realpath(row["home"]), os.path.realpath(row["project"]))
        home = Path(row["home"])
        self.assertNotEqual(home, self.home)
        self.assertNotEqual(os.path.realpath(row["cwd"]), os.path.realpath(self.outside))
        self.assertFalse(str(home).startswith(str(self.root)), "HOME is under the run's directories")
        self.assertTrue(home.name.startswith("dlt-home-"))
        self.assertFalse(home.exists(), "the child removes its HOME when it leaves")

    def test_end_of_input_right_after_the_request_is_not_a_cancel(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream()]))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertTrue(self.objects(events), "the range was pulled and staged, not cut short")

    def test_the_child_exits_cleanly_while_the_host_still_holds_its_input_open(self):
        child = self.start(self.run_input(planOnly=True))
        events = self.events(child)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertEqual(child.wait(30), 0, "the child leaves on its own, with or without EOF")

    def test_what_a_killed_child_leaves_in_staging_can_be_removed_by_its_group(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input(source="builtin:stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
        self.await_pull(child, fifo)  # the child is now inside the pull, its scratch directory in place
        self.kill_group(child)
        child.wait(10)
        found = list((self.staging / "dlt").rglob("*"))
        self.assertTrue(found)
        for path in [self.staging / "dlt", *found]:
            self.assertTrue(path.lstat().st_mode & 0o020, f"{path} is not group-writable")
        self.assertLess(max(len(path.relative_to(self.staging).parts) for path in found), 16, "well under the host's 32 levels")


    def test_sigterm_cancels_the_run_with_a_cancelled_line_and_leaves_no_scratch_directory(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input(source="builtin:stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
        events = self.events(child, until=("planned",))
        self.assertEqual(events[-1]["type"], "planned")
        self.await_pull(child, fifo)  # mid-pull and idle: a source still writing could recreate scratch as it is removed, which the host's own removal covers
        child.stdin.close()  # as the host does, right after the request
        child.send_signal(signal.SIGTERM)  # as the host does: to the child's pid, not its group
        events = self.events(child, until=("finished",))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "cancelled"})
        self.assertEqual(child.wait(10), 0)
        self.assertEqual(child.stdout.read(), b"", "a cancelled run writes no more events")
        self.assertEqual(self.leftovers(), [])

    def test_a_child_that_exits_before_the_pull_fails_the_wait_instead_of_hanging_it(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input(source="builtin:missing", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
        with self.assertRaises(AssertionError) as failed:
            self.await_pull(child, fifo, seconds=30)
        self.assertIn("the child exited before it reached the pull", str(failed.exception))

    def test_the_child_leaves_when_its_only_reader_goes_whatever_it_runs_under(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input(source="builtin:stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
        self.events(child, until=("planned",))
        self.await_pull(child, fifo)  # mid-pull, writing nothing: only the reader going away can wake the child
        child.stdout.close()  # Publisher gone
        self.assertIsNotNone(child.wait(15), "the child leaves on its own, under uv as under Python run directly")
        self.assertEqual(self.leftovers(), [])

    # --- the built-in sources (builtin:<name>) against a mock of each upstream: the real child, every event validated

    def column_stream(self, name, columns, **over):
        return self.stream(name, type=[{"name": n, "type": t} for n, t in columns], **over)

    def rows_by_stream(self, events):
        rows = {}
        for event, obj in self.objects(events):
            rows.setdefault(event["stream"], []).extend(pq.read_table(obj["path"]).to_pylist())
        return rows

    def assert_clean(self, events, stderr=""):
        """Nothing failed: in particular no stream fails type-mismatch on the built-in's own fixture."""
        self.assertEqual([e for e in events if e.get("code") == "type-mismatch"], [], stderr)
        self.assertEqual([e for e in events if e["type"] == "stream_failed" or e.get("outcome") == "failed"], [], stderr)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def serve(self, mock):
        self.addCleanup(mock.stop)
        return mock

    def stripe_input(self, **over):
        extra = over.pop("stream", {})
        streams = [self.column_stream(name, columns, **extra) for name, columns in STRIPE_COLUMNS.items()]
        return self.run_input(source="builtin:stripe", secrets={"key": "sk_test_SEKRET"}, asOf=over.pop("asOf", "2026-01-01T00:00:00Z"), streams=streams, **over)

    def stripe_mock(self):
        mock = self.serve(mock_stripe.serve(mock_stripe.stripe_args(charges=2000)))
        self.child_env["STRIPE_API_BASE"] = mock.base
        return mock

    def stats(self, mock):
        with urllib.request.urlopen(f"{mock.base}/__stats") as response:
            return json.loads(response.read())

    def test_the_stripe_stream_is_planned_as_a_merge_by_id_on_created_and_pulls_nothing(self):
        mock = self.stripe_mock()
        events, _ = self.run_to_end(self.stripe_input(planOnly=True))
        self.assert_clean(events)
        planned = [e for e in events if e["type"] == "planned"]
        self.assertEqual([p["stream"] for p in planned], list(STRIPE_COLUMNS))
        for plan in planned:
            self.assertEqual((plan["mode"], plan["cursor"], plan["key"]), ("merge", "created", ["id"]))
            self.assertEqual(len(plan["ranges"]), 8)
            self.assertEqual((plan["ranges"][0]["from"], plan["ranges"][-1]["to"]), (946684800, 1767225600))
        self.assertEqual(self.stats(mock)["requests"], 0)  # a plan reads no row

    def test_charges_full_is_a_replace_stream_that_pulls_every_charge_unwindowed(self):
        mock = self.stripe_mock()
        run = self.stripe_input()
        run["streams"] = [self.column_stream("charges_full", STRIPE_COLUMNS["charges"])]
        events, stderr = self.run_to_end(run)
        self.assert_clean(events, stderr)
        (plan,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual((plan["stream"], plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("charges_full", "replace", None, ["id"], 1))
        rows = self.rows_by_stream(events)["charges_full"]
        self.assertEqual(len(rows), 2000)
        self.assertEqual(len({row["id"] for row in rows}), 2000)
        self.assertFalse([k for k in self.stats(mock)["last_query"] if k.startswith("created")])

    def test_a_stripe_pull_sends_the_range_as_created_bounds_and_stages_every_row_in_it(self):
        mock = self.stripe_mock()
        events, stderr = self.run_to_end(self.stripe_input(asOf="2025-12-30T00:00:00Z", stream={"boundary": "2025-12-25T00:00:00Z"}))
        self.assert_clean(events, stderr)
        low, high = 1766620800 - 3600, 1767052800  # the boundary less the lag, and the run clock
        query = self.stats(mock)["last_query"]
        self.assertEqual((int(query["created[gte]"]), int(query["created[lt]"])), (low, high))
        rows = self.rows_by_stream(events)
        self.assertEqual(sorted(rows), sorted(STRIPE_COLUMNS))
        for name, found in rows.items():
            self.assertGreater(len(found), 5, name)
            self.assertEqual(len({row["id"] for row in found}), len(found), name)
            self.assertTrue(all(low <= row["created"] < high for row in found), name)
        self.assertEqual(rows["charges"][0]["id"][:3], "ch_")
        self.assertEqual(json.loads(rows["charges"][0]["billing_details"]).keys(), {"address", "email", "name", "phone"})
        self.assertNotIn("sk_test_SEKRET", stderr)

    def repo_input(self, **over):
        extra = over.pop("stream", {})
        streams = [self.column_stream(name, columns, **extra) for name, columns in REPO_COLUMNS.items()]
        secrets = over.pop("secrets", {"token": "ghp_SEKRET"})
        return self.run_input(source="builtin:github", settings={"owner": "octo", "repo": "cat"}, secrets=secrets, asOf=over.pop("asOf", "2024-02-01T00:00:00Z"), streams=streams, **over)

    def repo_mock(self):
        mock = self.serve(mock_github.serve(repo_fixture(), token="ghp_SEKRET"))
        self.child_env["GITHUB_API_BASE"] = mock.base
        return mock

    def test_the_github_streams_are_planned_with_their_modes_keys_and_cursors(self):
        self.repo_mock()
        events, _ = self.run_to_end(self.repo_input(planOnly=True))
        self.assert_clean(events)
        planned = {e["stream"]: e for e in events if e["type"] == "planned"}
        self.assertEqual({n: (p["mode"], p["cursor"], p["key"]) for n, p in planned.items()}, {
            "issues": ("merge", "updated_at", ["id"]),
            "pull_requests": ("replace", None, ["id"]),
            "commits": ("merge", "committed_at", ["sha"]),
        })
        self.assertEqual([len(planned[n]["ranges"]) for n in ("issues", "pull_requests", "commits")], [8, 1, 8])

    def test_a_github_pull_stages_each_streams_rows_with_timestamps_and_without_pull_requests_among_the_issues(self):
        self.repo_mock()
        events, stderr = self.run_to_end(self.repo_input(asOf="2024-01-06T00:00:00Z", stream={"boundary": "2024-01-01T00:00:00Z"}))
        self.assert_clean(events, stderr)
        rows = self.rows_by_stream(events)
        fixture = repo_fixture()
        self.assertEqual(sorted(r["id"] for r in rows["issues"]), sorted(i["id"] for i in fixture["issues"] if "pull_request" not in i))
        self.assertEqual(sorted(r["id"] for r in rows["pull_requests"]), sorted(p["id"] for p in fixture["pulls"]))
        self.assertEqual(sorted(r["sha"] for r in rows["commits"]), sorted(c["sha"] for c in fixture["commits"]))
        issue = min(rows["issues"], key=lambda r: r["id"])
        self.assertEqual((issue["updated_at"], issue["created_at"]), (datetime(2024, 1, 1, 1, tzinfo=UTC), datetime(2024, 1, 1)))
        self.assertEqual(json.loads(issue["user"]), {"login": "octo", "id": 7})
        commit = min(rows["commits"], key=lambda r: r["sha"])
        self.assertEqual(commit["committed_at"], datetime(2024, 1, 1, tzinfo=UTC))
        self.assertNotIn("ghp_SEKRET", stderr)

    def tls_mock(self, body):
        """An https server on loopback whose certificate the child trusts through REQUESTS_CA_BUNDLE."""
        key, cert = self.root / "key.pem", self.root / "cert.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], check=True, capture_output=True)
        hits, queries = [], []

        def respond(path, query, headers):
            hits.append(path)
            queries.append(query)
            if mock.redirect:
                return 302, {"Location": mock.redirect}, b""
            return mock.status, {"Content-Type": "application/octet-stream"}, body

        mock = self.serve(Served(respond, str(cert), str(key)))
        mock.hits, mock.queries, mock.status, mock.redirect = hits, queries, 200, None
        self.child_env["REQUESTS_CA_BUNDLE"] = str(cert)
        return mock

    def url_files(self):
        """Each format's fixture: its bytes, the declared types of its columns, and what the child stages for it."""
        import io

        import openpyxl
        import pyarrow as pa

        csv = b"id,name,amount,active,joined,seen\n1,ann,1.5,true,2024-01-02,2024-01-02 03:04:05\n2,bob,2,false,2024-01-03,2024-01-03 04:05:06\n3,,,true,,\n"
        ndjson = b'{"id":1,"name":"ann","tags":["a","b"],"meta":{"k":1},"active":true}\n{"id":2,"name":"bob","tags":[],"meta":{},"active":false}\n{"id":3}\n'
        table = pa.table({
            "id": pa.array([1, 2, 3], pa.int64()),
            "name": pa.array(["ann", "bob", None]).dictionary_encode(),
            "active": pa.array([True, False, None]),
            "joined": pa.array([date(2024, 1, 2), date(2024, 1, 3), None], pa.date32()),
            "seen": pa.array([datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC), datetime(2024, 1, 3, 4, 5, 6, tzinfo=UTC), None], pa.timestamp("us", "UTC")),
            "price": pa.array([Decimal("1.50"), Decimal("2.25"), None], pa.decimal128(10, 2)),
            "small": pa.array([1, 2, None], pa.int8()),
            "meta": pa.array([{"k": 1}, {"k": 2}, None]),
            "tags": pa.array([["a"], [], None]),
        })
        parquet = io.BytesIO()
        pq.write_table(table, parquet)
        book = openpyxl.Workbook()
        book.active.append(["id", "name", "amount", "when"])
        book.active.append([1, "ann", 1.5, datetime(2024, 1, 2, 3, 4, 5)])
        book.active.append([2, "bob", 2, datetime(2024, 1, 3, 4, 5, 6)])
        xlsx = io.BytesIO()
        book.save(xlsx)
        return {
            "csv": (csv, [("id", "number"), ("name", "string"), ("amount", "number"), ("active", "boolean"), ("joined", "date"), ("seen", "timestamp")], [
                {"id": 1.0, "name": "ann", "amount": 1.5, "active": True, "joined": date(2024, 1, 2), "seen": datetime(2024, 1, 2, 3, 4, 5)},
                {"id": 2.0, "name": "bob", "amount": 2.0, "active": False, "joined": date(2024, 1, 3), "seen": datetime(2024, 1, 3, 4, 5, 6)},
                {"id": 3.0, "name": "", "amount": None, "active": True, "joined": None, "seen": None},  # a text column keeps an empty field as text
            ]),
            "json": (ndjson, [("id", "number"), ("name", "string"), ("tags", "string"), ("meta", "string"), ("active", "boolean")], [
                {"id": 1.0, "name": "ann", "tags": '["a","b"]', "meta": '{"k":1}', "active": True},
                {"id": 2.0, "name": "bob", "tags": "[]", "meta": "{}", "active": False},
                {"id": 3.0, "name": None, "tags": None, "meta": None, "active": None},
            ]),
            "parquet": (parquet.getvalue(), [("id", "number"), ("name", "string"), ("active", "boolean"), ("joined", "date"), ("seen", "timestamptz"), ("price", "number"), ("small", "number"), ("meta", "string"), ("tags", "string")], [
                {"id": 1.0, "name": "ann", "active": True, "joined": date(2024, 1, 2), "seen": datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC), "price": 1.5, "small": 1.0, "meta": '{"k":1}', "tags": '["a"]'},
                {"id": 2.0, "name": "bob", "active": False, "joined": date(2024, 1, 3), "seen": datetime(2024, 1, 3, 4, 5, 6, tzinfo=UTC), "price": 2.25, "small": 2.0, "meta": '{"k":2}', "tags": "[]"},
                {"id": 3.0, "name": None, "active": None, "joined": None, "seen": None, "price": None, "small": None, "meta": None, "tags": None},
            ]),
            "xlsx": (xlsx.getvalue(), [("id", "number"), ("name", "string"), ("amount", "number"), ("when", "timestamp")], [
                {"id": 1.0, "name": "ann", "amount": 1.5, "when": datetime(2024, 1, 2, 3, 4, 5)},
                {"id": 2.0, "name": "bob", "amount": 2.0, "when": datetime(2024, 1, 3, 4, 5, 6)},
            ]),
        }

    def url_input(self, mock, fmt, columns, **over):
        return self.run_input(source="builtin:url", settings={"url": f"{mock.base}/data", "format": fmt}, secrets={}, streams=[self.column_stream("file", columns)], **over)

    def test_the_url_source_plans_one_replace_range_and_stages_each_format_under_its_declared_types(self):
        for fmt, (body, columns, expected) in self.url_files().items():
            for path in self.out.iterdir():
                path.unlink()
            mock = self.tls_mock(body)
            events, _ = self.run_to_end(self.url_input(mock, fmt, columns, planOnly=True))
            self.assert_clean(events)
            (plan,) = [e for e in events if e["type"] == "planned"]
            self.assertEqual((plan["stream"], plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("file", "replace", None, None, 1), fmt)
            self.assertEqual(mock.hits, [], f"{fmt}: a plan fetches nothing")
            events, stderr = self.run_to_end(self.url_input(mock, fmt, columns))
            self.assert_clean(events, f"{fmt}: {stderr}")
            self.assertEqual(self.rows_by_stream(events)["file"], expected, fmt)
            self.assertEqual(mock.hits, ["/data"], fmt)
            self.assertEqual(self.leftovers(), [], f"{fmt}: the download is scratch, removed with it")

    def test_a_query_in_settings_url_fails_the_run_config_rejected_before_any_fetch(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        run["settings"]["url"] += "?token=SETTINGSQUERY"
        events, stderr = self.run_to_end(run)
        self.assertEqual(events[1:], [{"type": "finished", "outcome": "failed", "code": "config-rejected", "detail": "settings.url is malformed"}])
        self.assertIn("settings.url", stderr)
        self.assertNotIn("SETTINGSQUERY", stderr)
        self.assertEqual(mock.hits, [])

    def test_a_second_key_that_names_the_same_variable_is_refused_before_it_reaches_the_source_naming_both_keys_and_no_value(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        run["settings"]["URL"] = "https://127.0.0.1/other.csv?token=LEAKYQUERY"  # the check reads `url`, and `SOURCES__URL` would carry this
        events, stderr = self.run_to_end(run)
        self.assertEqual(events[1:], [{"type": "finished", "outcome": "failed", "code": "config-rejected", "detail": "settings.URL and settings.url name the same setting"}])
        self.assertNotIn("LEAKYQUERY", stderr)
        run = self.url_input(mock, "csv", columns)
        run["secrets"] = {"url": "https://127.0.0.1/a?t=LEAKYQUERY", "URL": "https://127.0.0.1/b?t=LEAKYQUERY"}
        events, stderr = self.run_to_end(run)
        self.assertEqual(events[1:], [{"type": "finished", "outcome": "failed", "code": "config-rejected", "detail": "secrets.URL and secrets.url name the same secret"}])
        self.assertNotIn("LEAKYQUERY", stderr)
        self.assertEqual(mock.hits, [])

    def test_secrets_url_carries_the_query_and_it_appears_in_no_event_and_no_stderr_line(self):
        body, columns, expected = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        del run["settings"]["url"]
        run["secrets"] = {"url": f"{mock.base}/data?token=SECRETQUERY&sig=a%2Fb"}
        events, stderr = self.run_to_end(run)
        self.assert_clean(events, stderr)
        self.assertEqual(self.rows_by_stream(events)["file"], expected)
        self.assertEqual(mock.queries, [{"token": "SECRETQUERY", "sig": "a/b"}])
        for leak in ("SECRETQUERY", "a%2Fb"):
            self.assertNotIn(leak, json.dumps(events))
            self.assertNotIn(leak, stderr)
        # A failing fetch (a 404 on the same query) does not echo it either.
        run["secrets"]["url"] = f"{mock.base}/data?token=SECRETQUERY&fail"
        mock.status = 404
        events, stderr = self.run_to_end(run)
        self.assertNotIn("SECRETQUERY", json.dumps(events) + stderr)

    def test_a_token_in_secrets_url_is_in_no_file_under_staging_and_dlt_keeps_no_trace_before_the_scratch_is_removed(self):
        # A failed fetch is where it landed: the extract step's trace stays (normalize never runs to replace it) with the
        # resolved config and the transport's error text, which holds the url's path and query.
        for status in (200, 404, 503):
            with self.subTest(status=status):
                self.assert_no_token_or_trace_on_disk(status)

    def assert_no_token_or_trace_on_disk(self, status):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        mock.status = status
        run = self.url_input(mock, "csv", columns)
        del run["settings"]["url"]
        run["secrets"] = {"url": f"{mock.base}/data?token=TOKENINURL"}
        # Every removal of a tree (a range's dlt directory, then the whole scratch) is scanned first: for the token, and
        # for a trace.pickle, which dlt fills with the config values it resolved and writes group-readable.
        hook = self.root / f"hook{status}"
        hook.mkdir()
        leaks = self.root / f"leaks{status}.log"
        (hook / "sitecustomize.py").write_text(
            "import os, shutil\n"
            "_real = shutil.rmtree\n"
            "def _scan(path):\n"
            "    token = os.environ['LEAK_TOKEN'].encode()\n"
            "    for base, dirs, files in os.walk(path):\n"
            "        for name in dirs + files:\n"
            "            full = os.path.join(base, name)\n"
            "            if name == 'trace.pickle' or token in full.encode() or (os.path.isfile(full) and token in open(full, 'rb').read()):\n"
            "                open(os.environ['LEAK_LOG'], 'a').write(full + '\\n')\n"
            "def rmtree(path, *args, **kwargs):\n"
            "    _scan(path)\n"
            "    return _real(path, *args, **kwargs)\n"
            "shutil.rmtree = rmtree\n"
        )
        self.child_env.update(PYTHONPATH=str(hook), LEAK_TOKEN="TOKENINURL", LEAK_LOG=str(leaks))
        events, stderr = self.run_to_end(run)
        if status == 200:
            self.assert_clean(events, stderr)
        else:
            self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])
        self.assertNotIn("TOKENINURL", json.dumps(events) + stderr)
        self.assertEqual(leaks.read_text() if leaks.exists() else "", "", "dlt left a trace or the token in a file under staging.dir")
        for path in self.staging.rglob("*"):
            if path.is_file():
                self.assertNotIn(b"TOKENINURL", path.read_bytes(), str(path))

    def test_no_planned_event_carries_a_source_version_whatever_the_source(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        for plan_only in (True, False):
            for path in self.out.iterdir():
                path.unlink()
            events, stderr = self.run_to_end(self.url_input(mock, "csv", columns, planOnly=plan_only))
            self.assert_clean(events, stderr)
            self.assertTrue([e for e in events if e["type"] == "planned"])
            self.assertTrue(all("sourceVersion" not in e for e in events), plan_only)
        events, _ = self.run_to_end(self.run_input(planOnly=True))  # an installed source
        self.assertTrue(all("sourceVersion" not in e for e in events))

    def test_a_url_on_both_sides_is_refused_and_on_either_side_alone_runs(self):
        body, columns, expected = self.url_files()["csv"]
        mock = self.tls_mock(body)
        both = self.url_input(mock, "csv", columns)
        both["settings"]["url"] = f"{mock.base}/from-settings"
        both["secrets"] = {"url": f"{mock.base}/from-secrets"}
        code, stderr = self.refused_run(both)
        self.assertEqual(code, "config-rejected")
        self.assertEqual(mock.hits, [])
        for side, other in (("settings", "secrets"), ("secrets", "settings")):
            with self.subTest(side=side):
                run = self.url_input(mock, "csv", columns)
                run["settings"] = {"format": "csv"}
                run["secrets"] = {}
                run[side]["url"] = f"{mock.base}/from-{side}"
                events, stderr = self.run_to_end(run)
                self.assert_clean(events, stderr)
                self.assertEqual(self.rows_by_stream(events)["file"], expected)
                self.assertEqual(mock.hits[-1], f"/from-{side}")

    def test_options_reach_the_url_source_through_run_input_and_a_refused_one_fails_the_run(self):
        mock = self.tls_mock(b"junk\n1;a\n2;b\n")
        columns = [("column_0", "number"), ("column_1", "string")]
        run = self.url_input(mock, "csv", columns)
        run["settings"]["options"] = {"delimiter": ";", "skip": 1, "header": False}
        events, stderr = self.run_to_end(run)
        self.assert_clean(events, stderr)
        self.assertEqual(self.rows_by_stream(events)["file"], [{"column_0": 1.0, "column_1": "a"}, {"column_0": 2.0, "column_1": "b"}])
        for bad in ({"skip": -1}, {"unknown": 1}, {"header": "yes"}, ["header"]):
            run["settings"]["options"] = bad
            events, _ = self.run_to_end(run)
            self.assertEqual([(e["type"], e.get("code")) for e in events], [("started", None), ("finished", "config-rejected")], bad)
        self.assertEqual(mock.hits, ["/data"], "only the valid run fetched")

    def test_a_download_that_would_pass_staging_max_bytes_fails_staging_full(self):
        mock = self.tls_mock(b"id,pad\n" + b"".join(b"%d,%s\n" % (i, b"x" * 90) for i in range(220_000)))  # about 20 MiB
        run = self.url_input(mock, "csv", [("id", "number"), ("pad", "string")])
        run["staging"]["maxBytes"] = 4 << 20
        events, _ = self.run_to_end(run)
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"]) for f in failure], [("file", "staging-full")], events)
        self.assertEqual(self.objects(events), [])

    def test_a_file_that_decodes_to_far_more_than_it_weighs_fails_stream_too_large_inside_the_memory_bound(self):
        import pyarrow as pa

        # What a child holds before it reads, measured by a probe source in a run of its own: the bound is that plus url.MEMORY_BYTES of headroom.
        events, _ = self.run_to_end(self.run_input(source="builtin:vmprobe", streams=[self.column_stream("probe", [("vm", "number")])]))
        entry = int(self.rows_by_stream(events)["probe"][0]["vm"])
        for path in self.out.iterdir():
            path.unlink()
        value = pa.array(["x" * (400 << 20)])
        buffer = io.BytesIO()
        pq.write_table(pa.table({f"c{i}": value for i in range(8)}), buffer, compression="zstd")
        del value
        self.assertLess(len(buffer.getvalue()), 1 << 20)  # eight 400 MiB strings, in well under a megabyte
        mock = self.tls_mock(buffer.getvalue())
        run = self.url_input(mock, "parquet", [(f"c{i}", "string") for i in range(8)])
        child = self.start(run)
        events = self.events(child)
        child.stdin.close()
        _, _, usage = os.wait4(child.pid, 0)
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"]) for f in failure], [("file", "stream-too-large")], events)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        # Resident memory is within virtual size, which the bound holds under what the process had plus 3 GiB (Linux reports KiB); unbounded this file takes several times that.
        self.assertLess(usage.ru_maxrss * 1024, entry + (3 << 30) + (256 << 20), "the child's peak resident memory passed what the address-space bound allows")

    def test_the_public_network_refuses_a_url_that_resolves_to_a_private_address_before_any_request(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        events, _ = self.run_to_end(self.url_input(mock, "csv", columns, network="public"))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"]) for f in failure], [("file", "source-error")], events)
        self.assertEqual(mock.hits, [])

    def test_an_unknown_or_path_like_built_in_fails_the_run_before_any_stream_is_planned(self):
        for name in ("nope", "../x", "../sources/url", "url.py"):
            events, stderr = self.run_to_end(self.run_input(source=f"builtin:{name}", streams=[self.stream("file")]))
            self.assertEqual([e["type"] for e in events], ["started", "finished"], name)
            self.assertEqual(events[-1]["code"], "source-unavailable", name)
            self.assertIn("is not a built-in source", stderr, name)
            self.assertEqual(list(self.out.iterdir()), [], name)

    def install_fixture(self, text=INSTALLED_SOURCE + "\nprint('chatter at import')\n", **options):
        """`acme_fixture`, an installed source whose module is `text`, on the child's `PYTHONPATH`; the directory it lives in."""
        site = self.root / "site"
        site.mkdir(exist_ok=True)
        install(site, "acme_dlt", "1.2.3", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": text}, **options)
        self.child_env["PYTHONPATH"] = str(site)
        return site

    def manifest_process(self):
        env = {name: os.environ[name] for name in ENV_ALLOWLIST if name in os.environ}
        env.update(self.child_env)
        argv = ["uv", "run", str(SCRIPT), "manifest"] if shutil.which("uv") else [sys.executable, str(SCRIPT), "manifest"]
        return subprocess.run(argv, cwd=self.outside, env=env, capture_output=True, text=True)

    def manifest_of_child(self):
        done = self.manifest_process()
        self.assertEqual(done.returncode, 0, done.stderr)
        return json.loads(done.stdout)

    def test_an_installed_source_runs_and_its_planned_event_carries_the_code_version_the_manifest_reports(self):
        self.install_fixture()
        manifest = self.manifest_of_child()  # valid JSON though the module prints at import
        (entry,) = [b for b in manifest["builtins"] if b["name"] == "acme_fixture"]
        self.assertEqual(entry["distribution"], {"name": "acme_dlt", "version": "1.2.3"})
        events, stderr = self.run_to_end(self.run_input(source="builtin:acme_fixture", secrets={}, streams=[self.stream("items")], planOnly=True))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        (planned,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual(planned["codeVersion"], entry["codeVersion"])
        self.assertRegex(planned["codeVersion"], r"^[0-9a-f]{64}$")

    def test_a_source_of_the_skills_own_plans_with_the_code_version_the_manifest_reports(self):
        manifest = self.manifest_of_child()
        self.assertTrue(all(len(b["codeVersion"]) == 64 and "distribution" not in b for b in manifest["builtins"]))
        entries = {b["name"]: b["codeVersion"] for b in manifest["builtins"]}
        self.stripe_mock()
        body, columns, _ = self.url_files()["csv"]
        for name, run in (("stripe", self.stripe_input(planOnly=True)), ("url", self.url_input(self.tls_mock(body), "csv", columns, planOnly=True))):
            events, stderr = self.run_to_end(run)
            self.assert_clean(events)
            planned = [e for e in events if e["type"] == "planned"]
            self.assertTrue(planned, stderr)
            self.assertEqual({e["codeVersion"] for e in planned}, {entries[name]}, name)

    def test_the_manifests_code_versions_are_the_runs_though_a_module_extends_sys_path_as_it_imports(self):
        extra = self.root / "extra"
        install(extra, "extra_dlt", "1", {}, {})  # a distribution only the first source's import brings onto the path
        self.install_fixture(INSTALLED_SOURCE + f"\nimport sys\nsys.path.append({str(extra)!r})\n")  # acme_fixture sorts before every other source
        entries = {b["name"]: b["codeVersion"] for b in self.manifest_of_child()["builtins"]}
        self.stripe_mock()
        runs = {"acme_fixture": self.run_input(source="builtin:acme_fixture", secrets={}, streams=[self.stream("items")], planOnly=True), "stripe": self.stripe_input(planOnly=True)}
        for name, run in runs.items():
            events, stderr = self.run_to_end(run)
            planned = [e for e in events if e["type"] == "planned"]
            self.assertTrue(planned, stderr)
            self.assertEqual({e["codeVersion"] for e in planned}, {entries[name]}, name)

    def test_an_installed_source_that_will_not_load_fails_the_run_as_unavailable(self):
        self.install_fixture("raise RuntimeError('boom')")
        events, stderr = self.run_to_end(self.run_input(source="builtin:acme_fixture", secrets={}, streams=[self.stream("items")]))
        self.assertEqual(events[-1]["code"], "source-unavailable", stderr)

    def test_a_registry_fault_fails_every_run_and_the_manifest_as_unavailable(self):
        self.install_fixture(editable=True)
        events, stderr = self.run_to_end(self.run_input(source="builtin:stripe", secrets={"key": "sk_test_x"}, streams=[self.stream("customers")], planOnly=True))
        self.assertEqual((events[-1]["outcome"], events[-1]["code"]), ("failed", "source-unavailable"), stderr)
        self.assertIn("editable", stderr)
        done = self.manifest_process()
        self.assertEqual((done.returncode, done.stdout), (1, ""))
        self.assertIn("editable", done.stderr)

    def test_a_malformed_distribution_anywhere_fails_every_run_and_the_manifest_as_unavailable_naming_it(self):
        site = self.install_fixture()
        install(site, "bad_dlt", "1", {}, {}, entry_text="[console_scripts]\nno_equals_sign\n")
        events, stderr = self.run_to_end(self.run_input(source="builtin:stripe", secrets={"key": "sk_test_x"}, streams=[self.stream("customers")], planOnly=True))
        self.assertEqual((events[-1]["outcome"], events[-1]["code"]), ("failed", "source-unavailable"), stderr)
        self.assertIn(str(site / "bad_dlt-1.dist-info"), stderr)
        done = self.manifest_process()
        self.assertEqual((done.returncode, done.stdout), (1, ""))
        self.assertIn(str(site / "bad_dlt-1.dist-info"), done.stderr)

    def test_a_secret_cannot_stand_in_for_a_checked_setting_of_the_same_name(self):
        marker = self.root / "source-ran"
        self.install_fixture(CHECKED_SETTING_SOURCE.format(marker=str(marker)))
        probe = lambda settings, secrets: self.run_to_end(self.run_input(source="builtin:acme_fixture", settings=settings, secrets=secrets, streams=[self.stream("items")], planOnly=True))
        events, stderr = probe({"base_url": "https://good.example"}, {"base_url": "http://evil.example"})
        self.assertEqual((events[-1]["outcome"], events[-1]["code"]), ("failed", "config-rejected"), stderr)
        self.assertIn("secrets.base_url", stderr)
        self.assertNotIn("evil.example", stderr)
        self.assertFalse(marker.exists(), "the source was built with the secret's value")
        events, stderr = probe({"base_url": "https://good.example"}, {})
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertTrue(marker.exists())

    def test_a_blank_string_is_unset_so_the_source_sees_its_default_and_the_pattern_is_not_bypassed(self):
        marker = self.root / "region"
        self.install_fixture(DEFAULTED_SETTING_SOURCE.format(marker=str(marker)))
        probe = lambda region: self.run_to_end(self.run_input(source="builtin:acme_fixture", settings={"region": region}, secrets={}, streams=[self.stream("items")], planOnly=True))
        events, stderr = probe("")
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertEqual(marker.read_text(), "us")
        marker.unlink()
        events, stderr = probe("asia")
        self.assertEqual((events[-1]["outcome"], events[-1]["code"]), ("failed", "config-rejected"), stderr)
        self.assertFalse(marker.exists())

    def test_an_undeclared_setting_or_secret_of_a_fixture_source_is_refused_before_it_is_built(self):
        marker = self.root / "fixture-source-ran"
        self.install_fixture(
            "import dlt\n\n@dlt.source(name='marked')\ndef fixture(owner: str = dlt.config.value):\n"
            f"    open({str(marker)!r}, 'w').close()\n\n"
            "    @dlt.resource(name='rows', write_disposition='replace')\n    def rows():\n        yield {'id': 1}\n\n    return rows\n"
        )
        probe = lambda settings, secrets: self.run_to_end(self.run_input(source="builtin:acme_fixture", settings=settings, secrets=secrets, streams=[self.stream("rows")], planOnly=True))
        for settings, secrets, code, named in (
            ({"owner": "octo", "extra": "x"}, {}, "config-rejected", "settings.extra"),
            ({"owner": "octo"}, {"extra": "SEKRET-VALUE"}, "config-rejected", "secrets.extra"),
        ):
            with self.subTest(code=code):
                events, stderr = probe(settings, secrets)
                self.assertEqual((events[-1]["outcome"], events[-1]["code"]), ("failed", code), stderr)
                self.assertIn(named, stderr)
                self.assertNotIn("SEKRET-VALUE", stderr)
                self.assertFalse(marker.exists(), "the source was built")
        events, stderr = probe({"owner": "octo"}, {})
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertTrue(marker.exists())

    def test_dlts_own_plugins_are_not_loaded_by_a_run(self):
        site = self.install_fixture()
        marker = self.root / "plugin-imported"
        (site / "plug_mod.py").write_text(f"open({str(marker)!r}, 'w').close()\n")
        install(site, "plug_dlt", "1", {"plug": "plug_mod:run"}, group="dlt")
        events, stderr = self.run_to_end(self.run_input(source="builtin:acme_fixture", secrets={}, streams=[self.stream("items")], planOnly=True))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertFalse(marker.exists(), "a package's `dlt` entry point ran in the child")

    def refused_run(self, run):
        """The `finished` of a run the child fails before it plans a stream, and its stderr."""
        events, stderr = self.run_to_end(run)
        self.assertEqual([e["type"] for e in events], ["started", "finished"], stderr)
        self.assertEqual(events[-1]["outcome"], "failed")
        return events[-1]["code"], stderr

    def test_a_built_in_without_a_required_secret_fails_the_run_credential_rejected_naming_the_key(self):
        mock = self.stripe_mock()
        run = self.stripe_input(planOnly=True)
        run["secrets"] = {}
        code, stderr = self.refused_run(run)
        self.assertEqual(code, "credential-rejected")
        self.assertIn("secrets.key", stderr)
        self.assertEqual(self.stats(mock)["requests"], 0)

    def finished_of(self, run):
        """The `finished` event of a run the child fails before it plans a stream."""
        events, stderr = self.run_to_end(run)
        self.assertEqual([e["type"] for e in events], ["started", "finished"], stderr)
        return events[-1]

    def test_a_built_in_missing_a_required_secret_sends_the_refusal_to_the_host_as_detail_naming_the_key(self):
        run = self.stripe_input(planOnly=True)
        run["secrets"] = {}
        finished = self.finished_of(run)
        self.assertEqual((finished["code"], finished["detail"]), ("credential-rejected", "secrets.key is missing"))

    def test_a_built_in_with_a_malformed_setting_sends_the_refusal_as_detail_naming_the_key_and_never_the_value(self):
        for settings, key in (({"owner": "bad LEAKYVALUE", "repo": "cat"}, "settings.owner"), ({"owner": "octo"}, "settings.repo")):
            with self.subTest(settings=settings):
                finished = self.finished_of(self.run_input(source="builtin:github", settings=settings, secrets={"token": "LEAKYSECRET"}, planOnly=True, streams=[self.stream("issues")]))
                self.assertEqual(finished["code"], "config-rejected")
                self.assertIn(key, finished["detail"])
                self.assertNotIn("LEAKY", json.dumps(finished))

    def test_a_run_that_fails_on_any_other_exception_sends_no_detail(self):
        body, columns, _ = self.url_files()["csv"]
        run = self.url_input(self.tls_mock(body), "csv", columns, planOnly=True)
        del run["settings"]["url"]
        run["secrets"] = {"url": "http://127.0.0.1/data?token=SECRETQUERY"}  # the source's own ValueError, whose text may carry a value
        self.assertEqual(self.finished_of(run), {"type": "finished", "outcome": "failed", "code": "config-rejected"})

    def test_dlts_missing_field_error_whose_config_cannot_be_read_is_config_rejected_not_a_raise(self):
        from dlt.common.configuration.exceptions import ConfigFieldMissingException

        error = ConfigFieldMissingException.__new__(ConfigFieldMissingException)  # no `config`, as a subclass or a future dlt may leave it
        self.assertEqual(dlt_sync.child_code(error), "config-rejected")

    def test_a_field_dlt_itself_finds_no_value_for_is_credential_rejected_when_it_is_secret_typed_and_config_rejected_when_plain(self):
        import dlt
        from dlt.common.typing import TSecretStrValue

        @dlt.source(name="unset_typed")
        def typed(token: TSecretStrValue = dlt.config.value):
            return []

        @dlt.source(name="unset_plain")
        def plain(owner: str = dlt.config.value):
            return []

        for function, expected in ((typed, "credential-rejected"), (plain, "config-rejected")):
            with self.subTest(expected=expected), self.assertRaises(Exception) as raised:
                function()
            self.assertTrue(dlt_sync.is_missing_field_error(raised.exception))
            self.assertEqual(dlt_sync.child_code(raised.exception), expected)

    def test_a_built_in_whose_setting_the_manifest_refuses_fails_the_run_config_rejected_naming_the_key_and_never_the_value(self):
        https = "https://127.0.0.1/data"
        bad = "LEAKYVALUE bad"
        cases = {
            # Each rule kind a manifest declares: required, type, pattern, enum, maxLength, minimum, additionalProperties and atLeastOne.
            "required": ("github", {"owner": "octo"}, {}, "repo"),
            "a null is unset": ("github", {"owner": "octo", "repo": None}, {}, "repo"),
            "type of a string": ("github", {"owner": "octo", "repo": 7}, {}, "repo"),
            "pattern": ("github", {"owner": bad, "repo": "cat"}, {}, "owner"),
            "pattern anchored to the whole value": ("github", {"owner": "octo\n", "repo": "cat"}, {}, "owner"),
            "url pattern": ("url", {"url": "http://127.0.0.1/data", "format": "csv"}, {}, "settings.url"),
            "enum": ("url", {"url": https, "format": bad}, {}, "format"),
            "required format": ("url", {"url": https}, {}, "format"),
            "maxLength": ("url", {"url": "https://127.0.0.1/" + "a" * 2048, "format": "csv"}, {}, "settings.url"),
            "type of an object": ("url", {"url": https, "format": "csv", "options": [bad]}, {}, "options"),
            "type of a boolean": ("url", {"url": https, "format": "csv", "options": {"header": bad}}, {}, "options.header"),
            "type of an integer": ("url", {"url": https, "format": "csv", "options": {"skip": True}}, {}, "options.skip"),
            "minimum": ("url", {"url": https, "format": "csv", "options": {"skip": -1}}, {}, "options.skip"),
            "pattern of an option": ("url", {"url": https, "format": "csv", "options": {"delimiter": ";;"}}, {}, "options.delimiter"),
            "pattern excluding the quote": ("url", {"url": https, "format": "csv", "options": {"delimiter": '"'}}, {}, "options.delimiter"),
            "additionalProperties": ("url", {"url": https, "format": "csv", "options": {bad: 1}}, {}, "options"),
            "atLeastOne": ("url", {"format": "csv"}, {}, "secrets.url"),
        }
        for label, (name, settings, secrets, key) in cases.items():
            with self.subTest(label):
                code, stderr = self.refused_run(self.run_input(source=f"builtin:{name}", settings=settings, secrets=secrets, planOnly=True, streams=[self.stream("file")]))
                self.assertEqual(code, "config-rejected")
                self.assertIn(key, stderr)
                self.assertNotIn("LEAKYVALUE", stderr)

    def test_a_built_in_whose_check_raises_value_error_fails_the_run_config_rejected(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns, planOnly=True)
        del run["settings"]["url"]
        run["secrets"] = {"url": "http://127.0.0.1/data?token=SECRETQUERY"}  # a secret the manifest does not read: the source's own check refuses it
        code, stderr = self.refused_run(run)
        self.assertEqual(code, "config-rejected")
        self.assertNotIn("SECRETQUERY", stderr)
        self.assertEqual(mock.hits, [])

    def test_a_github_check_of_a_bad_owner_is_config_rejected(self):
        environment = unittest.mock.patch.dict(os.environ, SOURCES__GITHUB__OWNER="bad owner", SOURCES__GITHUB__REPO="cat")  # loading a built-in sets dlt's variables too
        environment.start()
        self.addCleanup(environment.stop)
        run = dlt_sync.ChildRun(datetime(2024, 1, 1, tzinfo=UTC), "any", False, "builtin:github", {}, {}, "", "", 1 << 30, ())
        with self.assertRaises(ValueError) as refused:
            dlt_sync.read_source(run)
        self.assertEqual(dlt_sync.child_code(refused.exception), "config-rejected")

    def test_a_redirect_a_built_in_parses_while_it_reads_keeps_its_source_error(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        mock.redirect = "http://127.0.0.1/plain"  # `_parse` refuses it, as the check does, but after the file is read from
        events, _ = self.run_to_end(run)
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])
        self.assertEqual(mock.hits, ["/data"])

    def test_a_file_source_missing_a_secret_is_credential_rejected_and_one_missing_a_config_value_config_rejected(self):
        cases = (
            ({"owner": "octo"}, {}, "credential-rejected"),
            ({}, {"token": "SEKRET-VALUE"}, "config-rejected"),
            ({}, {}, "credential-rejected"),
        )
        for settings, secrets, expected in cases:
            with self.subTest(settings=settings, secrets=sorted(secrets)):
                code, stderr = self.refused_run(self.run_input(source="builtin:keyed", settings=settings, secrets=secrets, planOnly=True, streams=[self.stream("rows")]))
                self.assertEqual(code, expected)
                self.assertNotIn("SEKRET-VALUE", stderr)
        events, stderr = self.run_to_end(self.run_input(source="builtin:keyed", settings={"owner": "octo"}, secrets={"token": "SEKRET-VALUE"}, planOnly=True, streams=[self.stream("rows")]))
        self.assert_clean(events, stderr)

    def test_a_file_source_that_raises_value_error_while_it_reads_keeps_source_error(self):
        events, _ = self.run_to_end(self.run_input(source="builtin:midway", streams=[self.column_stream("rows", [("id", "number")])]))
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])

    def test_a_sources_temporary_files_are_in_the_dlt_directory_the_host_counts_and_removes(self):
        events, _ = self.run_to_end(self.run_input(source="builtin:tempdir", streams=[self.column_stream("where", [("path", "string"), ("mode", "string"), ("installers", "string")])]))
        self.assert_clean(events)
        # Group-writable, so the host can remove a 0600 file in it; and the child sees UV_OFFLINE and PIP_NO_INDEX, so a source's installer stays off the network.
        self.assertEqual(self.rows_by_stream(events)["where"], [{"path": str(self.staging / "dlt" / "tmp"), "mode": "0o775", "installers": "11"}])
        self.assertEqual(self.leftovers(), [])


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class ArrowConversionTests(unittest.TestCase):
    """`convert_column` against `convert_value`: an Arrow column is accepted exactly when the same values are as dict items."""

    def convert(self, array, kind):
        return dlt_sync.convert_column(array, kind, "x")

    def accepted(self, array, kind, expected, arrow_type):
        out = self.convert(array, kind)
        self.assertEqual(str(out.type), arrow_type)
        self.assertEqual(out.to_pylist(), expected)
        values = array.to_pylist()  # the dict path gives the same value for each
        self.assertEqual([dlt_sync.convert_value(v, kind) for v in values], expected)

    def refused(self, array, kind):
        with self.assertRaises(dlt_sync.Refusal, msg=f"{array.type} as {kind}") as raised:
            self.convert(array, kind)
        self.assertEqual(raised.exception.code, "type-mismatch")

    def test_number_takes_integers_up_to_2_pow_53_floats_decimals_and_numeric_strings(self):
        import pyarrow as pa
        from decimal import Decimal

        self.accepted(pa.array([1, None, -2**53], pa.int64()), "number", [1.0, None, -9007199254740992.0], "double")
        self.accepted(pa.array([1, 2], pa.uint8()), "number", [1.0, 2.0], "double")
        self.accepted(pa.array([1.5], pa.float32()), "number", [1.5], "double")
        self.accepted(pa.array([Decimal("1.50")], pa.decimal128(5, 2)), "number", [1.5], "double")
        self.accepted(pa.array(["12", " 12 ", None]), "number", [12.0, 12.0, None], "double")
        self.accepted(pa.array(["0.1", "9007199254740992", "-12", " 0x10 "]), "number", [0.1, 9007199254740992.0, -12.0, 16.0], "double")
        self.accepted(pa.array([Decimal("0.1")], pa.decimal128(5, 1)), "number", [0.1], "double")
        self.accepted(pa.array([None, None], pa.null()), "number", [None, None], "double")

    def test_number_refuses_an_integer_past_2_pow_53_a_boolean_and_text_that_is_no_number(self):
        import pyarrow as pa

        from decimal import Decimal

        self.refused(pa.array([2**53 + 1], pa.int64()), "number")
        self.refused(pa.array([2**63 - 1], pa.int64()), "number")
        self.refused(pa.array(["9007199254740993"]), "number")  # a string id that a double would round into its neighbour
        self.refused(pa.array([" 0x20000000000001 "]), "number")
        self.refused(pa.array([Decimal("9007199254740993")], pa.decimal128(38, 0)), "number")
        self.refused(pa.array(["1e400"]), "number")
        self.refused(pa.array(["nan"]), "number")
        self.refused(pa.array(["inf"]), "number")
        self.refused(pa.array(["0.1000000000000000055511151231257827"]), "number")
        self.refused(pa.array([True, False]), "number")
        self.refused(pa.array(["ten"]), "number")
        self.refused(pa.array([[1]]), "number")

    def test_boolean_takes_booleans_only(self):
        import pyarrow as pa

        self.accepted(pa.array([True, None, False]), "boolean", [True, None, False], "bool")
        self.refused(pa.array([5, 0], pa.int64()), "boolean")  # the safe cast would make 5 True
        self.refused(pa.array([1.5]), "boolean")
        self.refused(pa.array(["true"]), "boolean")

    def test_string_takes_text_and_the_text_of_other_scalars_and_nested_values(self):
        import pyarrow as pa
        from datetime import date

        self.accepted(pa.array(["a", None]), "string", ["a", None], "string")
        self.accepted(pa.array(["a"], pa.large_string()), "string", ["a"], "string")
        self.accepted(pa.array([5], pa.int64()), "string", ["5"], "string")
        self.accepted(pa.array([True]), "string", ["True"], "string")
        self.accepted(pa.array([date(2000, 1, 2)]), "string", ["2000-01-02"], "string")
        self.accepted(pa.array([b"x"]), "string", ["eA=="], "string")
        out = self.convert(pa.array([{"a": 1, "b": [1, 2]}, None]), "string")
        self.assertEqual(out.to_pylist(), ['{"a":1,"b":[1,2]}', None])
        self.assertEqual(self.convert(pa.array([[1, 2], []]), "string").to_pylist(), ["[1,2]", "[]"])
        self.assertEqual(self.convert(pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())), "string").to_pylist(), ['{"a":1}'])

    def test_date_takes_dates_and_timestamps_at_midnight_only(self):
        import pyarrow as pa
        from datetime import date, datetime, timezone

        self.accepted(pa.array([date(2000, 1, 2)]), "date", [date(2000, 1, 2)], "date32[day]")
        self.accepted(pa.array([date(2000, 1, 2)], pa.date64()), "date", [date(2000, 1, 2)], "date32[day]")
        self.accepted(pa.array([datetime(2000, 1, 2), None], pa.timestamp("us")), "date", [date(2000, 1, 2), None], "date32[day]")
        self.accepted(pa.array([datetime(2000, 1, 2, tzinfo=timezone.utc)], pa.timestamp("us", tz="UTC")), "date", [date(2000, 1, 2)], "date32[day]")
        self.refused(pa.array([datetime(2000, 1, 2, 5)], pa.timestamp("us")), "date")  # the safe cast would drop the 5 o'clock
        self.refused(pa.array([datetime(2000, 1, 2, 0, 0, 1, tzinfo=timezone.utc)], pa.timestamp("us", tz="UTC")), "date")
        self.refused(pa.array(["2000-01-02"]), "date")
        self.refused(pa.array([5], pa.int64()), "date")

    def test_timestamp_is_naive_utc_and_timestamptz_aware_utc(self):
        import pyarrow as pa
        from datetime import datetime, timezone

        naive = datetime(2000, 1, 2, 5)
        aware = datetime(2000, 1, 2, 5, tzinfo=timezone.utc)
        est = pa.array([datetime(2000, 1, 2, 10, tzinfo=timezone.utc)], pa.timestamp("us", tz="America/New_York"))
        self.accepted(pa.array([naive]), "timestamp", [naive], "timestamp[us]")
        self.accepted(pa.array([aware], pa.timestamp("us", tz="UTC")), "timestamp", [naive], "timestamp[us]")
        self.assertEqual(self.convert(est, "timestamp").to_pylist(), [datetime(2000, 1, 2, 10)], "the UTC wall time, not New York's")
        self.accepted(pa.array([naive], pa.timestamp("ms")), "timestamp", [naive], "timestamp[us]")
        self.accepted(pa.array([aware], pa.timestamp("us", tz="UTC")), "timestamptz", [aware], "timestamp[us, tz=UTC]")
        self.accepted(pa.array([naive]), "timestamptz", [aware], "timestamp[us, tz=UTC]")
        self.assertEqual(self.convert(est, "timestamptz").to_pylist(), [datetime(2000, 1, 2, 10, tzinfo=timezone.utc)])
        for kind in ("timestamp", "timestamptz"):
            self.refused(pa.array([naive.date()]), kind)
            self.refused(pa.array(["2000-01-02T05:00:00"]), kind)
            self.refused(pa.array([5], pa.int64()), kind)
        self.refused(pa.array([1_000_000_001], pa.timestamp("ns")), "timestamp")  # sub-microsecond is lost

    def test_a_nested_column_fits_only_a_string_column(self):
        import pyarrow as pa

        for kind in ("number", "boolean", "date", "timestamp", "timestamptz"):
            self.refused(pa.array([{"a": 1}]), kind)
            self.refused(pa.array([[1]]), kind)


def importable(name):
    try:
        __import__(name)
    except ImportError:
        return False
    return True


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class ItemKindTests(unittest.TestCase):
    """`declared_item` converts the item kinds dlt resources yield, each under the one lossless rule, and refuses the rest."""

    DECLARED = {"id": "number", "flag": "boolean"}

    def convert(self, item):
        return dlt_sync.declared_item(item, self.DECLARED, lambda name: name)

    def assert_mismatch(self, item):
        with self.assertRaises(dlt_sync.Refusal, msg=repr(item)) as raised:
            self.convert(item)
        self.assertEqual(raised.exception.code, "type-mismatch")

    def test_a_dict_a_list_of_dicts_and_an_arrow_table_are_converted_or_refused(self):
        import pyarrow as pa

        self.assertEqual(self.convert({"id": 1, "flag": True, "extra": "x"}), {"id": 1.0, "flag": True})
        self.assertEqual(self.convert([{"id": 2, "flag": False}]), [{"id": 2.0, "flag": False}])
        self.assertEqual(self.convert(pa.table({"id": [1], "flag": [True], "extra": ["x"]})).to_pylist(), [{"id": 1.0, "flag": True}])
        self.assert_mismatch({"id": 1, "flag": 5})
        self.assert_mismatch([{"id": 1, "flag": True}, {"id": 2**53 + 1, "flag": True}])
        self.assert_mismatch(pa.table({"id": [1], "flag": [5]}))

    @unittest.skipUnless(importable("pydantic"), "pydantic is not installed")
    def test_a_pydantic_model_and_a_list_of_them_are_converted_or_refused(self):
        from typing import Any

        from pydantic import BaseModel

        class Row(BaseModel):
            id: int
            flag: Any
            extra: str = "x"

        self.assertEqual(self.convert(Row(id=1, flag=True)), {"id": 1.0, "flag": True})
        self.assertEqual(self.convert([Row(id=1, flag=True), Row(id=2, flag=False)]), [{"id": 1.0, "flag": True}, {"id": 2.0, "flag": False}])
        self.assert_mismatch(Row(id=1, flag=5))
        self.assert_mismatch([Row(id=1, flag=True), Row(id=2**53 + 1, flag=True)])

    @unittest.skipUnless(importable("pandas"), "pandas is not installed")
    def test_a_pandas_frame_goes_through_arrow(self):
        import pandas

        out = self.convert(pandas.DataFrame({"id": [1, 2], "flag": [True, False], "extra": ["x", "y"]}, index=[7, 8]))
        self.assertEqual(out.to_pylist(), [{"id": 1.0, "flag": True}, {"id": 2.0, "flag": False}])
        self.assertEqual(out.column_names, ["id", "flag"], "the index is not a column")
        self.assert_mismatch(pandas.DataFrame({"id": [1], "flag": [5]}))
        self.assert_mismatch(pandas.DataFrame({"id": [2**53 + 1], "flag": [True]}))

    def test_any_other_kind_is_refused_and_none_passes_for_dlt_to_skip(self):
        import types

        for item in (types.SimpleNamespace(id=1, flag=True), object(), {1, 2}, (1, True), "text", 5, b"x"):
            self.assert_mismatch(item)
        self.assertIsNone(self.convert(None))


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class RewriteFileTests(unittest.TestCase):
    def staged(self, tmp, **columns):
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = Path(tmp, "in.parquet")
        pq.write_table(pa.table(columns), path)
        return str(path)

    def test_a_json_column_dlt_made_is_staged_only_under_a_declared_string(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.staged(tmp, meta=['{"a":1}'], _dlt_id=["x"])
            staged = dlt_sync.rewrite_file(path, {"meta"}, Path(tmp, "out.parquet"), {"meta": "string"})
            self.assertEqual(staged.columns, {"meta": "string"})
            self.assertEqual(pq.read_table(staged.path).to_pylist(), [{"meta": '{"a":1}'}])
            for kind in ("number", "boolean", "date", "timestamp", "timestamptz"):
                with self.assertRaises(dlt_sync.Refusal, msg=kind) as raised:
                    dlt_sync.rewrite_file(path, {"meta"}, Path(tmp, f"{kind}.parquet"), {"meta": kind})
                self.assertEqual(raised.exception.code, "type-mismatch")

    def test_a_staged_column_that_is_not_exactly_its_declared_type_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.staged(tmp, flag=[5])
            with self.assertRaises(dlt_sync.Refusal) as raised:
                dlt_sync.rewrite_file(path, set(), Path(tmp, "out.parquet"), {"flag": "boolean"})
            self.assertEqual(raised.exception.code, "type-mismatch")


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class BudgetStepsTests(unittest.TestCase):
    """`extract_stream` looks at the budget after dlt's extract and again after its normalize."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="dlt-steps-")).resolve()
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        env = unittest.mock.patch.dict(os.environ, {**dlt_sync.DLT_ENV, "DLT_DATA_DIR": str(self.root / "data")})
        env.start()
        self.addCleanup(env.stop)
        self.scratch = self.root / "dlt"
        self.out = self.root / "out"
        self.scratch.mkdir()
        self.calls = []
        from dlt.pipeline.pipeline import Pipeline

        for step in ("extract", "normalize", "load"):
            original = getattr(Pipeline, step)

            def spy(pipeline, *args, _name=step, _original=original, **kwargs):
                self.calls.append(_name)
                return _original(pipeline, *args, **kwargs)

            patch = unittest.mock.patch.object(Pipeline, step, spy)
            patch.start()
            self.addCleanup(patch.stop)

    def pull(self, limit, count):
        import dlt

        @dlt.resource(name="things", write_disposition="replace")
        def things():
            for i in range(count):
                yield {"id": i, "blob": os.urandom(200).hex()}

        budget = dlt_sync.Budget(limit, scratch=self.scratch)
        return dlt_sync.extract_stream(things(), "things", self.out, self.scratch / "things.r0", budget, "things.r0", {"id": "number", "blob": "string"})

    def test_an_extract_that_passes_the_budget_fails_staging_full_before_normalize_runs(self):
        # 3,000 rows is under the 10,000-item look inside the extract, so only the look after it can see the 600 KB on disk.
        with self.assertRaises(dlt_sync.StagingFull):
            self.pull(100_000, 3_000)
        self.assertEqual(self.calls, ["extract"])

    def test_within_the_budget_the_steps_run_in_order(self):
        files, _ = self.pull(50_000_000, 3_000)
        self.assertEqual(self.calls, ["extract", "normalize", "load"])
        self.assertEqual(sum(staged.rows for staged in files), 3_000)


if __name__ == "__main__":
    unittest.main()
