#!/usr/bin/env python3
"""The dlt child against docs/dlt-child-protocol.yaml: `dlt_sync.py sync` is started from outside, as Publisher starts it,
and every line it writes is validated against the contract's schemas. Needs dlt and pyarrow at their pins (and uv, when
present, to start the script from its own header); without them every test skips.

    uv run --with dlt==1.33.0 --with pyarrow==26.0.1 python -m unittest dlt_child_contract_test
"""
import base64
import contextlib
import functools
import hashlib
import gzip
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
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote, quote_plus, urlencode

import unittest.mock

import dlt_sync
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
CONTRACT = SCRIPTS.parents[2] / "docs" / "dlt-child-protocol.yaml"
UTC = timezone.utc
ENV_ALLOWLIST = ("PATH", "HOME", "LANG", "LC_ALL", "UV_CACHE_DIR", "XDG_CACHE_HOME", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")

# Every test built-in starts with this: its manifest of one stream, its plan, and the window it keeps its rows to.
PREAMBLE = '''
import dlt_sync_support


def source(stream, mode, key=(), cursor=None, **settings):
    manifest = {"settings": settings, "secrets": {}, "streams": [{"name": stream, "mode": mode, "key": list(key) or None, "cursor": cursor}]}
    return manifest, lambda _: dlt_sync_support.StreamPlan(mode, tuple(key), cursor)


def within(window, at):
    low, high = window
    return (low is None or at >= low) and (high is None or at < high)
'''

BUILTINS = {}
TOKEN, ISSUED = "tok-0123456789abcdef", "issued-0123456789abcdef"  # a secret, and the access token the echo server issues

BUILTINS["shop"] = '''
from datetime import datetime, timedelta, timezone

MANIFEST, plan = source("orders", "merge", ("id",), "updated_at")
BASE = datetime(2000, 1, 2, tzinfo=timezone.utc)


def pull(request):
    for i in range(12):
        updated_at = BASE + timedelta(days=i * 5)
        if within(request.window, updated_at):
            yield {"id": i + 1, "note": "n", "updated_at": updated_at}
'''

BUILTINS["deaf"] = '''
from datetime import datetime

import pyarrow as pa

MANIFEST, _ = source("rows", "merge", ("id",), "at", at={"type": "array"}, arrow={"type": "boolean"}, ends={"type": "boolean"}, page={"type": "boolean"}, name={"type": "string"}, sent_as={"type": "string"})


def plan(settings):
    return dlt_sync_support.StreamPlan("merge", ("id",), settings.get("name", "at"), settings.get("ends", True))


def pull(request):
    low, high = request.window  # never applied: every range gets every row
    name = request.settings.get("name", "at")
    key = request.settings.get("sent_as", name)
    number = request.columns[name] == "number"

    def value(at):
        if at == "null":
            return None
        if at == "nan":
            return float("nan")
        return int(at) if number else datetime.fromisoformat(at)

    rows = [{"id": i + 1, key: value(at), "asked": f"{low}|{high}|{request.send_end}"} for i, at in enumerate(request.settings["at"])]
    if request.settings.get("arrow"):
        kind = (pa.float64() if "nan" in request.settings["at"] else pa.int64()) if number else pa.timestamp("us", tz="UTC")
        yield pa.table({"id": pa.array([r["id"] for r in rows], pa.int64()), key: pa.array([r[key] for r in rows], kind), "asked": pa.array([r["asked"] for r in rows])})
    elif request.settings.get("page"):
        yield rows
    else:
        yield from rows
'''

BUILTINS["catalog"] = '''
MANIFEST, plan = source("products", "replace")


def pull(request):
    for i in range(3):
        yield {"sku": f"sku_{i}", "price": 1.5 + i}
'''

BUILTINS["reach"] = '''
import socket

MANIFEST, plan = source("probe", "replace", port={"type": "integer"})


def pull(request):
    try:
        socket.create_connection(("127.0.0.1", request.settings["port"]), timeout=5).close()
        outcome = "connected"
    except PermissionError:
        outcome = "refused"
    yield {"outcome": outcome}
'''

BUILTINS["boom"] = '''
MANIFEST, plan = source("things", "replace")


class Rejected(Exception):
    pass


def pull(request):
    error = Rejected("the api said no")
    error.response = type("Response", (), {"status_code": 401})()
    raise error
    yield {}
'''

BUILTINS["leaky"] = '''
import json

import pyarrow as pa

MANIFEST, plan = source("rows", "replace", base={"type": "string"}, echo={"type": "string"}, shape={"type": "string"})
MANIFEST["auth"] = ["bearer", "api_key", "http_basic", "oauth2_client_credentials", "url"]
MANIFEST["secrets"] = {name: {"required": False} for name in ("token", "apiKey", "username", "password", "clientId", "clientSecret", "url")}
COLUMNS = {
    "large_string": lambda v: pa.array([v], pa.large_string()),
    "string_view": lambda v: pa.array([v], pa.string_view()),
    "dictionary": lambda v: pa.array([v]).dictionary_encode(),
    "binary": lambda v: pa.array([("<" + v + ">").encode()], pa.binary()),
    "json": lambda v: pa.ExtensionArray.from_storage(pa.json_(), pa.array([json.dumps({"k": v})])),
    "struct": lambda v: pa.array([{"k": v}]),
    "integer": lambda v: pa.array([int(v.split()[-1])]),
}


class Coded(Exception):
    child_code = "stream-too-large"


def pull(request):
    if request.settings.get("shape") == "coded":
        raise Coded("the source's own verdict") from dlt_sync_support.Refusal("the source's reason", "the source's fix")
    session = request.session.open()
    answer = session.get(request.session.address(request.settings.get("base")))
    sent = answer.request
    value = {"auth": sent.headers.get("Authorization"), "key": sent.headers.get("X-Api-Key"), "url": sent.url, "path": sent.path_url, "none": "n"}[request.settings.get("echo", "none")]
    shape = request.settings.get("shape", "text")
    if shape == "status":
        answer.raise_for_status()
    elif shape == "quote":
        raise ValueError(f"the paginator found no next page in {answer.text} for {dict(sent.headers)} {sent.url}")
    elif shape == "next":
        session.get(answer.json()["next"]).raise_for_status()
        yield {"id": 2, "note": "n"}
    elif shape in COLUMNS:
        yield pa.table({"id": pa.array([1]), "note": COLUMNS[shape](value)})
    elif shape == "arrow_field":
        yield pa.table({"id": pa.array([1]), "note": pa.array(["n"]), value: pa.array(["n"])})
    elif shape == "late":
        yield from ({"id": i, "note": value if i == 899 else "n"} for i in range(1000))
    elif shape == "only":
        yield {"note": value}
    elif shape == "wrapped":
        yield {"id": 1, "note": {"sent": json.dumps({"k": value})}}
    else:
        row = {"text": {"note": value}, "nested": {"note": {"sent": [value]}}, "nested_key": {"note": {value: 1}}, "field": {"note": "n", value: 1}}
        yield [{"id": 1, **row["text"]}] if shape == "page" else {"id": 1, **row[shape]}
'''

BUILTINS["chatty"] = '''
MANIFEST, plan = source("things", "replace")

print("a source that prints to stdout")


def pull(request):
    print("and again while pulling")
    yield {"id": 1}
'''

BUILTINS["typed"] = '''
from datetime import datetime, timedelta, timezone

import pyarrow as pa

MANIFEST, plan = source("items", "merge", ("id",), "updated_at", arrow={"type": "boolean"}, bad_id={"type": "integer"})
BASE = datetime(2000, 1, 2, tzinfo=timezone.utc)


def pull(request):
    bad_id = request.settings.get("bad_id", 0)
    rows = [
        {
            "id": i + 1,
            "qty": "ten" if i + 1 == bad_id else i + 1,
            "ssn": "123-45-6789",
            "updated_at": BASE + timedelta(days=i * 5),
            "seen": datetime(2000, 1, 2, 3, 4, 5) + timedelta(days=i * 5),
        }
        for i in range(12)
        if within(request.window, BASE + timedelta(days=i * 5))
    ]
    if request.settings.get("arrow"):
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
'''

BUILTINS["dated"] = '''
from datetime import date

MANIFEST, plan = source("days", "merge", ("id",), "day")


def pull(request):
    for i, d in enumerate((date(2000, 1, 9), date(2000, 1, 10), date(2000, 1, 11), date(2000, 1, 8), date(2000, 1, 7))):
        if within(request.window, d):
            yield {"id": i + 1, "day": d}
'''

BUILTINS["keyless"] = '''
MANIFEST, plan = source("events", "merge", cursor="updated_at")


def pull(request):
    raise AssertionError("a keyless cursor stream is refused before any pull")
'''

BUILTINS["plain"] = '''
MANIFEST, plan = source("events", "replace")


def pull(request):
    yield {"id": 1}
'''

BUILTINS["stuck"] = '''
import threading

MANIFEST, plan = source("things", "replace", fifo={"type": "string"})


def pull(request):
    with open(request.settings["fifo"], "w") as ready:  # the test reads this once the child is mid-pull
        ready.write("x")
    threading.Event().wait(120)
    yield {"id": 1}
'''

BUILTINS["nested"] = '''
import pyarrow as pa

MANIFEST, plan = source("docs", "replace", arrow={"type": "boolean"})


def pull(request):
    if request.settings.get("arrow"):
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
'''

BUILTINS["bulky"] = '''
import os

MANIFEST, plan = source("things", "replace")


def pull(request):
    for i in range(30000):
        yield {"id": i, "blob": os.urandom(200).hex()}
'''

BUILTINS["kinds"] = '''
import types

MANIFEST, plan = source("rows", "replace")


def pull(request):
    yield types.SimpleNamespace(id=1, flag=True)
'''

BUILTINS["tempdir"] = '''
import os
import tempfile

MANIFEST, plan = source("where", "replace")


def pull(request):
    yield {"path": tempfile.gettempdir(), "mode": oct(os.stat(tempfile.gettempdir()).st_mode & 0o777), "installers": os.environ.get("UV_OFFLINE", "") + os.environ.get("PIP_NO_INDEX", ""), "home": os.environ.get("HOME", ""), "cwd": os.getcwd(), "project": os.environ.get("DLT_PROJECT_DIR", "")}
'''

BUILTINS["vmprobe"] = '''
MANIFEST, plan = source("probe", "replace")


def pull(request):
    with open("/proc/self/status") as status:
        yield {"vm": next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmSize:"))}
'''

BUILTINS["midway"] = '''
MANIFEST, plan = source("rows", "replace")


def pull(request):
    yield {"id": 1}
    raise ValueError("a bad row")
'''

BUILTINS["marked"] = '''
MANIFEST, plan = source("rows", "replace", marker={"type": "string"})


def pull(request):
    open(request.settings["marker"], "w").close()
    yield {"id": 1}
'''


def setUpModule():
    """A copy of the skill with the test built-ins beside its own, since `sync` runs nothing outside its `sources/`."""
    global SKILL
    SKILL = Path(tempfile.mkdtemp(prefix="dlt-skill-")).resolve()
    for name in ("dlt_sync.py", "dlt_sync.py.lock", "dlt_sync_support.py", "dlt_sync_credentials.py"):
        shutil.copy(SCRIPTS / name, SKILL / name)
    shutil.copytree(SCRIPTS / "sources", SKILL / "sources", ignore=shutil.ignore_patterns("__pycache__"))
    for name, text in BUILTINS.items():
        (SKILL / "sources" / f"{name}.py").write_text(PREAMBLE + text)


def tearDownModule():
    shutil.rmtree(SKILL, ignore_errors=True)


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
    """The contract's schema, as far as it uses JSON Schema: $ref, oneOf, if/then, const, enum, type, pattern, minimum, minItems, maxItems, required, properties, additionalProperties, items."""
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
        others = schema.get("additionalProperties", True)
        for name in value.keys() - schema.get("properties", {}).keys():
            if others is False:
                found.append(f"{path}: {name} is not allowed")
            elif others is not True:
                found += violations(others, value[name], f"{path}.{name}")
    if isinstance(value, list) and len(value) < schema.get("minItems", 0):
        found.append(f"{path}: has fewer than {schema['minItems']} items")
    if isinstance(value, list) and len(value) > schema.get("maxItems", len(value)):
        found.append(f"{path}: has more than {schema['maxItems']} items")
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

    def test_a_credential_takes_at_most_ten_hosts_and_a_maps_values_keep_their_schema(self):
        stream = {"name": "products", "type": [{"name": "sku", "type": "string"}], "cursorType": None, "boundary": None}
        run = {"runId": "run-1", "asOf": "2000-03-01T00:00:00Z", "protocol": 3, "network": "any", "source": "builtin:url", "settings": {}, "secrets": {}, "staging": {"dir": "/work", "maxBytes": 1}, "streams": [stream]}

        def found(**over):
            return violations({"$ref": "#/components/schemas/RunInput"}, {**run, **over})

        self.assertEqual(found(credential={"hosts": ["a.example.com"] * 10}), [])
        self.assertEqual(found(credential={"hosts": ["a.example.com"] * 11}), ["$.credential.hosts: has more than 10 items"])
        self.assertEqual(found(secrets={"token": "SEKRET"}), ["$.secrets.token: 'SEKRET' does not match ^DLT_SECRET_[0-9]+$"])
        self.assertEqual(violations({"type": "object", "properties": {"a": {}}, "additionalProperties": False}, {"a": 1, "b": 2}), ["$: b is not allowed"])

    def test_a_stream_declares_at_least_one_field(self):
        stream = {"name": "products", "type": [], "cursorType": "number", "boundary": None}
        found = violations({"$ref": "#/components/schemas/RunInputStream"}, stream)
        self.assertEqual(found, ["$.type: has fewer than 1 items"])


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

    def run_input(self, source="shop", streams=None, **over):
        run = {
            "runId": "run-1",
            "asOf": "2000-03-01T00:00:00Z",
            "protocol": 3,
            "network": "any",
            "source": f"builtin:{source}",
            "settings": {},
            "secrets": {},
            "staging": {"dir": str(self.staging), "maxBytes": 1 << 30},
            "streams": streams if streams is not None else [self.stream()],
        }
        return {**run, **over}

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
        script = str(SKILL / "dlt_sync.py")
        argv = ["uv", "run", script, "sync"] if shutil.which("uv") else [sys.executable, script, "sync"]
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
        events, _ = self.run_to_end(self.run_input())
        self.assertEqual(events[0], {"type": "started", "version": 3})
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})

    def test_a_first_pull_is_planned_with_no_lower_bound_in_8_ranges_and_a_replace_in_one(self):
        events, _ = self.run_to_end(self.run_input())
        orders = events[1]
        self.assertEqual((orders["mode"], orders["cursor"], orders["key"]), ("merge", "updated_at", ["id"]))
        self.assertEqual(len(orders["ranges"]), 8)
        self.assertIsNone(orders["ranges"][0]["from"])
        self.assertEqual(orders["ranges"][-1]["to"], "2000-03-01T00:00:00Z")
        events, _ = self.run_to_end(self.run_input("catalog", streams=[self.stream("products")]))
        products = events[1]
        self.assertEqual((products["mode"], products["cursor"], products["key"]), ("replace", None, None))
        self.assertEqual(products["ranges"], [{"range": 0, "from": None, "to": "2000-03-01T00:00:00Z"}])
        self.assertEqual(sum(o["rows"] for _, o in self.objects(events)), 3)

    def test_a_credential_the_source_takes_none_of_fails_the_run_before_any_source_call(self):
        marker = self.root / "pulled"
        over = {"credential": {"hosts": ["api.example.com"]}, "secrets": {"token": "SEKRET-VALUE"}}
        code, stderr = self.refused_run(self.run_input("marked", settings={"marker": str(marker)}, streams=[self.stream("rows")], **over))
        self.assertEqual(code, "source-error")
        self.assertNotIn("SEKRET-VALUE", stderr)
        self.assertFalse(marker.exists(), "the source was read")
        events, stderr = self.run_to_end(self.run_input("marked", settings={"marker": str(marker)}, streams=[self.stream("rows")]))
        self.assert_clean(events, stderr)
        self.assertTrue(marker.exists())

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
            low = datetime.fromisoformat((complete["from"] or "1970-01-01T00:00:00Z").replace("Z", "+00:00"))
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

    def test_a_boundary_within_a_week_is_one_range_from_the_boundary_less_the_lag(self):
        events, _ = self.run_to_end(self.run_input(streams=[self.stream(boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")]))
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": "2000-02-26T00:00:00Z", "to": "2000-03-01T00:00:00Z"}])
        self.assertEqual(sum(o["rows"] for _, o in self.objects(events)), 1)  # only id 12, at 2000-02-26T00:00:00Z, is in the window; its start is inclusive

    def test_the_boundary_less_the_lag_and_the_run_clock_bound_the_pull_exactly(self):
        events, _ = self.run_to_end(self.run_input(asOf="2000-01-20T00:00:00Z", streams=[self.stream(boundary="2000-01-10T00:00:00Z", cursorType="timestamptz")]))
        self.assertEqual([r["from"] for r in events[1]["ranges"]][0], "2000-01-09T23:00:00Z")
        self.assertEqual(events[1]["ranges"][-1]["to"], "2000-01-20T00:00:00Z")
        ids = sorted(row["id"] for _, o in self.objects(events) for row in pq.read_table(o["path"]).to_pylist())
        self.assertEqual(ids, [3, 4])  # the rows of 2000-01-12 and 2000-01-17

    def deaf_run(self, at, arrow=False, ends=True, kind="timestamptz", settings=None, **over):
        """The `deaf` built-in's events and the rows it staged, each as (id, the window it was asked for)."""
        columns = [{"name": "id", "type": "number"}, {"name": (settings or {}).get("name", "at"), "type": kind}, {"name": "asked", "type": "string"}]
        stream = self.stream("rows", type=columns, **over)
        for path in self.out.iterdir():
            path.unlink()
        events, stderr = self.run_to_end(self.run_input("deaf", settings={"at": at, "arrow": arrow, "ends": ends, **(settings or {})}, streams=[stream]))
        rows = [(int(row["id"]), row["asked"]) for table in self.staged_tables(events) for row in table.to_pylist()]
        return events, sorted(rows), stderr

    def test_a_first_pull_keeps_every_older_row_and_none_at_or_past_as_of(self):
        at = ["1999-01-01T00:00:00+00:00", "2000-02-29T23:59:59+00:00", "2000-03-01T00:00:00+00:00", "2000-03-02T00:00:00+00:00", "null"]
        for arrow in (False, True):
            with self.subTest(arrow=arrow):
                events, rows, stderr = self.deaf_run(at, arrow)
                self.assert_clean(events, stderr)
                ids = [i for i, _ in rows]
                self.assertEqual((ids.count(1), ids.count(2), ids.count(3), ids.count(4)), (1, 1, 0, 0), rows)
                self.assertEqual(ids.count(5), 8, "a NULL cursor is in every range, and the keyed merge keeps one")
                asked = [window for i, window in rows if i == 5]
                self.assertEqual((sum(w.startswith("None|") for w in asked), sum(w.endswith("|True") for w in asked)), (1, 7), asked)
                self.assertTrue(any(w.endswith("|2000-03-01 00:00:00+00:00|False") for w in asked), "the last range's end is real and not to be sent")

    def test_a_boundary_pull_keeps_from_and_drops_as_of_whatever_the_source_ignored(self):
        at = ["2000-02-25T23:59:59+00:00", "2000-02-26T00:00:00+00:00", "2000-02-29T23:59:59+00:00", "2000-03-01T00:00:00+00:00", "null"]
        for arrow in (False, True):
            with self.subTest(arrow=arrow):
                events, rows, stderr = self.deaf_run(at, arrow, boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")
                self.assert_clean(events, stderr)
                self.assertEqual([i for i, _ in rows], [2, 3, 5], rows)
                self.assertEqual({w for _, w in rows}, {"2000-02-26 00:00:00+00:00|2000-03-01 00:00:00+00:00|True"})

    def test_a_source_that_cannot_be_asked_for_an_end_is_sent_none_and_its_rows_are_still_held_to_it(self):
        at = ["1999-01-01T00:00:00+00:00", "2000-03-01T00:00:00+00:00"]
        events, rows, stderr = self.deaf_run(at, ends=False)
        self.assert_clean(events, stderr)
        self.assertEqual(rows, [(1, "None|2000-03-01 00:00:00+00:00|False")])
        events, rows, stderr = self.deaf_run(at + ["2000-02-27T00:00:00+00:00"], ends=False, boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")
        self.assert_clean(events, stderr)
        self.assertEqual(rows, [(3, "2000-02-26 00:00:00+00:00|2000-03-01 00:00:00+00:00|False")])

    def test_the_window_holds_a_list_page_and_a_cursor_under_the_sources_own_key(self):
        at = ["2000-02-25T23:59:59+00:00", "2000-02-26T00:00:00+00:00", "2000-03-01T00:00:00+00:00"]
        for label, settings in (("a list page", {"page": True}), ("a raw key", {"name": "updated_at", "sent_as": "updatedAt"})):
            with self.subTest(label):
                events, rows, stderr = self.deaf_run(at, settings=settings, boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")
                self.assert_clean(events, stderr)
                self.assertEqual([i for i, _ in rows], [2], rows)

    def test_the_window_holds_a_naive_timestamp_cursor(self):
        at = ["2000-02-25T23:59:59", "2000-02-26T00:00:00", "2000-03-01T00:00:00"]
        events, rows, stderr = self.deaf_run(at, kind="timestamp", boundary="2000-02-26T01:00:00Z", cursorType="timestamp")
        self.assert_clean(events, stderr)
        self.assertEqual([i for i, _ in rows], [2], rows)

    def test_a_nan_cursor_is_a_null_one(self):
        for arrow in (False, True):
            with self.subTest(arrow=arrow):
                events, rows, stderr = self.deaf_run(["nan", "946900000"], arrow, kind="number")
                self.assert_clean(events, stderr)
                self.assertEqual(sorted(i for i, _ in rows), [1] * 8 + [2], rows)
                events, _, stderr = self.deaf_run(["nan"], arrow, kind="number")
                self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], events)
                self.assertIn("no row has a value for the cursor", stderr)

    def test_a_cursor_type_that_is_not_the_cursors_declared_type_is_a_type_mismatch(self):
        kinds = ("number", "date", "timestamp", "timestamptz")
        for declared, cursor_type in ((d, c) for d in kinds for c in kinds if d != c):
            with self.subTest(declared=declared, cursor_type=cursor_type):
                events, rows, _ = self.deaf_run([], kind=declared, cursorType=cursor_type)
                self.assertEqual((rows, [(e["range"], e["code"]) for e in events if e["type"] == "stream_failed"]), ([], [(None, "type-mismatch")]), events)

    def test_a_pull_whose_only_rows_are_just_past_as_of_commits_empty(self):
        for arrow in (False, True):
            with self.subTest(arrow=arrow):
                events, rows, stderr = self.deaf_run(["2000-03-01T00:00:01+00:00", "2002-01-01T00:00:00+00:00"], arrow)
                self.assert_clean(events, stderr)
                self.assertEqual((rows, len([e for e in events if e["type"] == "range_complete"])), ([], 8))

    def test_a_number_cursor_that_is_not_unix_seconds_is_a_type_mismatch(self):
        millis = ["951000000000", "951000000001"]  # 2000-02, in milliseconds
        for arrow in (False, True):
            with self.subTest(arrow=arrow):
                events, rows, _ = self.deaf_run(millis, arrow, kind="number")
                self.assertEqual(rows, [])
                self.assertEqual([(e["range"], e["code"]) for e in events if e["type"] == "stream_failed"], [(7, "type-mismatch")])
                self.assertEqual(len([e for e in events if e["type"] == "range_complete"]), 7)

    def test_one_second_past_a_year_after_as_of_is_out_of_reach(self):
        events, rows, _ = self.deaf_run([str(951868800 + 86400 * 365 + 1)], kind="number")
        self.assertEqual((rows, [e["code"] for e in events if e["type"] == "stream_failed"]), ([], ["type-mismatch"]), events)

    def test_a_number_cursor_with_any_row_in_reach_or_a_boundary_commits_what_it_kept(self):
        as_of = 951868800  # 2000-03-01T00:00:00Z
        millis = "951000000000"
        for label, at, over, kept in (
            ("one row in range", [str(as_of - 60), millis], {}, [1]),
            ("under a year past asOf", [str(as_of + 86400 * 364)], {}, []),
            ("a year past asOf to the second", [str(as_of + 86400 * 365)], {}, []),
            ("a NULL cursor", ["null", millis], {}, [1] * 8),
            ("a boundary", [millis], {"boundary": as_of - 3600, "cursorType": "number"}, []),
        ):
            with self.subTest(label):
                events, rows, stderr = self.deaf_run(at, kind="number", **over)
                self.assert_clean(events, stderr)
                self.assertEqual([i for i, _ in rows], kept)

    def test_a_stream_the_source_lacks_fails_alone_and_the_run_goes_on(self):
        events, _ = self.run_to_end(self.run_input("catalog", streams=[self.stream("ghost"), self.stream("products")]))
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

    def test_a_credential_the_source_rejects_is_reported_by_code(self):
        events, _ = self.run_to_end(self.run_input("boom", streams=[self.stream("things")]))
        self.assertEqual((events[-2]["type"], events[-2]["code"]), ("stream_failed", "credential-rejected"))

    def test_a_source_that_prints_cannot_break_the_ndjson(self):
        events, stderr = self.run_to_end(self.run_input("chatty", streams=[self.stream("things")]))
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertIn("a source that prints to stdout", stderr)

    def test_the_public_network_refuses_a_local_connect_and_any_allows_it(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(4)
            port = listener.getsockname()[1]
            outcomes = {}
            for network in ("any", "public"):
                events, _ = self.run_to_end(self.run_input("reach", network=network, settings={"port": port}, streams=[self.stream("probe", type=[{"name": "outcome", "type": "string"}])]))
                self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, network)
                (_, obj), = self.objects(events)
                outcomes[network] = pq.read_table(obj["path"]).to_pylist()[0]["outcome"]
                Path(obj["path"]).unlink()
        self.assertEqual(outcomes, {"any": "connected", "public": "refused"})

    def typed_run(self, **settings):
        columns = [("id", "number"), ("qty", "number"), ("updated_at", "timestamptz"), ("seen", "timestamp")]
        stream = self.stream("items", type=[{"name": n, "type": t} for n, t in columns])
        return self.run_input("typed", settings=settings, streams=[stream])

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

    def test_a_row_dated_on_the_boundarys_day_is_pulled_again_by_a_date_cursor(self):
        stream = self.stream("days", type=[{"name": "id", "type": "number"}, {"name": "day", "type": "date"}], boundary="2000-01-10T09:00:00Z", cursorType="date")
        events, _ = self.run_to_end(self.run_input("dated", asOf="2000-01-12T00:00:00Z", streams=[stream]))
        self.assertEqual(events[1]["ranges"], [{"range": 0, "from": "2000-01-10T08:00:00Z", "to": "2000-01-12T00:00:00Z"}])
        ids = sorted(row["id"] for table in self.staged_tables(events) for row in table.to_pylist())
        self.assertEqual(ids, [2.0, 3.0], "the 10th (the boundary's day) and the 11th, not the 9th")

    def test_a_timestamp_cursor_with_no_key_is_refused_before_any_range_is_pulled(self):
        stream = self.stream("events", type=[{"name": "id", "type": "number"}, {"name": "updated_at", "type": "timestamptz"}])
        events, _ = self.run_to_end(self.run_input("keyless", streams=[stream]))
        self.assertEqual([e["type"] for e in events], ["started", "stream_failed", "finished"])
        self.assertEqual((events[1]["range"], events[1]["code"]), (None, "type-mismatch"))
        self.assertEqual(events[1]["code"], "type-mismatch")

    def test_a_keyless_replace_still_runs(self):
        events, _ = self.run_to_end(self.run_input("plain", streams=[self.stream("events")]))
        self.assertEqual([e["type"] for e in events], ["started", "planned", "range_complete", "finished"])
        self.assertEqual(events[1]["key"], None)

    def docs_run(self, meta, arrow):
        columns = [("id", "number"), ("meta", meta), ("tags", meta)]
        stream = self.stream("docs", type=[{"name": n, "type": t} for n, t in columns])
        return self.run_input("nested", settings={"arrow": arrow}, streams=[stream])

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

    def test_an_item_of_a_kind_the_child_does_not_convert_is_refused(self):
        stream = self.stream("rows", type=[{"name": "id", "type": "number"}, {"name": "flag", "type": "boolean"}])
        events, _ = self.run_to_end(self.run_input("kinds", streams=[stream]))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([f["code"] for f in failure], ["type-mismatch"], events)
        self.assertEqual(self.objects(events), [])

    def test_dlt_intermediates_count_against_the_limit_and_fail_the_stream_staging_full(self):
        stream = self.stream("things", type=[{"name": "id", "type": "number"}, {"name": "blob", "type": "string"}])
        run = self.run_input("bulky", staging={"dir": str(self.staging), "maxBytes": 50_000}, streams=[stream])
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

    def test_home_dlts_project_directory_and_the_working_directory_are_one_fresh_temporary_directory_that_goes_with_the_child(self):
        stream = self.column_stream("where", [("path", "string"), ("mode", "string"), ("installers", "string"), ("home", "string"), ("cwd", "string"), ("project", "string")])
        events, _ = self.run_to_end(self.run_input("tempdir", streams=[stream]), home=self.home)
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
        child = self.start(self.run_input())
        events = self.events(child)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"})
        self.assertEqual(child.wait(30), 0, "the child leaves on its own, with or without EOF")

    def test_what_a_killed_child_leaves_in_staging_can_be_removed_by_its_group(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input("stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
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
        child = self.start(self.run_input("stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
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
        child = self.start(self.run_input("missing", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
        with self.assertRaises(AssertionError) as failed:
            self.await_pull(child, fifo, seconds=30)
        self.assertIn("the child exited before it reached the pull", str(failed.exception))

    def test_the_child_leaves_when_its_only_reader_goes_whatever_it_runs_under(self):
        fifo = self.root / "ready"
        os.mkfifo(fifo)
        child = self.start(self.run_input("stuck", settings={"fifo": str(fifo)}, streams=[self.stream("things")]))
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

    def tls_server(self, respond):
        """An https server on loopback whose certificate the child trusts through REQUESTS_CA_BUNDLE."""
        key, cert = self.root / "key.pem", self.root / "cert.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], check=True, capture_output=True)
        mock = self.serve(Served(respond, str(cert), str(key)))
        self.child_env["REQUESTS_CA_BUNDLE"] = str(cert)
        return mock

    def tls_mock(self, body):
        hits, queries = [], []

        def respond(path, query, headers):
            hits.append(path)
            queries.append(query)
            if mock.redirect:
                return 302, {"Location": mock.redirect}, b""
            return mock.status, {"Content-Type": "application/octet-stream"}, body

        mock = self.tls_server(respond)
        mock.hits, mock.queries, mock.status, mock.redirect = hits, queries, 200, None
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
        return self.run_input("url", settings={"url": f"{mock.base}/data", "format": fmt}, streams=[self.column_stream("file", columns)], **over)

    def test_the_url_source_plans_one_replace_range_and_stages_each_format_under_its_declared_types(self):
        for fmt, (body, columns, expected) in self.url_files().items():
            for path in self.out.iterdir():
                path.unlink()
            mock = self.tls_mock(body)
            events, stderr = self.run_to_end(self.url_input(mock, fmt, columns))
            self.assert_clean(events, f"{fmt}: {stderr}")
            (plan,) = [e for e in events if e["type"] == "planned"]
            self.assertEqual((plan["stream"], plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("file", "replace", None, None, 1), fmt)
            self.assertEqual(self.rows_by_stream(events)["file"], expected, fmt)
            self.assertEqual(mock.hits, ["/data"], fmt)
            self.assertEqual(self.leftovers(), [], f"{fmt}: the download is scratch, removed with it")

    def test_dlt_keeps_no_trace_and_no_file_under_staging_holds_the_address(self):
        # A failed fetch is where it would land: the extract step's trace stays (normalize never runs to replace it) with the
        # resolved config and the transport's error text, which holds the url's path and query.
        for status in (200, 404, 503):
            with self.subTest(status=status):
                self.assert_no_address_or_trace_on_disk(status)

    def assert_no_address_or_trace_on_disk(self, status):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        mock.status = status
        run = self.url_input(mock, "csv", columns)
        run["settings"]["url"] = f"{mock.base}/TOKENINURL"
        # Every removal of a tree (a range's dlt directory, then the whole scratch) is scanned first: for the path, and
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
            code = "source-inaccessible" if status == 404 else "source-error"
            self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", code), ("finished", None)])
        self.assertNotIn("TOKENINURL", json.dumps(events))
        self.assertEqual(leaks.read_text() if leaks.exists() else "", "", "dlt left a trace or the address in a file under staging.dir")
        for path in self.staging.rglob("*"):
            if path.is_file():
                self.assertNotIn(b"TOKENINURL", path.read_bytes(), str(path))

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
            self.assertEqual([(e["type"], e.get("code")) for e in events], [("started", None), ("finished", "source-error")], bad)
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
        events, _ = self.run_to_end(self.run_input("vmprobe", streams=[self.column_stream("probe", [("vm", "number")])]))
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
        events, stderr = self.run_to_end(self.url_input(mock, "csv", columns, network="public"))
        failure = [e for e in events if e["type"] == "stream_failed"]
        self.assertEqual([(f["stream"], f["code"], f["detail"]) for f in failure], [("file", "source-address-refused", f"127.0.0.1:{mock.port}")], events)
        self.assertEqual(mock.hits, [])
        self.assertEqual(stderr.count("network guard: refused"), 1, "the refusal was tried again: " + stderr)

    def test_a_source_that_is_not_a_built_in_fails_the_run_before_any_stream_is_planned(self):
        for source in ("builtin:nope", "builtin:../x", "builtin:../sources/url", "builtin:url.py", "builtin:", "url", "url.py:url"):
            code, stderr = self.refused_run(self.run_input(source="url", streams=[self.stream("file")]) | {"source": source})
            self.assertEqual(code, "source-error", source)
            self.assertIn("built", stderr, source)
            self.assertEqual(list(self.out.iterdir()), [], source)

    def test_dlts_own_plugins_are_not_loaded_by_a_run(self):
        site, marker = self.root / "site", self.root / "plugin-imported"
        info = site / "plug_dlt-1.dist-info"
        info.mkdir(parents=True)
        (info / "METADATA").write_text("Metadata-Version: 2.1\nName: plug_dlt\nVersion: 1\n")
        (info / "entry_points.txt").write_text("[dlt]\nplug = plug_mod:run\n")
        (site / "plug_mod.py").write_text(f"open({str(marker)!r}, 'w').close()\n")
        self.child_env["PYTHONPATH"] = str(site)
        events, stderr = self.run_to_end(self.run_input())
        self.assertEqual(events[-1], {"type": "finished", "outcome": "done"}, stderr)
        self.assertFalse(marker.exists(), "a package's `dlt` entry point ran in the child")

    def refused_run(self, run):
        """The code and stderr of a run the child fails before it plans a stream; its `finished` carries nothing but the code."""
        events, stderr = self.run_to_end(run)
        self.assertEqual([e["type"] for e in events], ["started", "finished"], stderr)
        self.assertEqual(events[-1], {"type": "finished", "outcome": "failed", "code": events[-1].get("code")})
        return events[-1]["code"], stderr

    # --- the rest_api source

    ISSUE_COLUMNS = [("id", "string"), ("title", "string"), ("updated_at", "timestamptz")]

    def api(self, respond):
        """A TLS server over `respond(query, headers, mock)`; `mock.lines` and `mock.bodies` are what it was sent."""

        def answer(path, query, headers):
            status, sent, body = respond(query, headers, mock)
            return status, sent, body if isinstance(body, bytes) else json.dumps(body).encode()

        mock = self.tls_server(answer)
        return mock

    def rest_run(self, mock, settings, columns, *, credential=None, secrets=None, run=None, **stream):
        settings = {"base_url": mock.base, "path": "data", "data_selector": "items", "paginator": {"type": "single_page"}, **settings}
        credential = {} if credential is None else {"credential": {"hosts": [f"127.0.0.1:{mock.port}"], "auth": credential}, "secrets": secrets}
        for path in self.out.iterdir():
            path.unlink()
        return self.run_to_end(self.run_input("rest_api", streams=[self.column_stream("rows", columns, **stream)], settings=settings, **credential, **(run or {})))

    def test_a_secret_used_as_a_column_name_or_path_of_the_settings_is_not_printed(self):
        mock = self.api(lambda *_: (200, {}, {"items": []}))
        secrets = {"token": "k3y 0123/+&=abc"}
        sent = quote(secrets["token"], safe="")  # a form of it, since the harness keeps the value itself off stdin
        for entry, said in (({sent: "a b"}, "settings.columns.*** is malformed"), ({"id": f"{sent} x"}, "settings.columns.id is malformed")):
            with self.subTest(said):
                events, stderr = self.rest_run(mock, {"columns": entry}, [("id", "number")], credential={"type": "bearer"}, secrets=secrets)
                self.assertIn(said, stderr)
                self.assert_not_said(stderr + json.dumps(events), secrets)

    def rows_and_codes(self, events):
        return self.rows_by_stream(events).get("rows", []), [e["code"] for e in events if e["type"] == "stream_failed"]

    def test_the_issue_tracker_tag_pages_a_graphql_query_and_keeps_offset_and_millisecond_rows(self):
        query = """query($after: String) {
  issues(after: $after, filter: { updatedAt: { gte: "{incremental.start_value}" } }) {
    nodes { id title updatedAt } pageInfo { endCursor hasNextPage }
  }
}"""
        stamps = [
            "1999-12-31T23:59:59Z",  # before the window, and kept by a first pull
            "2000-02-25T23:00:00-02:00",  # in it, though its text sorts before the bound's
            "2000-02-26T00:00:00.500Z",  # the same, by milliseconds
            "2000-03-01T01:00:00+02:00",  # before asOf, though its text sorts after it
            "2000-03-01T00:00:00Z",  # at asOf
        ]
        nodes = [{"id": str(i), "title": f"t{i}", "updatedAt": at} for i, at in enumerate(stamps)]

        def respond(_query, headers, mock):
            after = json.loads(mock.bodies[-1])["variables"].get("after")
            some = nodes[:2] if after is None else nodes[2:]
            return 200, {}, {"data": {"issues": {"nodes": some, "pageInfo": {"endCursor": "c1" if after is None else "c2", "hasNextPage": after is None}}}}

        mock = self.api(respond)
        settings = {
            "base_url": f"{mock.base}/",
            "path": "graphql",
            "method": "POST",
            "json": {"query": query, "variables": {"first": 100}},
            "data_selector": "data.issues.nodes",
            "columns": {"updated_at": "updatedAt"},
            "primary_key": ["id"],
            "cursor": "updated_at",
            "paginator": {"type": "cursor", "cursor_path": "data.issues.pageInfo.endCursor", "cursor_body_path": "variables.after", "has_more_path": "data.issues.pageInfo.hasNextPage"},
        }
        events, stderr = self.rest_run(mock, settings, self.ISSUE_COLUMNS, credential={"type": "bearer"}, secrets={"token": TOKEN}, boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")
        self.assert_clean(events, stderr)
        (plan,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual((plan["mode"], plan["cursor"], plan["key"], len(plan["ranges"])), ("merge", "updated_at", ["id"], 1))
        rows, _ = self.rows_and_codes(events)
        self.assertEqual([row["id"] for row in rows], ["1", "2", "3"])
        self.assertEqual(rows[1], {"id": "2", "title": "t2", "updated_at": datetime(2000, 2, 26, 0, 0, 0, 500000, tzinfo=UTC)})
        sent = query.replace("{incremental.start_value}", "2000-02-25T23:59:59Z")
        self.assertEqual(mock.lines, ["POST /graphql", "POST /graphql"])
        self.assertEqual([json.loads(body) for body in mock.bodies], [{"query": sent, "variables": {"first": 100}}, {"query": sent, "variables": {"first": 100, "after": "c1"}}])
        del mock.bodies[:]
        events, stderr = self.rest_run(mock, settings, self.ISSUE_COLUMNS, credential={"type": "bearer"}, secrets={"token": TOKEN})
        self.assert_clean(events, stderr)
        self.assertEqual([row["id"] for row in self.rows_and_codes(events)[0]], ["0", "1", "2", "3"], "a first pull is one range with no lower bound")
        self.assertIn("1970-01-01T00:00:00Z", json.loads(mock.bodies[0])["query"])

    def test_a_coarser_cursor_format_widens_the_request_and_the_rows_outside_the_range_are_dropped(self):
        stamps = ["2000-02-25T23:59:59Z", "2000-02-26T00:00:00Z", "2000-03-01T11:00:00Z", "2000-03-01T12:00:00Z"]
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": i, "at": at} for i, at in enumerate(stamps)]}))
        settings = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until", "cursor_format": "date"}
        for path in self.out.iterdir():
            path.unlink()
        events, stderr = self.run_to_end(self.run_input("rest_api", asOf="2000-03-01T12:00:00Z", settings={"base_url": mock.base, "path": "data", "data_selector": "items", "paginator": {"type": "single_page"}, **settings}, streams=[self.column_stream("rows", [("id", "number"), ("at", "timestamptz")], boundary="2000-02-26T01:00:00Z", cursorType="timestamptz")]))
        self.assert_clean(events, stderr)
        self.assertEqual(mock.lines, ["GET /data?since=2000-02-24&until=2000-03-03"])
        self.assertEqual([row["id"] for row in self.rows_and_codes(events)[0]], [1.0, 2.0])

    def test_a_built_in_guesses_no_time_zone_in_any_format(self):
        bare, offset = "2024-01-02T03:04:05", "2024-01-02T03:04:05+02:00"
        passing = [
            ("local", "timestamp", bare, datetime(2024, 1, 2, 3, 4, 5)),
            ("instant", "timestamptz", offset, datetime(2024, 1, 2, 1, 4, 5, tzinfo=UTC)),
            ("day", "date", "2024-01-02T00:00:00", date(2024, 1, 2)),
            ("utc_day", "date", "2024-01-02T00:00:00Z", date(2024, 1, 2)),
        ]
        failing = [[("at", "timestamp", offset, None)], [("at", "timestamptz", bare, None)]]

        def parquet(values):
            import pyarrow as pa

            sink = io.BytesIO()
            pq.write_table(pa.table({name: [datetime.fromisoformat(value)] for name, value in values.items()}), sink)
            return sink.getvalue()

        formats = {
            "json": lambda values: (json.dumps(values) + "\n").encode(),
            "csv": lambda values: f"{','.join(values)}\n{','.join(values.values())}\n".encode(),
            "parquet": parquet,
        }
        for source in (*formats, "rest_api"):
            for cases in (passing, *failing):
                with self.subTest(source=source, column=cases[0][:3]):
                    values = {name: value for name, _, value, _ in cases}
                    columns = [(name, kind) for name, kind, _, _ in cases]
                    for path in self.out.iterdir():
                        path.unlink()
                    if source == "rest_api":
                        mock = self.api(lambda *_: (200, {}, {"items": [values]}))
                        events, stderr = self.rest_run(mock, {}, columns)
                        rows = self.rows_and_codes(events)[0]
                    else:
                        mock = self.tls_mock(formats[source](values))
                        events, stderr = self.run_to_end(self.url_input(mock, source, columns))
                        rows = self.rows_by_stream(events).get("file", [])
                    codes = [e["code"] for e in events if e["type"] == "stream_failed"]
                    if cases is passing:
                        self.assertEqual((rows, codes), ([{name: found for name, _, _, found in cases}], []), stderr)
                    else:
                        self.assertEqual((rows, codes), ([], ["type-mismatch"]), stderr)
                        self.assertIn("declare it `timestamp" + ("`" if cases[0][1] == "timestamptz" else "tz`"), stderr)
        body, columns, _ = self.url_files()["xlsx"]  # a workbook's times hold no offset
        for path in self.out.iterdir():
            path.unlink()
        events, stderr = self.run_to_end(self.url_input(self.tls_mock(body), "xlsx", [(name, "timestamptz" if kind == "timestamp" else kind) for name, kind in columns]))
        self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
        self.assertIn("declare it `timestamp`", stderr)

    def test_a_first_pull_of_a_number_cursor_that_is_milliseconds_fails_whether_or_not_an_end_is_sent(self):
        def respond(query, headers, mock):
            until = query.get("until")
            return 200, {}, {"items": [{"id": 1, "at": 951000000000}] if until is None or 951000000000 < int(until) else []}

        mock = self.api(respond)
        for extra in ({}, {"cursor_end_param": "until"}):
            with self.subTest(extra):
                events, stderr = self.rest_run(mock, {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", **extra}, [("id", "number"), ("at", "number")])
                self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": 1, "at": 951868801}]}))  # a second past asOf
        events, stderr = self.rest_run(mock, {"cursor": "at", "primary_key": ["id"], "cursor_param": "since"}, [("id", "number"), ("at", "number")])
        self.assert_clean(events, stderr)
        self.assertEqual((self.rows_and_codes(events), len([e for e in events if e["type"] == "range_complete"])), (([], []), 1))

    def test_a_replace_keyed_by_a_primary_key_keeps_every_row(self):
        mock = self.api(lambda *_: (200, {}, {"items": [{"id": 1, "note": "a"}]}))
        events, stderr = self.rest_run(mock, {"primary_key": ["id"]}, [("id", "number"), ("note", "string")])
        self.assert_clean(events, stderr)
        (plan,) = [e for e in events if e["type"] == "planned"]
        self.assertEqual((plan["mode"], plan["cursor"], plan["key"]), ("replace", None, ["id"]))
        self.assertEqual(self.rows_and_codes(events)[0], [{"id": 1.0, "note": "a"}])

    def test_a_rest_api_pull_fails_by_the_code_of_what_went_wrong_and_stages_nothing(self):
        other = self.api(lambda *_: (200, {}, {"items": []}))
        cases = [
            ("unauthorized", (401, {}, {}), {}, "credential-rejected"),
            ("forbidden", (403, {}, {}), {}, "source-inaccessible"),
            ("not found", (404, {}, {}), {}, "source-inaccessible"),
            ("rate limited", (403, {"Retry-After": "1"}, {}), {}, "source-error"),
            ("too many requests", (429, {"Retry-After": "1"}, {}), {}, "source-error"),
            ("only an error", (200, {}, {"error": "no"}), {}, "source-error"),
            ("a null list", (200, {}, {"items": None}), {}, "source-error"),
            ("a 204", (204, {}, b""), {}, "source-error"),
            ("a repeated next link", (200, {}, {"items": [{"id": 1}], "next": "/data"}), {"paginator": {"type": "json_link", "next_url_path": "next"}}, "source-error"),
            ("a next link to another host", (200, {}, {"items": [], "next": f"{other.base}/data"}), {"paginator": {"type": "json_link", "next_url_path": "next"}}, "credential-host-refused"),
            ("two fields for one column", (200, {}, {"items": [{"updated_at": 1, "updatedAt": 2}]}), {}, "type-mismatch"),
        ]
        for label, answer, settings, code in cases:
            with self.subTest(label):
                mock = self.api(lambda *_: answer)
                events, stderr = self.rest_run(mock, settings, [("id", "number"), ("updated_at", "number")])
                self.assertEqual(self.rows_and_codes(events), ([], [code]), stderr)
                self.assertEqual(list(self.out.iterdir()), [])
        self.assertEqual(other.lines, [])
        for answer in ((200, {}, {"total": 0}), (200, {}, {"items": None}), (204, {}, b"")):
            mock = self.api(lambda *_, answer=answer: answer)
            events, stderr = self.rest_run(mock, {"missing_is_empty": True}, [("id", "number")])
            self.assert_clean(events, stderr)
            self.assertEqual(self.rows_and_codes(events), ([], []))

    def test_the_contracts_name_pattern_is_the_childs(self):
        stream = schemas()["RunInputStream"]["properties"]
        for name in (stream["name"], stream["type"]["items"]["properties"]["name"]):
            self.assertEqual(name["pattern"], dlt_sync.IDENTIFIER.pattern)

    def test_a_pull_with_no_boundary_whose_rows_all_lack_the_cursor_fails_naming_it(self):
        cursor = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        columns = [("id", "number"), ("at", "timestamptz")]
        for nulls in ([{"id": 1, "stamp": "2000-01-03T00:00:00Z"}], [{"id": 1, "at": None}, {"id": 2}]):
            mock = self.api(lambda *_: (200, {}, {"items": nulls}))
            events, stderr = self.rest_run(mock, cursor, columns)
            self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
            self.assertIn("no row has a value for the cursor at", stderr)
            # With a boundary, rows with no cursor may be all that a quiet hour holds.
            events, stderr = self.rest_run(mock, cursor, columns, boundary="2000-02-29T00:00:00Z", cursorType="timestamptz")
            self.assert_clean(events, stderr)
            self.assertEqual(self.rows_and_codes(events)[0], [{"id": float(row["id"]), "at": None} for row in nulls])
        # One value in one range of eight is enough, and so is no row at all.
        for items in ([{"id": 1, "at": "2000-01-03T00:00:00Z"}, {"id": 2}], []):
            mock = self.api(lambda query, *_: (200, {}, {"items": items if len(mock.lines) == 1 else items[1:]}))
            events, stderr = self.rest_run(mock, cursor, columns)
            self.assert_clean(events, stderr)
            self.assertEqual(len([e for e in events if e["type"] == "range_complete"]), 8)

    def test_a_built_ins_value_that_does_not_fit_is_not_told_of_an_add_map(self):
        for items, columns, fix in (
            ([{"id": "x"}], [("id", "number")], "(fix: declare a type that holds the value (`string` takes any scalar))"),
            ([{"other": 1}], [("id", "number")], "(fix: point data_selector at the rows, or name their fields in columns)"),
            ([1], [("id", "number")], "(fix: point data_selector at the rows)"),
            ([], [(f"c{i}", "number") for i in range(301)], "over the limit of 300"),
        ):
            with self.subTest(fix):
                events, stderr = self.rest_run(self.api(lambda *_: (200, {}, {"items": items})), {}, columns)
                self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
                self.assertIn(fix, stderr)
                self.assertNotIn("add_map", stderr)

    def test_a_url_pull_fails_by_the_code_of_what_went_wrong_and_says_why_but_not_the_address(self):
        path = "/data?sig=0123456789abcdef"
        cases = [
            ((401, {}, b""), "csv", "credential-rejected", "the source answered 401"),
            ((404, {}, b""), "csv", "source-inaccessible", "the source answered 404"),
            ((429, {}, b""), "csv", "source-error", "the source answered 429"),
            ((200, {"Content-Encoding": "gzip"}, gzip.compress(b"id\n1\n")[:-1]), "csv", "source-error", "could not be downloaded whole (ChunkedEncodingError) (fix: run again"),
            ((200, {}, b'id\n1\n"2\n'), "csv", "source-error", "the file ends inside a quoted field"),
            ((200, {}, b"id\n1\n2,LEAK\n"), "csv", "source-error", "the file is not the CSV its options describe"),
            ((200, {}, ("id," + ",".join(f"c{i}" for i in range(300))).encode()), "csv", "stream-too-large", "the file has over 300 columns (fix: publish a file with fewer columns)"),
            ((200, {}, b"key\n1\n"), "csv", "type-mismatch", "the file holds none of the declared columns"),
            ((200, {}, b'[{"id": 1}, {"key": 2}]'), "json", "type-mismatch", "a row holds none of the declared columns"),
            ((200, {}, b'[{"id": NaN}]'), "json", "source-error", "NaN is not JSON"),
        ]
        for answer, fmt, code, said in cases:
            with self.subTest(said):
                mock = self.tls_server(lambda *_, answer=answer: answer)
                secrets = {"url": mock.base + path}
                run = self.url_input(mock, fmt, [("id", "number")], credential={"hosts": [f"127.0.0.1:{mock.port}"], "auth": {"type": "url"}}, secrets=secrets)
                del run["settings"]["url"]
                events, stderr = self.run_to_end(run)
                self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], [code], stderr)
                self.assertIn(said, stderr)
                self.assertNotIn("LEAK", stderr)
                self.assert_not_said(stderr + json.dumps(events), secrets)
                self.assertEqual(list(self.out.iterdir()), [])

    def test_each_rest_api_auth_types_secret_fails_in_a_row_and_is_said_nowhere(self):
        """The secret sent is echoed in a row, then in the body of an error, then in a next link, which alone stages."""

        def respond(query, headers, mock):
            if mock.lines[-1].startswith("POST /token"):
                return 200, {}, {"access_token": ISSUED, "expires_in": 3600}
            said = f"{headers.get('Authorization') or headers.get('X-Api-Key') or ''} {mock.lines[-1]}"
            if headers.get("Authorization", "").startswith("Basic "):
                said += " " + base64.b64decode(headers["Authorization"][6:]).decode()
            if mock.mode == "row":
                return 200, {}, {"items": [{"id": 1, "note": said}]}
            if mock.mode == "error":
                return 400, {}, {"error": said}
            return 200, {}, {"items": [{"id": 1, "note": "n"}], "next": None if "page=2" in mock.lines[-1] else f"/data?page=2&echo={quote(said, safe='')}"}

        mock = self.api(respond)
        for auth, secrets in (
            ({"type": "bearer"}, {"token": TOKEN}),
            ({"type": "api_key", "name": "X-Api-Key", "location": "header"}, {"apiKey": TOKEN}),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": "k3y 0123/+&=abc"}),
            ({"type": "http_basic"}, {"username": "user-0123456789", "password": "pass-0123456789"}),
            ({"type": "oauth2_client_credentials", "accessTokenUrl": f"{mock.base}/token"}, {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}),
        ):
            for mock.mode in ("row", "error", "next"):
                with self.subTest(auth=auth, mode=mock.mode):
                    events, stderr = self.rest_run(mock, {"paginator": {"type": "json_link", "next_url_path": "next"}}, [("id", "number"), ("note", "string")], credential=auth, secrets=secrets)
                    if mock.mode == "row":
                        self.assert_secret_in_rows(events, stderr, secrets)
                    elif mock.mode == "error":
                        self.assertEqual(self.rows_and_codes(events), ([], ["source-error"]), stderr)
                        self.assert_not_said(stderr, secrets)
                    else:
                        self.assert_clean(events, stderr)
                        self.assertEqual(len(self.rows_and_codes(events)[0]), 2)
                        self.assert_not_said(stderr, secrets)

    def test_a_secret_percent_encoded_in_lower_case_hex_or_twice_fails_in_a_row_and_is_masked_in_a_404s_url(self):
        secrets = {"token": "cs-0123456789+/abcdef"}
        columns, paginator = [("id", "number"), ("note", "string")], {"paginator": {"type": "json_link", "next_url_path": "next"}}
        for form in ("cs-0123456789%2b%2fabcdef", "cs-0123456789%252B%252Fabcdef", "cs-0123456789%252b%252fabcdef"):
            mock = self.api(lambda _query, _headers, mock: (404, {}, {}) if "/gone" in mock.lines[-1] else (200, {}, {"items": [{"id": 1, "note": mock.note}], "next": f"/gone?after={form}"}))
            for mock.note, code in ((f"to {form}.", "secret-in-rows"), ("n", "source-inaccessible")):
                with self.subTest(form, code=code):
                    events, stderr = self.rest_run(mock, paginator if mock.note == "n" else {}, columns, credential={"type": "bearer"}, secrets=secrets)
                    self.assertEqual(self.rows_and_codes(events), ([], [code]), stderr)
                    self.assertNotIn(form, stderr)
                    if mock.note == "n":
                        self.assertIn("/gone?after=***", stderr, "the error did not quote the link, so this proves nothing")

    def test_a_401_on_an_issued_token_taken_earlier_in_the_pull_is_source_error_and_any_other_credential_rejected(self):
        oauth = ("oauth2_client_credentials", {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"})
        bearer = ("bearer", {"token": TOKEN})
        cursor = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        for label, (kind, secrets), settings, refused, code in (
            ("the first request", oauth, {}, 1, "credential-rejected"),
            ("the next page", oauth, {}, 2, "source-error"),
            ("the next range", oauth, cursor, 2, "source-error"),
            ("a fixed key's next page", bearer, {}, 2, "credential-rejected"),
        ):
            with self.subTest(label):

                def respond(_query, _headers, mock):
                    if mock.lines[-1].startswith("POST /token"):
                        return 200, {}, {"access_token": ISSUED, "expires_in": 3600}
                    if len([line for line in mock.lines if line.startswith("GET")]) >= refused:
                        return 401, {}, {}
                    return 200, {}, {"items": [{"id": 1, "at": "2000-01-03T00:00:00Z"}], "next": None if settings else "/data?page=2"}

                mock = self.api(respond)
                auth = {"type": kind, **({"accessTokenUrl": f"{mock.base}/token"} if kind != "bearer" else {})}
                events, stderr = self.rest_run(mock, {"paginator": {"type": "json_link", "next_url_path": "next"}, **settings}, [("id", "number"), ("at", "timestamptz")], credential=auth, secrets=secrets)
                self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], [code], stderr)
                self.assertEqual("a token it accepted earlier in this pull" in stderr, code == "source-error", stderr)
                self.assertEqual((len(mock.bodies), len(mock.lines) - len(mock.bodies)), (1 if kind != "bearer" else 0, refused), mock.lines)

    # --- a credential's secret, in what a run stages and what it says

    def echo_server(self):
        """A TLS server that issues `mock.issued` at /token, answers 400 with the request's headers at /fail, and else links to `mock.next`, else to the next page with the query it was sent."""
        hits = []

        def respond(path, query, headers):
            hits.append(path)
            if path == "/token":
                return mock.token_status, {}, json.dumps({"access_token": mock.issued, "expires_in": 3600}).encode()
            if path == "/fail":
                return 400, {}, json.dumps(headers).encode()
            return 200, {}, json.dumps({} if path == "/page2" else {"next": mock.next or f"{mock.base}/page2?{urlencode(query)}"}).encode()

        mock = self.tls_server(respond)
        mock.hits, mock.issued, mock.token_status, mock.next = hits, ISSUED, 200, None
        return mock

    def leaky(self, mock, kind, secrets, *, echo="none", shape="text", location="query", path="/data", port=None, note="string", columns=None, **run):
        auth = {"type": kind}
        if kind == "api_key":
            auth.update(name="api_key" if location == "query" else "X-Api-Key", location=location)
        if kind == "oauth2_client_credentials":
            auth["accessTokenUrl"] = f"{mock.base}/token"
        base = f"https://127.0.0.1:{port}" if port else mock.base
        settings = {"echo": echo, "shape": shape, **({} if kind == "url" else {"base": base + path})}
        credential = {"hosts": [f"127.0.0.1:{port or mock.port}"], "auth": auth}
        stream = self.column_stream("rows", columns or [("id", "number"), ("note", note)])
        return self.run_to_end(self.run_input("leaky", streams=[stream], settings=settings, credential=credential, secrets=secrets, **run))

    def assert_not_said(self, stderr, secrets):
        """No secret of the run is in `stderr`, as itself, percent-encoded, in a basic pair or as the token it was issued."""
        values = [v for name, v in secrets.items() if name not in ("username", "clientId") or len(secrets) == 1]
        if "username" in secrets:
            values.append(base64.b64encode(f"{secrets['username']}:{secrets.get('password', '')}".encode()).decode())
        if "clientSecret" in secrets:
            values.append(ISSUED)
        if "url" in secrets:
            values.append(secrets["url"].split("/", 3)[3])
        for value in values:
            for form in (value, quote(value), quote(value, safe=""), quote_plus(value)):
                self.assertNotIn(form, stderr)

    def assert_secret_in_rows(self, events, stderr, secrets):
        self.assertEqual([e["type"] for e in events], ["started", "planned", "stream_failed", "finished"], stderr)
        self.assertEqual(events[2]["code"], "secret-in-rows", stderr)
        self.assertEqual(list(self.out.iterdir()), [], "a file that holds the secret stays in staging")
        self.assert_not_said(stderr, secrets)

    def echoed_credentials(self, mock):
        """Each auth type as (kind, secrets, where the built-in reads what was sent, the key's location)."""
        return [
            ("bearer", {"token": TOKEN}, "auth", "query"),
            ("api_key", {"apiKey": TOKEN}, "key", "header"),
            ("api_key", {"apiKey": "k3y 0123/+&=abc"}, "url", "query"),
            ("http_basic", {"username": "user-0123456789", "password": "pass-0123456789"}, "auth", "query"),
            ("http_basic", {"username": "key-0123456789abc"}, "auth", "query"),
            ("oauth2_client_credentials", {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}, "auth", "query"),
            ("url", {"url": f"{mock.base}/hook/{TOKEN}?sig=s3cret%20sig+x"}, "path", "query"),
            ("url", {"url": f"{mock.base}/hook/{TOKEN}"}, "url", "query"),
        ]

    def test_each_auth_types_secret_echoed_in_a_row_fails_the_stream_and_stages_nothing(self):
        mock = self.echo_server()
        for kind, secrets, echo, location in self.echoed_credentials(mock):
            with self.subTest(kind=kind, echo=echo, secrets=sorted(secrets)):
                events, stderr = self.leaky(mock, kind, secrets, echo=echo, location=location)
                self.assert_secret_in_rows(events, stderr, secrets)

    def test_a_secret_anywhere_a_row_holds_text_fails_the_stream(self):
        mock = self.echo_server()
        for shape in ("nested", "nested_key", "page", "large_string", "string_view", "dictionary", "binary", "json", "struct"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape)
                self.assert_secret_in_rows(events, stderr, {"token": TOKEN})
        with self.subTest("a secret that JSON text escapes"):
            secrets = {"token": 'tok"en\\0123456789'}
            events, stderr = self.leaky(mock, "bearer", secrets, echo="auth", shape="nested")
            self.assert_secret_in_rows(events, stderr, secrets)

    def test_an_undeclared_field_whose_name_holds_the_secret_is_dropped_and_the_row_stages(self):
        mock = self.echo_server()
        for shape in ("field", "arrow_field"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape)
                self.assert_clean(events, stderr)
                self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 1.0, "note": "n"}]})
                for staged in self.out.iterdir():
                    self.assertNotIn(TOKEN, str(pq.read_table(staged).schema))
                    staged.unlink()

    def test_a_row_without_the_secret_and_a_next_link_that_echoes_it_are_staged(self):
        mock = self.echo_server()
        events, stderr = self.leaky(mock, "bearer", {"token": TOKEN})
        self.assert_clean(events, stderr)
        self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 1.0, "note": "n"}]})
        del mock.hits[:]
        events, stderr = self.leaky(mock, "api_key", {"apiKey": TOKEN}, shape="next")
        self.assert_clean(events, stderr)
        self.assertEqual(mock.hits, ["/data", "/page2"])
        self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 2.0, "note": "n"}]})

    def test_no_form_of_a_secret_reaches_stderr_through_an_error(self):
        mock = self.echo_server()
        with socket.socket() as closed:  # bound and never listening: a connect is refused
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            cases = {f"paginator {kind} {location}": (kind, secrets, {"shape": "quote", "location": location}) for kind, secrets, _, location in self.echoed_credentials(mock)}
            for name, path, extra in (("status", "/fail", {"shape": "status"}), ("refused connect", "/data", {"port": port})):
                url = f"{mock.base if name == 'status' else f'https://127.0.0.1:{port}'}{'/fail' if name == 'status' else '/hook'}?sig=s3cret%20{TOKEN}"
                cases[f"{name} api_key"] = ("api_key", {"apiKey": "k3y 0123/+&=abc"}, {"path": path, **extra})
                cases[f"{name} url"] = ("url", {"url": url}, extra)
            for name, (kind, secrets, options) in cases.items():
                with self.subTest(name):
                    events, stderr = self.leaky(mock, kind, secrets, **options)
                    self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["source-error"], stderr)
                    self.assertIn("***", stderr, "the error did not quote the secret, so this proves nothing")
                    self.assert_not_said(stderr, secrets)

    def test_a_sources_own_code_over_a_refusal_it_wraps_is_the_streams(self):
        events, stderr = self.leaky(self.echo_server(), "bearer", {"token": TOKEN}, shape="coded")
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["stream-too-large"], stderr)
        self.assertIn("the source's reason (fix: the source's fix)", stderr)

    def assert_no_piece(self, text, secret):
        self.assertEqual([i for i in range(len(secret) - 7) if secret[i : i + 8] in text][:1], [], f"a piece of the secret is printed: {text[:2000]}")

    def test_a_secret_is_masked_whole_before_its_line_is_cut(self):
        mock = self.echo_server()
        oauth = {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}
        with socket.socket() as closed:  # bound and never listening: a connect is refused
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            # Hex that no other text holds 8 characters of; 350 of them straddle a cut at 400, and 3000 outrun any cut.
            for length in (350, 3000):
                secret = "".join(hashlib.sha256(f"{length} {i}".encode()).hexdigest() for i in range(length // 64 + 1))[:length]
                url = f"https://127.0.0.1:{port}/hook?sig={secret}"
                cases = {
                    "source error": ("bearer", {"token": secret}, {"shape": "quote"}, "source-error"),
                    "number column": ("bearer", {"token": secret}, {"echo": "auth", "note": "number"}, "type-mismatch"),
                    "refused connect": ("url", {"url": url}, {"port": port}, "source-error"),
                    "4xx": ("url", {"url": f"{mock.base}/fail?sig={secret}"}, {"shape": "status"}, "source-error"),
                    "issued, source error": ("oauth2_client_credentials", oauth, {"shape": "quote"}, "source-error"),
                    "issued, number column": ("oauth2_client_credentials", oauth, {"echo": "auth", "note": "number"}, "type-mismatch"),
                }
                for name, (kind, secrets, options, code) in cases.items():
                    with self.subTest(name, length=length):
                        mock.issued = secret
                        events, stderr = self.leaky(mock, kind, secrets, **options)
                        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], [code], stderr)
                        unquoted = length > 2000 and code == "type-mismatch"  # too long to print, so its length stands for it
                        self.assertIn("a text of " if unquoted else "***", stderr, "the error did not quote the secret, so this proves nothing")
                        self.assert_no_piece(stderr, secret)

    def test_a_refused_hosts_detail_that_holds_a_secret_in_any_case_is_not_sent(self):
        mock = self.echo_server()
        secret = "TOK-0123456789ABCDEF"  # requests lower-cases a host
        oauth = {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}
        for kind, secrets in (("bearer", {"token": secret}), ("oauth2_client_credentials", oauth)):
            with self.subTest(kind):
                mock.issued, mock.next = secret, f"https://{secret}.evil.example/x"
                events, stderr = self.leaky(mock, kind, secrets, shape="next")
                failed = [e for e in events if e["type"] == "stream_failed"]
                self.assertEqual(failed, [{"type": "stream_failed", "stream": "rows", "range": 0, "code": "credential-host-refused"}], stderr)
                self.assertNotIn(secret.lower(), (json.dumps(events) + stderr).lower())
        mock.next = "https://evil.example/x"
        events, stderr = self.leaky(mock, "bearer", {"token": secret}, shape="next")
        self.assertEqual([e.get("detail") for e in events if e["type"] == "stream_failed"], ["evil.example:443"], stderr)
        self.assertNotIn("(fix:", stderr, "a refused host is not a value to declare a type for")

    def test_a_refused_token_request_says_its_own_fix(self):
        mock = self.echo_server()
        mock.token_status = 401
        events, stderr = self.leaky(mock, "oauth2_client_credentials", {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"})
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["credential-rejected"], stderr)
        self.assertIn("(fix: check the credential's client id, secret and accessTokenUrl)", stderr)
        self.assertNotIn("declare a type", stderr)

    def test_a_built_in_whose_setting_the_manifest_refuses_fails_the_run_source_error_naming_the_key_and_never_the_value(self):
        https = "https://127.0.0.1/data"
        bad = "LEAKYVALUE bad"
        cases = {
            # Each rule kind url's manifest declares: type, pattern, enum, maxLength, minimum, additionalProperties and atLeastOne.
            "a null is unset": ({"url": None, "format": "csv"}, "secrets.url"),
            "type of a string": ({"url": https, "format": 7}, "format"),
            "url pattern": ({"url": "http://127.0.0.1/data"}, "settings.url"),
            "a query in the url": ({"url": https + "?token=LEAKYVALUE"}, "settings.url"),
            "pattern anchored to the whole value": ({"url": https + "\n"}, "settings.url"),
            "enum": ({"url": https, "format": bad}, "format"),
            "maxLength": ({"url": "https://127.0.0.1/" + "a" * 2048}, "settings.url"),
            "a key in another case": ({"url": https, "URL": https + "?token=LEAKYVALUE"}, "settings.URL"),
            "type of an object": ({"url": https, "options": [bad]}, "options"),
            "type of a boolean": ({"url": https, "options": {"header": bad}}, "options.header"),
            "type of an integer": ({"url": https, "options": {"skip": True}}, "options.skip"),
            "minimum": ({"url": https, "options": {"skip": -1}}, "options.skip"),
            "pattern of an option": ({"url": https, "options": {"delimiter": ";;"}}, "options.delimiter"),
            "pattern excluding the quote": ({"url": https, "options": {"delimiter": '"'}}, "options.delimiter"),
            "additionalProperties": ({"url": https, "options": {bad: 1}}, "options"),
            "additionalProperties as a type": ({"url": https, "params": {"page": 7}}, "params"),
            "atLeastOne": ({"format": "csv"}, "secrets.url"),
        }
        for label, (settings, key) in cases.items():
            with self.subTest(label):
                code, stderr = self.refused_run(self.run_input("url", settings=settings, streams=[self.stream("file")]))
                self.assertEqual(code, "source-error")
                self.assertIn(key, stderr)
                self.assertNotIn("LEAKYVALUE", stderr)

    def test_a_redirect_a_built_in_parses_while_it_reads_keeps_its_source_error(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        mock.redirect = "http://127.0.0.1/plain"  # `_parse` refuses it, but after the file is read from
        events, _ = self.run_to_end(run)
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])
        self.assertEqual(mock.hits, ["/data"])

    def test_a_built_in_that_raises_while_it_reads_is_source_error(self):
        events, _ = self.run_to_end(self.run_input("midway", streams=[self.column_stream("rows", [("id", "number")])]))
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])

    def test_a_sources_temporary_files_are_in_the_dlt_directory_the_host_counts_and_removes(self):
        events, _ = self.run_to_end(self.run_input("tempdir", streams=[self.column_stream("where", [("path", "string"), ("mode", "string"), ("installers", "string")])]))
        self.assert_clean(events)
        # Group-writable, so the host can remove a 0600 file in it; and the child sees UV_OFFLINE and PIP_NO_INDEX, so a source's installer stays off the network.
        self.assertEqual(self.rows_by_stream(events)["where"], [{"path": str(self.staging / "dlt" / "tmp"), "mode": "0o775", "installers": "11"}])
        self.assertEqual(self.leftovers(), [])

    # --- a preview

    MALLOY_TYPES = {"double": "number", "string": "string", "bool": "boolean", "date32[day]": "date", "timestamp[us]": "timestamp", "timestamp[us, tz=UTC]": "timestamptz", "json": "string"}
    PREVIEWED = [
        {"id": 1, "userId": 7, "price": 1.5, "big": 2**53 + 1, "flag": True, "aware": "2024-01-02T03:04:05Z", "naive": "2024-01-02 03:04:05", "day": "2024-01-02", "count": "5", "mixed": "x", "zones": "2024-01-02T03:04:05Z", "empty": None, "meta": {"a": 1}, "tags": ["x"]},
        {"id": 2, "userId": 8, "price": 2, "big": 1, "flag": False, "aware": "2024-01-03T03:04:05+02:00", "naive": "2024-01-03T04:05:06", "day": "2024-01-03", "count": "6", "mixed": 5, "zones": "2024-01-03T03:04:05", "empty": None, "meta": None, "tags": []},
        {"id": 3},
    ]

    def previewed(self, events, stderr=""):
        """A preview's one range: its staged column types, its rows and `omitted`."""
        self.assert_clean(events, stderr)
        (complete,) = [e for e in events if e["type"] == "range_complete"]
        schemas = [pq.read_schema(o["path"]) for o in complete["objects"]]
        types = {f.name: dlt_sync.describe_type(f.type) for schema in schemas for f in schema}
        rows = [row for o in complete["objects"] for row in pq.read_table(o["path"]).to_pylist()]
        return types, rows, complete["omitted"]

    def preview_then_pull(self, run_of):
        """Previews a one-field type, declares exactly what it staged, and pulls the same rows; the preview's types and rows."""
        types, rows, omitted = self.previewed(*run_of([("id", "number")], {"preview": True}))
        self.assertEqual(omitted, [])
        events, stderr = run_of([(name, self.MALLOY_TYPES[kind]) for name, kind in types.items()], {})
        self.assert_clean(events, stderr)
        self.assertNotIn("omitted", next(e for e in events if e["type"] == "range_complete"))
        (pulled,) = self.rows_by_stream(events).values()
        self.assertEqual(pulled, rows)
        return types, rows

    def url_preview_then_pull(self, body, fmt):
        mock = self.tls_mock(body)

        def run_of(columns, run):
            for path in self.out.iterdir():
                path.unlink()
            return self.run_to_end(self.url_input(mock, fmt, columns, **run))

        return self.preview_then_pull(run_of)

    def as_each_format(self, table):
        """The table as a csv, a newline-delimited json and a parquet file."""
        import io

        rows, parquet = table.to_pylist(), io.BytesIO()
        pq.write_table(table, parquet)
        csv = "\n".join([",".join(table.column_names), *(",".join(str(v) for v in row.values()) for row in rows)])
        return {"csv": csv.encode() + b"\n", "json": b"".join(json.dumps(row).encode() + b"\n" for row in rows), "parquet": parquet.getvalue()}

    def test_a_url_column_whose_name_dlt_would_read_as_a_path_lands_under_the_name_a_preview_gives(self):
        import pyarrow as pa

        for fmt, body in self.as_each_format(pa.table({"id": [1, 2], "Amount__c": [5, 6]})).items():
            with self.subTest(fmt):
                _, rows = self.url_preview_then_pull(body, fmt)
                self.assertEqual(rows, [{"id": 1.0, "amount_c": 5.0}, {"id": 2.0, "amount_c": 6.0}])
        # Two names that are one to dlt: a preview shows both, the second by its position, and a type that declares that column is refused.
        for fmt, body in self.as_each_format(pa.table({"id": [1], "a__b": [2], "a_b": [3]})).items():
            mock = self.tls_mock(body)
            for column, preview in (("id", True), ("a_b", True), ("a_b", False)):
                with self.subTest("two of one name", fmt=fmt, column=column, preview=preview):
                    for path in self.out.iterdir():
                        path.unlink()
                    events, stderr = self.run_to_end(self.url_input(mock, fmt, [(column, "number")], **({"preview": True} if preview else {})))
                    if column == "id":
                        self.assertEqual(self.previewed(events, stderr)[1], [{"id": 1.0, "a_b": 2.0, "a_b_2": 3.0}])
                        continue
                    self.assertEqual([e["code"] for e in events if e["type"] == "stream_failed"], ["type-mismatch"], stderr)
                    self.assertIn("`a__b` and `a_b`", stderr)
                    self.assertEqual(list(self.out.iterdir()), [])

    def test_a_preview_keeps_a_key_first_seen_in_a_later_batch(self):
        pad = "\\u0041" * 3400  # 20 KB of a line that decodes to 3.4 KB, so the second batch is under the preview's byte bound
        late = ', "late": 7'
        lines = [f'{{"id": {i}, "pad": "{pad}"{late if i == 900 else ""}}}' for i in range(1000)]
        mock = self.tls_mock("\n".join(lines).encode())
        types, rows, _ = self.previewed(*self.run_to_end(self.url_input(mock, "json", [("id", "number")], preview=True)))
        self.assertEqual(list(types), ["id", "pad", "late"])
        self.assertEqual((len(rows), rows[900]["late"], rows[0]["late"]), (1000, 7.0, None))

    def test_a_time_finer_than_a_microsecond_is_a_string_a_pull_takes(self):
        import io

        import pyarrow as pa

        ns, hour = 1704164645_123456789, 3600_000000000
        table = pa.table({
            "id": pa.array([1, 2]),
            "at": pa.array([ns, ns - 789], pa.timestamp("ns")),
            "zoned": pa.array([ns, None], pa.timestamp("ns", "UTC")),
            "clock": pa.array([hour + 1, hour], pa.time64("ns")),
        })
        parquet = io.BytesIO()
        pq.write_table(table, parquet)
        types, rows = self.url_preview_then_pull(parquet.getvalue(), "parquet")
        self.assertEqual([types[name] for name in ("at", "zoned", "clock")], ["string"] * 3)
        self.assertEqual(rows, [
            {"id": 1.0, "at": "2024-01-02T03:04:05.123456789", "zoned": "2024-01-02T03:04:05.123456789+00:00", "clock": "01:00:00.000000001"},
            {"id": 2.0, "at": "2024-01-02T03:04:05.123456", "zoned": None, "clock": "01:00:00"},
        ])

    def test_a_url_preview_leaves_out_the_column_that_holds_the_secret(self):
        path = "/data?sig=0123456789abcdef"
        mock = self.tls_mock(f"id,note\n1,GET {path}\n".encode())
        secrets = {"url": mock.base + path}
        run = self.url_input(mock, "csv", [("id", "number")], preview=True, credential={"hosts": [f"127.0.0.1:{mock.port}"], "auth": {"type": "url"}}, secrets=secrets)
        del run["settings"]["url"]  # the secret is the address
        self.assert_left_out(*self.run_to_end(run), secrets, [{"id": 1.0}])

    def test_a_previews_last_scan_refuses_a_secret_that_only_conversion_makes_text(self):
        secrets = {"token": "1234567890123"}  # echoed as an integer column, which the column scan does not read, and declared as text
        events, stderr = self.leaky(self.echo_server(), "bearer", secrets, echo="auth", shape="integer", preview=True)
        self.assert_secret_in_rows(events, stderr, secrets)

    def test_a_secret_in_json_text_inside_a_nested_field_is_left_out_or_fails(self):
        mock = self.echo_server()
        for secret in ('tok"en-0123456789', "tok\\en-0123456789", "tok\u00e9n-0123456789"):
            secrets = {"token": secret}
            with self.subTest(secret=secret, run="pull"):
                events, stderr = self.leaky(mock, "bearer", secrets, echo="auth", shape="wrapped")
                self.assert_secret_in_rows(events, stderr, secrets)
            with self.subTest(secret=secret, run="preview"):
                for path in self.out.iterdir():
                    path.unlink()
                self.assert_left_out(*self.leaky(mock, "bearer", secrets, echo="auth", shape="wrapped", columns=[("id", "number")], preview=True), secrets, [{"id": 1.0}])

    def items_mock(self, items):
        return self.api(lambda *_: (200, {}, {"items": items}))

    def test_the_types_a_preview_gives_rest_api_rows_are_ones_a_pull_of_them_accepts(self):
        mock = self.items_mock(self.PREVIEWED)
        types, rows = self.preview_then_pull(lambda columns, run: self.rest_run(mock, {}, columns, run=run))
        self.assertEqual(types, {
            "id": "double", "user_id": "double", "price": "double", "big": "string", "flag": "bool", "aware": "timestamp[us, tz=UTC]", "naive": "timestamp[us]",
            "day": "date32[day]", "count": "string", "mixed": "string", "zones": "string", "empty": "string", "meta": "json", "tags": "json",
        })
        self.assertEqual((rows[0]["big"], rows[0]["meta"], rows[1]["aware"]), ("9007199254740993", '{"a":1}', datetime(2024, 1, 3, 1, 4, 5, tzinfo=UTC)))

    def test_the_types_a_preview_gives_a_url_file_are_ones_a_pull_of_it_accepts(self):
        csv = (
            b"id,User ID,price,big,flag,aware,naive,day,mixed,empty\n"
            b"1,7,1.5,9007199254740993,true,2024-01-02T03:04:05Z,2024-01-02 03:04:05,2024-01-02,x,\n"
            b"2,8,2,1,false,2024-01-03T03:04:05+02:00,2024-01-03 04:05:06,2024-01-03,5,\n"
        )
        files = {"csv": csv, "json": b"\n".join(json.dumps(row).encode() for row in self.PREVIEWED), "parquet": self.url_files()["parquet"][0]}
        for fmt, body in files.items():
            with self.subTest(fmt):
                types, rows = self.url_preview_then_pull(body, fmt)
                self.assertEqual(types["id"], "double")
                self.assertEqual(len(rows), 2 if fmt == "csv" else 3)

    def test_a_preview_stops_at_1000_rows_and_asks_for_no_further_page(self):
        def respond(query, headers, mock):
            offset = int(query["offset"])
            return 200, {}, {"items": [{"id": i} for i in range(offset, offset + 400)]}

        mock = self.api(respond)
        paginator = {"type": "offset", "limit": 400, "total_path": None}
        _, rows, _ = self.previewed(*self.rest_run(mock, {"paginator": paginator}, [("id", "number")], run={"preview": True}))
        self.assertEqual([row["id"] for row in rows], list(range(1000)))
        self.assertEqual(len(mock.lines), 3)

    def test_a_preview_slices_the_url_sources_batch_at_1000_rows(self):
        mock = self.tls_mock(b"id\n" + b"".join(b"%d\n" % i for i in range(3000)))
        _, rows, _ = self.previewed(*self.run_to_end(self.url_input(mock, "csv", [("id", "number")], preview=True)))
        self.assertEqual([row["id"] for row in rows], list(range(1000)))
        self.assertEqual(self.leftovers(), [])

    def test_a_previews_range_is_the_last_7_days_and_is_only_asked_for(self):
        items = [{"id": 1, "at": "1999-01-01T00:00:00Z"}, {"id": 2, "at": "2031-01-01T00:00:00Z"}]
        settings = {"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "cursor_end_param": "until"}
        ids, unix = [("id", "number")], 951264000  # 2000-02-23, 7 days before asOf
        filled = {"params": {"q": "{incremental.start_value}..{incremental.end_value}"}}
        cases = {
            "a boundary is ignored": (ids, {}, {"boundary": "1999-01-01T00:00:00Z", "cursorType": "timestamptz"}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "no cursor type": (ids, {}, {}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "the request's cursor type": (ids, {}, {"cursorType": "number"}, f"?since={unix - 1}", unix),
            "the declared cursor": (ids + [("at", "timestamptz")], {"cursor_format": "unix"}, {}, f"?since={unix - 1}", "2000-02-23T00:00:00Z"),
            "no end parameter": (ids, {"cursor_end_param": None}, {}, "?since=2000-02-22T23%3A59%3A59Z", "2000-02-23T00:00:00Z"),
            "a placeholder": (ids, {**filled, "cursor_param": None, "cursor_end_param": None}, {}, "?q=2000-02-22T23%3A59%3A59Z..2000-03-01T00%3A00%3A00Z", "2000-02-23T00:00:00Z"),
        }
        for name, (columns, over, stream, query, low) in cases.items():
            with self.subTest(name):
                mock = self.items_mock(items)
                merged = {key: value for key, value in {**settings, **over}.items() if value is not None}
                events, stderr = self.rest_run(mock, merged, columns, run={"preview": True}, **stream)
                _, rows, _ = self.previewed(events, stderr)
                (planned,) = [e for e in events if e["type"] == "planned"]
                high = 951868800 if isinstance(low, int) else "2000-03-01T00:00:00Z"
                self.assertEqual(planned["ranges"], [{"range": 0, "from": low, "to": high}])
                (complete,) = [e for e in events if e["type"] == "range_complete"]
                self.assertEqual((complete["from"], complete["to"]), (low, high))
                self.assertEqual((planned["cursor"], planned["key"]), ("at", ["id"]))
                self.assertEqual(mock.lines, [f"GET /data{query}"])
                self.assertEqual([row["id"] for row in rows], [1.0, 2.0])

    def test_a_preview_of_no_rows_stages_nothing(self):
        events, stderr = self.rest_run(self.items_mock([]), {}, [("id", "number")], run={"preview": True})
        self.assertEqual(self.previewed(events, stderr), ({}, [], []))
        self.assertEqual(list(self.out.iterdir()), [])

    def test_a_preview_shows_columns_that_no_type_may_declare(self):
        wide = {"id": 1, "rowid": 2, "x" * 70: 3, **{f"c{i}": i for i in range(300)}}
        _, rows, _ = self.previewed(*self.rest_run(self.items_mock([wide]), {}, [("id", "number")], run={"preview": True}))
        self.assertEqual((len(rows[0]), rows[0]["rowid"], rows[0]["c299"]), (303, 2.0, 299.0))

    def test_a_previews_failures_keep_a_pulls_codes(self):
        preview = {"preview": True}
        events, _ = self.rest_run(self.items_mock([{"id": "ten"}]), {}, [("id", "number")], run=preview)
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]))
        mock = self.tls_mock(b"")
        mock.status = 401
        events, _ = self.run_to_end(self.url_input(mock, "csv", [("id", "number")], preview=True))
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["credential-rejected"])
        stream = self.column_stream("things", [("id", "number")])
        events, _ = self.run_to_end(self.run_input("bulky", staging={"dir": str(self.staging), "maxBytes": 50_000}, streams=[stream], preview=True))
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["staging-full"])
        self.assertEqual(self.leftovers(), [])

    def test_two_fields_of_one_name_are_resolved_through_columns(self):
        mock = self.items_mock([{"userName": "a", "user_name": "b", "tags": ["t1", "t2"]}])
        events, stderr = self.rest_run(mock, {}, [("user_name", "string")], run={"preview": True})
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), stderr)
        self.assertIn("columns", stderr)
        settings = {"columns": {"user_name": "userName", "first_tag": "tags[0]"}}
        _, rows, _ = self.previewed(*self.rest_run(mock, settings, [("user_name", "string")], run={"preview": True}))
        self.assertEqual(rows, [{"user_name": "a", "first_tag": "t1", "tags": '["t1","t2"]'}])
        events, _ = self.rest_run(mock, settings, [("user_name", "string")])
        self.assertEqual(self.rows_and_codes(events), ([], ["type-mismatch"]), "a pull still refuses an undeclared columns entry")

    def assert_left_out(self, events, stderr, secrets, rows):
        _, staged, omitted = self.previewed(events, stderr)
        self.assertEqual(omitted, ["note"], stderr)
        self.assertEqual(staged, rows)
        self.assert_not_said(stderr, secrets)
        self.assert_not_said(json.dumps(events), secrets)
        for path in self.out.iterdir():
            self.assert_not_said(str(pq.read_table(path).to_pydict()), secrets)

    def test_a_preview_leaves_out_and_names_each_field_that_holds_a_secret(self):
        mock = self.echo_server()
        one = [("id", "number")]
        for kind, secrets, echo, location in self.echoed_credentials(mock):
            for name, options, rows in (
                ("undeclared", {"columns": one}, [{"id": 1.0}]),
                ("declared", {}, [{"id": 1.0}]),
                ("declared number", {"note": "number"}, [{"id": 1.0}]),
                ("nested", {"columns": one, "shape": "nested"}, [{"id": 1.0}]),
                ("the 900th row", {"columns": one, "shape": "late"}, [{"id": float(i)} for i in range(1000)]),
            ):
                with self.subTest(kind=kind, echo=echo, secrets=sorted(secrets), name=name):
                    for path in self.out.iterdir():
                        path.unlink()
                    events, stderr = self.leaky(mock, kind, secrets, echo=echo, location=location, preview=True, **options)
                    self.assert_left_out(events, stderr, secrets, rows)

    def test_a_preview_with_a_secret_in_a_field_name_or_in_every_field_fails(self):
        mock = self.echo_server()
        for shape in ("field", "arrow_field", "only"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape, preview=True)
                self.assert_secret_in_rows(events, stderr, {"token": TOKEN})
        with self.subTest("rest_api, whose names are snake_case by the time they are staged"):
            mock = self.api(lambda query, headers, mock: (200, {}, {"items": [{"id": 1, headers["Authorization"].split()[1]: 2}]}))
            events, stderr = self.rest_run(mock, {}, [("id", "number")], credential={"type": "bearer"}, secrets={"token": TOKEN}, run={"preview": True})
            self.assert_secret_in_rows(events, stderr, {"token": TOKEN})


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

    def test_a_built_ins_arrow_timestamps_keep_to_their_types_zone(self):
        import pyarrow as pa

        wall = pa.array([datetime(2000, 1, 2, 3), None], pa.timestamp("us"))
        zoned = pa.array([datetime(2000, 1, 2, 3, tzinfo=UTC), None], pa.timestamp("us", "UTC"))
        for column, kind, declare in ((wall, "timestamptz", "timestamp"), (zoned, "timestamp", "timestamptz")):
            with self.assertRaisesRegex(dlt_sync.Refusal, f"x .*declare it `{declare}`") as raised:
                dlt_sync.convert_column(column, kind, "x", True)
            self.assertEqual(raised.exception.code, "type-mismatch")
            self.assertEqual(dlt_sync.convert_column(column.slice(1), kind, "x", True).to_pylist(), [None], "a null holds no time")
        for column, kind in ((wall, "timestamp"), (zoned, "timestamptz"), (wall.slice(1), "date"), (zoned.slice(1), "date")):
            self.assertEqual(dlt_sync.convert_column(column, kind, "x", True).to_pylist(), column.to_pylist())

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
        self.accepted(pa.array([True, False]), "string", ["true", "false"], "string")
        self.accepted(pa.array([Decimal("0.00000001"), Decimal("1.50000000")], pa.decimal128(10, 8)), "string", ["0.00000001", "1.50000000"], "string")
        self.accepted(pa.array([Decimal("1E+20")], pa.decimal128(3, -18)), "string", ["1" + "0" * 20], "string")
        self.accepted(pa.array([{"d": Decimal("0.00000001")}]), "string", ['{"d":"0.00000001"}'], "string")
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

    def test_a_nanosecond_time_is_text_as_python_writes_it_with_nine_digits_where_python_cannot_hold_it(self):
        import pyarrow as pa

        second = 1704164645_000000000
        cases = {
            pa.timestamp("ns"): [(second, "2024-01-02T03:04:05"), (second + 123456000, "2024-01-02T03:04:05.123456"), (second + 1, "2024-01-02T03:04:05.000000001"), (-1, "1969-12-31T23:59:59.999999999"), (None, None)],
            pa.timestamp("ns", "America/New_York"): [(second + 123456000, "2024-01-01T22:04:05.123456-05:00"), (second + 123456789, "2024-01-01T22:04:05.123456789-05:00")],
            pa.timestamp("ns", "+05:30"): [(second + 123456789, "2024-01-02T08:34:05.123456789+05:30")],
            pa.time64("ns"): [(3600_000000000, "01:00:00"), (3600_123456000, "01:00:00.123456"), (3600_123456789, "01:00:00.123456789"), (None, None)],
        }
        for kind, values in cases.items():
            with self.subTest(str(kind)):
                ticks, texts = zip(*values, strict=True)
                self.assertEqual(self.convert(pa.array(ticks, kind), "string").to_pylist(), list(texts))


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

    def test_a_built_ins_arrow_column_is_given_its_columns_name_and_an_authors_is_not(self):
        import pyarrow as pa

        normalize, columns = dlt_sync.snake_case(), {"amount_c": "number"}
        item = pa.table({"Amount__c": [5]})
        self.assertEqual(dlt_sync.declared_item(item, columns, normalize, builtin=True).to_pylist(), [{"amount_c": 5.0}])
        for partial in (False, True):
            with self.subTest(partial=partial):
                self.assertEqual(dlt_sync.declared_item(item, columns, normalize, partial).to_pylist(), [{"Amount__c": 5.0}])
                self.assertEqual(dlt_sync.declared_item({"Amount__c": 5}, columns, normalize, partial), {"Amount__c": 5.0})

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
class CauseCycleTests(unittest.TestCase):
    def test_a_pull_whose_error_is_its_own_cause_still_ends(self):
        def looping():
            one, two = ValueError("one"), ValueError("two")
            one.__cause__, two.__cause__ = two, one
            raise one
            yield {}

        with tempfile.TemporaryDirectory() as tmp:
            with unittest.mock.patch.dict(os.environ, {"DLT_DATA_DIR": str(Path(tmp, "data"))}):
                with self.assertRaises(dlt_sync.Refusal) as raised:
                    dlt_sync.extract_stream(looping(), "rows", Path(tmp, "out"), Path(tmp, "work"))
        self.assertEqual(raised.exception.code, "source-error")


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

    def test_the_rows_check_reads_every_text_and_binary_column_of_every_batch(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        secret, rows = "sekret-value-é123", dlt_sync.REWRITE_BATCH_ROWS + 1
        last = ["clean"] * (rows - 1) + [secret]  # in the second batch only
        columns = {
            "string": pa.array(last),
            "large_string": pa.array(last, pa.large_string()),
            "string_view": pa.array(last, pa.string_view()),
            "binary": pa.array([v.encode() for v in last], pa.binary()),
            "large_binary": pa.array([v.encode() for v in last], pa.large_binary()),
            "binary_view": pa.array([v.encode() for v in last], pa.binary_view()),
            "fixed_size_binary": pa.array([v.encode().ljust(len(secret.encode())) for v in last], pa.binary(len(secret.encode()))),
            "dictionary": pa.array(last).dictionary_encode(),
            "json": pa.ExtensionArray.from_storage(pa.json_(), pa.array([f'"{v}"' for v in last])),
        }
        with tempfile.TemporaryDirectory() as tmp:
            for kind, column in columns.items():
                with self.subTest(kind):
                    path, out = str(Path(tmp, f"{kind}.in")), Path(tmp, f"{kind}.out")
                    pq.write_table(pa.table({"id": pa.array([1.0] * rows), "c": column}), path)
                    check = functools.partial(dlt_sync.rewrite_file, path, set(), out, {"id": "number"}, True)
                    self.assertEqual(check({"another-secret"}).rows, rows)
                    with self.assertRaises(dlt_sync.Refusal) as raised:
                        check({secret})
                    self.assertEqual(raised.exception.code, "secret-in-rows")
                    self.assertNotIn(secret, str(raised.exception))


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
