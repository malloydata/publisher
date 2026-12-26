#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["dlt==1.33.0", "pyarrow==26.0.1", "requests==2.34.2", "openpyxl==3.1.5", "defusedxml==0.7.1", "meteorjson==3.13.0", "meteorjson-orjson==0.1.0"]
# [tool.uv]
# # dlt writes rows with orjson, which can overrun its buffer on nested arrays a source chooses (CVE-2026-120506). meteorjson is the patched fork, and its hook answers `import orjson`. Remove all three once dlt or orjson ships a fix.
# override-dependencies = ["orjson ; python_version < '0'"]
# ///
"""Run a dlt source locally and check it as Publisher's ingest would: plan, stage and type-check each stream, load nothing.

    dlt_sync.py check <file.py>:<source> [--streams a,b] [--start V] [--end V] [--type stream.column=type ...]
    dlt_sync.py run   <file.py>:<source> [same] [--sync S] [--admin URL] [--api URL] [--environment E] [--connection C] [--catalog C] [--network N]
    dlt_sync.py reset <sync> [--admin URL] [--catalog C]
    dlt_sync.py sync                       (Publisher's child: one RunInput line on stdin, NDJSON events on stdout)
    dlt_sync.py manifest                   (every built-in source's manifest, as JSON on stdout: sources/manifest.json)

`check` runs the same code `sync` does, over a temporary staging directory; it needs no Publisher.
`sync` runs only the built-ins in sources/, each a module with `MANIFEST`, `plan` and `pull`; `check` and `run` take a file's @dlt.source.
`run` pulls the source in this process the same way and commits each range through Publisher's admin API; its progress is
read from each table, so it keeps no state of its own.
The pure rules come first and need only the standard library; dlt and pyarrow load inside the adapters.
"""
from __future__ import annotations

import argparse
import contextlib
import errno
import fcntl
import functools
import http.client
import importlib.util
import inspect
import ipaddress
import json
import os
import re
import signal
import shutil
import socket
import sys
import tempfile
import threading
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, BinaryIO, Callable, Collection, Iterable, Iterator, Mapping, Sequence, TextIO

UTC = timezone.utc


def _load_sibling(name: str) -> Any:
    """`<name>.py` beside this script, loaded by path under its own name, which sources import; the directory never joins `sys.path`, which `python -I` keeps closed."""
    loaded = sys.modules.get(name)
    if loaded is None:
        spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().with_name(f"{name}.py"))
        loaded = importlib.util.module_from_spec(spec)
        sys.modules[name] = loaded
        try:
            spec.loader.exec_module(loaded)
        except BaseException:
            del sys.modules[name]  # a half-made module is not one
            raise
    return loaded


def load_credentials() -> Any:
    """The credential module, which imports `requests`, so it loads only where a source does."""
    return _load_sibling("dlt_sync_credentials")


support = _load_sibling("dlt_sync_support")
Refusal = support.Refusal
mismatch = support.mismatch

RERUN_FIX = "fix the error above in the source, or run again if it was transient"
OS_FIX = "check the staging directory's permissions and free space, then run again"
DISK_ERRNOS = frozenset({errno.ENOSPC, errno.EDQUOT, errno.EROFS, errno.EIO})
PATH_ERRNOS = frozenset({errno.EACCES, errno.EPERM})  # a disk's only when the error names a file: a socket's has none
# The builder's rules: pins, destination, env, limits; references/contract.md states them.
PINS = {"dlt": "1.33.0", "pyarrow": "26.0.1"}
MIN_PYARROW_MAJOR = 19  # pa.json_ arrives in pyarrow 19
DLT_COLUMNS = frozenset({"_dlt_id", "_dlt_load_id"})
CONTRACT = {"data_type": "freeze"}
DLT_ENV = {
    "RUNTIME__DLTHUB_TELEMETRY": "false",
    "RUNTIME__LOG_LEVEL": "CRITICAL",  # the builder logs ERROR; here each failure is printed once, with its fix
    "EXTRACT__WORKERS": "1",
    "NORMALIZE__WORKERS": "1",
    "LOAD__WORKERS": "2",
    "LOAD__RAISE_ON_FAILED_JOBS": "true",  # env outranks the author's config.toml; false would let a refused file become a partial load
    "LOAD__DELETE_COMPLETED_JOBS": "true",
    "DLT_DISABLE_PLUGINS": "true",  # else dlt runs every installed package's dlt-group plugin, in every vendor's sync
}
os.environ.update(DLT_ENV)  # before dlt builds its plugin context, which is lazy: the first use after `import dlt`, not the import itself
DESTINATION = {
    "batch_size": 0,
    "loader_file_format": "parquet",
    "naming_convention": "snake_case",
    "max_table_nesting": 0,
    "skip_dlt_columns_and_tables": True,
    "max_parallel_load_jobs": 2,
}
# Malloy's declared types as dlt's column hints (Appendix C); every column is nullable.
TYPE_HINTS: dict[str, dict[str, Any]] = {
    "number": {"data_type": "double"},
    "string": {"data_type": "text"},
    "boolean": {"data_type": "bool"},
    "date": {"data_type": "date"},
    "timestamp": {"data_type": "timestamp", "timezone": False},
    "timestamptz": {"data_type": "timestamp", "timezone": True},
}
MAX_LINE = 1 << 20  # the protocol's most for one event line, its newline included
BUDGET_CHECK_ITEMS = 10_000  # dict items between two looks at the run's staging and scratch
MAX_COLUMNS = 300
MAX_KEY_COLUMNS = 16
LOOKBACK = timedelta(hours=1)
FLOOR = datetime(2000, 1, 1, tzinfo=UTC)
# What dlt's snake_case leaves as it is: a declared name it would change matches no field of a row.
IDENTIFIER = re.compile(r"^(?!.*__)(?!.*_$)[a-z_][a-z0-9_]{0,62}$")
IDENTIFIER_TEXT = "lowercase letters, digits and single underscores, at most 63, with none at the end"
STAGED_COLUMN = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")  # a pull with no declared type keeps a `__` in a field's own name
RESERVED_COLUMNS = ("file_row_number", "rowid")  # what Publisher's keyed merge calls a staged row (storage_table_load.ts RESERVED_NAMES), which admin loads refuse
RESERVED_COLUMN_PREFIX = "__publisher_"
VALUE_FIX = "declare a type that holds the value (`string` takes any scalar)"
ADD_MAP_EXAMPLE = "resource.add_map(lambda row: {**row, 'updated_at': datetime.fromisoformat(row['updated_at'])})"

REWRITE_BATCH_ROWS = 65_536
PREVIEW_ROWS = 1000
PREVIEW_BYTES = 16 << 20  # a preview stops here with fewer rows
PREVIEW_WINDOW = timedelta(days=7)
RENAME_SAMPLE_ROWS = 1000


# ---------------------------------------------------------------------------- pure rules


def check_pins(dlt_version: str, pyarrow_version: str, json_writer: str) -> list[str]:
    """Warnings for a version other than the builder's pin; a pyarrow below 19 has no JSON type, so it refuses, as it does unless dlt writes JSON with the patched orjson fork."""
    if json_writer != "meteorjson":  # orjson itself has CVE-2026-120506, and without either dlt falls back to simplejson, which fails on a nested NaN
        raise Refusal(
            f"dlt would write rows with {json_writer}, not meteorjson",
            "install meteorjson[orjson]==3.13.0 in this Python, or start the script with `uv run`; unset DLT_USE_JSON if it is set",
        )
    if int(pyarrow_version.split(".")[0]) < MIN_PYARROW_MAJOR:
        raise Refusal(
            f"pyarrow {pyarrow_version} has no JSON type",
            f"use pyarrow=={PINS['pyarrow']} (`uv run` reads it from the script's header)",
        )
    found = {"dlt": dlt_version, "pyarrow": pyarrow_version}
    return [
        f"{name} {found[name]} is not the builder's pin {PINS[name]}: the output may differ from what Publisher's builder writes"
        for name in PINS
        if found[name] != PINS[name]
    ]


def parse_bound(text: str) -> datetime:
    """A range bound by its form, as Publisher's builder reads it: all digits are unix seconds, anything else ISO 8601 with an offset."""
    try:
        if re.fullmatch(r"\d+", text):
            return datetime.fromtimestamp(int(text), UTC)
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            raise ValueError("an ISO bound carries its offset")
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError, OSError):
        raise Refusal(
            f"{text!r} is not a bound", "give all digits (unix seconds) or ISO 8601 with an offset, like 2026-01-01T00:00:00Z"
        ) from None


@dataclass(frozen=True)
class Spec:
    stream: str
    mode: str
    key: tuple[str, ...]
    cursor: str | None


def spec_from_hints(table: Mapping[str, Any], normalize: Callable[[str], str], has_incremental: bool) -> Spec:
    """The stream's mode, key and cursor from its resource's table schema, under the builder's spec rules."""
    stream = normalize(table["name"])
    name = f"stream {stream}"
    mode = table.get("write_disposition")
    columns: Mapping[str, Mapping[str, Any]] = table.get("columns", {})
    if mode not in ("merge", "replace"):
        raise Refusal(
            f"{name}: write_disposition {mode!r} is not one Publisher's builder runs",
            "use write_disposition='merge' with a primary_key and an incremental cursor, or 'replace'",
        )
    if mode == "merge" and table.get("x-merge-strategy") in ("scd2", "insert-only"):
        raise Refusal(f"{name}: the {table['x-merge-strategy']} merge strategy is not one Publisher's builder runs", "use the delete-insert or upsert strategy")
    if any(column.get("merge_key") for column in columns.values()):
        raise Refusal(f"{name}: merge_key is not one Publisher's builder runs", "identify rows with primary_key")
    key = tuple(normalize(column) for column, hints in columns.items() if hints.get("primary_key"))
    cursors = [normalize(column) for column, hints in columns.items() if hints.get("incremental")]
    if has_incremental and not cursors:
        raise Refusal(
            f"{name}: the incremental's cursor is not a top-level column",
            "lift it into a top-level field in an add_map and point the incremental at that field",
        )
    cursor = cursors[0] if cursors else None
    if mode == "merge" and cursor and not has_incremental:
        raise Refusal(
            f"{name}: the cursor {cursor} is a column hint, not a dlt.sources.incremental, so no range window can apply",
            "declare the cursor with dlt.sources.incremental on the resource",
            "type-mismatch",
        )
    if mode == "merge" and not (key and cursor):
        raise Refusal(
            f"{name}: a merge needs a primary_key and a dlt.sources.incremental cursor",
            "add both to the resource, or use write_disposition='replace'",
            "type-mismatch" if cursor else "source-error",  # a keyless cursor re-pulls its lag overlap each run; only a keyed merge absorbs it
        )
    if mode == "replace" and cursor:
        raise Refusal(f"{name}: a replace takes no cursor", "remove the incremental, or use write_disposition='merge'")
    if len(key) > MAX_KEY_COLUMNS:
        raise Refusal(f"{name}: a key has at most {MAX_KEY_COLUMNS} columns, this one has {len(key)}", "shorten the primary_key")
    for identifier in (stream, *key, *([cursor] if cursor else [])):
        if not IDENTIFIER.fullmatch(identifier):
            raise Refusal(
                f"{name}: {identifier!r} is not an ingest identifier ({IDENTIFIER_TEXT})",
                "rename it in the source",
            )
    return Spec(stream, mode, key, cursor)


def cursor_kind(arrow_type: str) -> str:
    """The ingest cursor type of a staged column: a timestamp, or an integer read as unix seconds."""
    if arrow_type.startswith("timestamp"):
        return "timestamp"
    if re.fullmatch(r"u?int(8|16|32|64)", arrow_type):
        return "unix_seconds"
    raise Refusal(
        f"the cursor's values are {arrow_type}, not a datetime or an int",
        f"convert the cursor column in an add_map, like {ADD_MAP_EXAMPLE}",
    )


def check_columns(columns: Mapping[str, str], stored: Iterable[str], spec: Spec, limit: int = MAX_COLUMNS, declared: bool = False) -> None:
    """Rules on a run's staged columns (name to Arrow type), the cursor's type among them, or on the ones its type declares."""
    for name in columns:
        if name in RESERVED_COLUMNS or name.startswith(RESERVED_COLUMN_PREFIX):
            raise Refusal(f"column {name!r} is a name Publisher's keyed merge reserves", "rename the field in the source", "type-mismatch")
        if "__v_" in name and not declared:
            raise Refusal(
                f"column {name!r} is a variant: a field changed type within this run",
                "make the field one type in an add_map (dlt would otherwise split it into one column per type)",
                "type-mismatch",
            )
        if not (IDENTIFIER if declared else STAGED_COLUMN).fullmatch(name):
            landed = re.sub("_+", "_", re.sub("_+$", lambda end: "x" * len(end[0]), name))  # what snake_case makes of underscores
            fix = f"declare it {landed}, or rename the field in the source" if declared and IDENTIFIER.fullmatch(landed) else "rename the field in the source"
            raise Refusal(f"column {name!r} is not an ingest identifier ({IDENTIFIER_TEXT})", fix, "type-mismatch")
    total = len(set(stored) | set(columns))
    if total > limit:
        raise Refusal(
            f"stream {spec.stream} would have {total} columns, over the limit of {limit}",
            "drop fields, or keep nested records in one JSON column",
            "type-mismatch",  # the declared type's width, which the load caps too: a model fix, so it backs off
        )
    if spec.cursor in columns:
        cursor_kind(columns[spec.cursor])


def explain_failure(chain: Sequence[tuple[str, str]]) -> Refusal:
    """A dlt failure, from its exception chain (class name, message), as a refusal with the fix."""
    names = {name for name, _ in chain}
    innermost = (chain[-1][1].strip().splitlines() or [""])[-1] if chain else "unknown"
    if "IncrementalCursorInvalidCoercion" in names:
        # dlt compares bound > cursor, so the second type in the TypeError is the cursor's.
        compared = re.search(r"instances of '[\w.]+' and '([\w.]+)'", innermost)
        cursor_type = compared.group(1) if compared else None
        fix = f"make the cursor a datetime or an int in an add_map, like {ADD_MAP_EXAMPLE}"
        if cursor_type == "int":
            fix = "an int cursor is unix seconds: declare the cursor `number`; `check` takes that as `--type <stream>.<column>=number` or from an int initial_value (like initial_value=0)"
        elif cursor_type == "datetime.datetime":
            fix = "the cursor is a datetime but the window is in unix seconds: declare it `timestamp`, `timestamptz` or `date`; `check` takes that as `--type <stream>.<column>=<type>` or from a datetime initial_value (or none)"
        return Refusal(f"dlt cannot compare the cursor with the window: {innermost}", fix)
    for _, message in reversed(chain):
        found = next((line.strip() for line in message.splitlines() if "Contract on" in line), None)
        if found:
            return Refusal(f"a column changed type within this run: {found}", "make the field one type in an add_map")
    if chain and chain[-1][0] == "Refusal":  # the child's own conversion rule, raised while dlt pulled the rows
        return Refusal(chain[-1][1], f"{VALUE_FIX}, or convert it in the source with an `add_map`")
    return Refusal(f"dlt failed: {chain[-1][0] if chain else 'error'}: {innermost}", RERUN_FIX)


# ---------------------------------------------------------------------------- the child protocol's pure rules

CHILD_PROTOCOL = 3
SECRET_VARIABLE = re.compile(r"DLT_SECRET_[0-9]+")  # where the host sets a secret's value; the request names it, never carries it
CURSOR_TYPES = ("number", "date", "timestamp", "timestamptz")
CHILD_RANGES = 8
BACKFILL_GAP = timedelta(days=7)
# The host's text for each code (child_protocol.ts CHILD_MESSAGES): a message here never carries a row or a secret.
FIXED_MESSAGES = {
    "credential-host-refused": "A request to a host the sync may not reach was refused.",
    "credential-rejected": "The source rejected the sync's credentials.",
    "secret-in-rows": "The source sent a row that holds the sync's secret.",
    "source-address-refused": "The source's address is not public.",
    "source-error": "The source could not be read.",
    "source-inaccessible": "The source refused the request, or what it names is not there.",
    "staging-full": "The run's staging directory is full.",
    "stream-too-large": "The stream is too large for one run.",
    "stream-unknown": "The source has no such stream.",
    "type-mismatch": "The staged data does not match the declared type.",
}
BUILTIN_PREFIX = "builtin:"
BUILTIN_DIR = Path(__file__).resolve().parent / "sources"  # /opt/dlt/skill/sources in the -dlt image
BUILTIN_NAME = re.compile(r"[a-z][a-z0-9_]*")
# Each `credential.auth.type` and the secrets it takes; a credential with no `auth` is a bearer one.
AUTH_SECRETS = {
    "bearer": ("token",),
    "api_key": ("apiKey",),
    "http_basic": ("username", "password"),
    "oauth2_client_credentials": ("clientId", "clientSecret"),
    "url": ("url",),
}
OPTIONAL_SECRETS = frozenset({"password"})
CREDENTIAL_HOST = re.compile(r"[^\s/\\?#@*:]+(?::([0-9]+))?")  # an exact host, with or without a port: never a url, a userinfo or a wildcard
TOKEN_URL = re.compile(r"https://[^\s\\/?#@]+(/[^\s\\?#]*)?")  # https, with no userinfo, query or fragment
GUARD_MESSAGE = "a connection to a non-public address is refused"
PUBLIC_REFUSAL = (
    "{host} is not a public address; under `network: public` (a build runner, `role: build`) the child reaches only public addresses. "
    "A self-hosted Publisher runs the child with `network: any`"
)
FLOOR_REFUSAL = "{host} is a link-local or cloud metadata address, which the child never reaches"
# The floor under every network: the address floor of Publisher's package fetch (https_fetch.ts METADATA_RANGES, which a test holds this to).
METADATA_RANGES = (
    "169.254.0.0/16", "100.100.100.200/32", "fe80::/10", "fd00:ec2::254/128", "fd00:ec2::23/128", "fd20:ce::254/128",
    "168.63.129.16/32", "192.0.0.192/32", "64:ff9b:1::/48",
)
METADATA_HOSTS = ("metadata.google.internal",)
CREDENTIAL_ERROR_NAMES = re.compile(r"unauthori[sz]ed|authenticationerror|invalidcredential", re.IGNORECASE)
PROXY_VARIABLES = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")

_METADATA_NETWORKS = tuple(ipaddress.ip_network(text) for text in METADATA_RANGES)
_SIIT = ipaddress.IPv6Network("::ffff:0:0:0/96")
# Refused whatever address they carry: Teredo, the IPv4-translated range, site-local, SIIT; and ISATAP interface ids.
_REFUSED_V6 = (*(ipaddress.IPv6Network(n) for n in ("2001::/32", "64:ff9b:1::/48", "fec0::/10")), _SIIT)
_ISATAP_IIDS = (b"\x00\x00\x5e\xfe", b"\x02\x00\x5e\xfe")
_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
_SIX_TO_FOUR = ipaddress.IPv6Network("2002::/16")
_V4_COMPATIBLE = ipaddress.IPv6Network("::/96")


def carried_ipv4(ip: ipaddress.IPv6Address) -> ipaddress.IPv4Address | None:
    """The IPv4 address an IPv6 form carries (mapped, SIIT, compatible, NAT64, 6to4), else None."""
    if ip.ipv4_mapped:
        return ip.ipv4_mapped
    if ip in _SIX_TO_FOUR:
        return ipaddress.IPv4Address(ip.packed[2:6])
    if any(ip in form for form in (_SIIT, _V4_COMPATIBLE, _NAT64)):
        return ipaddress.IPv4Address(ip.packed[12:])
    return None


def in_metadata_floor(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Whether the address is in the floor, or is an IPv6 form that carries one that is."""
    carried = carried_ipv4(ip) if isinstance(ip, ipaddress.IPv6Address) else None
    return any(candidate in network for candidate in (ip, carried) if candidate for network in _METADATA_NETWORKS)


def is_public(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Public by is_global and not multicast, with the IPv6 forms that carry an IPv4 address judged by the address they carry."""
    if ip.is_multicast:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        packed = ip.packed
        if any(ip in network for network in _REFUSED_V6) or packed[8:12] in _ISATAP_IIDS:
            return False
        carried = carried_ipv4(ip)
        if carried:
            return is_public(carried)
    return ip.is_global


class NonPublicAddress(PermissionError):
    """A connect the guard refuses: `host` is what was asked for, and `floor` says the metadata floor (every network) refused it, not `public` alone."""

    child_code = "source-address-refused"

    def __init__(self, host: str, floor: bool, port: Any = None) -> None:
        super().__init__(errno.EACCES, (FLOOR_REFUSAL if floor else PUBLIC_REFUSAL).format(host=host))
        self.host, self.floor, self.port = host, floor, port
        self.detail = host if port is None else support.host_port(host, port)


def public_address(family: int, address: Any, network: str = "public") -> Any:
    """The address to connect to: a literal as given, a name resolved once.

    Refused under every network: the metadata floor, as a name or as any address a name resolves to, except its port 53 under `any` (a resolver
    there is how a pure-Python client finds names; the metadata services are HTTP). Under `public` also every address not public, and every socket
    that is not IP; under `any` those pass. A network that is not `any` is as strict as `public`."""
    host = address[0] if isinstance(address, tuple) and address else None
    if isinstance(host, bytes) and network == "any":
        host = host.decode("ascii", "replace")
    if family not in (socket.AF_INET, socket.AF_INET6) or not isinstance(host, str) or not host:
        if network != "any":
            raise PermissionError(errno.EACCES, GUARD_MESSAGE)
        return address
    port = address[1] if len(address) > 1 else None
    if host.rstrip(".").lower() in METADATA_HOSTS:
        raise NonPublicAddress(host, True, port)
    try:
        literals, target = [ipaddress.ip_address(host.split("%")[0])], address
    except ValueError:
        found = socket.getaddrinfo(host, address[1], family, socket.SOCK_STREAM)
        literals = [ipaddress.ip_address(sockaddr[0].split("%")[0]) for *_, sockaddr in found]
        target = found[0][4]
    if any(in_metadata_floor(ip) for ip in literals) and not (network == "any" and port == 53):
        raise NonPublicAddress(host, True, port)
    if network != "any" and not all(is_public(ip) for ip in literals):
        raise NonPublicAddress(host, False, port)
    return target


def install_socket_guard(
    network: str = "public", refused: Callable[[NonPublicAddress], None] | None = None, allowed: frozenset[tuple[str, int]] = frozenset()
) -> None:
    """Every connect and datagram send in this process meets `public_address` for the run's `network`, so a redirect or a rebind meets the check again; `refused` hears each refusal.

    `allowed` is (address, port) pairs judged as under `any`, the metadata floor included: the Publisher endpoints a `run` under `public` talks to."""
    cls = socket.socket
    connect, connect_ex, sendto, sendmsg = cls.connect, cls.connect_ex, cls.sendto, getattr(cls, "sendmsg", None)

    def judged(family: int, address: Any) -> Any:
        exempt = bool(allowed) and isinstance(address, tuple) and len(address) > 1 and (str(address[0]).split("%")[0], address[1]) in allowed
        try:
            return public_address(family, address, "any" if exempt else network)
        except PermissionError as error:
            # Every refusal is written when it happens: a cloud SDK's credential probe catches it, and the host discards this stream unless `check` shows it.
            if isinstance(error, NonPublicAddress):
                print(f"network guard: refused {error.host}:{error.port} ({'floor' if error.floor else 'public'})", file=sys.stderr)
                if refused:
                    refused(error)
            else:
                print("network guard: refused a socket that is not IP (public)", file=sys.stderr)
            raise

    def guarded_connect(self: socket.socket, address: Any) -> Any:
        return connect(self, judged(self.family, address))

    def guarded_connect_ex(self: socket.socket, address: Any) -> int:
        try:
            target = judged(self.family, address)
        except PermissionError:
            return errno.EACCES
        return connect_ex(self, target)

    def guarded_sendto(self: socket.socket, data: Any, *rest: Any) -> int:
        *flags, address = rest
        return sendto(self, data, *flags, judged(self.family, address))

    def guarded_sendmsg(self: socket.socket, buffers: Any, ancdata: Any = (), flags: int = 0, address: Any = None) -> int:
        if address is None:
            return sendmsg(self, buffers, ancdata, flags)
        return sendmsg(self, buffers, ancdata, flags, judged(self.family, address))

    cls.connect, cls.connect_ex, cls.sendto = guarded_connect, guarded_connect_ex, guarded_sendto  # type: ignore[method-assign]
    if sendmsg is not None:
        cls.sendmsg = guarded_sendmsg  # type: ignore[method-assign]


def floor_no_proxy() -> list[str]:
    """The floor's IPv4 ranges and names as `NO_PROXY` entries, which requests matches by CIDR; an IPv6 address or range cannot be matched there."""
    ranges = [network for network in _METADATA_NETWORKS if network.version == 4]
    return [str(network.network_address if network.prefixlen == 32 else network) for network in ranges] + list(METADATA_HOSTS)


def apply_network(network: str, refused: Callable[[NonPublicAddress], None] | None = None, allowed: frozenset[tuple[str, int]] = frozenset()) -> None:
    """What the run's `network` lets the child reach: `public`, only public addresses (a proxy would resolve names itself, past the guard, so it goes);
    `any`, everything but the metadata floor, which is also kept out of the proxy so the guard sees it."""
    if network != "any":
        for name in PROXY_VARIABLES:
            os.environ.pop(name, None)
    else:
        for name, other in (("NO_PROXY", "no_proxy"), ("no_proxy", "NO_PROXY")):  # requests reads the lowercase name first, so both carry the operator's list
            kept = [entry for entry in (os.environ.get(name) or os.environ.get(other) or "").split(",") if entry]
            os.environ[name] = ",".join(kept + [entry for entry in floor_no_proxy() if entry not in kept])
    install_socket_guard(network, refused, allowed)


def bound_time(value: Any, cursor_type: str | None = None) -> datetime:
    """A wire bound as an aware UTC datetime: integer unix seconds (negative ones too), an RFC 3339 instant, or for a `date` cursor an ISO date, its midnight UTC.

    The flags' grammar is `parse_bound`'s: all digits or an instant with an offset, and nothing else."""
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise Refusal(f"{value!r} is not a bound")
    try:
        if isinstance(value, int):
            return datetime.fromtimestamp(value, UTC)
        if cursor_type == "date" and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            return datetime.fromisoformat(value).replace(tzinfo=UTC)
    except (ValueError, OverflowError, OSError):
        raise Refusal(f"{value!r} is not a bound") from None
    return parse_bound(value)


def to_bound(moment: datetime, cursor_type: str) -> str | int:
    """The bound's wire form, whole seconds: integer unix seconds for a number cursor, else RFC 3339 UTC."""
    seconds = int(moment.timestamp())
    if cursor_type == "number":
        return seconds
    return datetime.fromtimestamp(seconds, UTC).isoformat().replace("+00:00", "Z")


def plan_ranges(
    boundary: Any, interval: Mapping[str, Any] | None, as_of: datetime, cursor_type: str, lag: timedelta, floor: datetime, *, open_start: bool = False, ends: bool = True
) -> list[tuple[str | int | None, str | int]]:
    """A merge stream's ranges, half-open and in order: a pure function of its input.

    The span runs from the boundary less `lag` (from `floor` with none) to `as_of`, or is the repair `interval`, whose `from` is None when only an end was given;
    it is cut in 8 equal ranges when there is no boundary or the boundary is over 7 days behind, else it is one.
    The boundary and the interval's end never pass `as_of`. With `open_start` and no boundary or interval the first range has no lower bound, and a
    source that cannot be asked for an end (`ends` False) is always one range.
    """
    if cursor_type not in CURSOR_TYPES:
        raise Refusal(f"{cursor_type!r} is not a cursor type")
    end = int(as_of.timestamp())
    gap = int(BACKFILL_GAP.total_seconds())
    if interval is not None:
        stop = min(end, int(bound_time(interval["to"]).timestamp()))
        if interval["from"] is not None:
            start = int(bound_time(interval["from"]).timestamp())
        elif boundary is None:
            start = int(floor.timestamp())
        else:  # an end with no start: from where the table is, as a run with no flags starts
            start = min(end, int(bound_time(boundary, cursor_type).timestamp())) - int(lag.total_seconds())
        backfill = stop - start > gap
    elif boundary is None:
        start, stop, backfill = int(floor.timestamp()), end, True
    else:
        covered = min(end, int(bound_time(boundary, cursor_type).timestamp()))
        start, stop, backfill = covered - int(lag.total_seconds()), end, end - covered > gap
    start = min(start, stop)
    count = CHILD_RANGES if backfill and ends else 1
    span = stop - start
    edges = [start + span * i // count for i in range(count)] + [stop]  # the last edge is the end itself, whatever the division leaves
    ranges = [
        (to_bound(datetime.fromtimestamp(low, UTC), cursor_type), to_bound(datetime.fromtimestamp(high, UTC), cursor_type))
        for low, high in zip(edges, edges[1:])
    ]
    if open_start and boundary is None and interval is None:
        ranges[0] = (None, ranges[0][1])
    return ranges


def window_value(bound: Any, cursor_type: str, first: bool = False) -> datetime | date | int | None:
    """A bound as the incremental compares it: seconds for a number, else a datetime; None for no bound.

    A date cursor's bound is a date, rounded up so [from, to) holds between ranges; the run's first `from` is floored to
    its date instead, so a row that lands late on the previous boundary's day is pulled again (the keyed merge absorbs the overlap)."""
    if bound is None:
        return None
    moment = bound_time(bound)
    if cursor_type == "number":
        return int(moment.timestamp())
    if cursor_type == "date":
        return moment.date() if first or moment.time() == datetime.min.time() else moment.date() + timedelta(days=1)
    return moment


def number_of_decimal(value: Decimal) -> float:
    if not value.is_finite():
        raise mismatch("a decimal that is not finite is not a number")
    if value.adjusted() > 15:  # 1e16 and up is past 2**53, and int() of a huge exponent would be a huge number
        raise mismatch("an integer past 2**53 has no exact double")
    if value == value.to_integral_value():
        return support.exact_integer(int(value))
    return support.exact_fraction(float(value), value)


_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
# Past six places of a second a datetime cuts, so only zeros may follow.
_ISO_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d{1,6}0*)?)?(Z|[+-]\d{2}(:?\d{2})?)?")


def iso_value(text: str, kind: str) -> date | datetime | str:
    """ISO 8601 text as the date or time it names, under a type that takes one; any other text as it is."""
    try:
        if kind == "date" and _ISO_DATE.fullmatch(text):
            return date.fromisoformat(text)
        if _ISO_INSTANT.fullmatch(text):
            return datetime.fromisoformat(text)
    except ValueError:
        pass  # the shape of one, and no such day
    return text


def check_zone(zoned: bool, kind: str, name: str) -> None:
    """A built-in's time has an offset under `timestamptz` and none under `timestamp`, so no zone is guessed or dropped."""
    if zoned != (kind == "timestamptz"):
        said, declare = ("an", "timestamptz") if zoned else ("no", "timestamp")
        raise mismatch(f"{name} holds a time with {said} offset, which is not a {kind}: declare it `{declare}`")


def convert_value(value: Any, kind: str, builtin: bool = False, name: str = "a value") -> Any:
    """One value as its declared Malloy type, or a type mismatch: the single rule for dict items and Arrow columns.

    Narrower than dlt's own coercion, which turns 5 into True, a timestamp into a date and 2**53+1 into a rounded double.
    With `builtin`, ISO 8601 text is read under a date or time type and a time keeps to its type's zone; an author's source is converted to UTC."""
    if value is None:
        return None
    if builtin and isinstance(value, str) and kind in ("date", "timestamp", "timestamptz"):
        value = iso_value(value, kind)
    if kind == "string":
        return support.text_of(value)
    if kind == "number":
        if isinstance(value, bool):
            raise mismatch("a boolean is not a number")
        if isinstance(value, int):
            return support.exact_integer(value)
        if isinstance(value, float):
            return value
        if isinstance(value, Decimal):
            return number_of_decimal(value)
        if isinstance(value, str):
            return support.number_of_text(value)
        raise mismatch(f"a {type(value).__name__} is not a number")
    if kind == "boolean":
        if isinstance(value, bool):
            return value
        raise mismatch(f"a {type(value).__name__} is not a boolean")
    if isinstance(value, datetime):
        if value != value:  # pandas' NaT
            raise mismatch(f"a NaT is not a {kind}")
        aware = value.tzinfo is not None and value.utcoffset() is not None
        if builtin and kind != "date":
            check_zone(aware, kind, name)
        if kind == "timestamptz":
            return value.astimezone(UTC) if aware else value.replace(tzinfo=UTC)
        utc_wall = value.astimezone(UTC).replace(tzinfo=None) if aware else value
        if kind == "timestamp":
            return utc_wall
        if kind == "date" and utc_wall.time() == datetime.min.time():
            return utc_wall.date()
        raise mismatch("a timestamp with a time of day is not a date")
    if kind == "date" and isinstance(value, date):
        return value
    raise mismatch(f"a {type(value).__name__} is not a {kind}")


def inside(path: str | os.PathLike[str], root: str | os.PathLike[str]) -> bool:
    """Whether `path`, links resolved, is `root` or lies under it."""
    resolved, base = os.path.realpath(path), os.path.realpath(root)
    return resolved == base or resolved.startswith(base.rstrip(os.sep) + os.sep)


def builtin_names() -> list[str]:
    return sorted(path.stem for path in BUILTIN_DIR.glob("*.py"))


MANIFEST_SCHEMA = 1


def builtin_manifest() -> dict[str, Any]:
    """Each built-in's `MANIFEST`, under its name."""
    return {"schema": MANIFEST_SCHEMA, "builtins": [{"name": name, **load_builtin(BUILTIN_DIR / f"{name}.py").MANIFEST} for name in builtin_names()]}


def manifest_text() -> str:
    return json.dumps(builtin_manifest(), indent=2, sort_keys=True) + "\n"


def secret_fields(spec: Any) -> set[str]:
    """The fields of a dlt spec that dlt reads as secrets, for keeping a run's secrets out of its output."""
    from dlt.common.configuration.specs.base_configuration import is_secret_hint

    return {name for name, hint in spec.get_resolvable_fields().items() if is_secret_hint(hint)}


def check_manifest(manifest: Mapping[str, Any], settings: Mapping[str, Any], secrets: Mapping[str, Any]) -> dict[str, Any]:
    """The settings the run gives, a null or blank one unset, once they and the secrets fit the source's manifest.

    A message names the side and key, never a value."""
    sent = {side: {key: value for key, value in values.items() if value is not None and value != ""} for side, values in (("secrets", secrets), ("settings", settings))}
    declared = {side: manifest.get(side, {}) for side in sent}
    for key in sorted(declared["settings"].keys() & declared["secrets"].keys() & sent["settings"].keys() & sent["secrets"].keys()):
        raise Refusal(f"{key} is given as both a setting and a secret, and the source reads it from either", "send it on one side only")
    for side, values in sent.items():
        for key in values:
            if key not in declared[side]:
                raise Refusal(f"{side}.{key} is not a {side[:-1]} the source declares", "send only the keys the source's manifest declares, each on its declared side")
    for key, rule in declared["secrets"].items():
        if rule.get("required") and key not in sent["secrets"]:
            raise Refusal(f"secrets.{key} is missing", "give the sync that secret", "credential-rejected")
    for key, rule in declared["settings"].items():
        if key in sent["settings"]:
            fault = support.rule_breach(rule, sent["settings"][key], f"settings.{key}")
        else:
            fault = f"settings.{key} is missing" if rule.get("required") else None
        if fault:
            raise Refusal(fault, "fix the sync's settings")
    for group in manifest.get("atLeastOne", ()):
        if not any(key in sent[side] for side, _, key in (name.partition(".") for name in group)):
            raise Refusal(f"one of {', '.join(group)} is needed", "fix the sync's settings")
    return sent["settings"]


def resolve_builtin(source: str) -> Path:
    """`builtin:<name>` as its file in `sources/`."""
    name = source[len(BUILTIN_PREFIX) :]
    path = BUILTIN_DIR / f"{name}.py"
    if not BUILTIN_NAME.fullmatch(name) or not path.is_file():
        raise Refusal(f"{source!r} is not a built-in source", f"use one of {', '.join(f'builtin:{known}' for known in builtin_names())}")
    return path


def resolve_source(source: str, sources_dir: str) -> tuple[Path, str]:
    """The file and the source's name: `<file>:<source>` is the file inside `sources_dir`, by realpath."""
    file_text, _, attribute = source.rpartition(":")
    if not file_text or not attribute:
        raise Refusal(f"{source!r} is not <file>:<source>")
    candidate = os.path.join(sources_dir, file_text)
    if not inside(candidate, sources_dir):
        raise Refusal("the source file lies outside the sources directory")
    return Path(os.path.realpath(candidate)), attribute


CREDENTIAL_WORDS = frozenset({"password", "passwd", "pwd", "secret", "token", "key", "apikey", "credential", "credentials", "auth", "bearer", "session", "cookie", "signature"})


def credential_key(key: Any) -> bool:
    """Whether a table's key names a credential: one of its parts, split on `_` and `-`, is a word of `CREDENTIAL_WORDS`, in any case."""
    return any(part in CREDENTIAL_WORDS for part in re.split(r"[_-]", str(key).lower()))


def secret_leaves(values: Iterable[Any]) -> list[str]:
    """The strings a run keeps out of its output, as text and never empty.

    A secret dlt declared is kept whole, whatever its length, whether a string or a number. Inside a dict or list (a TOML table of credentials is one
    secret) a scalar is kept when it is under a key that names a credential (`password`, `api_key`, `Private-Key`, ...), whatever its length, and
    otherwise only from `MIN_SECRET_SCAN` characters, so a port or a one-letter name does not blank every line it appears in."""
    leaves: list[str] = []
    pending = [(value, False, True) for value in values]  # (value, under a credential key, a top-level secret)
    while pending:
        value, credential, top = pending.pop()
        if isinstance(value, Mapping):
            pending.extend((item, credential or credential_key(key), False) for key, item in value.items())
        elif isinstance(value, (list, tuple, set, frozenset)):
            pending.extend((item, credential, False) for item in value)
        elif value is not None and not isinstance(value, bool):
            text = value if isinstance(value, str) else str(value)
            if text and (top or credential or len(text) >= support.MIN_SECRET_SCAN):
                leaves.append(text)
            if text[:1] in ("{", "["):  # an environment variable holds a table as JSON text: its values are secrets as well as the text
                with contextlib.suppress(ValueError, RecursionError):
                    pending.append((json.loads(text), False, False))
    return leaves


def scrub(text: str, secrets: Iterable[Any], forms: Iterable[str] = ()) -> str:
    """`text` with each secret as `***`, whole or one line of it (a message may have been cut to one), as written or as `json.dumps` escapes it."""
    leaves = secret_leaves(secrets)
    found = set(leaves)
    found.update(line.strip() for leaf in leaves for line in leaf.splitlines() if len(line.strip()) >= support.MIN_SECRET_SCAN)
    for part in tuple(found):
        found |= support.escapes(part)
        if len(part) >= support.MIN_SECRET_SCAN:  # a short secret's encodings would blank ordinary text
            found |= support.encodings(part)
    found.update(forms)  # already encoded
    for secret in sorted(found, key=len, reverse=True):
        text = text.replace(secret, "***")
    return text


MAX_PRINTED = support.MAX_PRINTED
CONTROL_CHARACTERS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")  # all but newline and tab


def printable(text: str, secrets: Iterable[Any], limit: int = MAX_PRINTED, forms: Iterable[str] = ()) -> str:
    """`text` as it may be printed: masked, then cut, since a cut made first can leave part of a secret."""
    text = CONTROL_CHARACTERS.sub(lambda found: f"\\x{ord(found[0]):02x}", scrub(text, secrets, forms))
    return text if len(text) <= limit else text[: limit - 3] + "..."


def child_code(error: BaseException) -> str:
    """What a failure reports as, by its cause chain, outermost first.

    An exception that names its own `child_code` or breaks a declared type decides, and so does a 429, a 5xx or a rate-limited 403 (`source-error`). At a 401,
    any other 403 or a 404, a type named for a rejected credential met so far wins, else the status. Any other status is no verdict; with none, that name, else source-error."""
    named_rejected = False
    for cause in support.causes(error):
        if isinstance(cause, Refusal):
            return cause.code
        named = getattr(cause, "child_code", None)  # a source's own exception may say which code it is
        if named in FIXED_MESSAGES:
            return named
        response = getattr(cause, "response", None)
        status = getattr(response, "status_code", None)
        if type(cause).__name__ == "DataValidationError":
            return "type-mismatch"
        named_rejected = named_rejected or bool(CREDENTIAL_ERROR_NAMES.search(type(cause).__name__))
        if status:
            code = support.http_code(status, getattr(response, "headers", None) or {})
            if status == 429 or status >= 500 or (status == 403 and code == "source-error"):
                return "source-error"
            if status in (401, 403, 404):
                return "credential-rejected" if named_rejected else code
    return "credential-rejected" if named_rejected else "source-error"


def refused_detail(error: BaseException) -> str | None:
    """The `host:port` a refused request was for, from the failure's cause chain: only the child's own refusals carry one, so no other text is sent."""
    return next((cause.detail for cause in support.causes(error) if isinstance(cause, (Refusal, NonPublicAddress)) and cause.detail), None)


def child_detail(error: BaseException, forms: Collection[str]) -> str | None:
    """`refused_detail` as an event carries it: none where it holds one of the run's secret forms in any case, since a redirect's host is lower-cased."""
    detail = refused_detail(error)
    if detail is None or any(form.lower() in detail.lower() for form in forms):
        return None
    return detail[:1024]  # the protocol's maxLength


def on_disk(path: str | os.PathLike[str]) -> int:
    """Bytes on disk, as the host's stagedBytes counts them (blocks of 512), links not followed."""
    return os.lstat(path).st_blocks * 512


def tree_on_disk(root: str | os.PathLike[str]) -> int:
    """The bytes on disk of every file under `root`, symbolic links not followed; a missing tree is 0."""
    total, pending = 0, [str(root)]
    while pending:
        try:
            with os.scandir(pending.pop()) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(entry.path)
                    else:
                        with contextlib.suppress(OSError):
                            total += entry.stat(follow_symlinks=False).st_blocks * 512
        except OSError:
            continue
    return total


class StagingFull(Refusal):
    def __init__(self, local: bool = False, limit: int = 0) -> None:
        if local:
            super().__init__(f"the run's staging reached its {limit >> 30} GiB limit", "narrow the stream with --streams, or the window with --start and --end", "staging-full")
        else:
            super().__init__("the run's staging reached staging.maxBytes", "raise dlt.stagingMaxBytes, or narrow the stream", "staging-full")


@dataclass
class Budget:
    """The run's staging against staging.maxBytes: the staged objects plus everything under `scratch`, in bytes on disk."""

    limit: int
    used: int = 0  # the staged objects
    scratch: Path | None = None
    size_of: Callable[[str | os.PathLike[str]], int] = on_disk
    local: bool = False  # `check` and `run` have no host to raise a limit on
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def _total(self, staged: int) -> int:
        return staged + (tree_on_disk(self.scratch) if self.scratch else 0)

    def check(self) -> None:
        """Refuses when staging, scratch included, is already past the limit; the producers call it between batches."""
        with self._lock:
            if self._total(self.used) > self.limit:
                raise StagingFull(self.local, self.limit)

    def reserve(self, size: int) -> None:
        with self._lock:
            if self._total(self.used + size) > self.limit:
                raise StagingFull(self.local, self.limit)
            self.used += size

    def settle(self, reserved: int, actual: int) -> None:
        """Swap a reservation for the file's real size; over the limit it releases the reservation and refuses."""
        with self._lock:
            if self._total(self.used - reserved + actual) > self.limit:
                self.used -= reserved
                raise StagingFull(self.local, self.limit)
            self.used += actual - reserved

    def release(self, size: int) -> None:
        with self._lock:
            self.used -= size


CHILD_HOME: str | None = None  # `sync`'s fresh directory: dlt's project directory, as it is HOME and the working directory, so no `.dlt/` of an operator's is read
STAGING_BUDGET: Budget | None = None  # the running child's, for the check a built-in makes while it downloads


def check_staging() -> None:
    """Fails the stream `staging-full` when staging, scratch included, is past `staging.maxBytes`; a built-in calls it as a download grows."""
    if STAGING_BUDGET:
        STAGING_BUDGET.check()


support.staging_check = check_staging


@dataclass(frozen=True)
class ChildStream:
    name: str
    columns: Mapping[str, str]  # the declared top-level fields, name to Malloy type
    cursor_type: str | None
    boundary: Any
    interval: Mapping[str, Any] | None
    partial: bool = False  # `columns` types some fields and the rest pass as their values come (`run --type`), rather than being all of them
    stored: tuple[str, ...] = ()  # the columns the table already holds (`run`), which count toward the column cap with the range's


@dataclass(frozen=True)
class ChildRun:
    as_of: datetime
    network: str
    source: str
    settings: Mapping[str, Any]
    secrets: Mapping[str, str]
    sources_dir: str
    staging_dir: str
    max_bytes: int
    streams: tuple[ChildStream, ...]
    credential: Mapping[str, Any] | None = None  # its `hosts` and optional `auth`
    preview: bool = False
    forms: set[str] = field(default_factory=set)  # every form of its secrets, filled by its session; read at each use, since a token is issued mid-run

    @property
    def out_dir(self) -> Path:
        """Where the staged objects go, the only directory the host collects from; dlt's own files are in `<staging_dir>/dlt`."""
        return Path(self.staging_dir) / "out"


def _field(fields: Mapping[str, Any], name: str, kind: type) -> Any:
    value = fields.get(name)
    if not isinstance(value, kind) or (kind is not bool and isinstance(value, bool)):
        raise Refusal(f"RunInput.{name} is missing or malformed")
    return value


def secret_values(named: Any, environ: Mapping[str, str]) -> dict[str, str]:
    """Each secret by name, its value read from the variable the request names: never from the request itself."""
    if not isinstance(named, dict):
        raise Refusal("RunInput.secrets is missing or malformed")
    values: dict[str, str] = {}
    for name, variable in named.items():
        if not (isinstance(variable, str) and SECRET_VARIABLE.fullmatch(variable)) or variable not in environ:
            raise Refusal("RunInput.secrets names a variable that is not a secret's, or is not set")
        values[name] = environ[variable]
    return values


def credential_secrets(credential: Any) -> tuple[str, ...]:
    """The secrets the credential's `auth.type` takes, once its shape is checked; a refusal names the field, never its value."""

    def refuse(field: str) -> Refusal:
        return Refusal(f"RunInput.credential{field} is missing or malformed")

    if not isinstance(credential, dict):
        raise refuse("")
    hosts = credential.get("hosts")
    named = hosts if isinstance(hosts, list) and 1 <= len(hosts) <= 10 else []
    found = [CREDENTIAL_HOST.fullmatch(host) if isinstance(host, str) else None for host in named]
    if not found or not all(match and 1 <= int(match[1] or 443) <= 65535 for match in found):
        raise refuse(".hosts")
    auth = credential.get("auth", {})
    if not isinstance(auth, dict):
        raise refuse(".auth")
    kind = auth.get("type", "bearer")
    if not isinstance(kind, str) or kind not in AUTH_SECRETS:
        raise refuse(".auth.type")
    if kind == "api_key":
        if not (isinstance(auth.get("name"), str) and auth["name"]):
            raise refuse(".auth.name")
        if auth.get("location") not in ("header", "query"):
            raise refuse(".auth.location")
    if kind == "oauth2_client_credentials":
        url, data = auth.get("accessTokenUrl"), auth.get("accessTokenRequestData", {})
        if not (isinstance(url, str) and TOKEN_URL.fullmatch(url)):
            raise refuse(".auth.accessTokenUrl")
        if not (isinstance(data, dict) and all(isinstance(value, str) for value in data.values())):
            raise refuse(".auth.accessTokenRequestData")
    return AUTH_SECRETS[kind]


def parse_run_input(raw: Any, environ: Mapping[str, str] = os.environ) -> ChildRun:
    """The RunInput line as a ChildRun, its secrets read from `environ`; anything the contract does not allow is a Refusal."""
    if not isinstance(raw, dict):
        raise Refusal("RunInput is not an object")
    if raw.get("protocol") != CHILD_PROTOCOL:
        raise Refusal(f"RunInput.protocol {raw.get('protocol')!r} is not {CHILD_PROTOCOL}")
    _field(raw, "runId", str)
    network = _field(raw, "network", str)
    if network not in ("public", "any"):
        raise Refusal("RunInput.network is neither public nor any")
    source = _field(raw, "source", str)
    if not source.startswith(BUILTIN_PREFIX):
        raise Refusal("RunInput.source is not builtin:<name>")
    staging = _field(raw, "staging", dict)
    staging_dir, max_bytes = _field(staging, "dir", str), _field(staging, "maxBytes", int)
    if not os.path.isabs(staging_dir) or max_bytes < 1:
        raise Refusal("RunInput.staging.dir must be absolute, and staging.maxBytes at least 1")
    streams: list[ChildStream] = []
    for entry in _field(raw, "streams", list):
        if not isinstance(entry, dict):
            raise Refusal("RunInput.streams holds a non-object")
        name = _field(entry, "name", str)
        for key in ("cursorType", "boundary"):
            if key not in entry:
                raise Refusal(f"a stream in RunInput.streams has no {key}")
        cursor_type, boundary = entry["cursorType"], entry["boundary"]
        if boundary is not None and cursor_type is None:
            raise Refusal("a stream has a boundary and no cursorType")
        if not IDENTIFIER.fullmatch(name) or (cursor_type is not None and cursor_type not in CURSOR_TYPES):
            raise Refusal("a stream's name or cursorType is not one this child runs")
        if any(known.name == name for known in streams):
            raise Refusal(f"RunInput.streams names {name} twice")
        declared = _field(entry, "type", list)
        if not all(isinstance(column, dict) for column in declared):
            raise Refusal("a stream's type holds a non-object")
        columns = {_field(c, "name", str): _field(c, "type", str) for c in declared}
        if not columns:  # an empty `columns` is the untyped mode `check` and `run` use, which would stage every field the host did not declare
            raise Refusal("a stream's type declares no field")
        if any(kind not in TYPE_HINTS for kind in columns.values()):
            raise Refusal("a stream's type has a column type this child does not know")
        streams.append(ChildStream(name, columns, cursor_type, boundary, None))
    credential = raw.get("credential")
    taken = ()
    if "credential" in raw:
        taken = credential_secrets(credential)
        credential = {**credential, "hosts": [host.lower() for host in credential["hosts"]]}
    secrets = secret_values(raw.get("secrets"), environ)
    for name in sorted(secrets.keys() - set(taken)):
        raise Refusal(f"RunInput.secrets.{name} is not a secret the credential's auth takes")
    for name in taken:
        if name not in secrets and name not in OPTIONAL_SECRETS:
            raise Refusal(f"RunInput.secrets.{name} is missing", None, "credential-rejected")
    if "preview" in raw and raw["preview"] is not True:
        raise Refusal("RunInput.preview is not true")
    return ChildRun(
        parse_bound(_field(raw, "asOf", str)).replace(microsecond=0),
        network,
        source,
        _field(raw, "settings", dict),
        secrets,
        "",
        staging_dir,
        max_bytes,
        tuple(streams),
        credential,
        "preview" in raw,
    )


def known_code(code: str) -> str:
    """`code` when it is one the host maps (`FIXED_MESSAGES` is the vocabulary); a KeyError otherwise, so no free text is sent as a code."""
    FIXED_MESSAGES[code]
    return code


class Wire:
    """The child's stdout: one JSON object per line, written whole under a lock so a cancel never cuts a line."""

    keeps_failed = False  # whether a failed range's staged files stay for the user (`run`), or go (the child, `check`)

    def __init__(self, out: TextIO) -> None:
        self.out = out
        self.lock = threading.Lock()
        self.ended = False  # `finished` was written: the run's one terminal event, which a cancel must not follow

    def emit(self, kind: str, **fields: Any) -> None:
        line = json.dumps({"type": kind, **fields}, separators=(",", ":")) + "\n"
        if len(line.encode()) > MAX_LINE:  # a range's objects ride in one line, which the host refuses past its limit
            raise Refusal(f"a {kind} event is over the protocol's {MAX_LINE >> 20} MiB line limit", "narrow the stream with --streams, or the window with --start and --end", "stream-too-large")
        with self.lock:
            self.out.write(line)
            self.out.flush()
            self.ended = self.ended or kind == "finished"

    def stream_failed(self, stream: str, index: int | None, code: str, detail: str | None = None) -> None:
        self.emit("stream_failed", stream=stream, range=index, code=known_code(code), **({"detail": detail} if detail else {}))

    def failed(self, code: str, detail: str | None = None) -> None:
        self.emit("finished", outcome="failed", code=known_code(code), **({"detail": detail} if detail else {}))


def die_with_parent() -> None:
    """On Linux, has the kernel SIGKILL this process when its direct parent dies (so the planned `dlt.command` should exec Python, not run it under `uv run`)."""
    if sys.platform != "linux":
        return
    import ctypes

    parent = os.getppid()
    with contextlib.suppress(OSError, AttributeError):
        ctypes.CDLL(None, use_errno=True).prctl(1, int(signal.SIGKILL))  # PR_SET_PDEATHSIG
    if os.getppid() != parent:  # the parent died before the kernel could be asked
        os._exit(1)


def cancel_run(wire: Wire, cleanup: Callable[[], None]) -> None:
    """Leaves between two events: empties dlt's working directory and reports `cancelled` if the host still reads (the host removes staging)."""
    with wire.lock:
        with contextlib.suppress(Exception):  # a cleanup that fails must not cost the `cancelled` line
            cleanup()
        if not wire.ended:
            with contextlib.suppress(OSError, ValueError):
                wire.out.write(json.dumps({"type": "finished", "outcome": "cancelled"}, separators=(",", ":")) + "\n")
                wire.out.flush()
        os._exit(0)


def watch_cancel(wire: Wire, cleanup: Callable[[], None]) -> threading.Thread:
    """Reports the run `cancelled` and leaves when the host sends SIGTERM.

    The SIGTERM handler only writes to a wakeup pipe that this watcher reads, so it takes no lock and cannot deadlock on `wire.lock`; a handler, unlike a blocked or ignored signal, resets on exec, so a helper a source starts still stops on `terminate()`.
    """
    wake_read, wake_write = os.pipe()
    os.set_blocking(wake_write, False)
    pipe = [(fd, os.fstat(fd).st_dev, os.fstat(fd).st_ino) for fd in (wake_read, wake_write)]
    signal.set_wakeup_fd(wake_write, warn_on_full_buffer=False)

    def wake(*_: Any) -> None:
        pass

    signal.signal(signal.SIGTERM, wake)
    forgotten: list[bool] = []

    def forget() -> None:
        # A worker forked from the watcher's process (os.fork, multiprocessing) must neither write our signals into the pipe nor ignore SIGTERM; one hook run per lineage, since a deeper fork is the worker's own.
        if forgotten:
            return
        forgotten.append(True)
        signal.set_wakeup_fd(-1)
        if signal.getsignal(signal.SIGTERM) is wake:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
        for fd, device, inode in pipe:
            with contextlib.suppress(OSError):  # only while the number is still our pipe, not one the worker reused
                found = os.fstat(fd)
                if (found.st_dev, found.st_ino) == (device, inode):
                    os.close(fd)

    os.register_at_fork(after_in_child=forget)

    def watch() -> None:
        # The pipe carries every signal that has a Python handler, a source's own included: only SIGTERM is a cancel.
        while True:
            try:
                signalled = os.read(wake_read, 1)
            except OSError:  # code in the child closed our descriptor
                return
            if not signalled:  # every writer is closed: nothing can wake us
                return
            if signalled == bytes([signal.SIGTERM]):
                cancel_run(wire, cleanup)

    thread = threading.Thread(target=watch, name="sigterm", daemon=True)
    thread.start()
    return thread


def watch_reader(wire: Wire, cleanup: Callable[[], None]) -> threading.Thread:
    """Leaves, as on a cancel, when the only reader of the events goes (Publisher died): a wait on the events fd, which wakes on POLLERR or POLLHUP and not before. Covers `uv run`, socat and any wrapper, which PR_SET_PDEATHSIG does not."""
    import select

    poller = select.poll()
    poller.register(wire.out.fileno(), 0)  # no events asked for: only an error or a hang-up wakes it

    def watch() -> None:
        while True:
            for _, events in poller.poll():
                if events & (select.POLLERR | select.POLLHUP):
                    cancel_run(wire, cleanup)
                if events & select.POLLNVAL:  # the fd is closed: nothing left to watch, and poll would return at once forever
                    return

    thread = threading.Thread(target=watch, name="reader", daemon=True)
    thread.start()
    return thread


# ---------------------------------------------------------------------------- dlt and pyarrow adapters


def versions() -> tuple[str, str, str]:
    import dlt
    import pyarrow
    from dlt.common.json import json as writer

    return dlt.__version__, pyarrow.__version__, sys.modules["orjson"].__name__ if writer._impl_name == "orjson" else writer._impl_name


def snake_case() -> Callable[[str], str]:
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    return NamingConvention().normalize_identifier


def load_builtin(path: Path) -> Any:
    """A built-in's module, under a name of its own so it shadows no package it imports."""
    name = f"dlt_sync_builtin_{path.stem}"
    try:
        load_credentials()  # a source may `import dlt_sync_credentials`
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    except (Exception, SystemExit) as error:  # noqa: BLE001 - whatever a module does at import, the child stays alive to say so
        raise Refusal(f"the skill's sources/{path.name} could not be loaded: {type(error).__name__}: {error}", "reinstall the skill") from error
    return module


def load_module(target: str) -> tuple[Any, str]:
    """Import `<file.py>:<source>` with dlt's project dir on the file's directory, so its .dlt/ config is read; the module and the source's name."""
    path_text, _, attribute = target.rpartition(":")
    if not path_text or not attribute:
        raise Refusal(f"{target!r} is not <file.py>:<source>", "name the file and the dlt source in it, like example_source.py:shop")
    path = Path(path_text).resolve()
    if not path.is_file():
        raise Refusal(f"{path} does not exist")
    os.environ.update(DLT_ENV)
    os.environ["DLT_PROJECT_DIR"] = CHILD_HOME or str(path.parent)
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    if not hasattr(module, attribute):
        raise Refusal(f"{path.name} has no {attribute!r}")
    return module, attribute


def source_of(module: Any, attribute: str, target: str) -> Any:
    from dlt.extract.source import DltSource

    found = getattr(module, attribute)
    source = found if isinstance(found, DltSource) else found()
    if not isinstance(source, DltSource):
        raise Refusal(f"{target} is not a dlt source", "decorate it with @dlt.source")
    return source


@dataclass
class Facts:
    table: Mapping[str, Any]
    cursor_path: str | None
    initial_value: Any
    lag: float | None = None  # the incremental's own lag in seconds; None when the author set none


def introspect(resource: Any) -> Facts:
    """The resource's table hints and incremental, read after iter() binds them and before the author's code runs."""
    from dlt.extract.incremental import Incremental

    if resource._pipe.has_parent:
        raise Refusal(f"{resource.name} is a transformer, not a stream", "yield its rows from a resource, or leave it out with --streams")
    iterator = iter(resource)
    try:
        incremental = resource.incremental
        incremental = incremental if isinstance(incremental, Incremental) else getattr(incremental, "incremental", None)
        try:
            table = resource.compute_table_schema()
        except Exception as error:  # noqa: BLE001 - dlt raises its own type for hints computed from the data
            if type(error).__name__ == "DataItemRequiredForDynamicTableHints":
                raise Refusal(f"{resource.name} has a dynamic table name or hint", "give the resource one static name") from None
            raise
        return Facts(
            table,
            incremental.cursor_path if incremental else None,
            incremental.initial_value if incremental else None,
            incremental.lag if incremental else None,
        )
    finally:
        iterator.close()


def apply_window(resource: Any, cursor_path: str, start: datetime | int, end: datetime | int) -> None:
    import dlt

    # "include" because the builder uses no dlt incremental, so a NULL-cursor row loads there.
    resource.apply_hints(incremental=dlt.sources.incremental(cursor_path, initial_value=start, end_value=end, on_cursor_value_missing="include"))


@dataclass
class Staged:
    path: Path
    rows: int
    columns: dict[str, str]


@dataclass
class Sink:
    out_dir: Path
    stream: str  # the files' name prefix
    files: list[Staged] = field(default_factory=list)
    refusal: Refusal | None = None  # the rule a staged file broke; dlt wraps the sink's exception, so the rule rides here
    budget: Budget | None = None
    declared: Mapping[str, str] | None = None  # the columns a staged file types, and their types; the only ones it may carry unless `partial`
    partial: bool = False  # `declared` types some columns and the rest pass through as their values come
    secrets: Collection[str] = ()  # the forms a staged value may not hold
    _count: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def next_path(self) -> Path:
        with self._lock:  # dlt runs two load workers
            self._count += 1
            return self.out_dir / f"{self.stream}.{self._count}.parquet"


def describe_type(arrow_type: Any) -> str:
    import pyarrow as pa

    return "json" if arrow_type == pa.json_() else str(arrow_type)


ARROW_TYPES = {
    "number": lambda pa: pa.float64(),
    "string": lambda pa: pa.string(),
    "boolean": lambda pa: pa.bool_(),
    "date": lambda pa: pa.date32(),
    "timestamp": lambda pa: pa.timestamp("us"),
    "timestamptz": lambda pa: pa.timestamp("us", tz="UTC"),
}


def holds_secret(column: Any, forms: Collection[str]) -> bool:
    """Whether a text or binary value of the column holds one of `forms`; a type that cannot be read as bytes raises, so none is staged unread."""
    import pyarrow as pa
    import pyarrow.compute as pc

    if not forms or pa.types.is_primitive(column.type) or pa.types.is_decimal(column.type) or pa.types.is_null(column.type):  # numbers, booleans and times
        return False
    values = column.cast(pa.large_binary())

    def found(texts: Iterable[str]) -> bool:
        return pc.any(pc.match_substring_regex(values, "|".join(map(re.escape, sorted(texts))))).as_py() is True

    return found({form[:64] for form in forms}) and found(forms)  # the starts first: arrow's regex is up to 100 times slower over long texts


def rewrite_file(path: str, json_columns: set[str], target: Path, declared: Mapping[str, str] | None = None, partial: bool = False, secrets: Collection[str] = ()) -> Staged:
    """The normalized file without dlt's columns, written to its staging path with its JSON columns typed JSON.

    Given `declared` (column to Malloy type) it keeps only those columns, or with `partial` every column and types only those; each declared
    column must already be its declared Arrow type, which `declared_item` and the dlt hints make so, and anything else is a type mismatch (it is never cast here).
    A value that holds one of `secrets` is refused."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = pq.ParquetFile(path)
    schema = source.schema_arrow
    keep = [name for name in schema.names if name not in DLT_COLUMNS and (declared is None or partial or name in declared)]

    if declared is not None:
        for name in json_columns & set(keep) & set(declared):  # dlt made a nested value JSON itself: only a string column may hold its text
            if declared[name] != "string":
                raise mismatch(f"column {name!r} is a nested value, which only a string column can hold")
        json_columns = {name for name in json_columns if name not in declared} if partial else set()  # a column left undeclared stays JSON

    def field_of(name: str) -> Any:
        if name in json_columns:
            return pa.field(name, pa.json_(), schema.field(name).nullable)
        if declared is None or name not in declared:
            return schema.field(name)
        return pa.field(name, ARROW_TYPES[declared[name]](pa), True)

    out_schema = pa.schema([field_of(name) for name in keep])
    with pq.ParquetWriter(target, out_schema) as writer:
        for batch in source.iter_batches(batch_size=REWRITE_BATCH_ROWS, columns=keep):
            columns = []
            for i, name in enumerate(keep):
                column = batch.column(i)
                if name in json_columns:
                    column = pa.ExtensionArray.from_storage(pa.json_(), column)
                elif column.type != out_schema.field(name).type:
                    raise mismatch(f"column {name!r} holds a {column.type}, not a {declared[name]}")
                if holds_secret(column, secrets):
                    raise Refusal(f"a value of column {name!r} holds the sync's secret", None, "secret-in-rows")
                columns.append(column)
            writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=out_schema))
    return Staged(target, source.metadata.num_rows, {f.name: describe_type(f.type) for f in out_schema})


def stage_file(sink: Sink, path: str, json_columns: set[str], target: Path, rewrite: Callable[..., Staged]) -> Staged:
    """`rewrite_file` under the run's byte budget: the input's size is reserved before the write, and the file's real size replaces it."""
    budget = sink.budget
    kwargs = {} if sink.declared is None else {"declared": sink.declared, **({"partial": True} if sink.partial else {})}
    if sink.secrets:
        kwargs["secrets"] = sink.secrets
    if budget is None:
        return rewrite(path, json_columns, target, **kwargs)
    reserved = budget.size_of(path)  # the output is this file less dlt's columns, and the file itself is in scratch until dlt deletes it
    budget.reserve(reserved)
    try:
        staged = rewrite(path, json_columns, target, **kwargs)
    except BaseException:
        budget.release(reserved)
        raise
    budget.settle(reserved, budget.size_of(target))  # a refusal here has released the reservation; `stage` removes the target
    return staged


def make_destination(sink: Sink) -> Any:
    import dlt
    from dlt.common.destination.exceptions import DestinationTerminalException

    @dlt.destination(name="dlt_sync", **DESTINATION)
    def stage(path: str, table: Any) -> None:
        target = sink.next_path()
        try:
            json_columns = {name for name, column in table["columns"].items() if column.get("data_type") == "json"}
            sink.files.append(stage_file(sink, path, json_columns, target, rewrite_file))
        except Exception as error:  # noqa: BLE001 - dlt retries any other exception five times
            target.unlink(missing_ok=True)
            if isinstance(error, Refusal):
                sink.refusal = error
            raise DestinationTerminalException(f"{type(error).__name__}: {error}") from error

    return stage


def json_hinted(item: Any) -> Any:
    """An Arrow table or batch with nested columns made JSON text, then its pa.json_() columns as plain strings hinted json so the staged column is typed JSON."""
    import dlt
    import pyarrow as pa

    if not isinstance(item, (pa.Table, pa.RecordBatch)):
        return item
    item = support.nested_as_json(support.dense(item))
    names = [field_.name for field_ in item.schema if field_.type == pa.json_()]
    if not names:
        return item

    def storage(column: Any) -> Any:
        if isinstance(column, pa.ChunkedArray):
            return pa.chunked_array([chunk.storage for chunk in column.chunks], type=column.type.storage_type)
        return column.storage

    columns = [storage(column) if name in names else column for name, column in zip(item.schema.names, item.columns, strict=True)]
    hints = dlt.mark.make_hints(columns={name: {"name": name, "data_type": "json"} for name in names})
    return dlt.mark.with_hints(type(item).from_arrays(columns, names=item.schema.names), hints)


def failed_job_reason(info: Any) -> str:
    """The last line of the first failed job's message, where dlt keeps the cause after its traceback."""
    for package in info.load_packages:
        for job in package.jobs.get("failed_jobs", ()):
            lines = [line.strip() for line in (job.failed_message or "").splitlines() if line.strip()]
            if lines:
                return re.sub(r"^(?:\w+\.)*DestinationTerminalException: ", "", lines[-1])  # stage's own wrapper
    return ""


def nanosecond_texts(column: Any) -> list[str | None]:
    """A `timestamp[ns]` or `time64[ns]` column as `support.text_of` writes each value, with nine digits for one Python's own types cannot hold."""
    import pyarrow as pa

    ticks = column.cast(pa.int64()).to_pylist()
    coarse = pa.timestamp("us", column.type.tz) if pa.types.is_timestamp(column.type) else pa.time64("us")
    values = pa.array([None if tick is None else tick // 1000 for tick in ticks], pa.int64()).cast(coarse).to_pylist()

    def text(tick: int | None, value: Any) -> str | None:
        if tick is None:
            return None
        if not tick % 1000:
            return support.text_of(value)
        whole, _, rest = value.isoformat(timespec="microseconds").partition(".")
        return f"{whole}.{rest[:6]}{tick % 1000:03}{rest[6:]}"

    return [text(tick, value) for tick, value in zip(ticks, values, strict=True)]


def convert_column(column: Any, kind: str, name: str, builtin: bool = False) -> Any:
    """An Arrow column as its declared type under `convert_value`'s rule: exact conversions in Arrow, any other value by value."""
    import pyarrow as pa
    import pyarrow.compute as pc

    arrow_type = column.type
    target = ARROW_TYPES[kind](pa)
    nested = pa.types.is_nested(arrow_type)
    try:
        if nested:
            if kind != "string":
                raise mismatch(f"column {name!r} is a nested value, which only a string column can hold")
            values = column.to_pylist()
            return pa.array([None if v is None else support.dumps({support.map_key(k): x for k, x in v} if pa.types.is_map(arrow_type) else v) for v in values], pa.string())
        if kind == "number" and (pa.types.is_integer(arrow_type) or pa.types.is_floating(arrow_type)):
            return column.cast(target, safe=True)
        if kind == "boolean" and pa.types.is_boolean(arrow_type):
            return column
        if kind == "string" and (pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)):
            return column.cast(target)
        if kind == "string" and (pa.types.is_timestamp(arrow_type) or pa.types.is_time64(arrow_type)) and arrow_type.unit == "ns":
            return pa.array(nanosecond_texts(column), target)  # `to_pylist` refuses one finer than a microsecond
        if kind == "date" and (pa.types.is_date32(arrow_type) or pa.types.is_date64(arrow_type)):
            return column.cast(target, safe=True)
        if kind == "date" and pa.types.is_timestamp(arrow_type):
            wall = column.cast(pa.timestamp(arrow_type.unit)) if arrow_type.tz else column
            if pc.all(pc.equal(pc.floor_temporal(wall, unit="day"), wall)).as_py() is False:
                raise mismatch(f"column {name!r} has a time of day, which a date cannot hold")
            return wall.cast(target)
        if kind in ("timestamp", "timestamptz") and pa.types.is_timestamp(arrow_type):
            if builtin and column.null_count < len(column):
                check_zone(arrow_type.tz is not None, kind, name)
            return column.cast(target, safe=True)
        return pa.array([convert_value(v, kind, builtin, name) for v in column.to_pylist()], target)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, OverflowError):
        raise mismatch(f"column {name!r} holds a {arrow_type} that is not a {kind}") from None


def declared_item(item: Any, declared: Mapping[str, str], normalize: Callable[[str], str], partial: bool = False, builtin: bool = False) -> Any:
    """The item cut to the declared fields (matched after snake_case) and each value converted to its declared type, so an undeclared field never reaches dlt.

    With `partial` an undeclared field stays, as it would with no declaration at all: only the declared ones are converted."""
    import pyarrow as pa

    if isinstance(item, dict):
        if partial:
            return {key: convert_value(value, declared[normalize(key)]) if normalize(key) in declared else value for key, value in item.items()}
        return {key: convert_value(value, declared[normalize(key)], builtin, key) for key, value in item.items() if normalize(key) in declared}
    if isinstance(item, (pa.Table, pa.RecordBatch)):
        item = support.dense(item)
        if partial:
            names = list(item.schema.names)
            columns = [convert_column(item.column(name), declared[normalize(name)], name) if normalize(name) in declared else item.column(name) for name in names]
            return json_hinted(type(item).from_arrays(columns, names=names))
        names = [name for name in item.schema.names if normalize(name) in declared]
        columns = [convert_column(item.column(name), declared[normalize(name)], name, builtin) for name in names]
        # A built-in's columns take the names dlt would read, since it reads `a__b` as a path; an author's source keeps its own.
        return type(item).from_arrays(columns, names=[normalize(name) for name in names] if builtin else names)
    if isinstance(item, list):
        return [declared_item(entry, declared, normalize, partial, builtin) for entry in item]
    if item is None:  # dlt skips it
        return item
    kind = type(item)
    if hasattr(item, "model_dump") and any(base.__module__.startswith("pydantic") and base.__name__ == "BaseModel" for base in kind.__mro__):
        return declared_item(item.model_dump(), declared, normalize, partial, builtin)
    if kind.__module__.startswith("pandas") and kind.__name__ == "DataFrame":
        return declared_item(pa.Table.from_pandas(item, preserve_index=False), declared, normalize, partial, builtin)
    raise mismatch(f"an item of type {kind.__name__} is not one this child converts to its declared types")


def extract_stream(
    resource: Any,
    stream: str,
    out_dir: Path,
    workdir: Path,
    budget: Budget | None = None,
    prefix: str | None = None,
    declared: Mapping[str, str] | None = None,
    partial: bool = False,
    hold: Callable[[Any], Any] | None = None,
    secrets: Collection[str] = (),
    builtin: bool = False,
) -> tuple[list[Staged], set[str]]:
    """Run the resource's items through a bare append resource and the destination; the staged files and the field names seen.

    With `declared` (column name to Malloy type) only those fields are pulled, hinted with their types; with `partial` every field is pulled and only those are typed. `hold` drops rows from each typed item.
    A staged value that holds one of `secrets` fails the pull. `builtin` is `convert_value`'s."""
    import dlt
    import pyarrow as pa

    out_dir.mkdir(parents=True, exist_ok=True)
    sink = Sink(out_dir, prefix or stream, budget=budget, declared=declared, partial=partial, secrets=secrets)
    normalize = snake_case()
    seen: set[str] = set()
    counted = 0
    items = 0

    def rows() -> Iterator[Any]:
        nonlocal counted, items
        for item in resource:
            if counted < RENAME_SAMPLE_ROWS and isinstance(item, (dict, pa.Table, pa.RecordBatch)):
                seen.update(item.schema.names if isinstance(item, (pa.Table, pa.RecordBatch)) else item)
                counted += 1
            if budget:  # before each batch, so staging can overshoot its limit by about one
                items += len(item) if isinstance(item, list) else 1
                if isinstance(item, (pa.Table, pa.RecordBatch)) or items >= BUDGET_CHECK_ITEMS:
                    items = 0
                    budget.check()
            typed = json_hinted(item) if declared is None else declared_item(item, declared, normalize, partial, builtin)
            yield typed if hold is None else hold(typed)

    pipeline = dlt.pipeline(
        pipeline_name=f"dlt-sync-{stream}",
        destination=make_destination(sink),
        dataset_name="staging",
        pipelines_dir=str(workdir / "pipelines"),
        dev_mode=False,
    )
    pipeline.config.restore_from_destination = False
    pipeline.config.enable_runtime_trace = False  # trace.pickle records the config values dlt resolved, group-readable, and a source may hold a secret in one

    def discard() -> None:
        discard_staged([staged.path for staged in sink.files], budget, "the pull failed")

    try:
        hints = None if declared is None else {name: {**TYPE_HINTS[kind], "nullable": True} for name, kind in declared.items()}
        pipeline.extract(dlt.resource(rows(), name=stream, write_disposition="append", columns=hints), schema_contract=CONTRACT)
        if budget:  # `pipeline.run` would normalize next, writing the range again beside its extracted files
            budget.check()
        pipeline.normalize()
        if budget:
            budget.check()
        info = pipeline.load()
    except Exception as error:  # noqa: BLE001 - dlt wraps every failure; the chain says which
        discard()
        if sink.refusal:
            raise sink.refusal from None
        if isinstance(error, Refusal):  # the child's own check between dlt's steps
            raise
        causes = list(support.causes(error, context=False))  # a `from None` cause keeps a context that says nothing
        inner = causes[-1]
        if type(inner) is Refusal and (builtin or inner.code != "type-mismatch"):  # raised while dlt pulled: its own message and fix stand
            refusal = Refusal(str(inner), inner.fix or (VALUE_FIX if inner.code == "type-mismatch" else None))
        else:
            refusal = explain_failure([(type(cause).__name__, str(cause)) for cause in causes])
            fix = next((found for cause in reversed(causes) if (found := getattr(cause, "fix", None))), None)
            if isinstance(fix, str) and refusal.fix == RERUN_FIX:  # a source that knows the cause says what fixes it
                refusal.fix = fix
        refusal.code, refusal.detail = child_code(error), refused_detail(error)  # the refusal drops the causes, which say what failed
        raise refusal from None
    if sink.refusal or (info is not None and info.has_failed_jobs):  # a run that did not raise can still have lost a file
        discard()
        if sink.refusal:
            raise sink.refusal
        reason = failed_job_reason(info)
        raise Refusal(
            f"dlt could not stage every file of {stream}, so the rows are partial" + (f": {reason}" if reason else ""),
            RERUN_FIX,
        )
    return sink.files, seen


def sample_rows(path: Path, count: int = 3) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq

    for batch in pq.ParquetFile(path).iter_batches(batch_size=count):
        return batch.to_pylist()
    return []


# ---------------------------------------------------------------------------- commands


def warn(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr)


RUN_SECRETS: dict[str, Any] = {}  # the secrets of the source `run` is running, so even an unexpected failure is printed without them


def collect_secrets() -> Callable[[Any, str], None]:
    """Empties `RUN_SECRETS` and returns the hook that fills it with the source function's secrets as it is imported, before it is called."""
    RUN_SECRETS.clear()

    def collect(module: Any, attribute: str) -> None:
        RUN_SECRETS.update(dlt_secrets(module, attribute))

    return collect


def fail(message: str, fix: str | None) -> None:
    print(f"error: {printable(message, RUN_SECRETS.values())}", file=sys.stderr)
    if fix:
        print(f"fix: {printable(fix, RUN_SECRETS.values())}", file=sys.stderr)


def stream_name(resource: Any, normalize: Callable[[str], str]) -> str:
    """A resource's stream: its static table name, else its name, as `spec_from_hints` reads it from the table schema."""
    table_name = getattr(resource, "table_name", None)
    return normalize(table_name if isinstance(table_name, str) else resource.name)


def select_streams(source: Any, wanted: str | None, normalize: Callable[[str], str]) -> list[Any]:
    available = list(source.selected_resources.values())
    if wanted:
        names = list(dict.fromkeys(normalize(name.strip()) for name in wanted.split(",") if name.strip()))
        present = {stream_name(resource, normalize) for resource in available}
        unknown = [name for name in names if name not in present]
        if unknown:
            raise Refusal(f"no stream named {', '.join(unknown)}", f"the source has: {', '.join(sorted(present))}")
        available = [resource for name in names for resource in available if stream_name(resource, normalize) == name]
    return available


# ---------------------------------------------------------------------------- the sync child


def as_instant(value: Any) -> Any:
    """A cursor value or window end in one comparable form: a date or time as an aware UTC datetime, a number as it is."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime(value.year, value.month, value.day, tzinfo=UTC) if isinstance(value, date) else value


class CursorRows:
    """A built-in cursor stream's rows, typed as declared, held to each range's `from <= cursor < to`; a NULL cursor is kept."""

    def __init__(self, cursor: str, normalize: Callable[[str], str], as_of: datetime) -> None:
        self.cursor, self.normalize = cursor, normalize
        self.far_after = (as_of + timedelta(days=365)).timestamp()
        self.far = self.near = False  # over all ranges: a `number` cursor more than a year past asOf, and any other row
        self.null = self.valued = False  # over all ranges: a row with no cursor value, and one with

    def keeps(self, value: Any, window: tuple[Any, Any]) -> bool:
        if value is None or value != value:  # a NaN is a NULL
            self.near = self.null = True
            return True
        self.valued = True
        if isinstance(value, float) and value > self.far_after:
            self.far = True
        else:
            self.near = True
        low, high = window
        return (low is None or as_instant(value) >= as_instant(low)) and as_instant(value) < as_instant(high)

    def hold(self, item: Any, window: tuple[Any, Any]) -> Any:
        """The item `declared_item` made, less its rows outside the window; None, which dlt skips, when none is left."""
        import pyarrow as pa

        if item is None:
            return None
        if isinstance(item, list):
            return [kept for entry in item if (kept := self.hold(entry, window)) is not None] or None
        if isinstance(item, dict):
            value = next((value for key, value in reversed(item.items()) if self.normalize(key) == self.cursor), None)
            return item if self.keeps(value, window) else None
        names = [name for name in item.schema.names if self.normalize(name) == self.cursor]
        values = item.column(names[-1]).to_pylist() if names else [None] * item.num_rows
        kept = item.filter(pa.array([self.keeps(value, window) for value in values], pa.bool_()))
        return kept if kept.num_rows else None

    def none_in_reach(self) -> bool:
        """Every row the source gave is more than a year past asOf: a `number` cursor that is not in unix seconds."""
        return self.far and not self.near

    def none_valued(self) -> bool:
        """The source gave rows and not one has a cursor value, so nothing held them to a range and the next pull has no boundary either."""
        return self.null and not self.valued


def preview_table(items: Iterable[Any], declared: Mapping[str, str], forms: Collection[str]) -> tuple[Any, dict[str, str], list[str]]:
    """A preview's first rows as one table (None when there are none), its scalar columns' types, and the columns left out for holding a secret."""
    import pyarrow as pa

    normalize = snake_case()
    source = iter(items)
    rows: list[Mapping[str, Any]] = []
    tables: list[Any] = []
    count = size = 0
    try:
        for item in source:
            if isinstance(item, (pa.Table, pa.RecordBatch)):
                part = item.slice(0, PREVIEW_ROWS - count)
                tables.append(pa.Table.from_batches([part]) if isinstance(part, pa.RecordBatch) else part)
                count, size = count + part.num_rows, size + part.nbytes
            else:
                for row in item if isinstance(item, list) else [item]:
                    if not isinstance(row, dict):
                        raise mismatch(f"an item of type {type(row).__name__} is not one this child converts to its declared types")
                    rows.append(row)
                    count, size = count + 1, size + len(support.dumps(row))
                    if count >= PREVIEW_ROWS or size > PREVIEW_BYTES:
                        break
            if count >= PREVIEW_ROWS or size > PREVIEW_BYTES:
                break
    finally:
        getattr(source, "close", lambda: None)()  # nothing more is requested, and `url` removes its file
    if not count:
        return None, {}, []

    if tables:  # a built-in yields dicts or Arrow, never both
        table = support.nested_as_json(pa.concat_tables(tables, promote_options="default"))  # a later batch may add a key
        fields: Iterable[tuple[str, Any]] = zip(table.column_names, table.columns, strict=True)
    else:
        fields = ((name, [row.get(name) for row in rows]) for name in dict.fromkeys(name for row in rows for name in row))

    def as_kind(values: Any, kind: str, name: str) -> Any:
        if isinstance(values, list):
            return pa.array([convert_value(value, kind, True, name) for value in values], ARROW_TYPES[kind](pa))
        return convert_column(values, kind, name, True)

    columns: dict[str, Any] = {}
    kinds: dict[str, str] = {}
    omitted: set[str] = set()
    for raw, values in fields:
        name = normalize(raw)
        if any(form in raw or form in name for form in forms):
            raise Refusal("a field name holds the sync's secret", None, "secret-in-rows")
        if name in columns or name in omitted:
            raise mismatch(f"two or more fields of a row are the column {name}")
        if not isinstance(values, list) and isinstance(values.type, pa.BaseExtensionType) and values.type != pa.json_():
            values = values.to_pylist()  # its storage need not read as bytes: typed by value, as a pull converts it
        if isinstance(values, list):
            nested = any(isinstance(value, (dict, list)) for value in values)
            text = any(isinstance(value, str) for value in values)
            scanned = pa.array([None if value is None else support.text_of(value) for value in values], pa.string())
        else:
            nested = values.type == pa.json_()
            text = pa.types.is_string(values.type) or pa.types.is_large_string(values.type) or pa.types.is_string_view(values.type)
            scanned = values
        if holds_secret(scanned, forms):  # before any conversion, which a declared type the secret does not fit would fail
            omitted.add(name)
        elif name in declared:
            columns[name], kinds[name] = as_kind(values, declared[name], name), declared[name]
        elif nested:
            columns[name] = support.json_text(values) if isinstance(values, list) else scanned
        else:
            tried = ("boolean", *(() if text else ("number",)), "timestamptz", "timestamp", "date")  # number never from text
            for kind in tried if scanned.null_count < len(scanned) else ():  # all null stays a string, which takes anything
                with contextlib.suppress(Refusal, ValueError, OverflowError):
                    columns[name], kinds[name] = as_kind(values, kind, name), kind
                    break
            else:
                columns[name], kinds[name] = as_kind(values, "string", name), "string"
    if omitted and not columns:
        raise Refusal("every field holds the sync's secret", None, "secret-in-rows")
    return pa.table(columns) if columns else None, kinds, sorted(omitted)


@dataclass
class Pullable:
    resource: Any  # a dlt resource (`check`, `run`), or a built-in's pull of one window
    spec: Spec
    facts: Facts | None  # the resource's hints; None for a built-in, which states its plan itself
    ends: bool = True  # whether the source can be asked for an end
    held: CursorRows | None = None  # a built-in cursor stream's window filter
    omitted: list[str] = field(default_factory=list)  # the columns a preview left out for holding a secret


# By declared stream name: what the source gave for it, or why it could not be read; a stream the source lacks is absent.
Opened = Mapping[str, Pullable | BaseException]
# One range's pull: the stream, its window (None for a replace), and a label for the range's files and scratch directory.
Pull = Callable[[Pullable, tuple[Any, Any] | None, str], list[Staged]]


def say(message: str, run: ChildRun | None, fix: str | None = None) -> None:
    """A line on stderr, which the host discards or keeps in its debug log; a secret never reaches it. `fix` is cut apart, so a long message keeps it."""
    def shown(text: str) -> str:
        return printable(text, run.secrets.values(), forms=run.forms) if run else printable(text, ())

    print(shown(message) + (f" (fix: {shown(fix)})" if fix else ""), file=sys.stderr)


def read_source(run: ChildRun, on_module: Callable[[Any, str], None] | None = None) -> Any:
    """The run's source, imported from inside `sources.dir`.

    `on_module` hears the module and its source function's name first, before the function is called."""
    path, attribute = resolve_source(run.source, run.sources_dir)
    module, attribute = load_module(f"{path}:{attribute}")
    if on_module:
        on_module(module, attribute)
    return source_of(module, attribute, run.source)


def plan_stream(name: str, matches: Sequence[Any], normalize: Callable[[str], str]) -> Pullable | BaseException:
    """One stream's resource planned from its hints, or why it cannot be."""
    if len(matches) > 1:
        return Refusal(
            f"resources {' and '.join(repr(match.name) for match in matches)} are both the stream {name}",
            "give one a different name or table_name in the source: two streams cannot share a table",
        )
    try:
        facts = introspect(matches[0])
        return Pullable(matches[0], spec_from_hints(facts.table, normalize, facts.cursor_path is not None), facts)
    except Exception as error:  # noqa: BLE001 - the stream fails, the others still run
        return error


def open_source(run: ChildRun, normalize: Callable[[str], str]) -> Opened:
    """The run's built-in, its settings checked against its manifest, and its plan of the stream the run declares; the source is asked for nothing yet."""
    module = load_builtin(resolve_builtin(run.source))
    if run.credential is not None:
        kind = run.credential.get("auth", {}).get("type", "bearer")
        if kind not in module.MANIFEST.get("auth", ()):
            raise Refusal(f"{run.source} takes no {kind} credential", "name a credential whose auth.type the source takes")
    session = load_credentials().CredentialSession(run.credential, run.secrets, run.forms)
    settings = check_manifest(module.MANIFEST, run.settings, run.secrets)
    plan = module.plan(settings)
    (declared,) = module.MANIFEST["streams"]
    opened: dict[str, Pullable | BaseException] = {}
    for stream in run.streams:
        if stream.name != declared["name"]:
            continue
        if plan.cursor and not plan.key:  # only the keyed merge absorbs the lag's overlap
            opened[stream.name] = Refusal(f"primary_key is not set, and the stream {stream.name} has a cursor", None, "type-mismatch")
            continue
        columns = stream.columns
        if run.preview and plan.cursor:  # what its bounds are written by when the type lacks it; not a declared type
            columns = {plan.cursor: stream.cursor_type or "timestamptz", **columns}
        pull = functools.partial(built_in_rows, module, settings, columns, session, preview=run.preview)
        held = CursorRows(plan.cursor, normalize, run.as_of) if plan.cursor and not run.preview else None  # a preview drops no row
        opened[stream.name] = Pullable(pull, Spec(stream.name, plan.mode, plan.key, plan.cursor), None, plan.ends, held)
    return opened


def built_in_rows(
    module: Any, settings: Mapping[str, Any], columns: Mapping[str, str], session: Any, window: tuple[Any, Any] | None, send_end: bool = True, preview: bool = False
) -> Iterable[Any]:
    return module.pull(support.PullRequest(settings, columns, window, send_end, preview, session))


def make_pull(run: ChildRun, workdir: Path, budget: Budget) -> Pull:
    declared = {stream.name: stream for stream in run.streams}

    def pull(found: Pullable, window: tuple[Any, Any] | None, label: str) -> list[Staged]:
        stream = declared[found.spec.stream]
        rows, hold, builtin = found.resource, None, found.facts is None
        if builtin:
            rows = found.resource(window)
            if found.held and window:
                hold = functools.partial(found.held.hold, window=window)
        elif window is not None:
            apply_window(found.resource, found.facts.cursor_path, *window)
        columns, partial = stream.columns or None, stream.partial
        if run.preview:
            table, columns, omitted = preview_table(rows, stream.columns, run.forms)
            found.omitted.extend(omitted)
            if table is None:
                return []
            rows, partial = [table], True
        # dlt's own directories stay in the workdir (`<staging.dir>/dlt` hosted), no deeper than the host removes.
        try:
            files, _ = extract_stream(rows, found.spec.stream, run.out_dir, workdir / label, budget, label, columns, partial, hold, run.forms, builtin)
        finally:
            shutil.rmtree(workdir / label, ignore_errors=True)  # dlt's intermediate files: scratch holds at most one range's
        return files

    return pull


def stream_plan(run: ChildRun, stream: ChildStream, found: Pullable) -> tuple[str | None, list[tuple[str | int | None, str | int]]]:
    """The cursor's type and the stream's ranges; a cursor or key the declared type lacks is a type mismatch outside a preview, and a declared field that is no identifier or a declared type of too many columns is refused, before any range is pulled.

    A stream whose types are not all declared (a `run`, with or without `--type`) takes its cursor's type from the run."""
    spec = found.spec
    typed = bool(stream.columns) and not stream.partial and not run.preview  # every field is declared: a key and a cursor outside them cannot be typed
    if typed:
        for column in ([spec.cursor] if spec.cursor else []) + list(spec.key):
            if column not in stream.columns:
                raise Refusal(f"{column} is not among the declared fields of {stream.name}", "declare it in the source's type", "type-mismatch")
    if stream.columns:
        check_columns(stream.columns, stream.stored, replace(spec, cursor=None), declared=True)  # the rules `check_range` applies to what a pull staged, on what the type declares
    open_start = found.facts is None  # a built-in's first pull has no lower bound, so no older row is dropped
    if spec.mode == "replace":
        return None, [(None if open_start else to_bound(FLOOR, "timestamp"), to_bound(run.as_of, "timestamp"))]
    declared = stream.columns.get(spec.cursor) or stream.cursor_type or ("timestamptz" if run.preview else None)
    cursor_type = stream.cursor_type or declared
    if declared not in CURSOR_TYPES or declared != cursor_type:
        raise Refusal(f"the cursor {spec.cursor} is declared {declared}, which does not fit the stream's cursor type {cursor_type}", None, "type-mismatch")
    if run.preview:  # the 7 days up to asOf, whatever the boundary
        return cursor_type, plan_ranges(int(run.as_of.timestamp()), None, run.as_of, cursor_type, PREVIEW_WINDOW, FLOOR)
    # dlt reads the incremental's lag in the cursor's unit: days for a date, else seconds.
    unit = "days" if cursor_type == "date" else "seconds"
    lag = LOOKBACK if found.facts is None or found.facts.lag is None else timedelta(**{unit: found.facts.lag})
    return cursor_type, plan_ranges(stream.boundary, stream.interval, run.as_of, cursor_type, lag, FLOOR, open_start=open_start, ends=found.ends)


def discard_staged(paths: Iterable[Path], budget: Budget | None, why: str) -> None:
    """Delete staged files and release their bytes; one that will not go is a warning and stays counted, since the run is past caring."""
    for path in paths:
        held = 0
        if budget:
            with contextlib.suppress(OSError):  # a file already gone holds nothing
                held = budget.size_of(path)
        try:
            path.unlink(missing_ok=True)
        except OSError as error:
            warn(f"{why}, but {path} could not be removed: {error}")
            continue
        if budget:
            budget.release(held)  # only after the unlink: a file still on disk is still counted


def check_range(run: ChildRun, stream: ChildStream, spec: Spec, files: Sequence[Staged]) -> list[dict[str, Any]]:
    """The range's rules on its staged files, and its `objects`; every path is checked by realpath against staging.dir/out."""
    columns: dict[str, str] = {}
    for staged in files:
        for name, kind in staged.columns.items():
            columns.setdefault(name, kind)
    # The cursor's declared type, not its Arrow type, is checked by the host: a date cursor is staged as a date.
    if not run.preview:  # which shows the author a column that no type may declare
        check_columns(columns, stream.stored, replace(spec, cursor=None))
    for staged in files:
        if not inside(staged.path, run.out_dir):
            raise Refusal("a staged file lies outside staging.dir/out")
    return [{"path": str(staged.path), "rows": staged.rows, "bytes": staged.path.stat().st_size} for staged in files]


def disk_fix(error: BaseException) -> str | None:
    """The staging directory's fix for a disk error; a refused address and a network error carry their own message."""
    if not isinstance(error, OSError) or isinstance(error, NonPublicAddress):
        return None
    return OS_FIX if error.errno in DISK_ERRNOS or (error.errno in PATH_ERRNOS and error.filename is not None) else None


def run_stream(run: ChildRun, stream: ChildStream, found: Pullable | BaseException | None, wire: Wire, pull: Pull, budget: Budget) -> None:
    """One stream's planned event and ranges, in order; its first failure ends it as a stream_failed and the run goes on."""
    index: int | None = None
    staged: list[Staged] = []
    try:
        if found is None:
            raise Refusal(f"the source has no stream {stream.name}", None, "stream-unknown")
        if isinstance(found, BaseException):
            raise found
        cursor_type, ranges = stream_plan(run, stream, found)
        spec = found.spec
        if found.facts and (hints := declared_type_hints(found.facts.table)):
            warn(f"stream {stream.name}: the column type hints on {', '.join(hints)} are ignored; a column's type is the one the run declares, else inferred from the values")
        wire.emit(
            "planned",
            stream=stream.name,
            mode=spec.mode,
            cursor=spec.cursor,
            key=list(spec.key) or None,
            ranges=[{"range": i, "from": low, "to": high} for i, (low, high) in enumerate(ranges)],
        )
        for index, (low, high) in enumerate(ranges):
            window, asked = None, found
            if cursor_type is not None:
                window = (window_value(low, cursor_type, first=index == 0), window_value(high, cursor_type))
                # A built-in sends no end it cannot be asked for, nor the last one of a pull with no boundary; a preview's one range is sent as that last one is.
                if found.facts is None and (run.preview or not found.ends or (stream.boundary is None and index == len(ranges) - 1)):
                    asked = replace(found, resource=functools.partial(found.resource, send_end=False))
            staged = pull(asked, window, f"{stream.name}.r{index}")
            whole = index == len(ranges) - 1 and stream.boundary is None and found.held  # with a boundary, a few late or undated rows are all a pull may find
            if whole and found.held.none_in_reach():
                raise mismatch(f"every {spec.cursor} is more than a year after asOf, so the cursor is not in unix seconds")
            if whole and found.held.none_valued():
                raise Refusal(f"no row has a value for the cursor {spec.cursor}", "point that column at the field that holds it", "type-mismatch")
            objects = check_range(run, stream, spec, staged)
            left_out = {"omitted": found.omitted} if run.preview else {}
            wire.emit("range_complete", stream=stream.name, range=index, **{"from": low, "to": high}, objects=objects, **left_out)
            staged = []
    except Exception as error:  # noqa: BLE001 - the code is classified from the cause chain, never from its text
        if not wire.keeps_failed:
            discard_staged([f.path for f in staged], budget, "the stream failed")
        fix = getattr(error, "fix", None) or disk_fix(error)
        say(f"stream {stream.name}: {type(error).__name__}: {error}", run, fix)
        wire.stream_failed(stream.name, index, child_code(error), child_detail(error, run.forms))


def run_sync(run: ChildRun, wire: Wire, opened: Opened, pull: Pull, budget: Budget) -> None:
    for stream in run.streams:
        run_stream(run, stream, opened.get(stream.name), wire, pull, budget)
    wire.emit("finished", outcome="done")


# ---------------------------------------------------------------------------- the check command


CHECK_MAX_BYTES = 8 << 30  # `check` stages in a temporary directory; only a runaway source reaches this
RUN_MAX_BYTES = CHECK_MAX_BYTES


class Report(Wire):
    """`check`'s stand-in for the child's stdout: the events `run_stream` emits, printed as they arrive."""

    def __init__(self) -> None:
        super().__init__(sys.stdout)
        self.failures = 0
        self.shown: set[str] = set()

    def emit(self, kind: str, **fields: Any) -> None:
        stream = fields.get("stream")
        if kind == "planned":
            key = f", key {','.join(fields['key'])}" if fields["key"] else ", keyless"
            cursor = f", cursor {fields['cursor']}" if fields["cursor"] else ""
            print(f"stream {stream}: {fields['mode']}{key}{cursor}, {len(fields['ranges'])} range(s)")
        elif kind == "range_complete":
            objects = fields["objects"]
            print(f"  range {fields['range']} {fields['from']} to {fields['to']}: {sum(o['rows'] for o in objects)} rows in {len(objects)} file(s)")
            first = next((o for o in objects if o["rows"]), None)
            if first and stream not in self.shown:
                self.shown.add(stream)
                import pyarrow.parquet as pq

                print("  columns " + ", ".join(f"{f.name} {describe_type(f.type)}" for f in pq.read_schema(first["path"])))
                for row in sample_rows(Path(first["path"])):
                    print("  sample " + printable(json.dumps(row, default=str), RUN_SECRETS.values(), 200))
        elif kind == "stream_failed":
            self.failures += 1
            print(f"error: stream {stream}: {fields['code']}: {FIXED_MESSAGES[fields['code']]}", file=sys.stderr)


def check_window(start: str | None, end: str | None, now: datetime) -> tuple[datetime, datetime]:
    """The span `--start` and `--end` name, each as `parse_bound` reads it, else the span a first run reads: the floor to now."""
    low, high = (FLOOR if start is None else parse_bound(start)), (now if end is None else parse_bound(end))
    if low >= high:
        raise Refusal(f"the window starts at {low.isoformat()}, which is not before its end {high.isoformat()}", "give a --start earlier than --end")
    return low, high


def parse_types(flags: Iterable[str]) -> dict[str, dict[str, str]]:
    """Each `--type <stream>.<column>=<type>` as a stream's column to its Malloy type."""
    types: dict[str, dict[str, str]] = {}
    for flag in flags:
        path, _, kind = flag.partition("=")
        stream, _, column = path.rpartition(".")
        if not (stream and column and kind in TYPE_HINTS):
            raise Refusal(f"--type {flag!r} is not <stream>.<column>=<type>", f"the types are {', '.join(TYPE_HINTS)}")
        types.setdefault(stream, {})[column] = kind
    return types


def malloy_type(arrow_type: str) -> str:
    """The Malloy type a declaration would give a staged column."""
    if arrow_type.startswith("timestamp"):
        return "timestamptz" if "tz=" in arrow_type else "timestamp"
    if arrow_type.startswith("date"):
        return "date"
    if arrow_type == "bool":
        return "boolean"
    return "number" if re.match(r"u?int|float|double|halffloat|decimal", arrow_type) else "string"


def declared_type_hints(table: Mapping[str, Any]) -> list[str]:
    """Columns the author gave a type: the bare resource ignores the hint, so the type is inferred instead."""
    return [column for column, hints in table.get("columns", {}).items() if "data_type" in hints]


def renamed_fields(fields: Iterable[str], normalize: Callable[[str], str]) -> dict[str, str]:
    return {field_name: normalize(field_name) for field_name in fields if normalize(field_name) != field_name}


def infer_types(found: Pullable, window: tuple[datetime, datetime], workdir: Path, given: Mapping[str, str], budget: Budget) -> tuple[dict[str, str], set[str]]:
    """The columns the source yields over `window`, each as the Malloy type its values suggest (what a declaration starts from), and the field names it yielded.

    The probe's window is in the cursor's `given` type, else in the kind of its initial_value: an int is a number, a date is a date, anything else a timestamp.
    The columns `given` names are pulled as declared, so a value that only their type can hold does not fail the probe; the probe's files are counted in `budget` and gone when it returns."""
    if found.spec.cursor:
        kind = given.get(found.spec.cursor)
        if kind not in CURSOR_TYPES:
            kind = initial_kind(found.facts.initial_value)
        apply_window(found.resource, found.facts.cursor_path, *(window_value(to_bound(moment, kind), kind) for moment in window))
    scratch = workdir / "scratch" / "probe"
    try:
        files, seen = extract_stream(found.resource, found.spec.stream, workdir / "probe", scratch, budget, None, given or None, bool(given))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    columns: dict[str, str] = {}
    for staged in files:
        for name, arrow_type in staged.columns.items():
            columns.setdefault(name, malloy_type(arrow_type))
    discard_staged([staged.path for staged in files], budget, "the probe is done")
    return columns, seen


def check_source(target: str) -> tuple[str, str]:
    """`target` as a RunInput `source` and the directory it is read from: a file is read from its own directory."""
    file_text, _, attribute = target.rpartition(":")
    if not file_text or not attribute:
        raise Refusal(f"{target!r} is not <file.py>:<source>", "name the file and the dlt source in it, like example_source.py:shop")
    path = Path(file_text).resolve()
    return f"{path.name}:{attribute}", str(path.parent)


def open_author_source(
    run: ChildRun, source: str, sources_dir: str, on_module: Callable[[Any, str], None] | None = None
) -> Any:
    """`read_source`, with a source that cannot be built refused as `sync` fails it, before any stream."""
    try:
        return read_source(run, on_module)
    except Refusal:
        raise
    except Exception as error:  # noqa: BLE001 - a source that cannot be built is refused as `sync` fails it, before any stream
        # An author's own bug keeps its type and the last frame, since `check` is how it is found.
        frames = traceback.extract_tb(error.__traceback__)
        own = os.path.realpath(os.path.join(sources_dir, source.rpartition(":")[0]))
        frame = next((f for f in reversed(frames) if os.path.realpath(f.filename) == own), frames[-1])  # the author's line, not a library's
        raise Refusal(f"the source could not be built: {type(error).__name__}: {error} ({frame.filename}:{frame.lineno})", "fix its settings (dlt's config or SOURCES__ variables) or its code", child_code(error)) from error


@dataclass(frozen=True)
class Start:
    now: datetime
    window: tuple[datetime, datetime]
    interval: Mapping[str, Any] | None  # `--start` and `--end` as the repair interval, when either is given
    given: dict[str, dict[str, str]]  # `--type`, by stream
    source: str
    sources_dir: str
    workdir: Path


def start_command(args: argparse.Namespace) -> Start:
    """What `check` and `run` settle before they pull: the span they work over, `--type`, where the source is, the pins, and a directory for dlt's own files."""
    now = datetime.now(UTC).replace(microsecond=0)
    window = check_window(args.start, args.end, now)
    bounded = args.start is not None or args.end is not None
    interval = {"from": None if args.start is None else to_bound(window[0], "timestamp"), "to": to_bound(window[1], "timestamp")} if bounded else None
    given = parse_types(args.type)
    source, sources_dir = check_source(args.target)
    for message in check_pins(*versions()):
        warn(message)
    workdir = Path(tempfile.mkdtemp(prefix="dlt-sync-"))
    os.environ["DLT_DATA_DIR"] = str(workdir / "dlt-data")
    return Start(now, window, interval, given, source, sources_dir, workdir)


def network_notice() -> Callable[[NonPublicAddress], None]:
    """The listener `apply_network` calls on a refusal: one line per refused host, since a source retries."""
    told: set[str] = set()

    def tell(error: NonPublicAddress) -> None:
        if error.host not in told:
            told.add(error.host)
            print(f"error: {error.strerror}" + ("" if error.floor else ": rerun with `--network any`."), file=sys.stderr)

    return tell


def plan_streams(found: Any, args: argparse.Namespace, given: Mapping[str, Any], normalize: Callable[[str], str], what: str) -> dict[str, Pullable | BaseException]:
    """Each selected stream planned from its hints; a `--type` for a stream that is not among them is refused."""
    resources = select_streams(found, args.streams, normalize)
    names = list(dict.fromkeys(stream_name(resource, normalize) for resource in resources))
    if unrun := [stream for stream in given if stream not in names]:
        raise Refusal(f"--type names {', '.join(unrun)}, which this {what} does not run", f"the streams it runs are: {', '.join(names)}")
    return {name: plan_stream(name, [r for r in resources if stream_name(r, normalize) == name], normalize) for name in names}


def check_command(args: argparse.Namespace) -> int:
    """What `sync` does with a source, in a temporary staging directory and with no Publisher: plan, stage and type-check each stream, load nothing.

    A stream's types are inferred from the values it yields, and `--type` overrides a column's."""
    start = start_command(args)
    workdir, window, given = start.workdir, start.window, start.given
    try:
        run = ChildRun(start.now, args.network, start.source, {}, RUN_SECRETS, start.sources_dir, str(workdir / "staged"), CHECK_MAX_BYTES, ())
        apply_network(run.network, network_notice())
        normalize = snake_case()
        found = open_author_source(run, start.source, start.sources_dir, collect_secrets())
        opened = plan_streams(found, args, given, normalize, "check")
        budget = Budget(run.max_bytes, scratch=workdir / "scratch", local=True)
        streams = []
        for name, planned in opened.items():
            columns: dict[str, str] = {}
            if isinstance(planned, Pullable):
                try:
                    inferred, seen = infer_types(planned, window, workdir, given.get(name, {}), budget)
                    columns = {**inferred, **given.get(name, {})}
                    for original, normalized in renamed_fields(seen, normalize).items():
                        print(f"stream {name}: field {original!r} is column {normalized}")
                    print(f"stream {name}: types " + (", ".join(f"{column} {kind}" for column, kind in columns.items()) or "none"))
                except Exception as error:  # noqa: BLE001 - run_stream reports it as the stream's failure
                    opened[name] = error
                if not columns and isinstance(opened[name], Pullable):
                    opened[name] = Refusal(
                        f"{name} yielded no rows over {window[0].isoformat()} to {window[1].isoformat()}, so its types are unknown",
                        "widen the window with --start and --end, or give each column with --type",
                    )
            streams.append(ChildStream(name, columns, None, None, start.interval))
        run = replace(run, streams=tuple(streams))
        report = Report()
        run_sync(run, report, opened, make_pull(run, workdir / "scratch", budget), budget)
        return 1 if report.failures else 0
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


# ---------------------------------------------------------------------------- the run command

DEFAULT_ADMIN = "http://127.0.0.1:4050/api/v0"
DEFAULT_API = "http://127.0.0.1:4000/api/v0"
DEFAULT_CATALOG = "dlt_sync"
DEFAULT_ENVIRONMENT = "dlt-sync"
DEFAULT_CONNECTION = "lake"
STAGING_DIR = "dlt-sync-staging"  # a hyphen, so no schema (which DuckLake keeps at <dataPath>/<schema>/) can have this name
RUN_LOCK = ".run.lock"
READ_TIMEOUT = 60
LOAD_TIMEOUT = 660  # above Publisher's 600 s admin.requestTimeoutMs, whose doc says the caller's timeout stays above it
GUARD_FLOOR = 100
ZONELESS_MARGIN = timedelta(hours=12)  # the widest a zone-less wall time runs behind UTC
SYNC_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
RESERVED_SYNCS = frozenset({"main", "memory", "system", "temp", "information_schema", "pg_catalog", "materialized", "staging"})
INTEGER_TYPES = frozenset({"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"})


class ApiError(Exception):
    """Publisher answered with its error envelope; `reason` is machine-readable and `status` is the HTTP code."""

    def __init__(self, status: int, reason: str | None, message: str, detail: Any = None) -> None:
        text = f"Publisher refused it: {status} {reason}: {message}" + (f" (detail {json.dumps(detail, default=str)})" if detail else "")
        super().__init__(text)
        self.status = status
        self.reason = reason
        self.detail = detail

    @property
    def fix(self) -> str | None:
        return fix_for(self)


class LostReply(Exception):
    """The request may or may not have reached Publisher."""

    fix = "run again"


def check_sync_name(sync: str, catalog: str) -> None:
    if not SYNC_IDENTIFIER.fullmatch(sync):
        raise Refusal(
            f"sync name {sync!r} is not a sync name Publisher accepts (lowercase letters, digits and underscores, starting with a letter, at most 63)",
            "name the dlt source with a valid name, or pass --sync",
        )
    if sync in RESERVED_SYNCS or sync == catalog:
        raise Refusal(f"sync name {sync!r} is reserved", "name the dlt source differently, or pass --sync")


@dataclass(frozen=True)
class ReplacePlan:
    load: bool
    max_deleted: int | None
    note: str | None = None
    empties: bool = False  # the load is an object of no rows, which empties the table


def drop_allowance(before: int) -> int:
    """The rows a replace may drop: a fifth of the table, never under 100. `before` is the table's exact row count."""
    return max(GUARD_FLOOR, before // 5)


def replace_plan(before: int, rows: int, keyed: bool) -> ReplacePlan:
    """What a replace of `rows` staged rows over a table of `before` rows may send.

    An empty extract is the builder's rule: over the allowance it is refused, and within it it empties the table (a load of an object of no rows), so a source that now returns nothing leaves nothing, as the builder's replace does.
    A keyed replace sends the allowance as `maxDeletedRows`: Publisher counts the keys that leave, and an edited row is a replaced one, not a delete.
    A keyless replace is held to the same allowance by its net shrink (`before` less `rows`) here, since Publisher counts an edited row of a table with
    no key as one deleted and one inserted: it then sends the whole table as the limit, as an absent limit is 0, so an edit of every row passes."""
    allowance = drop_allowance(before)
    if rows == 0:
        if before > allowance:
            raise Refusal(
                f"row-drop-guard: the extract is empty and the table holds {before} rows, over the allowance of {allowance}",
                "check the source; `reset` the sync to start over if the table should empty",
            )
        if before == 0:
            return ReplacePlan(False, None, "the extract is empty and so is the table: nothing loads")
        return ReplacePlan(True, allowance if keyed else before, f"the extract is empty: the table's {before} rows, within the allowance, are removed", empties=True)
    if keyed:
        return ReplacePlan(True, allowance)
    if before - rows > allowance:
        raise Refusal(
            f"row-drop-guard: the table would shrink from {before} to {rows} rows, over the allowance of {allowance}",
            "check the source; `reset` the sync to start over if the shrink is right",
        )
    return ReplacePlan(True, before)


# The DuckDB types a table this skill made holds, as the Malloy type or Arrow integer that stages as it; an object of no rows is typed from them.
# An integer a source yields undeclared is staged as it comes, so its table column keeps that width.
EMPTY_INTEGERS = {"TINYINT": "int8", "SMALLINT": "int16", "INTEGER": "int32", "BIGINT": "int64", "UTINYINT": "uint8", "USMALLINT": "uint16", "UINTEGER": "uint32", "UBIGINT": "uint64"}
EMPTY_KINDS = {"VARCHAR": "string", "DOUBLE": "number", "BOOLEAN": "boolean", "DATE": "date", "TIMESTAMP": "timestamp", "TIMESTAMP WITH TIME ZONE": "timestamptz", "JSON": "json"}


DECIMAL_COLUMN = re.compile(r"DECIMAL(?:\((\d+),\s*(\d+)\))?", re.IGNORECASE)


def empty_arrow_type(pa: Any, duck_type: str) -> Any:
    """The Arrow type a table column of DuckDB type `duck_type` is staged as, or None when a run stages no such column."""
    name = duck_type.strip().upper()
    if name in EMPTY_INTEGERS:
        return getattr(pa, EMPTY_INTEGERS[name])()
    if name == "BLOB":
        return pa.binary()
    if name == "TIME":
        return pa.time64("us")
    decimal = DECIMAL_COLUMN.fullmatch(name)
    if decimal:
        return pa.decimal128(int(decimal.group(1) or 18), int(decimal.group(2) or 3))  # DuckDB's bare DECIMAL is (18,3)
    kind = EMPTY_KINDS.get(name)
    if kind is None:
        return None
    return pa.json_() if kind == "json" else ARROW_TYPES[kind](pa)


def write_empty_object(path: Path, columns: Mapping[str, str]) -> None:
    """A Parquet file of no rows typed as the table is, which a replace loads to empty it."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    fields = []
    for name, duck_type in columns.items():
        arrow_type = empty_arrow_type(pa, duck_type)
        if arrow_type is None:
            raise Refusal(f"column {name} is {duck_type}, which an empty extract cannot be typed as", "empty the table in Publisher, or `reset` the sync")
        fields.append(pa.field(name, arrow_type))
    pq.write_table(pa.schema(fields).empty_table(), path)


def commit_message(run: str, stream: str, index: int) -> str:
    return f"dlt-sync {run} {stream} r{index}"


def idempotency_key(run: str, stream: str, index: int) -> str:
    return f"{run}:{stream}:r{index}"


def load_body(mode: str, key: Sequence[str], cursor: str | None, objects: Sequence[str], message: str, max_deleted: int | None) -> dict[str, Any]:
    body: dict[str, Any] = {"mode": mode}
    if key:
        body["key"] = list(key)
    body["objects"] = list(objects)
    body["commitMessage"] = message
    body["author"] = "dlt-sync"
    if mode == "merge":
        body["cursor"] = cursor
    else:
        body["maxDeletedRows"] = max_deleted
    return body


def cursor_kind_of(duck_type: str) -> str | None:
    """The cursor type a table column of DuckDB type `duck_type` is read as, or None when it cannot be a cursor."""
    name = duck_type.upper()
    if name in INTEGER_TYPES:
        return "number"
    if name == "DATE":
        return "date"
    if name == "TIMESTAMP WITH TIME ZONE":
        return "timestamptz"
    return "timestamp" if name.startswith("TIMESTAMP") else None


def initial_kind(initial: Any) -> str:
    """The cursor type an incremental's `initial_value` implies: an int is a number, a date a date, anything else a timestamp."""
    if isinstance(initial, int) and not isinstance(initial, bool):
        return "number"
    return "date" if isinstance(initial, date) and not isinstance(initial, datetime) else "timestamp"


def parse_instant(text: str) -> datetime:
    """A timestamp as an aware UTC datetime, in either form the table is read in: `2025-01-01 06:00:00+00` (sqlQuery) or `2025-01-01T06:00:00.000000Z` (a load's cursorMax); a zone-less value is read as UTC."""
    try:
        parsed = datetime.fromisoformat(text.strip())
    except ValueError:
        raise Refusal(f"{text!r} is not a timestamp Publisher answers", "run again; if it persists, `reset` the sync") from None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def cursor_instant(text: Any, kind: str) -> datetime:
    """A cursor value as a UTC datetime: a number cursor is unix seconds, a date or timestamp is read by `parse_instant`."""
    if kind == "number":
        try:
            return datetime.fromtimestamp(int(str(text)), UTC)
        except (ValueError, OverflowError, OSError):
            raise Refusal(f"{text!r} is not a unix time", "run again; if it persists, `reset` the sync") from None
    return parse_instant(str(text))


def mark_cap(kind: str, now: datetime) -> str | None:
    """The newest value a boundary may take, as a DuckDB literal: the clock for a timestamptz, the clock less 12 hours for a zone-less timestamp or date, none for a number.

    A row stamped in the future, or a zone-less wall time west of UTC, then never moves the boundary past rows not yet read (except a number cursor, which takes no clock cap)."""
    if kind == "number":
        return None
    if kind == "timestamptz":
        return f"TIMESTAMPTZ '{now:%Y-%m-%d %H:%M:%S}+00'"
    wall = now - ZONELESS_MARGIN
    return f"TIMESTAMP '{wall:%Y-%m-%d %H:%M:%S}'" if kind == "timestamp" else f"DATE '{wall:%Y-%m-%d}'"


def progress_sql(connection: str, sync: str, stream: str, cursor: str | None, kind: str | None, now: datetime) -> str:
    """The table's boundary (the newest finite cursor value at or under the cap) and its exact row count, in one statement; every name was validated as an identifier. The table is qualified by the connection, the one name a managed and a plain ducklake connection both resolve."""
    select = ""
    if cursor and kind:
        column = f'"{cursor}"'
        cap = mark_cap(kind, now)
        terms = [f"isfinite({column}::DOUBLE)" if kind == "number" else f"isfinite({column})", *([f"{column} <= {cap}"] if cap else [])]
        select = f"max({column}) FILTER (WHERE {' AND '.join(terms)}) AS cursor_max, "
    table = ".".join('"' + name.replace('"', '""') + '"' for name in (connection, sync, stream))  # the connection's name is the caller's
    return f"SELECT {select}count(*) AS n FROM {table}"


@dataclass
class TableState:
    rows: int  # the table's exact row count; 0 for a table that does not exist yet
    kind: str | None  # the cursor column's type as the table holds it
    boundary: int | str | None  # the newest cursor value, as `plan_ranges` takes a boundary
    exists: bool = True  # the table is there to be read; a replace re-reads its count only then
    columns: tuple[str, ...] = ()  # the table's column names


NO_TABLE = TableState(0, None, None, False)


def local_data_path(recorded: str) -> str:
    if re.match(r"^[a-z][a-z0-9+.-]*://", recorded, re.IGNORECASE):
        raise Refusal(
            f"catalog data path {recorded!r} is not a local directory",
            "dlt-sync stages files on this machine: use a catalog whose data path is local",
        )
    return recorded.rstrip("/") or "/"


def staging_dir(data_path: str, sync: str, run: str | None = None) -> Path:
    """Where a sync's staged files live, for `run` and `reset` alike."""
    root = Path(data_path) / STAGING_DIR / sync
    return root / run if run else root


def refuse_linked_staging(directory: Path, data_path: str, sync: str) -> None:
    """A link at the staging root or its parent would send the lock, a run's files and a reset's deletions into another directory."""
    expected = Path(data_path).resolve() / STAGING_DIR / sync
    fix = f"replace it with a plain directory, or remove it ({expected} is where staging lives)"
    for path in (directory.parent, directory):
        if path.is_symlink():
            raise Refusal(f"{path} is a link", fix)
    if directory.resolve() != expected:
        raise Refusal(f"{directory} leads outside the catalog's data path", fix)


def lock_sync(data_path: str, sync: str, again: str = "run again") -> BinaryIO:
    """Take the sync's run lock without waiting; the lock goes with the returned file, so the caller holds it until the run or reset ends."""
    directory = staging_dir(data_path, sync)
    refuse_linked_staging(directory, data_path, sync)
    directory.mkdir(parents=True, exist_ok=True)
    handle = open(directory / RUN_LOCK, "wb")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise Refusal(f"another run of sync {sync} is in progress", f"wait for it to finish, then {again} (the lock is {directory / RUN_LOCK})") from None
    return handle


def fix_for(error: ApiError) -> str | None:
    detail = error.detail if isinstance(error.detail, dict) else {}
    if error.reason == "LOAD_COLUMN_MISMATCH":
        column, table_type, load_type = detail.get("column"), detail.get("tableType"), detail.get("loadType")
        violation = detail.get("violation")
        if violation == "type_change":
            if not table_type:  # also sent when DuckLake refuses to widen the stored column, so the cause is not known
                return (
                    f"`{column}`: make it one type across this run's rows in an add_map; "
                    f"if it already is, the table cannot widen it to {load_type}: `reset` the sync to rebuild the table with the new type"
                )
            return (
                f"`{column}` is {table_type} in the table and {load_type} in this run: "
                "cast it back in an add_map, or `reset` the sync to rebuild its tables with the new type"
            )
        if violation in ("null_key", "missing_key"):
            return "a primary_key column is missing or NULL in the rows: fix the source or the primary_key"
        if violation in ("missing_cursor", "cursor_type"):
            return "the cursor column is missing from the rows, or is not an integer or a timestamp: fix it in an add_map"
        if violation in ("reserved_name", "case_collision", "no_columns"):
            return "rename the offending field in the source"
        if violation == "not_null":
            return "a NOT NULL column has a NULL or no value in the rows: give every row a value for it in an add_map, or `reset` the sync"
        if violation == "missing_column":
            return "the table has a column these rows lack: add it back in an add_map, or `reset` the sync"
        return "change the rows to match the table, or `reset` the sync to rebuild it"
    if error.reason == "LOAD_DELETE_LIMIT_EXCEEDED":
        return "the replace would delete more rows than the guard allows: check the source, or `reset` the sync if the shrink is right"
    if error.reason == "OBJECT_UNREADABLE":
        return "Publisher could not read the staged file (kept below): run again"
    if error.reason == "OBJECT_OUTSIDE_DATA_PATH":
        return "the staged files are outside the catalog's data path: use a catalog whose data path is a local directory this machine writes"
    if error.reason == "LOAD_TOO_LARGE":
        return "give the stream a primary_key, narrow the window with --start/--end, or raise PUBLISHER_ADMIN_MEMORY_LIMIT and PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE"
    if error.reason == "LOAD_BUSY":
        return "another load is running: wait for it, then run again"
    if error.reason == "LOAD_IN_PROGRESS":
        return "an earlier send of this load, or an earlier write to the table, is still running on the server: wait for it, then run again"
    if error.reason == "LOAD_FILES_LOST":
        return "the table's files are missing from storage: drop that table (`DELETE /catalogs/<c>/schemas/<s>/tables/<t>` on the admin API) or `reset` the sync, then run again"
    if error.reason == "LOAD_CONFLICT":
        return "another request changed the table while this load ran, and nothing was written: run again"
    if error.reason == "SCHEMA_IS_DESTINATION":
        return "a storage destination builds into this schema, or a sync an environment on this server declares lands in it: use another sync name or catalog"
    if error.reason == "TABLE_OWNED_ELSEWHERE":
        return "a materialization build owns this table: use another sync name, or `reset` the sync only if the build's table is meant to go"
    if error.reason == "SIMULATION_ACTIVE":
        return "Publisher runs simulated materialization, which refuses every catalog write: restart it without --materialize-simulate"
    if error.reason == "HOST_NOT_ALLOWED":
        return "the admin API refused the Host header: reach it as 127.0.0.1 or localhost, or list the host in PUBLISHER_ADMIN_ALLOWED_HOSTS"
    if error.reason == "IDEMPOTENCY_KEY_REUSED":
        return "the load's key was used for a different request: run again, a new run gets new keys"
    if error.reason == "CATALOG_DATABASE_NOT_CONFIGURED":
        return "start Publisher with PUBLISHER_ADMIN_CATALOG_DATABASE set to the Postgres connection string"
    return None


# ---------------------------------------------------------------------------- Publisher's admin and serving APIs


class Admin:
    """A Publisher HTTP API: the admin API (`--admin`) for catalogs, tables and loads, the serving API (`--api`) for the progress read."""

    def __init__(self, base: str, name: str = "admin API", start: str = "start Publisher with PUBLISHER_ADMIN_PORT and PUBLISHER_ADMIN_CATALOG_DATABASE set, or pass --admin") -> None:
        self.base = base.rstrip("/")
        self.name = name
        self.start = start
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # Publisher is on this machine, as `public` has the proxy variables dropped for

    def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        timeout: int = READ_TIMEOUT,
    ) -> tuple[int, Any]:
        request = urllib.request.Request(
            self.base + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json", **(headers or {})},
        )
        try:
            with self.opener.open(request, timeout=timeout) as response:
                raw = response.read().decode()
                return response.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as error:
            raise _api_error(error) from None
        except urllib.error.URLError as error:
            if isinstance(error.reason, ConnectionRefusedError):
                raise Refusal(f"Publisher's {self.name} is not reachable at {self.base}", self.start) from None
            raise LostReply(str(error.reason)) from None
        except (http.client.HTTPException, OSError) as error:
            raise LostReply(str(error)) from None

    def get(self, path: str) -> Any:
        return self.call("GET", path)[1]

    def load(self, path: str, body: Mapping[str, Any], key: str) -> tuple[int, Any]:
        """Send a load; a 5xx or a lost reply is sent once more under the same Idempotency-Key, which makes the resend safe."""
        for attempt in (0, 1):
            try:
                return self.call("POST", path, body, {"Idempotency-Key": key}, LOAD_TIMEOUT)
            except ApiError as error:
                if error.status < 500 or error.reason == "CATALOG_DATABASE_NOT_CONFIGURED" or attempt:
                    raise
            except LostReply as error:
                if attempt:
                    raise Refusal(f"no reply from Publisher ({error})", "run again: the load is safe to resend") from None
        raise AssertionError("unreachable")


def _api_error(error: urllib.error.HTTPError) -> ApiError:
    with error:
        try:
            body = json.loads(error.read().decode())
            return ApiError(error.code, body.get("reason"), str(body.get("message", error.reason)), body.get("detail"))
        except (ValueError, AttributeError):
            return ApiError(error.code, None, str(error.reason))


def _segment(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def table_path(catalog: str, sync: str, stream: str) -> str:
    return f"/catalogs/{_segment(catalog)}/schemas/{_segment(sync)}/tables/{_segment(stream)}"


def read_table(admin: Admin, catalog: str, sync: str, stream: str) -> Mapping[str, str] | None:
    """The table's columns (name to DuckDB type), or None when it does not exist yet."""
    try:
        table = admin.get(table_path(catalog, sync, stream))
    except ApiError as error:
        if error.reason == "TABLE_NOT_FOUND":
            return None
        raise
    return {column["name"]: column["type"] for column in table["columns"]}


def read_progress(api: Admin, environment: str, connection: str, sql: str) -> tuple[Any, int]:
    """The boundary and the exact row count: one `sqlQuery` over the table, never the admin table read's estimate or a load's cursorMax."""
    path = f"/environments/{_segment(environment)}/connections/{_segment(connection)}/sqlQuery"
    try:
        _, reply = api.call("POST", path, {"sqlStatement": sql})
    except ApiError as error:
        raise Refusal(
            f"Publisher's query route refused the progress read: {error}",
            f"serve environment {environment!r} with a ducklake connection {connection!r} over the catalog, and for a managed connection list the sync in readableSchemas; or pass --environment and --connection",
        ) from None
    data = reply.get("data") if isinstance(reply, dict) else None
    rows = (json.loads(data) if isinstance(data, str) else data or {}).get("rows")
    if not rows:
        raise Refusal("Publisher's query route answered no row for the progress read", "run again")
    row = rows[0]
    return row.get("cursor_max"), int(row["n"])


def check_same_lake(api: Admin, environment: str, connection: str, catalog: str) -> None:
    """Refuses unless the connection the progress is read through is a ducklake over the catalog the loads write: a catalog is named by its `metadataSchema`, which the admin API sets to the catalog's name.

    Another lake's table of the same name would otherwise give the wrong boundary and count, and a merge would skip rows. The Postgres database is not compared: the admin `Catalog` read never names it."""
    fix = f"serve environment {environment!r} with a ducklake connection {connection!r} whose catalog.metadataSchema is {catalog!r}, or pass --environment, --connection and --catalog that agree"
    try:
        found = api.get(f"/environments/{_segment(environment)}/connections/{_segment(connection)}")
    except ApiError as error:
        raise Refusal(f"Publisher's serving API refused the read of connection {connection!r} in environment {environment!r}: {error}", fix) from None
    ducklake = found.get("ducklakeConnection") if isinstance(found, dict) else None
    schema = ((ducklake or {}).get("catalog") or {}).get("metadataSchema")
    if schema != catalog:
        what = "is not a ducklake connection" if not ducklake else f"reads the catalog {schema!r}" if schema else "reads the default catalog"
        raise Refusal(f"connection {connection!r} in environment {environment!r} {what}, not the catalog {catalog!r} that `run` writes", fix)


def table_state(admin: Admin, api: Admin, args: argparse.Namespace, sync: str, spec: Spec, now: datetime) -> TableState:
    """What the table holds, read from the table itself: it keeps no state beside it, and a snapshot expiry changes none of it."""
    columns = read_table(admin, args.catalog, sync, spec.stream)
    if columns is None:
        return NO_TABLE
    kind = None
    if spec.cursor and spec.cursor in columns:
        kind = cursor_kind_of(columns[spec.cursor])
        if kind is None:
            raise Refusal(
                f"the table's cursor column {spec.cursor} is {columns[spec.cursor]}, not an integer, DATE or TIMESTAMP",
                f"`reset {sync}` to rebuild the table",
            )
    top, rows = read_progress(api, args.environment, args.connection, progress_sql(args.connection, sync, spec.stream, spec.cursor, kind, now))
    if top is None or kind is None:
        return TableState(rows, kind, None, columns=tuple(columns))
    newest = cursor_instant(top, kind)
    return TableState(rows, kind, int(newest.timestamp()) if kind == "number" else to_bound(newest, kind), columns=tuple(columns))


def ensure_catalog(admin: Admin, catalog: str) -> str:
    """The catalog's local data path, creating the catalog under ~/.dlt-sync when Publisher has none of that name."""
    segment = f"/catalogs/{_segment(catalog)}"
    try:
        found = admin.get(segment)
    except ApiError as error:
        if error.reason != "CATALOG_NOT_FOUND":
            raise
        created = Path(os.path.abspath(os.path.expanduser(f"~/.dlt-sync/{catalog}")))
        created.mkdir(parents=True, exist_ok=True)
        found = admin.call("POST", "/catalogs", {"name": catalog, "dataPath": created.as_posix()})[1]
    data_path = local_data_path(found["dataPath"])
    try:
        Path(data_path).mkdir(parents=True, exist_ok=True)
        writable = os.access(data_path, os.W_OK)
    except OSError:
        writable = False
    if not writable:
        raise Refusal(f"catalog data path {data_path} is not writable", "use a catalog whose data path this user can write")
    return data_path


def endpoint_addresses(*urls: str) -> frozenset[tuple[str, int]]:
    """The (address, port) pairs the given Publisher URLs resolve to, which `--network public` lets the run reach."""
    found: set[tuple[str, int]] = set()
    for url in urls:
        try:
            parts = urllib.parse.urlsplit(url)
            port = parts.port or (443 if parts.scheme == "https" else 80)
            for *_, sockaddr in socket.getaddrinfo(parts.hostname, port, type=socket.SOCK_STREAM):
                found.add((sockaddr[0].split("%")[0], port))
        except (socket.gaierror, UnicodeError, TypeError, ValueError):  # ValueError: a port that is not a number
            raise Refusal(f"{url!r} does not resolve to an address", "check --admin and --api") from None
    return frozenset(found)


def dlt_secrets(module: Any, attribute: str) -> dict[str, Any]:
    """The source function's secrets as dlt's config providers hold them, by parameter name, so the run keeps them out of its output. Best effort; a value not found is left out."""
    import dlt
    from dlt.common.configuration.inject import get_fun_spec

    secrets: dict[str, Any] = {}
    try:
        function = getattr(module, attribute)
        name = getattr(function, "name", None)
        sections = [f"sources.{module.__name__}.{attribute}", f"sources.{module.__name__}", f"sources.{attribute}", "sources"]
        if isinstance(name, str):
            sections.insert(2, f"sources.{name}")
        parameters = inspect.signature(getattr(function, "__wrapped__", function)).parameters
        keys = {key for key, parameter in parameters.items() if parameter.default is dlt.secrets.value}
        spec = get_fun_spec(function)  # a secret-typed hint (`TSecretStrValue`) is one whatever its default, which the signature cannot show
        for key in sorted(keys | (secret_fields(spec) if spec else set())):
            for section in sections:
                found = dlt.secrets.get(f"{section}.{key}")
                if found is not None:
                    secrets[key] = found
                    break
    except Exception:  # noqa: BLE001 - a source dlt cannot introspect runs with only what it echoes unredacted
        pass
    return secrets


def report_load(status: int, load: Mapping[str, Any], said: set[str]) -> None:
    """Print what a load did; `said` holds the once-per-run notes already printed."""
    counts = (
        f"{load['rowsInserted']} inserted, {load['rowsReplaced']} replaced, {load['rowsUnchanged']} unchanged, {load['rowsDeleted']} deleted"
    )
    tail = f"rowCount {load['rowCount']}" + (f", cursorMax {load['cursorMax']}" if load.get("cursorMax") is not None else "")
    if status == 200:
        print(f"  no change ({counts}); {tail}")
        return
    print(f"  loaded {counts}; {tail}")
    if "columnsWidened" not in load:
        if "widening" not in said:
            said.add("widening")
            print("  widening report unavailable on this Publisher: a column a run widens would not be listed")
    elif load["columnsWidened"]:
        print(f"  Publisher's builder may refuse this run: it widened {', '.join(load['columnsWidened'])}, and the builder refuses a column's type change")


class RunEvents(Wire):
    """`run`'s listener: each range a stream stages is one admin load, committed as it completes, so a failed range ends its own stream and no other."""

    keeps_failed = True  # a failed range's files stay, for the user to look at

    def __init__(
        self,
        admin: Admin,
        api: Admin,
        args: argparse.Namespace,
        sync: str,
        run: str,
        stage_root: Path,
        states: Mapping[str, TableState],
        budget: Budget | None = None,
    ) -> None:
        super().__init__(sys.stdout)
        self.admin, self.api, self.args, self.sync, self.run, self.stage_root, self.states, self.budget = admin, api, args, sync, run, stage_root, states, budget
        self.refused: dict[str, str] = {}  # the reason Publisher gave for the load that ended a stream
        self.plans: dict[str, Mapping[str, Any]] = {}
        self.covered: dict[str, datetime] = {}  # where each stream's rows are as of: the end of its newest range that is in
        self.failed: set[str] = set()
        self.said: set[str] = set()
        self.failures = 0

    def emit(self, kind: str, **fields: Any) -> None:
        if kind == "planned":
            self.planned(fields)
        elif kind == "range_complete":
            self.commit(fields)
        elif kind == "stream_failed":
            self.stream_ended(fields)
        elif kind == "finished":
            self.freshness()

    def planned(self, plan: Mapping[str, Any]) -> None:
        stream = plan["stream"]
        key = f", key {','.join(plan['key'])}" if plan["key"] else ", keyless"
        cursor = f", cursor {plan['cursor']}" if plan["cursor"] else ""
        print(f"stream {stream}: {plan['mode']}{key}{cursor}, {len(plan['ranges'])} range(s)")
        self.plans[stream] = plan

    def commit(self, done: Mapping[str, Any]) -> None:
        self.commit_range(done)
        self.covered[done["stream"]] = bound_time(done["to"])

    def commit_range(self, done: Mapping[str, Any]) -> None:
        stream, index, objects = done["stream"], done["range"], done["objects"]
        plan, state = self.plans[stream], self.states[stream]
        rows = sum(entry["rows"] for entry in objects)
        print(f"  range {index} {done['from']} to {done['to']}: {rows} rows in {len(objects)} file(s)")
        max_deleted: int | None = None
        emptied = False
        if plan["mode"] == "replace":
            before = state.rows
            if state.exists:  # the count just before the load, not the one from the start of the run: the table may have changed during the pull
                before = read_progress(self.api, self.args.environment, self.args.connection, progress_sql(self.args.connection, self.sync, stream, None, None, datetime.now(UTC)))[1]
            outcome = replace_plan(before, rows, bool(plan["key"]))
            if not outcome.load:
                print(f"  {outcome.note}")
                self.remove(objects)
                return
            max_deleted = outcome.max_deleted
            if outcome.empties:
                print(f"  {outcome.note}")
                self.remove(objects)
                columns = read_table(self.admin, self.args.catalog, self.sync, stream)
                if columns is None:
                    print("  the table is gone since the count, so there is nothing to empty")
                    return
                empty = self.stage_root / f"{stream}.r{index}.empty.parquet"
                write_empty_object(empty, columns)
                if self.budget:
                    self.budget.reserve(self.budget.size_of(empty))  # `remove` releases it after the load
                objects = [{"path": str(empty), "rows": 0, "bytes": empty.stat().st_size}]
                emptied = True
        elif not rows:
            print("  no rows in the range: nothing to load")
            self.remove(objects)
            return
        message = commit_message(self.run, stream, index)
        body = load_body(plan["mode"], plan["key"] or (), plan["cursor"], [entry["path"] for entry in objects], message, max_deleted)
        try:
            status, load = self.admin.load(f"{table_path(self.args.catalog, self.sync, stream)}/loads", body, idempotency_key(self.run, stream, index))
        except Exception as error:
            if isinstance(error, ApiError):
                self.refused[stream] = error.reason or f"HTTP {error.status}"
            if emptied:
                self.remove(objects)  # ours alone, with nothing in it to inspect, and its bytes are reserved
            raise
        report_load(status, load, self.said)
        self.remove(objects)

    def remove(self, objects: Iterable[Mapping[str, Any]]) -> None:
        """Delete the staged files of a range that is finished: committed, skipped, or emptied."""
        discard_staged((Path(entry["path"]) for entry in objects), self.budget, "they are no longer needed")

    def stream_ended(self, failure: Mapping[str, Any]) -> None:
        stream, index = failure["stream"], failure["range"]
        self.failures += 1
        self.failed.add(stream)
        where = "before any range" if index is None else f"at range {index}; the ranges before it stay committed"
        print(f"error: stream {stream} stopped {where} ({self.refused.get(stream, failure['code'])})", file=sys.stderr)
        if any(self.stage_root.glob(f"{stream}.*.parquet")):
            print(f"  staged files kept in {self.stage_root}", file=sys.stderr)

    def freshness(self) -> None:
        now = datetime.now(UTC)
        for stream, plan in self.plans.items():
            as_of = self.covered.get(stream)
            if as_of:
                print(f"stream {stream}: dataAsOf {to_bound(as_of, 'timestamp')}, lag {now - as_of}")


def run_command(args: argparse.Namespace) -> int:
    """Pull a source in this process, as `check` does, and commit each range of each stream to Publisher by an admin load.

    Progress is read from each table before its pull, so the run keeps no state of its own."""
    start = start_command(args)
    now, given, source, sources_dir = start.now, start.given, start.source, start.sources_dir
    lock = None
    admin = Admin(args.admin)
    api = Admin(args.api, "serving API", "start Publisher (`npx @malloy-publisher/server@latest --config publisher.config.json`), or pass --api")
    try:
        exempt = endpoint_addresses(args.admin, args.api) if args.network != "any" else frozenset()
        apply_network(args.network, network_notice(), exempt)
        secrets = RUN_SECRETS
        reader = ChildRun(now, args.network, source, {}, {}, sources_dir, "", RUN_MAX_BYTES, ())
        found = open_author_source(reader, source, sources_dir, collect_secrets())
        normalize = snake_case()
        sync = normalize(args.sync or found.name)
        if sync != (args.sync or found.name):
            print(f"sync name {(args.sync or found.name)!r} is {sync}")
        check_sync_name(sync, args.catalog)
        opened = plan_streams(found, args, given, normalize, "run")

        run_id = uuid.uuid4().hex
        check_same_lake(api, args.environment, args.connection, args.catalog)  # before anything is written, a new catalog included
        data_path = ensure_catalog(admin, args.catalog)
        lock = lock_sync(data_path, sync)
        admin.call("PUT", f"/catalogs/{_segment(args.catalog)}/schemas/{_segment(sync)}")
        staging_base = staging_dir(data_path, sync, run_id)
        stage_root = staging_base / "out"
        print(f"sync {sync}, run {run_id}, catalog {args.catalog}")

        states: dict[str, TableState] = {}
        streams = []
        for name, planned in opened.items():
            state, kind, columns = NO_TABLE, None, given.get(name, {})
            if isinstance(planned, Pullable):
                try:
                    state = table_state(admin, api, args, sync, planned.spec, now)
                    if planned.spec.cursor:
                        kind = state.kind or columns.get(planned.spec.cursor) or initial_kind(planned.facts.initial_value)
                except (Refusal, ApiError, LostReply) as error:
                    opened[name] = error
                # A number cursor's `--type` only picks the window's unit: the column stays the integer it comes, which Publisher's merge needs.
                columns = {column: type_ for column, type_ in columns.items() if not (column == planned.spec.cursor and type_ == "number")}
            states[name] = state
            streams.append(ChildStream(name, columns, kind, state.boundary, start.interval, partial=bool(columns), stored=state.columns))  # `--type` types the columns it names and leaves the rest as they come
        run = ChildRun(now, args.network, source, {}, secrets, sources_dir, str(staging_base), RUN_MAX_BYTES, tuple(streams))
        budget = Budget(RUN_MAX_BYTES, scratch=start.workdir / "scratch", local=True)
        events = RunEvents(admin, api, args, sync, run_id, stage_root, states, budget)
        run_sync(run, events, opened, make_pull(run, start.workdir / "scratch", budget), budget)
        with contextlib.suppress(OSError):
            stage_root.rmdir()  # empty once every range committed
            staging_base.rmdir()
        return 1 if events.failures else 0
    finally:
        shutil.rmtree(start.workdir, ignore_errors=True)
        if lock:
            lock.close()


def reset_command(args: argparse.Namespace) -> int:
    check_sync_name(args.sync, args.catalog)
    admin = Admin(args.admin)
    catalog = f"/catalogs/{_segment(args.catalog)}"
    recorded = admin.get(catalog)["dataPath"]  # read first, so a lost reply here cannot fail a drop that succeeded
    try:
        data_path = local_data_path(recorded)
    except Refusal:
        data_path = None  # a catalog on remote storage has no staging directory here, and no run lock
    lock = lock_sync(data_path, args.sync, "reset again") if data_path else None  # before the drop: a live run holds it
    try:
        admin.call("DELETE", f"{catalog}/schemas/{_segment(args.sync)}")
        if data_path:
            clear_staging(staging_dir(data_path, args.sync))
    finally:
        if lock:
            lock.close()
    print(f"dropped sync {args.sync}: its tables are gone; the next run starts from scratch")
    return 0


def clear_staging(staging: Path) -> None:
    """Remove a sync's staged runs but never its `.run.lock`: deleting it would let a run that holds the old file and a new one hold two locks."""
    for entry in staging.iterdir():
        if entry.name == RUN_LOCK:
            continue
        try:
            shutil.rmtree(entry) if entry.is_dir() and not entry.is_symlink() else entry.unlink()
        except OSError as error:
            warn(f"could not remove the staged files in {entry}: {error}")


def claim_stdout() -> TextIO:
    """The process's real stdout, for events only: fd 1 now points at stderr, so a source's print can never break the NDJSON."""
    events = os.fdopen(os.dup(1), "w", encoding="utf-8", newline="\n")
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    return events


def child_main(stdin: BinaryIO, stdout: TextIO) -> int:
    """Publisher's child (docs/dlt-child-protocol.yaml): the protocol line, one RunInput line in, events out, then `done` or `failed`."""
    global STAGING_BUDGET, CHILD_HOME
    os.umask(0o002)  # first: the host removes staging as the child's group, so what is created here must be group-writable
    die_with_parent()
    wire = Wire(stdout)
    wire.emit("started", version=CHILD_PROTOCOL)
    line = stdin.readline()
    if not line.strip():
        return 0
    run: ChildRun | None = None
    workdir: Path | None = None
    home: str | None = None
    cwd = os.getcwd()

    def clean() -> None:
        if home:
            with contextlib.suppress(OSError):
                os.chdir(cwd)
            shutil.rmtree(home, ignore_errors=True)
        # The host made `dlt/` and removes it; what dlt left in it is freed here.
        if workdir and workdir.is_dir():
            for entry in workdir.iterdir():
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry, ignore_errors=True)
                else:
                    entry.unlink(missing_ok=True)

    try:
        run = parse_run_input(json.loads(line))
        for variable in [name for name in os.environ if SECRET_VARIABLE.fullmatch(name)]:
            del os.environ[variable]  # a subprocess inherits no secret
        # Under staging.dir, made by the host beside `out/`, so it counts against maxBytes and is removed even after a kill; made here with the umask, not mkdtemp's 0700.
        workdir = Path(run.staging_dir) / "dlt"
        if not (workdir.is_dir() and run.out_dir.is_dir()):
            raise Refusal("staging.dir lacks the dlt and out directories the host makes")
        (workdir / "tmp").mkdir()
        # dlt reads .dlt/secrets.toml and config.toml from HOME and from its project directory (the working directory by default), and a secret comes from the RunInput only: all three are one fresh directory, in the process's temp directory (before TMPDIR moves), never staging and never inherited.
        home = tempfile.mkdtemp(prefix="dlt-home-")
        tempfile.tempdir = None  # gettempdir() cached the directory above, and a source's temp files go where TMPDIR says next
        CHILD_HOME = home
        os.environ["HOME"] = home
        os.environ["DLT_PROJECT_DIR"] = home
        os.chdir(home)
        watch_cancel(wire, clean)
        watch_reader(wire, clean)
        os.environ["TMPDIR"] = str(workdir / "tmp")  # a source's temp files are scratch: counted against maxBytes, removed with it
        os.environ["DLT_DATA_DIR"] = str(workdir / "dlt-data")
        os.environ.update(UV_OFFLINE="1", PIP_NO_INDEX="1")  # the child installs nothing, and neither may a source it runs
        apply_network(run.network)
        for message in check_pins(*versions()):
            warn(message)
        budget = Budget(run.max_bytes, scratch=workdir)
        STAGING_BUDGET = budget
        run_sync(run, wire, open_source(run, snake_case()), make_pull(run, workdir, budget), budget)
        return 0
    except Exception as error:  # noqa: BLE001 - the run cannot go on; the code says why, the text stays on stderr
        say(f"{type(error).__name__}: {error}", run)
        wire.failed(child_code(error), child_detail(error, run.forms if run else ()))
        return 1
    finally:
        STAGING_BUDGET = None
        clean()
        CHILD_HOME = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dlt_sync.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("target", help="<file.py>:<source>")
    check.add_argument("--streams")
    check.add_argument("--start")
    check.add_argument("--end")
    check.add_argument("--type", action="append", default=[], help="<stream>.<column>=<type>; repeat for each column")
    check.add_argument("--network", choices=("public", "any"), default="public", help="the child's network: public (the default) reaches only public addresses, any reaches loopback and private ones too; link-local and cloud metadata addresses are refused under both")
    run = commands.add_parser("run")
    run.add_argument("target", help="<file.py>:<source>")
    run.add_argument("--sync", help="the sync's name; the source's name by default")
    run.add_argument("--streams")
    run.add_argument("--start")
    run.add_argument("--end")
    run.add_argument("--type", action="append", default=[], help="<stream>.<column>=<type>; holds that column to the type, and every other field of the stream stays as its values come")
    run.add_argument("--network", choices=("public", "any"), default="any", help="any (the default) reaches loopback and private addresses too; public only public ones, and the Publisher endpoints; link-local and cloud metadata addresses are refused under both")
    run.add_argument("--admin", default=DEFAULT_ADMIN, help="Publisher's admin API")
    run.add_argument("--api", default=DEFAULT_API, help="Publisher's serving API, where the table's progress is read")
    run.add_argument("--environment", default=DEFAULT_ENVIRONMENT, help="the served environment whose connection reads the lake")
    run.add_argument("--connection", default=DEFAULT_CONNECTION, help="the ducklake connection over the catalog")
    run.add_argument("--catalog", default=DEFAULT_CATALOG)
    reset = commands.add_parser("reset")
    reset.add_argument("sync")
    reset.add_argument("--admin", default=DEFAULT_ADMIN)
    reset.add_argument("--catalog", default=DEFAULT_CATALOG)
    commands.add_parser("sync")
    commands.add_parser("manifest")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "sync":
        return child_main(sys.stdin.buffer, claim_stdout())
    events = claim_stdout() if args.command == "manifest" else None  # before any source module is imported: a `print` at import must not corrupt the JSON
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)  # captured stdout is block-buffered, which prints each error: before its stream header
    try:
        if events is not None:
            events.write(manifest_text())
            events.flush()
            return 0
        if args.command == "run":
            return run_command(args)
        if args.command == "reset":
            return reset_command(args)
        return check_command(args)
    except Refusal as refusal:
        fail(str(refusal), refusal.fix)
    except ApiError as error:
        fail(str(error), error.fix)
    except LostReply as error:
        fail(f"no reply from Publisher ({error})", "run again")
    except Exception as error:  # noqa: BLE001 - whatever else fails is one redacted line, never a traceback that carries a secret's text
        fail(f"unexpected failure: {type(error).__name__}: {(str(error).strip().splitlines() or [''])[0]}", "run again; `check` shows the stream's own errors")
    return 1


if __name__ == "__main__":
    sys.exit(main())
