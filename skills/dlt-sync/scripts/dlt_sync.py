#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["dlt==1.33.0", "pyarrow==26.0.1", "stripe==15.6.2", "requests==2.34.2", "openpyxl==3.1.5", "defusedxml==0.7.1", "pendulum==3.3.0"]
# ///
"""Run a dlt source locally and check it as Publisher's ingest would: plan, stage and type-check each stream, load nothing.

    dlt_sync.py check <file.py>:<source> [--streams a,b] [--start V] [--end V] [--type stream.column=type ...]
    (takes builtin:stripe, builtin:github or builtin:url for the skill's own sources/, and builtin:<name> for an installed source)
    dlt_sync.py run   <file.py>:<source> [same] [--sync S] [--admin URL] [--api URL] [--environment E] [--connection C] [--catalog C] [--network N]
    dlt_sync.py reset <sync> [--admin URL] [--catalog C]
    dlt_sync.py sync                       (Publisher's child: one RunInput line on stdin, NDJSON events on stdout)
    dlt_sync.py manifest [--against OLDER] (every built-in source's manifest, the installed ones included, as JSON on stdout; with --against, each
                                            way it breaks the older manifest file, `-` for stdin: exit 1 on a break, 2 when it cannot compare)

`check` runs the same code `sync` does, over a temporary staging directory; it needs no Publisher.
`run` pulls the source in this process the same way and commits each range through Publisher's admin API; its progress is
read from each table, so it keeps no state of its own.
The pure rules come first and need only the standard library; dlt and pyarrow load inside the adapters.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import csv
import errno
import fcntl
import functools
import hashlib
import http.client
import importlib.metadata
import importlib.util
import inspect
import ipaddress
import json
import operator
import os
import posixpath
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
from typing import Any, BinaryIO, Callable, Iterable, Iterator, Mapping, NamedTuple, Sequence, TextIO, get_origin

UTC = timezone.utc


def _load_support() -> Any:
    """`dlt_sync_support.py`, loaded by path before any source loads; its directory never joins `sys.path`, which `python -I` keeps closed."""
    loaded = sys.modules.get("dlt_sync_support")
    if loaded is None:
        spec = importlib.util.spec_from_file_location("dlt_sync_support", Path(__file__).resolve().with_name("dlt_sync_support.py"))
        loaded = importlib.util.module_from_spec(spec)
        sys.modules["dlt_sync_support"] = loaded
        spec.loader.exec_module(loaded)
    return loaded


support = _load_support()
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
MAX_DETAIL = 1024  # the protocol's most characters of an event's `detail`
BUDGET_CHECK_ITEMS = 10_000  # dict items between two looks at the run's staging and scratch
MAX_COLUMNS = 300
MAX_KEY_COLUMNS = 16
LOOKBACK = timedelta(hours=1)
FLOOR = datetime(2000, 1, 1, tzinfo=UTC)
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
IDENTIFIER_TEXT = "lowercase letters, digits and underscores, at most 63"
RESERVED_COLUMNS = ("file_row_number", "rowid")  # what Publisher's keyed merge calls a staged row (storage_table_load.ts RESERVED_NAMES), which admin loads refuse
RESERVED_COLUMN_PREFIX = "__publisher_"
ADD_MAP_EXAMPLE = "resource.add_map(lambda row: {**row, 'updated_at': datetime.fromisoformat(row['updated_at'])})"

REWRITE_BATCH_ROWS = 65_536
RENAME_SAMPLE_ROWS = 1000


class ManifestRefusal(Refusal):
    """`check_manifest`'s refusal: its text names a key and never a value, so it alone may ride to the host as a `detail`."""


# ---------------------------------------------------------------------------- pure rules


def check_pins(dlt_version: str, pyarrow_version: str) -> list[str]:
    """Warnings for a version other than the builder's pin; a pyarrow below 19 has no JSON type, so it refuses."""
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


def check_columns(columns: Mapping[str, str], stored: Iterable[str], spec: Spec, limit: int = MAX_COLUMNS) -> None:
    """Rules on a run's staged columns (name to Arrow type), the cursor's type among them."""
    for name in columns:
        if not IDENTIFIER.fullmatch(name):
            raise Refusal(f"column {name!r} is not an ingest identifier ({IDENTIFIER_TEXT})", "rename the field in the source", "type-mismatch")
        if name in RESERVED_COLUMNS or name.startswith(RESERVED_COLUMN_PREFIX):
            raise Refusal(f"column {name!r} is a name Publisher's keyed merge reserves", "rename the field in the source", "type-mismatch")
        if "__v_" in name:
            raise Refusal(
                f"column {name!r} is a variant: a field changed type within this run",
                "make the field one type in an add_map (dlt would otherwise split it into one column per type)",
                "type-mismatch",
            )
    total = len(set(stored) | set(columns))
    if total > limit:
        raise Refusal(
            f"stream {spec.stream} would have {total} columns, over the limit of {limit}",
            "drop fields in an add_map, or keep nested records in one JSON column",
            "type-mismatch",  # the declared type's width, which the load caps too: a model fix, so it backs off
        )
    if spec.cursor in columns:
        cursor_kind(columns[spec.cursor])


def explain_failure(chain: Sequence[tuple[str, str]]) -> Refusal:
    """A dlt failure, from its exception chain (class name, message), as a refusal with the fix."""
    names = {name for name, _ in chain}
    innermost = (chain[-1][1].strip().splitlines() or [""])[-1][:400] if chain else "unknown"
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
            return Refusal(f"a column changed type within this run: {found[:400]}", "make the field one type in an add_map")
    if chain and chain[-1][0] == "Refusal":  # the child's own conversion rule, raised while dlt pulled the rows
        return Refusal(innermost, "declare a type that holds the value (`string` takes any scalar), or convert it in the source with an `add_map`")
    return Refusal(f"dlt failed: {chain[-1][0] if chain else 'error'}: {innermost}", RERUN_FIX)


# ---------------------------------------------------------------------------- the child protocol's pure rules

CHILD_PROTOCOL = 3
SECRET_VARIABLE = re.compile(r"DLT_SECRET_[0-9]+")  # where the host sets a secret's value; the request names it, never carries it
CURSOR_TYPES = ("number", "date", "timestamp", "timestamptz")
CHILD_RANGES = 8
BACKFILL_GAP = timedelta(days=7)
# The host's text for each code (child_protocol.ts CHILD_MESSAGES): a message here never carries a row or a secret.
FIXED_MESSAGES = {
    "config-rejected": "The sync's settings are missing or malformed.",
    "credential-rejected": "The source rejected the sync's credentials.",
    "source-error": "The source could not be read.",
    "source-unavailable": "The runner cannot provide the source.",
    "staging-full": "The run's staging directory is full.",
    "stream-too-large": "The stream is too large for one run.",
    "stream-unknown": "The source has no such stream.",
    "type-mismatch": "The staged data does not match the declared type.",
}
BUILTIN_PREFIX = "builtin:"
BUILTIN_DIR = Path(__file__).resolve().parent / "sources"  # /opt/dlt/skill/sources in the -dlt image
BUILTIN_NAME = re.compile(r"[a-z][a-z0-9_]*")
ENTRY_POINT_GROUP = "malloy_publisher.dlt_sources"  # each entry point is `name = "module:function"`, one dlt source
ENTRY_VALUE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*")
UNAVAILABLE = "source-unavailable"  # the runner cannot provide the source: a name it lacks, a registry fault, or a module that will not import
MIN_SECRET_SCAN = 8  # a shorter secret would refuse an id it merely happens to be inside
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

    def __init__(self, host: str, floor: bool, port: Any = None) -> None:
        super().__init__(errno.EACCES, (FLOOR_REFUSAL if floor else PUBLIC_REFUSAL).format(host=host))
        self.host, self.floor, self.port = host, floor, port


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
    boundary: Any, interval: Mapping[str, Any] | None, as_of: datetime, cursor_type: str, lag: timedelta, floor: datetime
) -> list[tuple[str | int, str | int]]:
    """A merge stream's ranges, half-open and in order: a pure function of its input.

    The span runs from the boundary less `lag` (from `floor` with none) to `as_of`, or is the repair `interval`, whose `from` is None when only an end was given;
    it is cut in 8 equal ranges when there is no boundary or the boundary is over 7 days behind, else it is one.
    The boundary and the interval's end never pass `as_of`.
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
    count = CHILD_RANGES if backfill else 1
    span = stop - start
    edges = [start + span * i // count for i in range(count)] + [stop]  # the last edge is the end itself, whatever the division leaves
    return [
        (to_bound(datetime.fromtimestamp(low, UTC), cursor_type), to_bound(datetime.fromtimestamp(high, UTC), cursor_type))
        for low, high in zip(edges, edges[1:])
    ]


def window_value(bound: Any, cursor_type: str, first: bool = False) -> datetime | date | int:
    """A bound as the incremental compares it: seconds for a number, else a datetime.

    A date cursor's bound is a date, rounded up so [from, to) holds between ranges; the run's first `from` is floored to
    its date instead, so a row that lands late on the previous boundary's day is pulled again (the keyed merge absorbs the overlap)."""
    moment = bound_time(bound)
    if cursor_type == "number":
        return int(moment.timestamp())
    if cursor_type == "date":
        return moment.date() if first or moment.time() == datetime.min.time() else moment.date() + timedelta(days=1)
    return moment


def text_of(value: Any) -> str:
    """A value as text: a string as is, a nested value as compact JSON, a date or time as ISO 8601, bytes as base64, else `str`."""
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple)):
        return support.dumps(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(value).decode("ascii")
    return str(value)


def number_of_decimal(value: Decimal) -> float:
    if not value.is_finite():
        raise mismatch("a decimal that is not finite is not a number")
    if value.adjusted() > 15:  # 1e16 and up is past 2**53, and int() of a huge exponent would be a huge number
        raise mismatch("an integer past 2**53 has no exact double")
    if value == value.to_integral_value():
        return support.exact_integer(int(value))
    return support.exact_fraction(float(value), value)


def convert_value(value: Any, kind: str) -> Any:
    """One value as its declared Malloy type, or a type mismatch: the single rule for dict items and Arrow columns.

    Narrower than dlt's own coercion, which turns 5 into True, a timestamp into a date and 2**53+1 into a rounded double."""
    if value is None:
        return None
    if kind == "string":
        return text_of(value)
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
        aware = value.tzinfo is not None and value.utcoffset() is not None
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


@dataclass(frozen=True)
class Origin:
    """Where a source's code is: a file of the skill's `sources/`, or an entry point of an installed distribution."""

    name: str
    path: Path | None = None
    entry: str | None = None  # `module:function`
    distribution: tuple[str, str] | None = None  # name and version
    dist: importlib.metadata.Distribution | None = field(default=None, compare=False)  # the installed distribution the entry point came from

    def describe(self) -> str:
        if self.path:
            return f"the skill's sources/{self.path.name}"
        return f"the entry point {self.name} = {self.entry} of {self.distribution[0]} {self.distribution[1]}"


class Installed(NamedTuple):
    key: str  # the normalized name
    name: str
    version: str
    dist: importlib.metadata.Distribution


def first_line(text: object, limit: int = 400) -> str:
    return (str(text).strip().splitlines() or [""])[0][:limit]


def dist_info(dist: importlib.metadata.Distribution) -> str:
    """Where a distribution is, for a message only: `_path` is private, and a distribution without one is read through the object."""
    return str(getattr(dist, "_path", "")) or type(dist).__name__


@contextlib.contextmanager
def readable(dist: importlib.metadata.Distribution) -> Iterator[None]:
    """A distribution whose metadata cannot be read fails the run as the runner's, naming where it is: one bad `entry_points.txt` would otherwise fail every run `source-error`."""
    try:
        yield
    except Exception as error:  # noqa: BLE001 - whatever a malformed file raises, the fault is the environment's
        raise Refusal(f"the distribution at {dist_info(dist)} has metadata the runner cannot read: {type(error).__name__}: {first_line(error)}", "repair or remove that distribution from the runner's environment", UNAVAILABLE) from error


def installed_copies() -> list[Installed]:
    """Every installed copy of every distribution, sorted by normalized name and then dist-info path, one copy for a dist-info reached by two `sys.path` names (a `lib64 -> lib` link); a copy with no `Name` or unreadable metadata is refused."""
    copies: dict[str | int, Installed] = {}
    for dist in importlib.metadata.distributions():
        with readable(dist):
            name, version = dist.metadata.get("Name"), dist.version
        if not name:
            raise Refusal(f"the distribution at {dist_info(dist)} has no Name in its metadata", "repair or remove that distribution from the runner's environment", UNAVAILABLE)
        located = getattr(dist, "_path", None)
        # str(): a zipped dist-info's `_path` is a zipfile.Path, which realpath refuses
        copies.setdefault(os.path.realpath(str(located)) if located else id(dist), Installed(re.sub(r"[-_.]+", "-", name).lower(), name, version, dist))
    return sorted(copies.values(), key=lambda copy: (copy.key, dist_info(copy.dist)))


def record_all(dist: importlib.metadata.Distribution) -> list[list[str]]:
    """The rows of a distribution's `RECORD`; none when it has none or it is empty."""
    with readable(dist):
        return [row for row in csv.reader((dist.read_text("RECORD") or "").splitlines()) if row]  # no rows, so a distribution counts in the environment by name and version only


def installable(origin: Origin, dist: importlib.metadata.Distribution) -> None:
    """Refuses an entry point the runner could not hash: a malformed value, an editable install, or a distribution with no `RECORD` rows."""
    fix = "install the package normally, and give its entry point as module:function"
    if not ENTRY_VALUE.fullmatch(origin.entry):
        raise Refusal(f"{origin.describe()} is not module:function", fix, UNAVAILABLE)
    with readable(dist):
        try:
            direct = json.loads(dist.read_text("direct_url.json") or "{}")
        except ValueError:
            direct = {}
    if isinstance(direct, dict) and isinstance(direct.get("dir_info"), dict) and direct["dir_info"].get("editable"):
        raise Refusal(f"{origin.describe()} is an editable install, which has no installed code to hash", fix, UNAVAILABLE)
    if not record_all(dist):
        raise Refusal(f"{origin.describe()} has no RECORD rows, so its installed code cannot be hashed", fix, UNAVAILABLE)


def builtin_registry() -> dict[str, Origin]:
    """Each source's name and where its code is: the skill's `sources/*.py`, then the entry points of group `malloy_publisher.dlt_sources`. Reads metadata only; nothing is imported.

    Refuses, for every run and for `manifest`, a name defined twice, a name that is not `BUILTIN_NAME`, an entry point `installable` refuses, a distribution with unreadable metadata, and a distribution installed more than once when a copy declares a source (which copy imports is not the runner's to say)."""
    found: dict[str, Origin] = {}

    def add(origin: Origin) -> None:
        if not BUILTIN_NAME.fullmatch(origin.name):
            raise Refusal(f"{origin.describe()} is not a source name: it must match [a-z][a-z0-9_]*", "rename it", UNAVAILABLE)
        if origin.name in found:
            raise Refusal(f"the source {origin.name!r} is defined twice: by {found[origin.name].describe()} and by {origin.describe()}", "rename one of them (a source that is not Publisher's takes an owner prefix)", UNAVAILABLE)
        found[origin.name] = origin

    for path in sorted(BUILTIN_DIR.glob("*.py")):
        add(Origin(path.stem, path=path))
    copies = installed_copies()
    where: dict[str, list[str]] = {}
    for copy in copies:
        where.setdefault(copy.key, []).append(dist_info(copy.dist))
    for copy in copies:
        with readable(copy.dist):
            points = sorted((point for point in copy.dist.entry_points if point.group == ENTRY_POINT_GROUP), key=lambda point: point.name)
        if points and len(where[copy.key]) > 1:
            raise Refusal(f"the distribution {copy.name!r} is installed more than once, at {' and at '.join(where[copy.key])}, and a copy declares sources", "keep one copy of it in the runner's environment", UNAVAILABLE)
        for point in points:
            origin = Origin(point.name, entry=point.value, distribution=(copy.name, copy.version), dist=copy.dist)
            installable(origin, copy.dist)
            add(origin)
    return found


def builtin_names() -> list[str]:
    return sorted(builtin_registry())


MANIFEST_SCHEMA = 1


PYTHON_VERSION = ".".join(str(part) for part in sys.version_info[:3])


def record_rows(dist: importlib.metadata.Distribution) -> list[tuple[str, str]]:
    """A distribution's `RECORD` rows (path, hash) inside the install root and outside `*.dist-info/`, sorted.

    The rest differ between installs of identical code: uv's `.dist-info` files hold the wheel's mtime and path, and a `../` console script's shebang holds the venv's path."""
    rows = []
    for row in record_all(dist):
        path = posixpath.normpath(row[0])
        if re.match(r"/|[A-Za-z]:|\.\.(/|$)", path) or any(part.endswith(".dist-info") for part in path.split("/")):
            continue
        rows.append((row[0], row[1] if len(row) > 1 else ""))
    return sorted(rows)


@functools.cache
def environment_digest() -> bytes:
    """What every source's behaviour depends on, hashed once per process: the interpreter, this script and its support module, and each installed distribution's name, version and `record_rows`."""
    here = Path(__file__).resolve()
    digest = hashlib.sha256(f"python {PYTHON_VERSION}\0".encode())
    for file in (here, here.with_name("dlt_sync_support.py")):
        digest.update(hashlib.sha256(file.read_bytes()).digest())
    # Every copy, not one per name (a shadowed copy's code is on disk too), in the order of their content: where a copy lies is no part of the code.
    for entry in sorted(json.dumps([copy.key, copy.version, record_rows(copy.dist)]) for copy in installed_copies()):
        digest.update(entry.encode() + b"\0")
    return digest.digest()


def code_version(origin: Origin) -> str:
    """A sha256 over the environment and the source's own code: a skill file, and everything under `sources/vendor/` (each file by relative path, `__pycache__` aside); an installed source's entry-point value, its package's rows being in the environment."""
    digest = hashlib.sha256(environment_digest())
    if origin.path:
        base = Path(__file__).resolve().parent
        files = [origin.path, *(path for path in (BUILTIN_DIR / "vendor").rglob("*") if path.is_file() and "__pycache__" not in path.parts)]
        for path in sorted(files, key=lambda f: f.relative_to(base).as_posix()):
            digest.update(path.relative_to(base).as_posix().encode() + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    else:
        digest.update(origin.entry.encode())
    return digest.hexdigest()


def builtin_manifest() -> dict[str, Any]:
    """Each source's manifest entry, derived by `derive_manifest` from its function and its module's `MANIFEST`, with its `codeVersion`; an installed source adds its `distribution`."""
    builtins = []
    registry = builtin_registry()
    environment_digest()  # before any import, as a run takes it: a module that extends `sys.path` would otherwise change what every source's codeVersion covers
    for name, origin in sorted(registry.items()):
        module, attribute = load_origin(origin)
        distribution = {"distribution": {"name": origin.distribution[0], "version": origin.distribution[1]}} if origin.distribution else {}
        builtins.append({"name": name, "codeVersion": code_version(origin), **distribution, **module_manifest(module, attribute, origin.describe())})
    return {"schema": MANIFEST_SCHEMA, "builtins": builtins}


# What a module's `MANIFEST` may hold, the rest being derived from the source function; a secret carries no rule, and `type` and `required` are the signature's.
MANIFEST_KEYS = frozenset({"settings", "atLeastOne", "streams"})
MANIFEST_RULE_KEYS = frozenset({"enum", "pattern", "maxLength", "minimum", "properties", "additionalProperties"})


def rule_fault(rule: Mapping[str, Any]) -> str | None:
    """What is malformed in the values of one rule (and, for an object, of each of its properties' rules), so `rule_breach` never meets one it cannot read."""
    if "type" in rule and not (isinstance(rule["type"], str) and rule["type"] in support.MANIFEST_TYPES):
        return f"a type is not one of {', '.join(support.MANIFEST_TYPES)}"

    def whole(value: Any) -> bool:
        return isinstance(value, int) and not isinstance(value, bool)

    if "pattern" in rule:
        try:
            re.compile(rule["pattern"])
        except (re.error, TypeError, RecursionError):
            return "a pattern is not a regular expression"
    if "enum" in rule and not (isinstance(rule["enum"], list) and rule["enum"]):
        return "an enum is not a non-empty list"
    if any(name in rule and not whole(rule[name]) for name in ("maxLength", "minimum")):
        return "a maxLength or minimum is not an integer"
    if "additionalProperties" in rule and not isinstance(rule["additionalProperties"], bool):
        return "additionalProperties is not true or false"
    if "properties" in rule:
        properties = rule["properties"]
        if not (isinstance(properties, dict) and all(isinstance(inner, dict) for inner in properties.values())):
            return "properties is not an object of rules"
        return next(filter(None, map(rule_fault, properties.values())), None)
    return None


def shape_fault(entry: Any) -> str | None:
    """What is malformed in a module's `MANIFEST` or an older manifest's entry, whichever of `settings`, `secrets`, `atLeastOne` and `streams` it holds: the one shape rule for both."""
    if not isinstance(entry, dict):
        return "it is not an object"
    for side in ("settings", "secrets"):
        if side in entry and not (isinstance(entry[side], dict) and all(isinstance(rule, dict) for rule in entry[side].values())):
            return f"{side} is not an object of objects"
        for key, rule in entry.get(side, {}).items():
            if fault := rule_fault(rule):
                return f"{side}.{key}: {fault}"
    if "atLeastOne" in entry and not (isinstance(entry["atLeastOne"], list) and all(isinstance(group, list) and group and all(isinstance(member, str) for member in group) for group in entry["atLeastOne"])):
        return "atLeastOne is not a list of non-empty lists of strings"
    if "streams" in entry and not (isinstance(entry["streams"], list) and all(isinstance(stream, dict) and isinstance(stream.get("name"), str) for stream in entry["streams"])):
        return "streams is not a list of objects with a name"
    return None


class Field(NamedTuple):
    """One parameter a sync can set, as dlt's spec of the source function reads it."""

    secret: bool
    required: bool  # a dlt sentinel default and a hint that is not optional
    type: str | None  # a `MANIFEST_TYPES` name, for the four hints that have one


def secret_fields(spec: Any) -> set[str]:
    """The fields of a dlt spec that dlt reads as secrets: the one answer to "is this a secret", for the manifest, for keeping a run's secrets out of its output and for `missing_secret`."""
    from dlt.common.configuration.specs.base_configuration import is_secret_hint

    return {name for name, hint in spec.get_resolvable_fields().items() if is_secret_hint(hint)}


def source_fields(function: Any, where: str) -> dict[str, Field]:
    """The source function's parameters a sync can set, from dlt's spec of it; a parameter dlt would never fill from config is refused."""
    import dlt
    from dlt.common.configuration.inject import get_fun_spec
    from dlt.common.typing import extract_inner_type, is_optional_type

    if not callable(function):
        return {}
    spec = get_fun_spec(function)
    hints = spec.get_resolvable_fields() if spec else {}
    secrets = secret_fields(spec) if spec else set()
    names = {kind: name for name, kind in support.MANIFEST_TYPES.items()}
    fields: dict[str, Field] = {}
    for name, parameter in inspect.signature(getattr(function, "__wrapped__", function)).parameters.items():
        if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
            continue
        sentinel = parameter.default is dlt.config.value or parameter.default is dlt.secrets.value
        if name not in hints:
            if sentinel or parameter.default is parameter.empty:  # a plain default is no sync's to set
                reason = "its type hint is one dlt does not read from config" if sentinel else "it has no default, so dlt never reads it from config"
                raise Refusal(f"{where}: the parameter {name!r} of the source function cannot be set by a sync, since {reason}", "give it `dlt.config.value` or `dlt.secrets.value` as its default with a plain type hint, or a plain default", UNAVAILABLE)
            continue
        inner = extract_inner_type(hints[name], preserve_literal=True, preserve_new_types=True)
        fields[name] = Field(name in secrets, sentinel and not is_optional_type(hints[name]), names.get(get_origin(inner) or inner))
    return fields


def derive_manifest(function: Any, declared: Any, where: str) -> dict[str, Any]:
    """A source's manifest less its name and versions: each parameter's side, required flag and type from dlt's spec of `function`, and from its module's `MANIFEST` (`declared`, optional) the rules, `atLeastOne` and streams.

    A group member is never required on its own and may sit on both sides, so its group adds the other side's entry. A refusal is `source-unavailable`, as any other defect in the image."""

    def refuse(what: str) -> Refusal:
        return Refusal(f"{where}: {what}", "fix the source's signature or its MANIFEST", UNAVAILABLE)

    declared = {} if declared is None else declared
    if not isinstance(declared, dict) or set(declared) - MANIFEST_KEYS:
        raise refuse(f"MANIFEST holds only {', '.join(sorted(MANIFEST_KEYS))}: a secret and each parameter's required flag and type come from the signature")
    if fault := shape_fault(declared):
        raise refuse(f"MANIFEST is malformed: {fault}")
    rules, groups, streams = declared.get("settings", {}), declared.get("atLeastOne", []), declared.get("streams", [])
    fields = source_fields(function, where)
    grouped = {member.partition(".")[2] for group in groups for member in group}
    settings: dict[str, Any] = {}
    secrets: dict[str, Any] = {}

    def setting(name: str) -> dict[str, Any]:
        field = fields[name]
        return {"required": field.required and name not in grouped, **({"type": field.type} if field.type else {})}

    for name, field in fields.items():
        if field.secret:
            secrets[name] = {"required": field.required and name not in grouped}
        else:
            settings[name] = setting(name)
    for member in sorted({member for group in groups for member in group}):
        side, _, key = member.partition(".")
        if side not in ("settings", "secrets") or key not in fields:
            raise refuse(f"atLeastOne names {member!r}, which is not settings or secrets and a parameter of the source function")
        if side == "settings" and fields[key].secret:
            raise refuse(f"atLeastOne names {member!r}, but {key!r} is a secret, which a sync may not send as a setting")
        (settings if side == "settings" else secrets).setdefault(key, setting(key) if side == "settings" else {"required": False})
    for key, rule in rules.items():
        if key not in settings or set(rule) - MANIFEST_RULE_KEYS:
            raise refuse(f"MANIFEST.settings.{key} must be a rule ({', '.join(sorted(MANIFEST_RULE_KEYS))}) for a parameter the source function reads as a setting")
        settings[key] = {**settings[key], **rule}
    return {"settings": settings, "secrets": secrets, **({"atLeastOne": groups} if groups else {}), "streams": streams}


def module_manifest(module: Any, attribute: str, where: str) -> dict[str, Any]:
    """The manifest derived from a source's function and its module's optional `MANIFEST`."""
    return derive_manifest(getattr(module, attribute), getattr(module, "MANIFEST", None), where)


def env_name(key: str) -> str:
    """The name dlt's environment provider reads a key under, `SOURCES__<this>`."""
    return re.sub(r"[^A-Za-z0-9]+", "_", key).upper()


def by_env_name(values: Mapping[str, Any], scope: str) -> dict[str, tuple[str, Any]]:
    """The set values by the name the source reads each under, each with the key as sent, so a check sees what the source will: two keys that name one are refused, naming both and no value.

    A null and a blank string are unset, here and so for the check and the environment alike."""
    named: dict[str, tuple[str, Any]] = {}
    for key, value in values.items():
        if value is None or value == "":
            continue
        name = env_name(key)
        if name in named:
            first, second = sorted((named[name][0], key))  # the keys' order on the wire is the host's, not the sync's
            raise ManifestRefusal(f"{scope}.{first} and {scope}.{second} name the same {scope[:-1]}", f"keep one of them in the sync's {scope}", "config-rejected")
        named[name] = (key, value)
    return named


def check_manifest(manifest: Mapping[str, Any], settings: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
    """Refuses a run whose settings or secrets do not fit its source's manifest: a key the manifest does not declare on the side it was sent on, a key declared on both sides sent on both, two keys that name one variable, a missing or malformed setting (each `config-rejected`), a missing required secret (`credential-rejected`).

    The server does not validate settings against the manifest, so this is the only check of them. A message names the side and key, never a value.
    A key is looked up by the name the source reads it under. A name sent on both sides is refused here, since a secret's value would reach the source without the setting's rules, which a secret does not carry."""
    sent = {"settings": by_env_name(settings, "settings"), "secrets": by_env_name(secrets, "secrets")}
    declared = {side: {env_name(key) for key in manifest.get(side, {})} for side in sent}
    for name in sorted(declared["settings"] & declared["secrets"] & sent["settings"].keys() & sent["secrets"].keys()):
        raise ManifestRefusal(f"settings.{sent['settings'][name][0]} and secrets.{sent['secrets'][name][0]} name the same key, which the source reads from either side", "send it on one side only", "config-rejected")
    for side in ("secrets", "settings"):
        for name, (key, _) in sent[side].items():
            if name not in declared[side]:
                raise ManifestRefusal(f"{side}.{key} is not a {side[:-1]} the source declares", "send only the keys the source's manifest declares, each on its declared side", "config-rejected")
    settings, secrets = ({name: value for name, (_, value) in sent[side].items()} for side in sent)
    for key, rule in manifest.get("secrets", {}).items():
        if rule.get("required") and env_name(key) not in secrets:
            raise ManifestRefusal(f"secrets.{key} is missing", "give the sync that secret", "credential-rejected")
    for key, rule in manifest.get("settings", {}).items():
        if (name := env_name(key)) not in settings:
            fault = f"settings.{key} is missing" if rule.get("required") else None
        else:
            fault = support.rule_breach(rule, settings[name], f"settings.{key}")
        if fault:
            raise ManifestRefusal(fault, "fix the sync's settings", "config-rejected")
    for group in manifest.get("atLeastOne", ()):
        if not any(env_name(key) in (settings if scope == "settings" else secrets) for scope, _, key in (name.partition(".") for name in group)):
            raise ManifestRefusal(f"one of {', '.join(group)} is needed", "fix the sync's settings", "config-rejected")


def manifest_text() -> str:
    return json.dumps(builtin_manifest(), indent=2, sort_keys=True) + "\n"


LOOSENINGS = {"maxLength": operator.ge, "minimum": operator.le}  # the only rule changes a released source may make, as (new, old)


def rule_changes(before: Mapping[str, Any], after: Mapping[str, Any]) -> list[str]:
    """What changed in one key's rule, less a higher `maxLength` and a lower `minimum`. A rule added or removed, and a key made optional, count; an `enum` is compared as a set."""

    def shown(value: Any) -> str:
        return "unset" if value is None else json.dumps(value, sort_keys=True)

    changes = []
    for name in sorted(before.keys() | after.keys()):
        old, new = before.get(name), after.get(name)
        if name == "required":
            if bool(old) != bool(new):
                changes.append("was made required" if new else "was made optional")
            continue
        if name == "enum" and isinstance(old, list) and isinstance(new, list):
            old, new = sorted(json.dumps(value, sort_keys=True) for value in old), sorted(json.dumps(value, sort_keys=True) for value in new)
        numbers = all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in (old, new))
        if old != new and not (numbers and name in LOOSENINGS and LOOSENINGS[name](new, old)):
            changes.append(f"{name} changed from {shown(before.get(name))} to {shown(after.get(name))}")
    return changes


def manifest_breaks(older: Mapping[str, Any], current: Mapping[str, Any]) -> list[str]:
    """Each way `current` breaks what the older manifest promised, one line each naming the source, ignoring `codeVersion` and `distribution`.

    A released source may gain a stream, an optional key, a key in an existing `atLeastOne` group, and a new source appears freely; it may raise a `maxLength` and lower a `minimum`. Everything else is a break."""
    now = {entry["name"]: entry for entry in current["builtins"]}
    breaks: list[str] = []
    for before in older["builtins"]:
        name = before["name"]
        after = now.get(name)
        if after is None:
            breaks.append(f"{name}: the source is lost")
            continue
        for side, other in (("settings", "secrets"), ("secrets", "settings")):
            old, new = before.get(side, {}), after.get(side, {})
            for key in sorted(old.keys() | new.keys()):
                elsewhere_before, elsewhere_after = key in before.get(other, {}), key in after.get(other, {})
                if key in old and key not in new:
                    breaks.append(f"{name}: {side}.{key} moved to {other}" if elsewhere_after and not elsewhere_before else f"{name}: {side}.{key} is lost")
                elif key in new and key not in old:
                    if new[key].get("required") and not (elsewhere_before and not elsewhere_after):  # a key that moved is reported on the side it left
                        breaks.append(f"{name}: {side}.{key} was added as required")
                elif key in old:
                    breaks.extend(f"{name}: {side}.{key} {change}" for change in rule_changes(old[key], new[key]))
        groups = [frozenset(group) for group in after.get("atLeastOne", [])]
        was = [frozenset(group) for group in before.get("atLeastOne", [])]
        breaks.extend(f"{name}: the atLeastOne group {sorted(group)} is lost, or a key left it" for group in was if not any(group <= kept for kept in groups))
        breaks.extend(f"{name}: the atLeastOne group {sorted(group)} is new" for group in groups if not any(kept <= group for kept in was))
        streams = {stream["name"]: stream for stream in after.get("streams", [])}
        for stream in before.get("streams", []):
            kept = streams.get(stream["name"])
            if kept is None:
                breaks.append(f"{name}: the stream {stream['name']} is lost")
                continue
            for field in sorted(stream.keys() | kept.keys()):
                if stream.get(field) != kept.get(field):
                    breaks.append(f"{name}: the stream {stream['name']}'s {field} changed from {json.dumps(stream.get(field))} to {json.dumps(kept.get(field))}")
    return breaks


def resolve_builtin(source: str) -> Origin:
    """`builtin:<name>` as the registry's origin for that name."""
    registry = builtin_registry()
    origin = registry.get(source[len(BUILTIN_PREFIX) :])
    if origin is None:
        raise Refusal(f"{source!r} is not a built-in source", f"use one of {', '.join(f'builtin:{known}' for known in registry)}", UNAVAILABLE)
    return origin


def resolve_source(source: str, sources_dir: str) -> tuple[Path, str]:
    """The file and the source's name: `<file>:<source>` is the file inside `sources_dir`, by realpath."""
    file_text, _, attribute = source.rpartition(":")
    if not file_text or not attribute:
        raise Refusal(f"{source!r} is not <file>:<source>")
    candidate = os.path.join(sources_dir, file_text)
    if not inside(candidate, sources_dir):
        raise Refusal("the source file lies outside the sources directory")
    return Path(os.path.realpath(candidate)), attribute


def settings_env(settings: Mapping[str, Any], secrets: Mapping[str, str]) -> dict[str, str]:
    """The source's settings and secrets as dlt's environment provider reads them: `SOURCES__<NAME>`.

    The merge lets a secret replace a setting of the same name, so `check_manifest` refuses a name on both sides before the source is built."""
    values = {**by_env_name(settings, "settings"), **by_env_name(secrets, "secrets")}
    return {"SOURCES__" + name: v if isinstance(v, str) else json.dumps(v) for name, (_, v) in values.items()}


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
            if text and (top or credential or len(text) >= MIN_SECRET_SCAN):
                leaves.append(text)
            if text[:1] in ("{", "["):  # an environment variable holds a table as JSON text: its values are secrets as well as the text
                with contextlib.suppress(ValueError, RecursionError):
                    pending.append((json.loads(text), False, False))
    return leaves


def scrub(text: str, secrets: Iterable[Any]) -> str:
    for secret in sorted(secret_leaves(secrets), key=len, reverse=True):
        text = text.replace(secret, "***")
    return text


def is_missing_field_error(error: BaseException) -> bool:
    """Whether `error` is dlt's own `ConfigFieldMissingException` (never one only named so); false without dlt, which has none to raise."""
    try:
        from dlt.common.configuration.exceptions import ConfigFieldMissingException
    except ImportError:
        return False
    return isinstance(error, ConfigFieldMissingException)


def missing_secret(error: Any) -> bool:
    """Whether a field dlt found no value for is a secret: one `secret_fields` names, or a field of a credentials spec, whose own fields are plain hints though the credential as a whole is secret."""
    from dlt.common.configuration.specs.base_configuration import CredentialsConfiguration

    return isinstance(error.config, CredentialsConfiguration) or bool(secret_fields(type(error.config)) & set(error.fields))


def child_code(error: BaseException) -> str:
    """What a failure reports as, by its cause chain: an exception naming its own `child_code`, a value that breaks a declared type, a setting or secret dlt found no value for, a credential the source rejected (HTTP 401, or a type named so; a 403 is not one), else source-error."""
    seen: set[int] = set()
    cause: BaseException | None = error
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if isinstance(cause, Refusal):
            return cause.code
        named = getattr(cause, "child_code", None)  # a source's own exception may say which code it is
        if named in FIXED_MESSAGES:
            return named
        status = getattr(getattr(cause, "response", None), "status_code", None)
        if type(cause).__name__ == "DataValidationError":
            return "type-mismatch"
        if is_missing_field_error(cause):
            try:
                return "credential-rejected" if missing_secret(cause) else "config-rejected"
            except Exception:  # noqa: BLE001 - what dlt names is unreadable: a field is missing, which is a setting's fault
                return "config-rejected"
        if status == 401 or CREDENTIAL_ERROR_NAMES.search(type(cause).__name__):
            return "credential-rejected"
        cause = cause.__cause__ or cause.__context__
    return "source-error"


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
            super().__init__("the run's staging reached staging.maxBytes", "raise sync.stagingMaxBytes, or narrow the stream", "staging-full")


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
    plan_only: bool
    source: str
    settings: Mapping[str, Any]
    secrets: Mapping[str, str]
    sources_dir: str  # where `check` and `run` read a `<file>:<source>` from; empty for `sync`, which runs built-ins only
    staging_dir: str
    max_bytes: int
    streams: tuple[ChildStream, ...]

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


def parse_run_input(raw: Any, environ: Mapping[str, str] = os.environ) -> ChildRun:
    """The RunInput line as a ChildRun, its secrets read from `environ`; anything the contract does not allow is a Refusal."""
    if not isinstance(raw, dict):
        raise Refusal("RunInput is not an object")
    if raw.get("protocol") != CHILD_PROTOCOL:
        raise Refusal(f"RunInput.protocol {raw.get('protocol')!r} is not {CHILD_PROTOCOL}")
    network = _field(raw, "network", str)
    if network not in ("public", "any"):
        raise Refusal("RunInput.network is neither public nor any")
    if "sources" in raw:
        raise Refusal("RunInput.sources is not part of protocol 3", "send the source as builtin:<name>, which the child finds in its own environment")
    source = _field(raw, "source", str)
    if not source.startswith(BUILTIN_PREFIX):
        raise Refusal("RunInput.source is not builtin:<name>", "a hosted sync runs only a source the child's environment provides", "config-rejected")
    staging = _field(raw, "staging", dict)
    staging_dir = _field(staging, "dir", str)
    max_bytes = _field(staging, "maxBytes", int)
    if not os.path.isabs(staging_dir) or max_bytes < 1:
        raise Refusal("RunInput.staging.dir must be absolute, and staging.maxBytes at least 1")
    streams: list[ChildStream] = []
    for entry in _field(raw, "streams", list):
        if not isinstance(entry, dict):
            raise Refusal("RunInput.streams holds a non-object")
        name = _field(entry, "name", str)
        cursor_type = entry.get("cursorType")
        if not IDENTIFIER.fullmatch(name) or (cursor_type is not None and cursor_type not in CURSOR_TYPES):
            raise Refusal("a stream's name or cursorType is not one this child runs")
        if any(known.name == name for known in streams):
            raise Refusal(f"RunInput.streams names {name} twice")
        columns = {_field(c, "name", str): _field(c, "type", str) for c in _field(entry, "type", list) if isinstance(c, dict)}
        if not columns:  # an empty `columns` is the untyped mode `check` and `run` use, which would stage every field the host did not declare
            raise Refusal("a stream's type declares no field")
        if any(kind not in TYPE_HINTS for kind in columns.values()):
            raise Refusal("a stream's type has a column type this child does not know")
        streams.append(ChildStream(name, columns, cursor_type, entry.get("boundary"), None))
    return ChildRun(
        parse_bound(_field(raw, "asOf", str)).replace(microsecond=0),
        network,
        _field(raw, "planOnly", bool),
        source,
        _field(raw, "settings", dict),
        secret_values(raw.get("secrets"), environ),
        "",
        staging_dir,
        max_bytes,
        tuple(streams),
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

    def stream_failed(self, stream: str, index: int | None, code: str) -> None:
        self.emit("stream_failed", stream=stream, range=index, code=known_code(code))

    def failed(self, code: str, detail: str | None = None) -> None:
        extra = {"detail": detail[:MAX_DETAIL]} if detail else {}
        self.emit("finished", outcome="failed", code=known_code(code), **extra)


def die_with_parent() -> None:
    """On Linux, has the kernel SIGKILL this process when its direct parent dies (so the planned `sync.command` should exec Python, not run it under `uv run`)."""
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


def versions() -> tuple[str, str]:
    import dlt
    import pyarrow

    return dlt.__version__, pyarrow.__version__


def snake_case() -> Callable[[str], str]:
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    return NamingConvention().normalize_identifier


def import_file(path: Path, attribute: str) -> tuple[Any, str]:
    """Import a source file with dlt's project dir on its directory (a skill file's, the working directory), so its .dlt/ config is read; a skill file keeps its own name out of the way of the package it imports."""
    builtin = inside(path, BUILTIN_DIR)
    os.environ["DLT_PROJECT_DIR"] = CHILD_HOME or (os.getcwd() if builtin else str(path.parent))  # a built-in's own directory is the skill's, not a place for an operator's secrets
    name = f"dlt_sync_builtin_{path.stem}" if builtin else path.stem  # a built-in's own name (stripe) must not shadow the package it imports
    if not builtin:
        sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    if not hasattr(module, attribute):
        raise Refusal(f"{path.name} has no {attribute!r}")
    return module, attribute


def import_installed(origin: Origin) -> tuple[Any, str]:
    """An installed source's module, imported by name, and its function's name; dlt's project dir is the working directory unless the child has its own."""
    module_name, _, attribute = origin.entry.partition(":")
    spec = importlib.util.find_spec(module_name)
    if spec is None or not spec.origin:
        raise ModuleNotFoundError(module_name)
    dist = origin.dist
    if not any(os.path.realpath(dist.locate_file(path)) == os.path.realpath(spec.origin) for path, _ in record_rows(dist)):
        raise Refusal(f"{origin.describe()} has its module at {spec.origin}, which is not a file its distribution's RECORD lists, so its code is not in the codeVersion", "install the package normally, with the source's module in it", UNAVAILABLE)
    os.environ["DLT_PROJECT_DIR"] = CHILD_HOME or os.getcwd()  # not the package's directory, which is the image's
    module = importlib.import_module(module_name)
    if not hasattr(module, attribute):
        raise AttributeError(f"{module_name} has no {attribute!r}")
    return module, attribute


def load_origin(origin: Origin) -> tuple[Any, str]:
    """A built-in's module and its source's name. One that will not import, or names no callable, is `source-unavailable`."""
    try:
        module, attribute = import_file(origin.path, origin.name) if origin.path else import_installed(origin)
        if not callable(getattr(module, attribute)):
            raise Refusal(f"{origin.describe()} names no @dlt.source function: {attribute!r} is not callable", "name the decorated function, not a source made from it", UNAVAILABLE)
        return module, attribute
    except Refusal as error:
        if error.code == UNAVAILABLE:
            raise
        raise Refusal(f"{origin.describe()} could not be loaded: {first_line(error)}", "fix the package, or reinstall it in the runner's environment", UNAVAILABLE) from error
    except (Exception, SystemExit) as error:  # noqa: BLE001 - whatever a module does at import, the run fails as the runner's fault, with the child alive to say so
        raise Refusal(f"{origin.describe()} could not be loaded: {type(error).__name__}: {first_line(error)}", "fix the package, or reinstall it in the runner's environment", UNAVAILABLE) from error


def load_module(target: str) -> tuple[Any, str]:
    """Import `builtin:<name>` or `<file.py>:<source>`; the module and the source's name."""
    if target.startswith(BUILTIN_PREFIX):
        return load_origin(resolve_builtin(target))
    path_text, _, attribute = target.rpartition(":")
    if not path_text or not attribute:
        raise Refusal(f"{target!r} is not <file.py>:<source>", "name the file and the dlt source in it, like example_source.py:shop")
    path = Path(path_text).resolve()
    if not path.is_file():
        raise Refusal(f"{path} does not exist")
    return import_file(path, attribute)


def source_of(module: Any, attribute: str, target: str) -> Any:
    from dlt.extract.source import DltSource

    found = getattr(module, attribute)
    source = found if isinstance(found, DltSource) else found()
    if not isinstance(source, DltSource):
        raise Refusal(f"{target} is not a dlt source", "decorate it with @dlt.source")
    return source


def load_source(target: str) -> Any:
    module, attribute = load_module(target)
    return source_of(module, attribute, target)


def memoized_check(hook: Callable[[Mapping[str, Any], Mapping[str, Any]], Any], settings: Mapping[str, Any], secrets: Mapping[str, Any]) -> Callable[[], None]:
    """The source's `check_settings(settings, secrets)`, called once per run: every stream gets its refusal, or none."""
    outcome: list[Exception | None] = []

    def check() -> None:
        if not outcome:
            try:
                hook(settings, secrets)
                outcome.append(None)
            except Exception as error:  # noqa: BLE001 - classified from the cause chain by the stream that meets it
                outcome.append(error)
        if outcome[0] is not None:
            raise outcome[0]

    return check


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


def rewrite_file(path: str, json_columns: set[str], target: Path, declared: Mapping[str, str] | None = None, partial: bool = False) -> Staged:
    """The normalized file without dlt's columns, written to its staging path with its JSON columns typed JSON.

    Given `declared` (column to Malloy type) it keeps only those columns, or with `partial` every column and types only those; each declared
    column must already be its declared Arrow type, which `declared_item` and the dlt hints make so, and anything else is a type mismatch (it is never cast here)."""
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
                columns.append(column)
            writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=out_schema))
    return Staged(target, source.metadata.num_rows, {f.name: describe_type(f.type) for f in out_schema})


def stage_file(sink: Sink, path: str, json_columns: set[str], target: Path, rewrite: Callable[..., Staged]) -> Staged:
    """`rewrite_file` under the run's byte budget: the input's size is reserved before the write, and the file's real size replaces it."""
    budget = sink.budget
    kwargs = {} if sink.declared is None else {"declared": sink.declared, **({"partial": True} if sink.partial else {})}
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
    slices = list(support.nested_to_json(support.dense(item)))
    if len(slices) > 1:
        item = pa.concat_tables(slices) if isinstance(item, pa.Table) else pa.concat_batches(slices)
    else:
        item = slices[0]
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


def failed_job_reason(info: Any, limit: int = 300) -> str:
    """The last line of the first failed job's message, where dlt keeps the cause after its traceback."""
    for package in info.load_packages:
        for job in package.jobs.get("failed_jobs", ()):
            lines = [line.strip() for line in (job.failed_message or "").splitlines() if line.strip()]
            if lines:
                last = re.sub(r"^(?:\w+\.)*DestinationTerminalException: ", "", lines[-1])  # stage's own wrapper
                return last if len(last) <= limit else last[: limit - 3] + "..."
    return ""


def convert_column(column: Any, kind: str, name: str) -> Any:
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
        if kind == "date" and (pa.types.is_date32(arrow_type) or pa.types.is_date64(arrow_type)):
            return column.cast(target, safe=True)
        if kind == "date" and pa.types.is_timestamp(arrow_type):
            wall = column.cast(pa.timestamp(arrow_type.unit)) if arrow_type.tz else column
            if pc.all(pc.equal(pc.floor_temporal(wall, unit="day"), wall)).as_py() is False:
                raise mismatch(f"column {name!r} has a time of day, which a date cannot hold")
            return wall.cast(target)
        if kind in ("timestamp", "timestamptz") and pa.types.is_timestamp(arrow_type):
            return column.cast(target, safe=True)
        return pa.array([convert_value(v, kind) for v in column.to_pylist()], target)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, OverflowError):
        raise mismatch(f"column {name!r} holds a {arrow_type} that is not a {kind}") from None


def declared_item(item: Any, declared: Mapping[str, str], normalize: Callable[[str], str], partial: bool = False) -> Any:
    """The item cut to the declared fields (matched after snake_case) and each value converted to its declared type, so an undeclared field never reaches dlt.

    With `partial` an undeclared field stays, as it would with no declaration at all: only the declared ones are converted."""
    import pyarrow as pa

    if isinstance(item, dict):
        if partial:
            return {key: convert_value(value, declared[normalize(key)]) if normalize(key) in declared else value for key, value in item.items()}
        return {key: convert_value(value, declared[normalize(key)]) for key, value in item.items() if normalize(key) in declared}
    if isinstance(item, (pa.Table, pa.RecordBatch)):
        item = support.dense(item)
        if partial:
            names = list(item.schema.names)
            columns = [convert_column(item.column(name), declared[normalize(name)], name) if normalize(name) in declared else item.column(name) for name in names]
            return json_hinted(type(item).from_arrays(columns, names=names))
        names = [name for name in item.schema.names if normalize(name) in declared]
        columns = [convert_column(item.column(name), declared[normalize(name)], name) for name in names]
        return type(item).from_arrays(columns, names=names)
    if isinstance(item, list):
        return [declared_item(entry, declared, normalize, partial) for entry in item]
    if item is None:  # dlt skips it
        return item
    kind = type(item)
    if hasattr(item, "model_dump") and any(base.__module__.startswith("pydantic") and base.__name__ == "BaseModel" for base in kind.__mro__):
        return declared_item(item.model_dump(), declared, normalize, partial)
    if kind.__module__.startswith("pandas") and kind.__name__ == "DataFrame":
        return declared_item(pa.Table.from_pandas(item, preserve_index=False), declared, normalize, partial)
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
) -> tuple[list[Staged], set[str]]:
    """Run the resource's items through a bare append resource and the destination; the staged files and the field names seen.

    With `declared` (column name to Malloy type) only those fields are pulled, hinted with their types; with `partial` every field is pulled and only those are typed."""
    import dlt
    import pyarrow as pa

    out_dir.mkdir(parents=True, exist_ok=True)
    sink = Sink(out_dir, prefix or stream, budget=budget, declared=declared, partial=partial)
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
            yield json_hinted(item) if declared is None else declared_item(item, declared, normalize, partial)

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
        chain: list[tuple[str, str]] = []
        cause: BaseException | None = error
        fix = None
        while cause is not None:
            chain.append((type(cause).__name__, str(cause)))
            fix = getattr(cause, "fix", None) or fix
            cause = cause.__cause__
        refusal = explain_failure(chain)
        if isinstance(fix, str) and refusal.fix == RERUN_FIX:  # a source that knows the cause says what fixes it
            refusal.fix = fix
        refusal.code = child_code(error)  # the refusal drops the causes, which say whether the source rejected the credentials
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


def collect_secrets(source: str) -> Callable[[Any, str], None]:
    """Empties `RUN_SECRETS` and returns the hook that refuses a source `sync` would refuse at derivation, then fills it with the source function's secrets as it is imported, before it is called."""
    RUN_SECRETS.clear()

    def collect(module: Any, attribute: str) -> None:
        module_manifest(module, attribute, source)  # a source whose secrets dlt cannot see would otherwise run unredacted
        RUN_SECRETS.update(dlt_secrets(module, attribute))

    return collect


def fail(message: str, fix: str | None) -> None:
    print(f"error: {scrub(message, RUN_SECRETS.values())}", file=sys.stderr)
    if fix:
        print(f"fix: {scrub(fix, RUN_SECRETS.values())}", file=sys.stderr)


def short(value: Any, limit: int = 200) -> str:
    text = json.dumps(value, default=str)
    return text if len(text) <= limit else text[: limit - 3] + "..."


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


@dataclass
class Pullable:
    resource: Any
    spec: Spec
    facts: Facts
    check: Callable[[], None] | None = None  # the source's check of its settings, made once for the run, or None when it has none
    code_version: str | None = None  # the built-in's `codeVersion`, which `planned` carries; None for the file source of `check` and `run`


# By declared stream name: what the source gave for it, or why it could not be read; a stream the source lacks is absent.
Opened = Mapping[str, Pullable | BaseException]
# One range's pull: the stream, its window (None for a replace), and a label for the range's files and scratch directory.
Pull = Callable[[Pullable, tuple[Any, Any] | None, str], list[Staged]]


def say(message: str, run: ChildRun | None) -> None:
    """A line on stderr, which the host discards or keeps in its debug log; a secret never reaches it."""
    print(scrub(message, run.secrets.values() if run else ()), file=sys.stderr)


def read_source(run: ChildRun, on_module: Callable[[Any, str], None] | None = None, origin: Origin | None = None) -> tuple[Any, Callable[[], None] | None]:
    """The run's source, a built-in (`origin`, when the caller has already resolved it) or, for `check` and `run`, a file imported from `run.sources_dir`, and its check of the run's settings (None when the source defines none).

    `on_module` hears the module and its source function's name first, before the function is called."""
    if run.source.startswith(BUILTIN_PREFIX):
        module, attribute = load_origin(origin or resolve_builtin(run.source))
    else:
        path, attribute = resolve_source(run.source, run.sources_dir)
        module, attribute = load_module(f"{path}:{attribute}")
    if on_module:
        on_module(module, attribute)
    hook = getattr(module, "check_settings", None)
    try:
        source = source_of(module, attribute, run.source)
    except ValueError as error:
        if run.source.startswith(BUILTIN_PREFIX):
            error.child_code = "config-rejected"  # a built-in's own check of its settings, made as its source is built
        raise
    return source, memoized_check(hook, run.settings, run.secrets) if callable(hook) else None


def plan_stream(
    name: str, matches: Sequence[Any], normalize: Callable[[str], str], check: Callable[[], None] | None, code_version: str | None = None
) -> Pullable | BaseException:
    """One stream's resource planned from its hints, or why it cannot be."""
    if len(matches) > 1:
        return Refusal(
            f"resources {' and '.join(repr(match.name) for match in matches)} are both the stream {name}",
            "give one a different name or table_name in the source: two streams cannot share a table",
        )
    try:
        facts = introspect(matches[0])
        return Pullable(matches[0], spec_from_hints(facts.table, normalize, facts.cursor_path is not None), facts, check, code_version)
    except Exception as error:  # noqa: BLE001 - the stream fails, the others still run
        return error


def check_run_manifest(module: Any, attribute: str, run: ChildRun) -> None:
    """The run's settings and secrets against the manifest derived from its source function and its module's `MANIFEST`, before the source is built."""
    check_manifest(module_manifest(module, attribute, run.source), run.settings, run.secrets)


def open_source(run: ChildRun, normalize: Callable[[str], str]) -> Opened:
    """The run's source, and each declared stream's resource planned from its hints."""
    origin = resolve_builtin(run.source)
    version = code_version(origin)
    source, check = read_source(run, lambda module, attribute: check_run_manifest(module, attribute, run), origin)
    resources = select_streams(source, None, normalize)
    opened: dict[str, Pullable | BaseException] = {}
    for stream in run.streams:
        matches = [resource for resource in resources if stream_name(resource, normalize) == stream.name]
        if matches:
            opened[stream.name] = plan_stream(stream.name, matches, normalize, check, version)
    return opened


def make_pull(run: ChildRun, workdir: Path, budget: Budget) -> Pull:
    declared = {stream.name: stream for stream in run.streams}

    def pull(found: Pullable, window: tuple[Any, Any] | None, label: str) -> list[Staged]:
        stream = declared[found.spec.stream]
        if window is not None:
            apply_window(found.resource, found.facts.cursor_path, *window)
        # dlt's own directories stay in the workdir (`<staging.dir>/dlt` hosted), no deeper than the host removes.
        try:
            files, _ = extract_stream(found.resource, found.spec.stream, run.out_dir, workdir / label, budget, label, stream.columns or None, stream.partial)
        finally:
            shutil.rmtree(workdir / label, ignore_errors=True)  # dlt's intermediate files: scratch holds at most one range's
        return files

    return pull


def stream_plan(run: ChildRun, stream: ChildStream, found: Pullable) -> tuple[str | None, list[tuple[str | int, str | int]]]:
    """The cursor's type and the stream's ranges; a cursor or key the declared type lacks is a type mismatch, and a declared field that is no identifier or a declared type of too many columns is refused, before any range is pulled.

    A stream whose types are not all declared (a `run`, with or without `--type`) takes its cursor's type from the run."""
    spec = found.spec
    typed = bool(stream.columns) and not stream.partial  # every field is declared: a key and a cursor outside them cannot be typed
    if typed:
        for column in ([spec.cursor] if spec.cursor else []) + list(spec.key):
            if column not in stream.columns:
                raise Refusal(f"{column} is not among the declared fields of {stream.name}", "declare it in the source's type", "type-mismatch")
    if stream.columns:
        check_columns(stream.columns, stream.stored, replace(spec, cursor=None))  # the rules `check_range` applies to what a pull staged, on what the type declares
    if spec.mode == "replace":
        return None, [(to_bound(FLOOR, "timestamp"), to_bound(run.as_of, "timestamp"))]
    declared = stream.columns[spec.cursor] if typed else stream.columns.get(spec.cursor) or stream.cursor_type
    cursor_type = stream.cursor_type or declared
    if declared not in CURSOR_TYPES or (declared == "number") != (cursor_type == "number"):
        raise Refusal(f"the cursor {spec.cursor} is declared {declared}, which does not fit the stream's cursor type {cursor_type}", None, "type-mismatch")
    # dlt reads the incremental's lag in the cursor's unit: days for a date, else seconds.
    unit = "days" if cursor_type == "date" else "seconds"
    lag = LOOKBACK if found.facts.lag is None else timedelta(**{unit: found.facts.lag})
    return cursor_type, plan_ranges(stream.boundary, stream.interval, run.as_of, cursor_type, lag, FLOOR)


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
        if found.check:
            found.check()  # before the plan, so a refused setting fails the stream before any pull
        if hints := declared_type_hints(found.facts.table):
            warn(f"stream {stream.name}: the column type hints on {', '.join(hints)} are ignored; a column's type is the one the run declares, else inferred from the values")
        wire.emit(
            "planned",
            stream=stream.name,
            mode=spec.mode,
            cursor=spec.cursor,
            key=list(spec.key) or None,
            ranges=[{"range": i, "from": low, "to": high} for i, (low, high) in enumerate(ranges)],
            **({"codeVersion": found.code_version} if found.code_version else {}),
        )
        if run.plan_only:
            return
        for index, (low, high) in enumerate(ranges):
            window = None if cursor_type is None else (window_value(low, cursor_type, first=index == 0), window_value(high, cursor_type))
            staged = pull(found, window, f"{stream.name}.r{index}")
            objects = check_range(run, stream, spec, staged)
            wire.emit("range_complete", stream=stream.name, range=index, **{"from": low, "to": high}, objects=objects)
            staged = []
    except Exception as error:  # noqa: BLE001 - the code is classified from the cause chain, never from its text
        if not wire.keeps_failed:
            discard_staged([f.path for f in staged], budget, "the stream failed")
        fix = getattr(error, "fix", None) or disk_fix(error)
        say(f"stream {stream.name}: {type(error).__name__}: {error}" + (f" (fix: {fix})" if fix else ""), run)
        wire.stream_failed(stream.name, index, child_code(error))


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
                    print(f"  sample {short(row)}")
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
    if target.startswith(BUILTIN_PREFIX):
        return target, str(BUILTIN_DIR)
    file_text, _, attribute = target.rpartition(":")
    if not file_text or not attribute:
        raise Refusal(f"{target!r} is not <file.py>:<source>", "name the file and the dlt source in it, like example_source.py:shop")
    path = Path(file_text).resolve()
    return f"{path.name}:{attribute}", str(path.parent)


def open_author_source(
    run: ChildRun, source: str, sources_dir: str, on_module: Callable[[Any, str], None] | None = None
) -> tuple[Any, Callable[[], None] | None]:
    """`read_source`, with a source that cannot be built refused as `sync` fails it, before any stream."""
    try:
        return read_source(run, on_module)
    except Refusal:
        raise
    except Exception as error:  # noqa: BLE001 - a source that cannot be built is refused as `sync` fails it, before any stream
        # An author's own bug keeps its type and the last frame, since `check` is how it is found.
        where = ""
        if not source.startswith(BUILTIN_PREFIX):
            frames = traceback.extract_tb(error.__traceback__)
            own = os.path.realpath(os.path.join(sources_dir, source.rpartition(":")[0]))
            frame = next((f for f in reversed(frames) if os.path.realpath(f.filename) == own), frames[-1])  # the author's line, not a library's
            where = f" ({frame.filename}:{frame.lineno})"
        kind = "" if source.startswith(BUILTIN_PREFIX) else f"{type(error).__name__}: "
        raise Refusal(f"the source could not be built: {kind}{error}{where}", "fix its settings (dlt's config or SOURCES__ variables) or its code", child_code(error)) from error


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
    # A source's temp files (a built-in's download) go under the budget's scratch, so the staging checks count them.
    (workdir / "scratch" / "tmp").mkdir(parents=True)
    tempfile.tempdir = None  # gettempdir() cached the directory above, and a source's temp files go where TMPDIR says next
    os.environ["TMPDIR"] = str(workdir / "scratch" / "tmp")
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
    return {name: plan_stream(name, [r for r in resources if stream_name(r, normalize) == name], normalize, None) for name in names}


def check_command(args: argparse.Namespace) -> int:
    """What `sync` does with a source, in a temporary staging directory and with no Publisher: plan, stage and type-check each stream, load nothing.

    A stream's types are inferred from the values it yields, and `--type` overrides a column's."""
    global STAGING_BUDGET
    start = start_command(args)
    workdir, window, given = start.workdir, start.window, start.given
    try:
        run = ChildRun(start.now, args.network, False, start.source, {}, RUN_SECRETS, start.sources_dir, str(workdir / "staged"), CHECK_MAX_BYTES, ())
        apply_network(run.network, network_notice())
        normalize = snake_case()
        found, _ = open_author_source(run, start.source, start.sources_dir, collect_secrets(start.source))  # a source reads its settings from dlt's config, so there are none to give its settings check
        opened = plan_streams(found, args, given, normalize, "check")
        budget = Budget(run.max_bytes, scratch=workdir / "scratch", local=True)
        STAGING_BUDGET = budget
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
        STAGING_BUDGET = None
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
        text = f"Publisher refused it: {status} {reason}: {message}" + (f" (detail {short(detail, 400)})" if detail else "")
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
        spec = get_fun_spec(function)
        for key in sorted(secret_fields(spec)) if spec else ():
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
    global STAGING_BUDGET
    if args.target.startswith(BUILTIN_PREFIX) and not args.sync:
        raise Refusal(f"{args.target} needs --sync: the sync is named for the source by default, and every instance of a built-in would share that name and its tables", "name this instance's sync with --sync")
    start = start_command(args)
    now, given, source, sources_dir = start.now, start.given, start.source, start.sources_dir
    lock = None
    admin = Admin(args.admin)
    api = Admin(args.api, "serving API", "start Publisher (`npx @malloy-publisher/server@latest --config publisher.config.json`), or pass --api")
    try:
        exempt = endpoint_addresses(args.admin, args.api) if args.network != "any" else frozenset()
        apply_network(args.network, network_notice(), exempt)
        secrets = RUN_SECRETS
        reader = ChildRun(now, args.network, False, source, {}, {}, sources_dir, "", RUN_MAX_BYTES, ())
        found, _ = open_author_source(reader, source, sources_dir, collect_secrets(source))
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
        run = ChildRun(now, args.network, False, source, {}, secrets, sources_dir, str(staging_base), RUN_MAX_BYTES, tuple(streams))
        budget = Budget(RUN_MAX_BYTES, scratch=start.workdir / "scratch", local=True)
        STAGING_BUDGET = budget
        events = RunEvents(admin, api, args, sync, run_id, stage_root, states, budget)
        run_sync(run, events, opened, make_pull(run, start.workdir / "scratch", budget), budget)
        with contextlib.suppress(OSError):
            stage_root.rmdir()  # empty once every range committed
            staging_base.rmdir()
        return 1 if events.failures else 0
    finally:
        STAGING_BUDGET = None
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
            del os.environ[variable]  # a source's own subprocess inherits SOURCES__*, not a second copy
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
        os.environ.update(settings_env(run.settings, run.secrets))
        environment_digest()  # before dlt and pyarrow import, as `manifest` takes it
        for message in check_pins(*versions()):
            warn(message)
        budget = Budget(run.max_bytes, scratch=workdir)
        STAGING_BUDGET = budget
        run_sync(run, wire, open_source(run, snake_case()), make_pull(run, workdir, budget), budget)
        return 0
    except Exception as error:  # noqa: BLE001 - the run cannot go on; the code says why, the text stays on stderr
        say(f"{type(error).__name__}: {error}", run)
        wire.failed(child_code(error), str(error) if isinstance(error, ManifestRefusal) else None)  # no other text goes: an exception's can carry a value
        return 1
    finally:
        STAGING_BUDGET = None
        clean()
        CHILD_HOME = None


def against_command(source: str, out: TextIO) -> int:
    """`manifest --against`: each break of the older manifest (a file, or `-` for stdin) on `out`; exit 0 for none, 1 for a break, 2 when the two cannot be compared."""
    try:
        older = json.loads(sys.stdin.read() if source == "-" else Path(source).read_text(encoding="utf-8"))
        if not isinstance(older, dict) or type(older.get("schema")) is not int or older["schema"] != MANIFEST_SCHEMA:  # True == 1
            raise ValueError(f"its schema is not {MANIFEST_SCHEMA}, the only one this runner knows")
        entries = older.get("builtins")
        if not (isinstance(entries, list) and all(isinstance(entry, dict) and isinstance(entry.get("name"), str) for entry in entries)):
            raise ValueError("builtins is not a list of objects with a name")
        for entry in entries:
            if fault := shape_fault(entry):
                raise ValueError(f"{entry['name']}: {fault}")
        if len({entry["name"] for entry in entries}) != len(entries):
            raise ValueError("a source is listed twice")
    except (OSError, ValueError, RecursionError) as error:  # RecursionError: json.loads of deeply nested text
        fail(f"cannot read the older manifest: {first_line(error)}", "give the output of `dlt_sync.py manifest`, from the file or on stdin")
        return 2
    try:
        current = builtin_manifest()
    except Refusal as refusal:  # a fault of this environment is no break
        fail(f"cannot build the current manifest: {refusal}", refusal.fix)
        return 2
    except Exception as error:  # noqa: BLE001 - any failure to build is no break either
        fail(f"cannot build the current manifest: {type(error).__name__}: {first_line(error)}", "run `dlt_sync.py manifest` to see it")
        return 2
    try:
        breaks = manifest_breaks(older, current)
    except Exception as error:  # noqa: BLE001 - the 1 exit is for a break found, never a comparison that failed
        fail(f"cannot compare: {type(error).__name__}: {first_line(error)}", "this is a fault in the runner, since the older manifest passed its shape check: report it with that manifest")
        return 2
    out.write("".join(f"{line}\n" for line in breaks))
    out.flush()
    return 1 if breaks else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dlt_sync.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("target", help="<file.py>:<source>, or builtin:<name>")
    check.add_argument("--streams")
    check.add_argument("--start")
    check.add_argument("--end")
    check.add_argument("--type", action="append", default=[], help="<stream>.<column>=<type>; repeat for each column")
    check.add_argument("--network", choices=("public", "any"), default="public", help="the child's network: public (the default) reaches only public addresses, any reaches loopback and private ones too; link-local and cloud metadata addresses are refused under both")
    run = commands.add_parser("run")
    run.add_argument("target", help="<file.py>:<source>, or builtin:<name>")
    run.add_argument("--sync", help="the sync's name; a file source's name by default, required for builtin:<name>")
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
    manifest = commands.add_parser("manifest")
    manifest.add_argument("--against", metavar="OLDER", help="an older manifest file (`-` for stdin, with or without codeVersion and distribution): print each break of it, and exit 1 if there is one")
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
            if args.against is not None:
                return against_command(args.against, events)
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
        fail(f"unexpected failure: {type(error).__name__}: {first_line(error)}", "run again; `check` shows the stream's own errors")
    return 1


if __name__ == "__main__":
    sys.exit(main())
