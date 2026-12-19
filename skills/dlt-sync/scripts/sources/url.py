"""A file at an https URL: downloaded under caps, then converted to arrow batches by pyarrow and openpyxl, as one replace stream `file`.

    settings: url       the https address of the file, with no user or password and no query string in it
              format    csv, parquet, xlsx or json (a JSON array, or one object per line)
              options   optional: header (bool), delimiter (one ASCII character but NUL, CR or LF), sheet (str, not blank), skip (int, rows to skip first)
    secrets:  url       optional: the address when it needs a token in its query; read before `settings.url`, which then is not used

The stream is always `file`. A query in `settings.url` is refused, since settings are read back and logged.

The child parses internet bytes so the Publisher server never does; a source parquet is read and re-written, never
passed through. Which hosts it may reach is the child's `network` setting, which guards every connect, redirects included.

The file is downloaded whole (csv is typed over the whole file, and xlsx and parquet need random access), then read in
bounded pieces: csv in 8 MiB blocks, an ndjson line or a JSON array's object at a time (at most 16 MiB), parquet in
1024-row batches of a row group the reader decodes whole, xlsx by openpyxl's read-only row stream but with its shared
strings and styles parts parsed whole (at most 64 MiB each, about four times that in memory). It reads on one thread, and on Linux the address space
it may add is held to 3 GiB while it reads, so a file that decodes past it fails `stream-too-large` (elsewhere the read is unbounded).
"""

from __future__ import annotations

import codecs
import csv
import contextlib
import io
import itertools
import json
import os
import sys
import tempfile
import zipfile
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urljoin

import dlt
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests
from defusedxml import ElementTree as defused_xml
from defusedxml.common import DefusedXmlException
from dlt.common.normalizers.naming.snake_case import NamingConvention
from requests.adapters import HTTPAdapter
from urllib3.exceptions import LocationParseError
from urllib3.util import parse_url
from urllib3.util.retry import Retry

FORMATS = ("csv", "parquet", "xlsx", "json")
# dlt's default naming, which its arrow extractor normalises each column with and refuses two that normalise alike.
_NAMING = NamingConvention()
MAX_URL_LENGTH = 2048
# The runner's urlMaxBytes: the cap on the wire bytes and on the decoded bytes of one file.
URL_MAX_BYTES = 512 << 20
# The child's MAX_COLUMNS, which it checks again on the staged file.
MAX_COLUMNS = 300
MAX_REDIRECTS = 5
DOWNLOAD_CHUNK = 1 << 20
# The staging check runs each time this many more bytes have been written, so a download cannot pass staging.maxBytes by more than about this.
DOWNLOAD_CHECK_BYTES = 8 << 20
# The address space a read may add to what the process already holds (the runner's limit for one url range): a file that
# decodes past it is stream-too-large, not the box's memory. Relative, since Arrow's threads reserve space per core.
MEMORY_BYTES = 3 << 30
READ_BLOCK = 8 << 20
# Characters of one JSON value or line, not bytes: a batch of two lines of nested empty lists this long peaks at about 60 times it as Python objects.
MAX_OBJECT_BYTES = 16 << 20
BATCH_ROWS = 50_000
# A batch is Python objects before it is arrow, several times its text: this keeps one to tens of MiB however wide its rows are.
BATCH_BYTES = 16 << 20
# Rows decoded at a time from a parquet, so a batch's size is what was decoded and not what the footer says.
PARQUET_DECODE_ROWS = 1024
# Arrow bytes of nested values converted to Python objects at once: those objects run from 4 to over 100 times the arrow size.
NESTED_SLICE_BYTES = 1 << 20
# How far into a csv its width is probed for the first row that is not blank.
CSV_PROBE_BYTES = 2 * READ_BLOCK
# Thrift-decoding a footer costs about 13 times its size.
PARQUET_FOOTER_MAX_BYTES = 16 << 20
# openpyxl parses the shared strings part and the styles part whole, at about four times the XML's size.
XLSX_PART_MAX_BYTES = 64 << 20
XLSX_CONTENT_TYPES_MAX_BYTES = 1 << 20
# Excel's row limit: no real sheet has more, so a sheet that does is hostile.
XLSX_MAX_ROWS = 1_048_576
# About what urlMaxBytes (512 MiB) of the smallest cell XML could hold, so padding cannot multiply the work.
XLSX_MAX_CELLS = 1 << 25
SHARED_STRINGS_CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"
TIMEOUT = (10, 60)
DEFAULT_PORTS = {"https": 443, "http": 80}
OPTION_TYPES = {"header": bool, "delimiter": str, "sheet": str, "skip": int}
# A settings url: https, a host with no userinfo, backslash, control character or space, and no query (a url with a query is a secret).
SETTINGS_URL_PATTERN = r"^https://[^\s\x00-\x1f\x7f/?#@\\]+([/#][^\s\x00-\x1f\x7f?]*)?$"
# pyarrow takes one ASCII character but NUL, CR and LF as the delimiter, and a blank sheet names none.
OPTION_RULES: dict[str, dict[str, Any]] = {"delimiter": {"pattern": r"^[\x01-\x09\x0b\x0c\x0e-\x7f]$"}, "sheet": {"pattern": r"^[\s\S]+$"}, "skip": {"minimum": 0}}
_JSON_TYPES = {bool: "boolean", str: "string", int: "integer"}
# What `dlt_sync.py manifest` publishes for this built-in, its schema generated from the constants above. The address is in
# `settings.url` or, when it needs a token in its query, `secrets.url`.
MANIFEST: dict[str, Any] = {
    "settings": {
        "url": {"type": "string", "required": False, "pattern": SETTINGS_URL_PATTERN, "maxLength": MAX_URL_LENGTH},
        "format": {"type": "string", "required": True, "enum": list(FORMATS)},
        "options": {
            "type": "object",
            "required": False,
            "properties": {name: {"type": _JSON_TYPES[kind], **OPTION_RULES.get(name, {})} for name, kind in OPTION_TYPES.items()},
            "additionalProperties": False,
        },
    },
    "secrets": {"url": {"required": False}},
    "atLeastOne": [["settings.url", "secrets.url"]],
    "streams": [{"name": "file", "mode": "replace", "key": None, "cursor": None}],
}


# The child sets `staging_check` before this file runs, so a download stops at staging.maxBytes; elsewhere there is no staging to check.
staging_check: Callable[[], None] = globals().get("staging_check", lambda: None)


def _from_child(name: str) -> Callable[..., Any]:
    """What the child (`__main__`, so not importable) sets before this file runs: the dictionary decoder, the JSON-text writer and the number rule."""

    def missing(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError(f"{name} is set by dlt_sync.py, which loads this file")

    return globals().get(name, missing)


dense: Callable[[pa.RecordBatch], pa.RecordBatch] = _from_child("dense")
json_text: Callable[..., pa.Array] = _from_child("json_text")
number_of_text: Callable[[str], float] = _from_child("number_of_text")
# A number written in at most this many characters is at most 15 digits, which a double always prints back as written.
EXACT_CHARS = 15

# A duration is staged as float64 seconds, and only if the double's shortest decimal is the duration in the file (`_seconds_of`). A count under 10**15 ticks has
# at most 15 significant digits, which a double always keeps, so only a count at or past it is tested one value at a time.
_EXACT_TICKS = 10**15
_EXPONENT = {"s": 0, "ms": 3, "us": 6, "ns": 9}
# What the child reports for each reason: a size, and a width past the column cap, park; an unreadable or unreachable file backs off as source-error.
CHILD_CODES = {"stream-too-large": "stream-too-large"}


class StreamFailure(Exception):
    """The file cannot be read; `code` says why for a test or a log, and the text never carries the URL."""

    def __init__(self, code: str, detail: str = "", fix: str | None = None) -> None:
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code
        self.fix = fix  # what the child prints as the fix, in place of its "run again" for a failure it cannot explain
        self.child_code = CHILD_CODES.get(code, "source-error")


@dataclass(frozen=True)
class Limits:
    maxColumns: int = MAX_COLUMNS
    urlMaxBytes: int = URL_MAX_BYTES


def _parse(url: str) -> Any:
    """The url as urllib3, and so requests, reads it; a `\\` or `@` in the authority, which parsers read differently, is refused."""
    if any(ord(c) <= 0x20 or ord(c) == 0x7F for c in url):
        raise ValueError("a url holds no whitespace or control character")
    authority = url.partition("://")[2]
    for end in "/?#":
        authority = authority.split(end, 1)[0]
    if "\\" in authority or "@" in authority:
        raise ValueError("a url holds no userinfo or backslash in its authority")
    try:
        parsed = parse_url(url)
    except LocationParseError:
        raise ValueError("a url must parse") from None
    if parsed.scheme != "https" or not parsed.host:
        raise ValueError("a url source needs an https url")
    return parsed


def _options(settings: dict[str, Any]) -> Any:
    options = settings.get("options")
    if options is None:
        return {}
    # A null option is unset, as the Sync stored it; a non-dict, a falsy one included, passes through for `check` to refuse.
    return {k: v for k, v in options.items() if v is not None} if isinstance(options, dict) else options


def check(settings: dict[str, Any]) -> None:
    url = settings.get("url")
    if not (isinstance(url, str) and 0 < len(url) <= MAX_URL_LENGTH):
        raise ValueError("a url source needs an https url")
    _parse(url)
    if settings.get("format") not in FORMATS:
        raise ValueError("a url source needs a known format")
    options = _options(settings)
    # A bool is an int in Python, and `skip: true` is no row count.
    if not isinstance(options, dict) or any(not isinstance(options.get(k, t()), t) or (t is int and isinstance(options.get(k), bool)) for k, t in OPTION_TYPES.items()):
        raise ValueError("a url source's options are malformed")
    if set(options) - set(OPTION_TYPES) or options.get("skip", 0) < 0:
        raise ValueError("a url source's options are malformed")
    delimiter = options.get("delimiter", ",")
    if not (len(delimiter) == 1 and "\x01" <= delimiter <= "\x7f" and delimiter not in "\r\n") or options.get("sheet") == "":
        raise ValueError("a url source's options are malformed")


def check_url(url: str) -> str:
    """The url to fetch, https only; which address it reaches is for the child's socket guard to judge on every connect."""
    try:
        parsed = _parse(url)
    except ValueError:
        raise StreamFailure("SOURCE_UNREADABLE") from None
    return str(parsed.url)


def _session() -> requests.Session:
    session = requests.Session()
    # No status is retried: urllib3 drains a failed body whole before it retries, and a 429 or 5xx is the next run's to retry. Only connects and reads are.
    retry = Retry(total=3, backoff_factor=1, allowed_methods=("GET",), respect_retry_after_header=False)
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def download(url: str, dest: Path, max_bytes: int, session: Any = None) -> None:
    """GET `url` into `dest`, following redirects only to https urls, over neither cap.

    Both the wire bytes and the decoded bytes are held to `max_bytes`, so a compressed bomb stops as early as a
    plain large file.
    """
    session = session or _session()
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        current = check_url(current)
        try:
            # Through the adapter: `Session.send` reads a redirect's body whole before it returns, which no cap would have bounded.
            prepared = session.prepare_request(requests.Request("GET", current))
            settings = session.merge_environment_settings(prepared.url, {}, True, None, None)
            with session.get_adapter(current).send(prepared, timeout=TIMEOUT, **settings) as response:
                if response.is_redirect:
                    location = response.headers.get("Location")
                    if not location:
                        raise StreamFailure("SOURCE_UNREADABLE")
                    # The adapter alone leaves Set-Cookie on the response, so the jar takes it as `Session.send` would, for the next hop.
                    requests.cookies.extract_cookies_to_jar(session.cookies, prepared, response.raw)
                    current = urljoin(current, location)
                    continue
                if response.status_code == 429 or response.status_code >= 500:
                    raise StreamFailure("TRANSIENT_UPSTREAM")
                # A 206 or any other success that is not a 200 is not the whole file.
                if response.status_code != 200:
                    raise StreamFailure("SOURCE_UNREADABLE")
                declared = response.headers.get("Content-Length") or "0"
                # A length that is no count of bytes is ignored, as urllib3 does; the byte count below still holds the cap.
                if declared.isascii() and declared.isdigit() and int(declared) > max_bytes:
                    raise StreamFailure("stream-too-large")
                written = checked = 0
                with open(dest, "wb") as out:
                    for chunk in response.iter_content(DOWNLOAD_CHUNK):
                        written += len(chunk)
                        if written > max_bytes or response.raw.tell() > max_bytes:
                            raise StreamFailure("stream-too-large")
                        out.write(chunk)
                        if written - checked >= DOWNLOAD_CHECK_BYTES:
                            out.flush()  # the check counts bytes on disk
                            checked = written
                            staging_check()
                staging_check()  # the bytes since the last check
                return
        except requests.RequestException:
            raise StreamFailure("TRANSIENT_UPSTREAM") from None
    raise StreamFailure("SOURCE_UNREADABLE")


def virtual_size() -> int | None:
    """This process's virtual size in bytes (Linux), or None where `/proc` has none."""
    try:
        with open("/proc/self/status") as status:
            return next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmSize:"))
    except (OSError, StopIteration, ValueError):
        return None


@contextlib.contextmanager
def memory_bound() -> Iterator[None]:
    """The soft address-space limit at the virtual size now plus MEMORY_BYTES (or lower, if it already is), put back as it was when the block ends: one child runs every stream."""
    try:
        import resource

        soft, hard = resource.getrlimit(resource.RLIMIT_AS)
        held = virtual_size()
        if held is None:
            raise OSError("no virtual size")
        limit = min([held + MEMORY_BYTES, *(v for v in (soft, hard) if v != resource.RLIM_INFINITY)])
        resource.setrlimit(resource.RLIMIT_AS, (limit, hard))
    except (ImportError, AttributeError, ValueError, OSError):
        # A platform with no address-space limit or no way to read the size (macOS, Windows, a Linux sandbox hiding /proc) reads unbounded.
        print("url: the address-space bound could not be applied, so this read is unbounded", file=sys.stderr)
        yield
        return
    try:
        yield
    finally:
        resource.setrlimit(resource.RLIMIT_AS, (soft, hard))


def pull(settings: dict[str, Any], limits: Limits = Limits()) -> Iterator[pa.RecordBatch]:
    """The file's batches: downloaded to a 0600 file straight in the temp directory (the group can remove it, as it cannot a 0700 directory), read, and removed."""
    fd, name = tempfile.mkstemp(prefix="url-")
    os.close(fd)
    path = Path(name)
    try:
        with memory_bound():
            try:
                download(settings["url"], path, limits.urlMaxBytes)
                yield from batches(path, settings, limits)
            except MemoryError:
                raise StreamFailure("stream-too-large") from None
    finally:
        path.unlink(missing_ok=True)


def batches(path: Path, settings: dict[str, Any], limits: Limits) -> Iterator[pa.RecordBatch]:
    """The file's arrow batches, columns named by `_names`; decoded bytes past `limits.urlMaxBytes` are stream-too-large."""
    options = _options(settings)
    decoded = 0
    for batch in _READERS[settings["format"]](path, options, limits):
        decoded += batch.nbytes
        if decoded > limits.urlMaxBytes:
            raise StreamFailure("stream-too-large")
        yield batch.rename_columns(_names(batch.schema.names))


def _csv(path: Path, options: dict[str, Any], limits: Limits) -> Iterator[pa.RecordBatch]:
    header, skip, delimiter = options.get("header", True), options.get("skip", 0), options.get("delimiter", ",")
    if _csv_width(path, skip, delimiter) > limits.maxColumns:
        raise StreamFailure("stream-too-large")
    read = pacsv.ReadOptions(block_size=READ_BLOCK, skip_rows=skip, autogenerate_column_names=not header, use_threads=False)
    parse = pacsv.ParseOptions(delimiter=delimiter)
    try:
        names = _csv_names(path, read, parse)
        types = _csv_types(path, read, parse, names)
        for batch in _csv_strings(path, read, parse, names):
            converted = pa.RecordBatch.from_arrays([c if t is None else _csv_convert(c, t) for c, t in zip(batch.columns, types, strict=True)], names=names)
            yield converted if header else converted.rename_columns(_names([None] * len(names)))
    except pa.ArrowInvalid:
        raise StreamFailure("SOURCE_UNREADABLE") from None


def _csv_names(path: Path, read: pacsv.ReadOptions, parse: pacsv.ParseOptions) -> list[str]:
    """Arrow's column names, not the width probe's: it strips a byte-order mark the probe keeps, and ignores a column type named for a column it cannot find."""
    # The reader ends with this frame: arrow reads ahead of a closed reader and frees that only when the object is dropped.
    with pacsv.open_csv(path, read_options=read, parse_options=parse) as reader:
        return reader.schema.names


def _csv_strings(path: Path, read: pacsv.ReadOptions, parse: pacsv.ParseOptions, names: list[str]) -> Iterator[pa.RecordBatch]:
    """The file's batches with every column as raw text: arrow's first-block guess at a column's type cannot fail a later value."""
    convert = pacsv.ConvertOptions(column_types=dict.fromkeys(names, pa.string()), strings_can_be_null=False)
    with pacsv.open_csv(path, read_options=read, parse_options=parse, convert_options=convert) as reader:
        if any(field.type != pa.string() for field in reader.schema):
            raise RuntimeError("a csv column was left to arrow's inference")
        yield from reader


# The types a csv column may take, in the order it takes the first that every value in the file suits; text when none does. A zoned and a naive
# timestamp never share a column; microseconds because seconds reject a fraction and nanoseconds reject years outside 1677 to 2262.
_CSV_TYPES = (pa.null(), pa.int64(), pa.bool_(), pa.date32(), pa.timestamp("us"), pa.timestamp("us", "UTC"), pa.float64())
# A type every value of the key's type also suits, so a column still a date need not be tested as a timestamp; int and float are each tested, as an integer past 2^53 suits neither and the column is text.
_CSV_IMPLIED = {pa.timestamp("us"): pa.date32()}
_CSV_NULLS = pa.array(pacsv.ConvertOptions().null_values)
_CSV_TRUE = pa.array(["true", "True", "TRUE", "1"])
_CSV_FALSE = pa.array(["false", "False", "FALSE", "0"])


def _csv_types(path: Path, read: pacsv.ReadOptions, parse: pacsv.ParseOptions, names: list[str]) -> list[pa.DataType | None]:
    """Each column's type over the whole file, None for text; a candidate falls out at its first batch that does not suit it."""
    standing = [list(_CSV_TYPES) for _ in names]
    for batch in _csv_strings(path, read, parse, names):
        for i, column in enumerate(batch.columns):
            kept: list[pa.DataType] = []
            for kind in standing[i]:
                if _CSV_IMPLIED.get(kind) in kept:
                    kept.append(kind)
                    continue
                try:
                    _csv_convert(column, kind)
                except pa.ArrowInvalid:
                    continue
                kept.append(kind)
            standing[i] = kept
        if not any(standing):
            break
    return [kinds[0] if kinds else None for kinds in standing]


def _csv_convert(column: pa.Array, kind: pa.DataType) -> pa.Array:
    """The text of `column` as `kind` once arrow's spellings of null are null and the padding is trimmed; ArrowInvalid when a value is not one."""
    values = pc.utf8_trim_whitespace(pc.if_else(pc.is_in(column, _CSV_NULLS), None, column))
    if kind == pa.null():
        bad = pc.is_valid(values)
    elif kind == pa.bool_():
        bad = pc.and_(pc.is_valid(values), pc.invert(pc.is_in(values, pa.concat_arrays([_CSV_TRUE, _CSV_FALSE]))))
    elif kind in (pa.int64(), pa.float64()):
        # No leading zero, as a zip code or an account number is text and a column's type is sticky; digits only, as arrow would read 0x10 as 16.
        bad = pc.match_substring_regex(values, "^-?0[0-9]")
        digits = pc.match_substring_regex(values, "^-?[0-9]+$")
        # Digits that int64 cannot hold, or that a double cannot hold exactly (a declared `number` is one), are an identifier.
        whole = pc.cast(pc.if_else(digits, values, None), pa.int64())
        bad = pc.or_kleene(bad, pc.or_kleene(pc.greater(whole, 1 << 53), pc.less(whole, -(1 << 53))))
        if kind == pa.int64():
            bad = pc.or_kleene(bad, pc.invert(digits))
    else:
        bad = None
    if bad is not None and pc.any(bad).as_py():
        raise pa.ArrowInvalid(f"a value is not {kind}")
    if kind == pa.float64() and _inexact(values):
        raise pa.ArrowInvalid("a value is a number a double would round")
    if kind == pa.null():
        return pa.nulls(len(column))
    if kind == pa.bool_():
        return pc.if_else(pc.is_valid(values), pc.is_in(values, _CSV_TRUE), None)
    return pc.cast(values, kind)


def _inexact(values: pa.Array) -> bool:
    """Whether a value is a number the child's rule refuses a double (it would round, or overflow): the text then stays text, so the digits arrive as they were written.

    Only a value that is long or has an exponent can be one, so only those are tried one at a time."""
    tried = pc.filter(values, pc.or_kleene(pc.greater(pc.utf8_length(values), EXACT_CHARS), pc.match_substring_regex(values, "[eE]")))
    for text in tried.to_pylist():
        try:
            number_of_text(text)
        except Exception:  # noqa: BLE001 - the child's refusal, and text that is no number at all
            return True
    return False


def _csv_width(path: Path, skip: int, delimiter: str) -> int:
    """The field count of the first row after `skip` lines (the header, or with no header the first data row), from the file's first CSV_PROBE_BYTES.

    Arrow skips physical lines, quoted or blank, and ignores empty ones after that; so does this. A first row that may run past the probe cannot be counted.
    """
    with open(path, "rb") as handle:
        head = handle.read(CSV_PROBE_BYTES)
        truncated = bool(handle.read(1))
    lines = io.StringIO(head.decode("utf-8-sig", errors="replace"), newline="")
    for _ in range(skip):
        if not lines.readline():
            break
    # The probe is already bounded, so a field may be as long as it; the stdlib default of 128 KiB would hide the width of a row behind a long cell.
    # The limit is process-global and only ever raised, never restored.
    csv.field_size_limit(max(csv.field_size_limit(), CSV_PROBE_BYTES))
    rows = list(itertools.islice((row for row in csv.reader(lines, delimiter=delimiter) if row), 2))
    if not rows or (truncated and len(rows) < 2):
        raise StreamFailure("SOURCE_UNREADABLE")
    return len(rows[0])


def _parquet(path: Path, _options: dict[str, Any], limits: Limits) -> Iterator[pa.RecordBatch]:
    if _footer_bytes(path) > PARQUET_FOOTER_MAX_BYTES:
        raise StreamFailure("stream-too-large")
    file = pq.ParquetFile(path)
    # Top-level fields, as the sink counts them: a nested column is one JSON column, not its leaves.
    if len(file.schema_arrow) > limits.maxColumns:
        raise StreamFailure("stream-too-large")
    pending: list[pa.RecordBatch] = []
    size = rows = 0
    for raw in file.iter_batches(batch_size=PARQUET_DECODE_ROWS, use_threads=False):
        for batch in _nested_to_json(_seconds(dense(raw))):
            pending.append(batch)
            size, rows = size + batch.nbytes, rows + batch.num_rows
            if size >= BATCH_BYTES or rows >= BATCH_ROWS:
                yield pa.concat_batches(pending)
                pending, size, rows = [], 0, 0
    if pending:
        yield pa.concat_batches(pending)


def _seconds_of(ticks: int, exponent: int, name: str) -> float:
    """`ticks / 10**exponent` seconds, refused unless the double's shortest decimal is the duration in the file; `repr` is a function of the double, so no two accepted values share one."""
    seconds = ticks / 10**exponent
    if abs(ticks) >= _EXACT_TICKS and Decimal(repr(seconds)) != Decimal(ticks).scaleb(-exponent):
        raise StreamFailure(
            "SOURCE_UNREADABLE",
            f"column {name!r} holds a duration that a double of seconds cannot hold exactly",
            "store the column in the file as text, or as a whole number of seconds, milliseconds or microseconds",
        )
    return seconds


def _seconds(batch: pa.RecordBatch) -> pa.RecordBatch:
    """The batch with each duration column as float64 seconds, a value a double cannot hold exactly refused."""
    columns = []
    for name, column in zip(batch.schema.names, batch.columns, strict=True):
        if pa.types.is_duration(column.type):
            ticks, exponent = column.cast(pa.int64()), _EXPONENT[column.type.unit]
            span = pc.min_max(ticks).as_py()
            if span["min"] is None or max(-span["min"], span["max"]) < _EXACT_TICKS:
                column = pc.divide(ticks.cast(pa.float64()), float(10**exponent))
            else:
                column = pa.array([None if n is None else _seconds_of(n, exponent, name) for n in ticks.to_pylist()], pa.float64())
        columns.append(column)
    return pa.RecordBatch.from_arrays(columns, names=batch.schema.names)


def _footer_bytes(path: Path) -> int:
    """The footer's length from the file's last eight bytes (its length, then PAR1); 0 when they are not that."""
    with open(path, "rb") as handle:
        handle.seek(0, io.SEEK_END)
        if handle.tell() < 12:
            return 0
        handle.seek(-8, io.SEEK_END)
        tail = handle.read(8)
    return int.from_bytes(tail[:4], "little") if tail[4:] == b"PAR1" else 0


def _nested_to_json(batch: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    """The batch with each struct, list and map column as JSON text typed json, in slices whose nested columns are at most NESTED_SLICE_BYTES of arrow, or one row of at most MAX_OBJECT_BYTES."""
    nested = [column for column in batch.columns if pa.types.is_nested(column.type)]
    size = sum(column.nbytes for column in nested)
    if not nested:
        yield batch
    elif size > NESTED_SLICE_BYTES and batch.num_rows > 1:
        half = batch.num_rows // 2
        yield from _nested_to_json(batch.slice(0, half))
        yield from _nested_to_json(batch.slice(half))
    elif size > MAX_OBJECT_BYTES:
        raise StreamFailure("stream-too-large")
    else:
        columns = [json_text(c.to_pylist(), map_type=pa.types.is_map(c.type)) if pa.types.is_nested(c.type) else c for c in batch.columns]
        yield pa.RecordBatch.from_arrays(columns, names=batch.schema.names)


def _json(path: Path, _options: dict[str, Any], limits: Limits) -> Iterator[pa.RecordBatch]:
    with open(path, "rb") as probe:
        head = probe.read(DOWNLOAD_CHUNK).removeprefix(codecs.BOM_UTF8).lstrip()
        while not head and (chunk := probe.read(DOWNLOAD_CHUNK)):
            head = chunk.lstrip()
    read = _array_rows if head.startswith(b"[") else _ndjson_rows
    yield from _row_batches(lambda: read(path), limits.maxColumns)


def _exact_float(text: str) -> float | str:
    """A JSON number that has a fraction or an exponent: a double when it prints back as written, else its own text, which types its key text and so keeps its digits as written."""
    if len(text) <= EXACT_CHARS and "e" not in text and "E" not in text:
        return float(text)
    try:
        return number_of_text(text)
    except Exception:  # noqa: BLE001 - the child's refusal: a double would round or overflow
        return text


def _ndjson_rows(path: Path) -> Iterator[tuple[dict[str, Any], int]]:
    """The objects of a newline-delimited JSON file with their sizes, one per line; a line is read only up to MAX_OBJECT_BYTES."""
    with open(path, "rb") as handle:
        while line := handle.readline(MAX_OBJECT_BYTES + 1):
            if len(line) > MAX_OBJECT_BYTES:
                raise StreamFailure("stream-too-large")
            if not line.strip():
                continue
            row = json.loads(line, parse_float=_exact_float)
            if not isinstance(row, dict):
                raise ValueError("a line is not an object")
            yield row, len(line)


def _array_rows(path: Path) -> Iterator[tuple[dict[str, Any], int]]:
    """The objects of a top-level JSON array with their text sizes, decoded one at a time."""
    decoder = json.JSONDecoder(parse_float=_exact_float)
    buffer, pos, started = "", 0, False
    with open(path, encoding="utf-8-sig") as handle:

        def more() -> bool:
            nonlocal buffer, pos
            pending = len(buffer) - pos
            # A read as large as what is pending keeps an object that spans many chunks from being re-parsed per chunk,
            # and the room left keeps the buffer within one value and a chunk, so a value cannot decode from twice its cap.
            chunk = handle.read(min(max(DOWNLOAD_CHUNK, pending), MAX_OBJECT_BYTES + DOWNLOAD_CHUNK - pending))
            buffer, pos = buffer[pos:] + chunk, 0
            return bool(chunk)

        # What the grammar allows next: a value or `]` after `[`, a `,` or `]` after a value, a value after `,`.
        expect = "first"
        while True:
            while pos < len(buffer) and buffer[pos] in " \t\r\n":
                pos += 1
            if pos >= len(buffer):
                if not more():
                    raise ValueError("the array is not closed")
                continue
            if not started:
                if buffer[pos] != "[":
                    raise ValueError("not an array")
                started, pos = True, pos + 1
                continue
            if buffer[pos] == "]":
                if expect == "value":
                    raise ValueError("the array ends in a comma")
                pos += 1
                break
            if expect == "comma":
                if buffer[pos] != ",":
                    raise ValueError("the array's values are not separated by commas")
                expect, pos = "value", pos + 1
                continue
            try:
                row, end = decoder.raw_decode(buffer, pos)
            except json.JSONDecodeError as error:
                # A value cut off by the end of a full buffer is too large; a syntax error before that, or a file that ends first, is malformed.
                cut_off = error.msg.startswith("Unterminated string") or error.pos >= len(buffer) - 8
                if len(buffer) - pos >= MAX_OBJECT_BYTES + DOWNLOAD_CHUNK and cut_off:
                    raise StreamFailure("stream-too-large") from None
                if not more():
                    raise
                continue
            if not isinstance(row, dict):
                raise ValueError("the array holds a value that is not an object")
            if end - pos > MAX_OBJECT_BYTES:
                raise StreamFailure("stream-too-large")
            yield row, end - pos
            expect, pos = "comma", end
        # Nothing but whitespace may follow the array.
        while True:
            while pos < len(buffer) and buffer[pos] in " \t\r\n":
                pos += 1
            if pos < len(buffer):
                raise ValueError("the array is followed by more than whitespace")
            if not more():
                return


# A datetime's kind is whether it has a zone, as a zoned and a naive timestamp never share a column.
_NAIVE, _AWARE = "naive datetime", "zoned datetime"
_TIMESTAMP = pa.timestamp("us")
# A column of timedeltas is typed a duration, and staged as float64 seconds.
_DURATION = pa.duration("us")
# The type of a column from the set of kinds of value it holds, whatever order they came in; a set not named here is text.
_KINDS_TYPES = {
    frozenset({bool}): pa.bool_(),
    frozenset({int}): pa.int64(),
    frozenset({float}): pa.float64(),
    frozenset({int, float}): pa.float64(),
    frozenset({date}): pa.date32(),
    frozenset({_NAIVE}): _TIMESTAMP,
    frozenset({date, _NAIVE}): _TIMESTAMP,
    frozenset({_AWARE}): pa.timestamp("us", "UTC"),
    frozenset({time}): pa.time64("us"),
    frozenset({timedelta}): _DURATION,
    frozenset({str}): pa.string(),
}


def _key_types(rows: Iterable[tuple[dict[str, Any], int]], max_columns: int) -> dict[str, pa.DataType]:
    """Each key's type over every row, as `_csv_types` does for a csv, from the kinds of value the key holds and the range of its ints."""
    kinds: dict[str, set[Any]] = {}
    ints: dict[str, tuple[int, int]] = {}
    for row, _ in rows:
        for key, value in row.items():
            held = kinds.get(key)
            if held is None:
                if len(kinds) >= max_columns:
                    raise StreamFailure("stream-too-large")
                held = kinds[key] = set()
            if value is None:
                continue
            kind = type(value)
            if isinstance(value, datetime):
                kind = _AWARE if value.tzinfo is not None else _NAIVE
            elif kind is int:
                low, high = ints.get(key, (value, value))
                ints[key] = (min(low, value), max(high, value))
            held.add(kind)
    return {key: _key_type(held, *ints.get(key, (0, 0))) for key, held in kinds.items()}


def _key_type(kinds: set[Any], low: int, high: int) -> pa.DataType:
    """The type of a key from the kinds of value it holds: null for none, JSON for a nested value, and text for a set of kinds no one type holds."""
    if not kinds:
        return pa.null()
    if dict in kinds or list in kinds:
        return pa.json_()
    # As the csv reader does: an int a double cannot hold exactly (a declared `number` is one) is an identifier.
    if int in kinds and max(-low, high) > 1 << 53:
        return pa.string()
    return _KINDS_TYPES.get(frozenset(kinds), pa.string())


def _column(values: list[Any], kind: pa.DataType, name: str = "") -> pa.Array:
    """The values as `kind`; a value that is not one raises, since the file was walked for the kind."""
    if kind == pa.json_():
        return json_text(values)
    if kind == pa.string():
        return pa.array([None if v is None else str(v) for v in values], type=pa.string())
    if kind == _TIMESTAMP:
        values = [datetime.combine(v, time()) if type(v) is date else v for v in values]
    if kind == _DURATION:
        micros = ((v.days * 86400 + v.seconds) * 10**6 + v.microseconds if v is not None else None for v in values)
        return pa.array([None if n is None else _seconds_of(n, 6, name) for n in micros], pa.float64())
    return pa.array(values, type=kind)


def _row_batches(rows: Callable[[], Iterable[tuple[dict[str, Any], int]]], max_columns: int) -> Iterator[pa.RecordBatch]:
    """Batches of up to BATCH_ROWS rows or BATCH_BYTES of their sizes, each key typed over the whole file.

    `rows` is read twice, once to type the keys and check their count and once to build, so a row late in the file cannot change a column's type.
    """
    types = _key_types(rows(), max_columns)
    chunk: list[dict[str, Any]] = []
    size = 0
    named: dict[str, str] = {}
    for row, nbytes in rows():
        chunk.append(row)
        size += nbytes
        if len(chunk) >= BATCH_ROWS or size >= BATCH_BYTES:
            yield _batch(chunk, named, types)
            chunk, size = [], 0
    if chunk:
        yield _batch(chunk, named, types)


def _batch(rows: list[dict[str, Any]], named: dict[str, str], types: dict[str, pa.DataType]) -> pa.RecordBatch:
    keys = list(dict.fromkeys(key for row in rows for key in row))
    return pa.RecordBatch.from_arrays([_column([row.get(key) for row in rows], types[key], key) for key in keys], names=_names(keys, named))


def _xlsx(path: Path, options: dict[str, Any], limits: Limits) -> Iterator[pa.RecordBatch]:
    import openpyxl
    from openpyxl.xml.constants import ARC_STYLE

    # openpyxl parses with defusedxml when it is installed; without it the workbook's XML is not hardened.
    if not openpyxl.DEFUSEDXML:
        raise StreamFailure("SOURCE_UNREADABLE")
    with zipfile.ZipFile(path) as archive:
        members = archive.infolist()
        if sum(member.file_size for member in members) > limits.urlMaxBytes:
            raise StreamFailure("stream-too-large")
        whole = _shared_strings_parts(archive) | {ARC_STYLE}
        if any(member.file_size > XLSX_PART_MAX_BYTES for member in members if member.filename in whole):
            raise StreamFailure("stream-too-large")
    yield from _row_batches(lambda: _xlsx_rows(path, options), limits.maxColumns)


def _xlsx_rows(path: Path, options: dict[str, Any]) -> Iterator[tuple[dict[str, Any], int]]:
    """The sheet's rows keyed by column name with their sizes; opened afresh by each caller, since a read-only workbook streams its sheet once."""
    import openpyxl

    # A handle, not the path: openpyxl refuses a file name without an xlsx extension, and the download has none.
    with open(path, "rb") as handle:
        workbook = openpyxl.load_workbook(handle, read_only=True, data_only=True, keep_links=False)
        try:
            sheet = workbook[options["sheet"]] if "sheet" in options else workbook.worksheets[0]
            # A stated <dimension> is untrusted: a stale one cuts data and a huge one widens every row.
            sheet.reset_dimensions()
            rows = _bounded_rows(sheet.iter_rows(values_only=True))
            for _ in range(options.get("skip", 0)):
                if next(rows, None) is None:
                    break
            # openpyxl yields `()` for a row number the sheet skips and Nones for styled empty cells; neither is the header nor data.
            rows = (row for row in rows if row.count(None) != len(row))
            first = next(rows, None)
            if first is None:
                raise ValueError("the sheet has no rows")
            has_header = options.get("header", True)
            header = list(first) if has_header else []
            names = _names(header)
            if not has_header:
                rows = _chain(first, rows)
            for row in rows:
                past = row[len(names) :]
                if past.count(None) != len(past):
                    # A value past the header (a blank header cell) is named by position, never dropped; a styled blank reads as None and is not one.
                    width = len(row) - next(i for i, cell in enumerate(reversed(row)) if cell is not None)
                    names = _names(header + [None] * (width - len(header)))
                yield dict(zip(names, row, strict=False)), _cells_bytes(row)
        finally:
            workbook.close()


def _bounded_rows(rows: Iterator[tuple[Any, ...]]) -> Iterator[tuple[Any, ...]]:
    """The rows, refused past Excel's row limit (a sparse `<row r>` cannot make the read run for hours) and past a cell budget (openpyxl pads each row to its widest cell)."""
    cells = 0
    for count, row in enumerate(rows, 1):
        if count > XLSX_MAX_ROWS:
            raise StreamFailure("SOURCE_UNREADABLE")
        cells += len(row)
        if cells > XLSX_MAX_CELLS:
            raise StreamFailure("stream-too-large")
        yield row


def _shared_strings_parts(archive: zipfile.ZipFile) -> set[str]:
    """The members any Override of `[Content_Types].xml` types as shared strings, which is how openpyxl finds the part (it takes the first), keyed as it keys them."""
    try:
        info = archive.getinfo("[Content_Types].xml")
    except KeyError:
        return set()
    if info.file_size > XLSX_CONTENT_TYPES_MAX_BYTES:
        raise StreamFailure("stream-too-large")
    try:
        root = defused_xml.fromstring(archive.read(info))
    except (defused_xml.ParseError, DefusedXmlException):
        raise StreamFailure("SOURCE_UNREADABLE") from None
    return {
        element.get("PartName", "")[1:]
        for element in root
        if element.tag.rpartition("}")[2] == "Override" and element.get("ContentType") == SHARED_STRINGS_CONTENT_TYPE
    }


def _cells_bytes(row: tuple[Any, ...]) -> int:
    return sum(len(cell) if isinstance(cell, str) else 8 for cell in row)


def _chain(first: tuple[Any, ...], rest: Iterator[tuple[Any, ...]]) -> Iterator[tuple[Any, ...]]:
    yield first
    yield from rest


def _names(header: Iterable[Any], assigned: dict[str, str] | None = None) -> list[str]:
    """Column names from a header row: a blank becomes column_N and a repeat, as dlt normalises names, gets a suffix.

    `assigned` maps a raw key to its name across calls, for a source that names by key (a JSON array's objects) and
    must give one key one name in every batch; a header row, whose raw names may repeat, names by position.
    """
    keyed = assigned is not None
    assigned = assigned if assigned is not None else {}
    taken = {_NAMING.normalize_path(name) for name in assigned.values()}
    names: list[str] = []
    for i, cell in enumerate(header):
        raw = "" if cell is None else str(cell)
        if keyed and raw in assigned:
            names.append(assigned[raw])
            continue
        name = raw.strip() or f"column_{i}"
        while (normal := _NAMING.normalize_path(name)) in taken:
            name = f"{name}_{i}"
        taken.add(normal)
        names.append(name)
        if keyed:
            assigned[raw] = name
    return names


_READERS = {"csv": _csv, "parquet": _parquet, "xlsx": _xlsx, "json": _json}


@dlt.source(name="url")
def url(
    url: str = dlt.config.value,  # noqa: A002
    format: str = dlt.config.value,  # noqa: A002
    options: Optional[dict[str, Any]] = None,
) -> Any:
    settings = {"url": url, "format": format, "options": options}
    check(settings)

    @dlt.resource(name="file", write_disposition="replace")
    def file() -> Iterator[pa.RecordBatch]:
        yield from pull(settings)

    return file
