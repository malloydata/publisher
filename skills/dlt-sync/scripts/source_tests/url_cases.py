"""The url source: what it will fetch, what it will read, and the caps on both."""
from __future__ import annotations

import gzip
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import zipfile
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from time import monotonic

import openpyxl
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests
from openpyxl.worksheet._read_only import ReadOnlyWorksheet

import dlt_sync
import dlt_sync_support
from dlt_builtin_testing import SCRIPTS, Support, builtin, parametrize
from source_mocks.served import Dripping, Held, Served, Stalled

url = builtin("url")
Limits, Refusal = url.Limits, dlt_sync_support.Refusal
LIMITS = Limits(maxColumns=300, urlMaxBytes=10_000_000)


# Run in a fresh process, since it lowers the address-space limit: a file that decodes past the bound fails stream-too-large, and the limit is put back.
BOUND_SCRIPT = """
import resource, shutil, sys
sys.path.insert(0, sys.argv[1])
import pyarrow as pa
import pyarrow.parquet as pq
from dlt_builtin_testing import builtin
from dlt_sync_support import PullRequest, Refusal

url = builtin("url")
big = pa.array(["x" * (100 << 20)])
pq.write_table(pa.table({name: big for name in "abcd"}), "big.parquet", compression="zstd")
del big
before = resource.getrlimit(resource.RLIMIT_AS)
url.MEMORY_BYTES = 150 << 20  # what a read may add to the process's virtual size
url.download = lambda target, dest, max_bytes, session=None, params=None: shutil.copy("big.parquet", dest)
try:
    list(url.pull(PullRequest({"url": "https://example.test/x", "format": "parquet"}, {}, None), url.Limits(urlMaxBytes=1 << 30)))
except Refusal as failure:
    assert failure.code == "stream-too-large", failure.code
else:
    raise SystemExit("400 MiB of decoded strings fit under a bound 150 MiB over the process")
assert resource.getrlimit(resource.RLIMIT_AS) == before, "the limit was not put back"
print("bounded")
"""


# On a many-core host Arrow's pools, each thread with its stack and malloc arena, have reserved gigabytes of address space by the time a url
# stream starts: the bound is the headroom over that, and the file is read on one thread, so a benign file reads and the limit is put back.
THREADS_SCRIPT = """
import mmap, resource, shutil, sys
sys.path.insert(0, sys.argv[1])
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from dlt_builtin_testing import builtin
from dlt_sync_support import PullRequest

url = builtin("url")
assert pa.cpu_count() == 64, pa.cpu_count()
pq.write_table(pa.table({f"c{i}": pa.array(range(200_000), pa.int64()) for i in range(20)}), "wide.parquet")
pacsv.write_csv(pa.table({"id": pa.array(range(200_000)), "name": pa.array(["row %d" % i for i in range(200_000)])}), "rows.csv")
def vm():
    return int([line for line in open("/proc/self/status") if line.startswith("VmSize:")][0].split()[1]) * 1024


cold = sys.argv[2] == "cold"
if not cold:
    pq.read_table("wide.parquet", use_threads=True)
    pacsv.read_csv("rows.csv")
    held = mmap.mmap(-1, 2 << 30)  # address space the pools' stacks and arenas hold on a bigger host than this one, with nothing resident
before = resource.getrlimit(resource.RLIMIT_AS)
size = vm()
for fmt, name in (("parquet", "wide.parquet"), ("csv", "rows.csv")):
    url.download = lambda target, dest, max_bytes, session=None, params=None, name=name: shutil.copy(name, dest)
    rows = sum(batch.num_rows for batch in url.pull(PullRequest({"url": "https://example.test/x", "format": fmt}, {}, None)))
    assert rows == 200_000, rows
assert resource.getrlimit(resource.RLIMIT_AS) == before, "the limit was not put back"
# Cold, nothing has started Arrow's pools: a threaded read would spin up 64 threads, each with a stack and an arena (about 3 GiB here), a single-threaded one adds about 150 MiB.
assert not cold or vm() - size < 1 << 30, f"the reads grew the virtual size by {(vm() - size) >> 20} MiB"
print("read", size >> 20)
"""


def tmp_script(directory: Path, text: str = BOUND_SCRIPT) -> Path:
    script = directory / "bound.py"
    script.write_text(text)
    return script


def _settings(**overrides) -> dict:
    return {"url": "https://example.test/data", "format": "csv", **overrides}


def _request(settings: dict) -> dlt_sync_support.PullRequest:
    return dlt_sync_support.PullRequest(settings, {}, None)


def _check(settings: dict) -> None:
    """The settings against the source's manifest, as a run checks them before it reads anything."""
    dlt_sync.check_manifest(url.MANIFEST, settings, {})


class _Reply:
    def __init__(self, status: int = 200, headers: dict | None = None, chunks: list[bytes] | None = None, unread: bool = False):
        self.status_code = status
        self.headers = headers or {}
        self._chunks = chunks or []
        self._unread = unread
        self.is_redirect = status in (301, 302, 303, 307, 308)
        self.raw = type("Raw", (), {"tell": lambda _s: sum(map(len, self._chunks))})()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def iter_content(self, _size):
        if self._unread:
            raise AssertionError("the body was read")
        yield from self._chunks


class _Session:
    """The three calls `download` makes to send a request through the adapter, answering each with the next reply."""

    def __init__(self, *replies: _Reply):
        self.replies, self.urls = list(replies), []
        self.cookies = requests.cookies.RequestsCookieJar()

    def prepare_request(self, request):
        return request

    def merge_environment_settings(self, *_):
        return {}

    def get_adapter(self, _target):
        return self

    def send(self, prepared, **_):
        self.urls.append(prepared.url)
        return self.replies.pop(0)


def _read(path: Path, fmt: str, limits: Limits = LIMITS, **options) -> pa.Table:
    return pa.Table.from_batches(list(url.batches(path, {"format": fmt, "options": options}, limits)))


def _named_file(directory: Path, fmt: str, names: list[str]) -> Path:
    """A one-row file of the format whose fields are `names` as written, each holding its position."""
    path, row = directory / f"named.{fmt}", list(range(len(names)))
    if fmt == "csv":
        path.write_text(f"{','.join(names)}\n{','.join(map(str, row))}\n")
    elif fmt == "parquet":
        pq.write_table(pa.Table.from_arrays([pa.array([value]) for value in row], names=names), path)
    elif fmt == "xlsx":
        _workbook(path, [names, row])
    else:
        fields = dict(zip(names, row, strict=True))
        path.write_text(json.dumps([fields] if fmt == "array" else fields))
    return path


def _csv_column(first: str, rest: str, bom: bool = False) -> bytes:
    """A csv of `id` and `v` whose `v` is `first` for 600 rows, past the shrunk read block, and then each of `rest` (split on `|`)."""
    rows = "".join(f"{i},{first}\n" for i in range(600)) + "".join(f"{600 + i},{value}\n" for i, value in enumerate(rest.split("|")))
    return (b"\xef\xbb\xbf" if bom else b"") + b"id,v\n" + rows.encode()


# (what v is for the first block, what it is after the block, the type v has for the whole file, v's values after the block)
CSV_TYPE_CASES = {
    "int then float": ("7", "1.5", pa.float64(), [1.5]),
    "int then text": ("7", "A1", pa.string(), ["A1"]),
    "null then int": ("", "7", pa.int64(), [7]),
    "null then text": ("", "x", pa.string(), ["x"]),
    "leading zero": ("007", "8", pa.string(), ["8"]),
    "hex": ("0x10", "8", pa.string(), ["8"]),
    "padded int": (" 5", "6", pa.int64(), [6]),
    "padded text": (" x ", "y", pa.string(), ["y"]),
    "int past int64": ("7", "99999999999999999999", pa.string(), ["99999999999999999999"]),
    "float past int64": ("7.5", "99999999999999999999.5", pa.string(), ["99999999999999999999.5"]),
    "a fraction of more digits than a double keeps": ("7.5", "0.1000000000000000055511151231257827", pa.string(), ["0.1000000000000000055511151231257827"]),
    "a fraction a double prints back whole": ("7.5", "0.30000000000000004", pa.float64(), [0.30000000000000004]),
    "a long fraction with a zero that a double drops": ("7.5", "1.5000000000000000", pa.float64(), [1.5]),
    "an exponent past a double": ("7.5", "1e400", pa.string(), ["1e400"]),
    "float then an int a float cannot hold": ("7.5", "9007199254740993", pa.string(), ["9007199254740993"]),
    "float then an int a float can hold": ("7.5", "-9007199254740992", pa.float64(), [-9007199254740992.0]),
    "an int a float cannot hold": ("7", "9007199254740993", pa.string(), ["9007199254740993"]),
    "a negative int a float cannot hold": ("7", "-9007199254740993", pa.string(), ["-9007199254740993"]),
    "an int a float can hold": ("7", "9007199254740992", pa.int64(), [9007199254740992]),
    # The fraction comes a block after the last large int, so no block holds both.
    "an int a float cannot hold, then a float blocks later": ("9007199254740993", "1|" * 400 + "1.5", pa.string(), ["1"] * 400 + ["1.5"]),
    "an int a float can hold, then a float blocks later": ("9007199254740992", "1|" * 400 + "1.5", pa.float64(), [1.0] * 400 + [1.5]),
    "bool": ("true", "false|TRUE", pa.bool_(), [False, True]),
    "zero one": ("0", "1", pa.int64(), [1]),
    "one then true": ("1", "true", pa.bool_(), [True]),
    "date": ("2024-01-31", "2024-02-01", pa.date32(), None),
    "naive timestamp": ("2024-01-31 12:00:00", "2024-02-01T01:02:03", pa.timestamp("us"), None),
    "year 9999": ("9999-12-31 00:00:00", "1500-01-01 00:00:00", pa.timestamp("us"), None),
    "zoned timestamp": ("2024-01-31T12:00:00Z", "2024-02-01T01:02:03+01:00", pa.timestamp("us", "UTC"), None),
    "naive then zoned": ("2024-01-31 12:00:00", "2024-02-01T01:02:03Z", pa.string(), ["2024-02-01T01:02:03Z"]),
    "date then timestamp": ("2024-01-31", "2024-02-01 12:00:00", pa.timestamp("us"), None),
}


# Each is a duration in the unit's ticks. It converts when the double's shortest decimal is the value in the file, `Decimal(repr(n / 10**k)) == Decimal(n).scaleb(-k)`.
DURATION_EXPONENTS = {"s": 0, "ms": 3, "us": 6, "ns": 9}
DURATIONS_THAT_CONVERT = [
    ("ns", 1_892_160_000_123_456_000),  # 60 years, in whole microseconds
    ("ns", 6_307_200_000_000_000_000),  # 200 years, in whole seconds
    ("ns", 2_592_000_000_000_001),  # 30 days and a nanosecond
    ("ns", -1_892_160_000_123_456_000),
]
DURATIONS_THAT_ARE_REFUSED = [
    ("ns", 17_280_000_000_000_001),  # 200 days and a nanosecond: the double is 17280000.0
    ("s", 2**53 + 1),
]


def _workbook(path: Path, rows: list[list], sheets: dict[str, list[list]] | None = None) -> None:
    book = openpyxl.Workbook()
    book.active.title = "First"
    for row in rows:
        book.active.append(row)
    for name, content in (sheets or {}).items():
        sheet = book.create_sheet(name)
        for row in content:
            sheet.append(row)
    book.save(path)


def _refuse(*_a, **_k):
    raise AssertionError("the file was read past its width check")


JSON_LIMITS = Limits(maxColumns=300, urlMaxBytes=100_000_000)


def _small_value_cap(monkeypatch) -> None:
    monkeypatch.setattr(url, "MAX_OBJECT_BYTES", 1 << 20)
    monkeypatch.setattr(url, "DOWNLOAD_CHUNK", 1 << 18)


def _shared_strings_workbook(path: Path, strings: int, size: int, part: str = "xl/sharedStrings.xml", extra: str = "", sheet_xml: str | None = None) -> None:
    """A workbook whose shared strings part, named `part`, holds `strings` entries of `size` characters, written without openpyxl; `sheet_xml` replaces the worksheet's content."""
    sheet = "".join(f'<row r="{i + 1}"><c r="A{i + 1}" t="s"><v>{i}</v></c></row>' for i in range(strings))
    shared = "".join(f"<si><t>{'s' * size}</t></si>" for _ in range(strings))
    ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rels = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    pkg = "http://schemas.openxmlformats.org/package/2006/relationships"
    ct = "application/vnd.openxmlformats-officedocument.spreadsheetml"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(
            "[Content_Types].xml",
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            f'<Override PartName="/xl/workbook.xml" ContentType="{ct}.sheet.main+xml"/>'
            f'<Override PartName="/xl/worksheets/sheet1.xml" ContentType="{ct}.worksheet+xml"/>'
            f'<Override PartName="/{part}" ContentType="{ct}.sharedStrings+xml"/>'
            f"{extra}</Types>",
        )
        z.writestr("_rels/.rels", f'<Relationships xmlns="{pkg}"><Relationship Id="rId1" Type="{rels}/officeDocument" Target="xl/workbook.xml"/></Relationships>')
        z.writestr("xl/workbook.xml", f'<workbook xmlns="{ns}" xmlns:r="{rels}"><sheets><sheet name="S" sheetId="1" r:id="rId1"/></sheets></workbook>')
        z.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<Relationships xmlns="{pkg}"><Relationship Id="rId1" Type="{rels}/worksheet" Target="worksheets/sheet1.xml"/>'
            f'<Relationship Id="rId2" Type="{rels}/sharedStrings" Target="/{part}"/></Relationships>',
        )
        z.writestr(part, f'<sst xmlns="{ns}">{shared}</sst>')
        z.writestr("xl/worksheets/sheet1.xml", f'<worksheet xmlns="{ns}">{sheet_xml or f"<sheetData>{sheet}</sheetData>"}</worksheet>')


def _sheet_workbook(path: Path, rows: str, dimension: str = "") -> None:
    _shared_strings_workbook(path, 0, 0, sheet_xml=f"{dimension}<sheetData>{rows}</sheetData>")


def _cells(row: int, values: list) -> str:
    return f'<row r="{row}">' + "".join(f'<c r="{chr(65 + i)}{row}"><v>{v}</v></c>' for i, v in enumerate(values)) + "</row>"


def _fail_if_rows_pass(monkeypatch, limit: int) -> None:
    """Makes a read that outruns its bound fail, rather than hang: openpyxl's row iterator raises after `limit` rows."""
    real_iter_rows = ReadOnlyWorksheet.iter_rows

    def spied(self, *args, **kwargs):
        for count, row in enumerate(real_iter_rows(self, *args, **kwargs), 1):
            if count > limit:
                raise AssertionError("the read was not bounded")
            yield row

    monkeypatch.setattr(ReadOnlyWorksheet, "iter_rows", spied)


WIDE = ",".join(f"k{i}" for i in range(301))
WIDE_ROW = ",".join("1" for _ in range(301))


def _after_the_first_batch(tmp_path, monkeypatch, shape: str, rows: list[dict]) -> Path:
    """A json file of `rows`, written as `shape`, read in batches of ten so every row from the eleventh on arrives after the first batch is typed."""
    monkeypatch.setattr(url, "BATCH_ROWS", 10)
    path = tmp_path / "f.json"
    path.write_text(json.dumps(rows) if shape == "array" else "".join(json.dumps(r) + "\n" for r in rows))
    return path


_EARLY = [{"v": i} for i in range(10)]


_NOON = datetime(2024, 1, 2, 12, 30)
_ZONED = datetime(2024, 1, 2, 12, 30, tzinfo=UTC)
TYPE_MIXES = [
    ([True, 1.5], pa.string()),
    ([True, 1], pa.string()),
    ([1, 2.5], pa.float64()),
    ([1, 2], pa.int64()),
    ([2**70, 1], pa.string()),
    ([1, 2.5, 2**70], pa.string()),
    ([1.5, 2**53 + 1, 3], pa.string()),
    ([1.5, -(2**53) - 1], pa.string()),
    ([1.5, 2**53, -(2**53)], pa.float64()),
    ([2**53 + 1, 3], pa.string()),
    ([-(2**53) - 1, 3], pa.string()),
    ([2**63 - 1], pa.string()),
    ([2**53, -(2**53)], pa.int64()),
    ([date(2024, 1, 2), _NOON], pa.timestamp("us")),
    ([date(2024, 1, 2)], pa.date32()),
    ([_NOON, _NOON], pa.timestamp("us")),
    ([_ZONED, datetime(2024, 1, 2, 5, tzinfo=timezone(timedelta(hours=1)))], pa.timestamp("us", "UTC")),
    ([_NOON, _ZONED], pa.string()),
    ([date(2024, 1, 2), _ZONED], pa.string()),
    ([time(1, 2)], pa.time64("us")),
    ([time(1, 2), _NOON], pa.string()),
    ([timedelta(1)], pa.duration("us")),
    ([Decimal("1.5"), Decimal("100.123")], pa.string()),
    (["a", 1], pa.string()),
    (["a", {"b": 1}], pa.string()),
    ([{"b": 1}, [1]], pa.json_()),
    ([None, None], pa.null()),
]


def _text(table: pa.Table, name: str) -> list:
    return table.column(name).cast(pa.string()).to_pylist()


def _refuse_to_decode(*_a, **_k):
    raise AssertionError("the workbook was decoded")


class UrlSourceTests(Support):
    @parametrize(
        "settings",
        [
            _settings(url="http://example.test/data"),
            _settings(url="ftp://example.test/data"),
            _settings(url="https://example.test/" + "a" * 2100),
            _settings(format="pdf"),
            _settings(options={"header": "yes"}),
            _settings(options={"skip": -1}),
            _settings(options={"unknown": 1}),
            _settings(options=[1]),
            _settings(options="header"),
            _settings(options={"skip": None, "header": "yes"}),
            _settings(options={"skip": True}),
            _settings(options={"skip": False}),
            _settings(options={"delimiter": ""}),
            _settings(options={"delimiter": ";;"}),
            _settings(options={"delimiter": "\u00e9"}),
            _settings(options={"sheet": ""}),
            _settings(params={"page": 1}),
            _settings(params=["page"]),
        ],
    )
    def test_settings_that_are_not_a_public_https_file_in_a_known_format_are_refused(self, settings):
        with self.assertRaises(Refusal):
            _check(settings)

    @parametrize("options", [False, [], 0])
    def test_options_that_are_not_an_object_are_refused_whatever_their_truth(self, options):
        with self.assertRaises(Refusal):
            _check(_settings(options=options))

    def test_absent_or_null_options_are_the_defaults(self):
        _check(_settings(options=None))
        _check(_settings(options=""))
        _check(_settings())

    def test_a_null_option_is_unset_not_malformed(self):
        _check(_settings(options={"header": True, "skip": None}))

    def test_any_ascii_delimiter_but_nul_cr_lf_and_the_quote_is_taken_and_a_sheet_need_only_be_non_blank(self):
        for delimiter in ("\t", "\x01", "\x1f", "\x7f"):
            _check(_settings(options={"delimiter": delimiter}))
        for delimiter in ("\x00", "\r", "\n", '"'):
            with self.assertRaises(Refusal):
                _check(_settings(options={"delimiter": delimiter}))
        _check(_settings(options={"sheet": "a\nb"}))

    def test_a_csv_read_with_null_options_reads_as_the_defaults(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("id,name\n1,a\n")
        table = pa.Table.from_batches(list(url.batches(path, {"format": "csv", "options": {"skip": None, "header": None}}, LIMITS)))
        self.assertEqual(table.column_names, ["id", "name"])
        self.assertEqual(table.column("id").to_pylist(), [1])

    def test_a_well_formed_setting_is_accepted(self):
        _check(_settings(format="xlsx", options={"sheet": "Data", "skip": 2, "header": False, "delimiter": ";"}, params={"page": "1"}))

    def test_http_is_refused(self):
        with self.assertRaisesRegex(Refusal, "well-formed https"):
            url.check_url("http://example.test/x")

    def test_a_redirect_to_http_is_refused(self):
        tmp_path = self.tmp_path()
        session = _Session(_Reply(302, {"Location": "http://example.test/plain"}))
        with self.assertRaisesRegex(Refusal, "well-formed https") as raised:
            url.download("https://example.test/a", tmp_path / "f", 1000, session)
        self.assertEqual(raised.exception.code, "source-error")
        self.assertEqual(session.urls, ["https://example.test/a"])

    def test_a_relative_redirect_is_followed_and_the_file_is_written(self):
        tmp_path = self.tmp_path()
        session = _Session(_Reply(301, {"Location": "/moved"}), _Reply(200, {}, [b"abc", b"def"]))
        url.download("https://example.test/a", tmp_path / "f", 1000, session)
        self.assertEqual((tmp_path / "f").read_bytes(), b"abcdef")
        self.assertEqual(session.urls[1], "https://example.test/moved")

    def test_a_redirect_loop_ends(self):
        tmp_path = self.tmp_path()
        session = _Session(*[_Reply(302, {"Location": "/again"}) for _ in range(10)])
        with self.assertRaisesRegex(Refusal, "redirects more than 5 times") as raised:
            url.download("https://example.test/a", tmp_path / "f", 1000, session)
        self.assertEqual(raised.exception.code, "source-error")

    @parametrize(
        ("status", "headers", "code"),
        [
            (401, {}, "credential-rejected"),
            (403, {}, "source-inaccessible"),
            (404, {}, "source-inaccessible"),
            (403, {"Retry-After": "60"}, "source-error"),
            (403, {"X-RateLimit-Remaining": "0"}, "source-error"),
            (400, {}, "source-error"),
            (429, {}, "source-error"),
            (503, {}, "source-error"),
        ],
    )
    def test_a_status_maps_to_a_code_of_the_childs_and_is_named(self, status, headers, code):
        with self.assertRaises(Refusal) as raised:
            url.download("https://example.test/a", self.tmp_path() / "f", 1000, _Session(_Reply(status, requests.structures.CaseInsensitiveDict(headers))))
        self.assertEqual((raised.exception.code, str(raised.exception)), (code, f"the source answered {status}, not a 200 with the file"))

    def test_params_go_on_the_first_request_and_never_on_a_redirects(self):
        class Preparing(_Session):
            def prepare_request(self, request):
                return requests.Session().prepare_request(request)

        session = Preparing(_Reply(302, {"Location": "/moved?x=1"}), _Reply(200, {}, [b"a"]))
        url.download("https://example.test/a", self.tmp_path() / "f", 1000, session, params={"page": "1 2"})
        self.assertEqual(session.urls, ["https://example.test/a?page=1+2", "https://example.test/moved?x=1"])

    @parametrize(
        ("target", "content_type", "kind"),
        [
            ("https://example.test/a.CSV", "", "csv"),
            ("https://example.test/a.ndjson", "", "json"),
            ("https://example.test/a.jsonl", "", "json"),
            ("https://example.test/a.parquet?page=1", "text/csv", "parquet"),
            ("https://example.test/a", "Application/JSON; charset=utf-8", "json"),
            ("https://example.test/a.bin", "text/csv", "csv"),
        ],
    )
    def test_the_format_of_a_file_is_its_paths_extension_else_its_content_type(self, target, content_type, kind):
        self.assertEqual(url.file_format(target, content_type), kind)

    def test_a_pull_with_no_format_infers_it_and_one_that_cannot_is_a_source_error(self):
        monkeypatch = self.monkeypatch()
        replies = []

        def download(target, dest, max_bytes, session=None, params=None):
            dest.write_bytes(b"id,name\n1,a\n")
            replies.append(params)
            return "text/csv"

        monkeypatch.setattr(url, "download", download)
        batches = list(url.pull(_request({"url": "https://example.test/data", "params": {"page": "1"}})))
        self.assertEqual(pa.Table.from_batches(batches).column("id").to_pylist(), [1])
        self.assertEqual(replies, [{"page": "1"}])
        monkeypatch.setattr(url, "download", lambda *_, **__: "application/octet-stream")
        with self.assertRaisesRegex(Refusal, "format is not in its url") as raised:
            list(url.pull(_request({"url": "https://example.test/data"})))
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_failed_status_with_a_body_that_never_ends_fails_at_once_and_is_not_retried_or_drained(self):
        held = Held({"/busy": (503, {})})
        self.addCleanup(held.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "check_url", lambda u: u)
        monkeypatch.setattr(url, "TIMEOUT", (5, 5))
        session = url._session()
        session.mount("http://", session.get_adapter("https://example.test/"))  # the retrying adapter, on the plain-http test server
        started = monotonic()
        with self.assertRaisesRegex(Refusal, "answered 503") as raised:
            url.download(f"{held.base}/busy", self.tmp_path() / "f", 1000, session)
        self.assertEqual(raised.exception.code, "source-error")
        self.assertLess(monotonic() - started, 3)

    @parametrize("status", [206, 204, 304])
    def test_a_success_that_is_not_a_200_is_not_the_file_and_nothing_is_read(self, status):
        tmp_path = self.tmp_path()
        with self.assertRaisesRegex(Refusal, "not a 200") as raised:
            url.download("https://example.test/a", tmp_path / "f", 1000, _Session(_Reply(status, {}, [b"a,b\n1,2\n"], unread=True)))
        self.assertEqual(raised.exception.code, "source-error")
        self.assertFalse((tmp_path / "f").exists())

    def test_a_redirect_whose_body_never_ends_is_followed_straight_away_to_the_file(self):
        held = Held({"/moved": (302, {"Location": "/file"})}, b"a,b\n1,2\n")
        self.addCleanup(held.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "check_url", lambda u: u)
        monkeypatch.setattr(url, "TIMEOUT", (5, 5))
        tmp_path = self.tmp_path()
        started = monotonic()
        url.download(f"{held.base}/moved", tmp_path / "f", 1000, requests.Session())
        self.assertEqual((tmp_path / "f").read_bytes(), b"a,b\n1,2\n")
        self.assertLess(monotonic() - started, 3)

    def test_a_cookie_a_redirect_sets_reaches_the_next_hop(self):
        def respond(path, _query, headers):
            if path == "/a":
                return 302, {"Set-Cookie": "k=v; Path=/", "Location": "/b"}, b""
            ok = "k=v" in headers.get("Cookie", "")
            return (200, {}, b"a,b\n1,2\n") if ok else (403, {}, b"no cookie")

        served = Served(respond)
        self.addCleanup(served.stop)
        self.monkeypatch().setattr(url, "check_url", lambda u: u)
        tmp_path = self.tmp_path()
        url.download(f"{served.base}/a", tmp_path / "f", 1000, requests.Session())
        self.assertEqual((tmp_path / "f").read_bytes(), b"a,b\n1,2\n")

    def test_a_declared_length_over_the_cap_is_refused_before_any_byte_is_read(self):
        tmp_path = self.tmp_path()
        with self.assertRaisesRegex(Refusal, "the file is over") as raised:
            url.download("https://example.test/a", tmp_path / "f", 100, _Session(_Reply(200, {"Content-Length": "101"}, [b"x"], unread=True)))
        self.assertEqual(raised.exception.code, "stream-too-large")

    @parametrize("length", ["abc", "-1", "1e3", "12 bytes", "\u0661\u0662", "1_0"])
    def test_a_declared_length_that_is_not_a_count_of_bytes_is_ignored_and_the_byte_count_holds_the_cap(self, length):
        tmp_path = self.tmp_path()
        url.download("https://example.test/a", tmp_path / "f", 100, _Session(_Reply(200, {"Content-Length": length}, [b"x" * 40])))
        self.assertEqual((tmp_path / "f").read_bytes(), b"x" * 40)
        with self.assertRaisesRegex(Refusal, "the file is over") as raised:
            url.download("https://example.test/a", tmp_path / "f", 100, _Session(_Reply(200, {"Content-Length": length}, [b"x" * 60, b"x" * 60])))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_body_that_outgrows_the_cap_without_a_declared_length_is_cut_off(self):
        tmp_path = self.tmp_path()
        chunks = [b"x" * 60, b"x" * 60]
        with self.assertRaisesRegex(Refusal, "the file is over") as raised:
            url.download("https://example.test/a", tmp_path / "f", 100, _Session(_Reply(200, {}, chunks)))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_network_error_is_named_by_its_type_and_not_its_text(self):
        tmp_path = self.tmp_path()
        class Broken(_Session):
            def send(self, *_a, **_k):
                raise requests.ConnectionError("https://example.test/a?token=abc")

        with self.assertRaisesRegex(Refusal, "ConnectionError") as raised:
            url.download("https://example.test/a", tmp_path / "f", 100, Broken())
        self.assertEqual(raised.exception.code, "source-error")
        self.assertNotIn("token", str(raised.exception))
        self.assertIs(raised.exception.__cause__, None)

    def test_a_compressed_body_is_held_to_the_cap_by_its_decoded_size(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        bomb = gzip.compress(b"\0" * 5_000_000)
        served = self.serve(lambda *_: (200, {"Content-Encoding": "gzip"}, bomb))
        monkeypatch.setattr(url, "check_url", lambda u: u)
        self.assertLess(len(bomb), 10_000)
        with self.assertRaisesRegex(Refusal, "the file is over") as raised:
            url.download(f"{served.base}/bomb", tmp_path / "f", 100_000, requests.Session())
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_compressed_body_that_ends_early_is_no_file_but_one_the_next_run_may_read(self):
        body = gzip.compress(b"id,v\n" + b"".join(b"%d,a\n" % i for i in range(5000)))
        served = self.serve(lambda *_: (200, {"Content-Encoding": "gzip"}, body[: len(body) // 2]))
        self.monkeypatch().setattr(url, "check_url", lambda u: u)
        with self.assertRaisesRegex(Refusal, "ChunkedEncodingError") as raised:
            url.download(served.base, self.tmp_path() / "f", 1 << 20)
        self.assertEqual(raised.exception.code, "source-error")

    def test_the_file_imported_without_the_runner_uses_the_support_module_and_never_loads_the_runner(self):
        probe = (
            "import importlib.util, sys\n"
            f"sys.path.insert(0, {str(SCRIPTS)!r})\n"
            f"spec = importlib.util.spec_from_file_location('url_without_the_runner', {str(SCRIPTS / 'sources' / 'url.py')!r})\n"
            "bare = importlib.util.module_from_spec(spec)\n"
            "sys.modules[spec.name] = bare\n"
            "spec.loader.exec_module(bare)\n"
            "bare.dlt_sync_support.staging_check()\n"
            "assert bare.dlt_sync_support.number_of_text('1') == 1.0\n"
            "assert 'dlt_sync' not in sys.modules\n"
        )
        done = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True)
        self.assertEqual((done.returncode, done.stderr), (0, ""))

    def test_a_server_that_stops_answering_fails_the_download_at_the_read_timeout(self):
        tmp_path = self.tmp_path()
        stalled = Stalled()
        self.addCleanup(stalled.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "check_url", lambda u: u)
        monkeypatch.setattr(url, "TIMEOUT", (0.4, 0.4))
        started = monotonic()
        with self.assertRaisesRegex(Refusal, "ReadTimeout") as raised:
            url.download(f"{stalled.base}/a", tmp_path / "f", 1000, requests.Session())
        self.assertEqual(raised.exception.code, "source-error")
        self.assertLess(monotonic() - started, 10)

    def test_a_slow_download_that_keeps_arriving_is_not_cut_off(self):
        tmp_path = self.tmp_path()
        body = b"a,b\n" + b"1,2\n" * 30
        slow = Dripping(body, 0.01, "text/csv")
        self.addCleanup(slow.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "check_url", lambda u: u)
        monkeypatch.setattr(url, "TIMEOUT", (0.5, 0.5))
        started = monotonic()
        url.download(f"{slow.base}/a", tmp_path / "f", 1000, requests.Session())
        self.assertEqual((tmp_path / "f").read_bytes(), body)
        self.assertGreater(monotonic() - started, 0.5)  # the whole download outlasts the timeout; no gap in it does

    def test_a_plain_body_within_the_cap_downloads_whole(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        served = self.serve(lambda *_: (200, {}, b"a,b\n1,2\n"))
        monkeypatch.setattr(url, "check_url", lambda u: u)
        url.download(f"{served.base}/ok", tmp_path / "f", 1000, requests.Session())
        self.assertEqual((tmp_path / "f").read_bytes(), b"a,b\n1,2\n")

    def test_a_csv_is_read_with_its_header_and_types(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("id,name\n1,a\n2,b\n")
        table = _read(path, "csv")
        self.assertEqual(table.column_names, ["id", "name"])
        self.assertEqual(table.column("id").to_pylist(), [1, 2])

    def test_csv_options_choose_the_delimiter_skip_leading_rows_and_name_headerless_columns(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("junk line\n1;a\n2;b\n")
        table = _read(path, "csv", delimiter=";", skip=1, header=False)
        self.assertEqual(table.num_rows, 2)
        self.assertEqual(table.num_columns, 2)
        self.assertEqual(table.column(0).to_pylist(), [1, 2])

    @parametrize("case", CSV_TYPE_CASES)
    def test_a_csv_column_has_one_type_for_the_whole_file_not_the_one_its_first_block_suggests(self, case):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        first, rest, kind, tail = CSV_TYPE_CASES[case]
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = tmp_path / "f.csv"
        path.write_bytes(_csv_column(first, rest))
        table = _read(path, "csv")
        self.assertEqual(table.schema.field("v").type, kind)
        self.assertEqual(table.num_rows, 600 + len(rest.split("|")))
        if tail is not None:
            self.assertEqual(table.column("v").to_pylist()[600:], tail)
        self.assertEqual(table.column("id").to_pylist(), list(range(table.num_rows)))

    def test_a_csv_value_keeps_its_spaces_in_a_text_column_and_loses_them_in_a_number(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = tmp_path / "f.csv"
        path.write_bytes(b"n,t\n" + b" 5, x \n" * 600)
        table = _read(path, "csv")
        self.assertEqual(table.column("n").to_pylist()[:2], [5, 5])
        self.assertEqual(table.column("t").to_pylist()[:2], [" x ", " x "])

    def test_a_csv_with_a_byte_order_mark_keeps_the_type_of_its_first_column(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = tmp_path / "f.csv"
        path.write_bytes(_csv_column("1", "A1", bom=True))
        table = _read(path, "csv")
        self.assertEqual(table.column_names, ["id", "v"])
        self.assertEqual(table.schema.field("id").type, pa.int64())
        path.write_bytes(b"\xef\xbb\xbf" + b"id,v\n" + b"".join(b"%d,1\n" % i for i in range(600)) + b"A1,1\n")
        table = _read(path, "csv")
        self.assertEqual(table.column_names, ["id", "v"])
        self.assertEqual(table.schema.field("id").type, pa.string())

    def test_a_byte_order_mark_does_not_split_a_quoted_first_header_in_the_width_probe(self):
        path = self.tmp_path() / "f.csv"
        names = ['"a,b"', *(f"c{i}" for i in range(299))]
        path.write_bytes(b"\xef\xbb\xbf" + (",".join(names) + "\n" + ",".join("1" for _ in names) + "\n").encode())
        self.assertEqual(url._csv_width(path, 0, ","), 300)
        self.assertEqual(_read(path, "csv").num_columns, 300)

    def test_a_quoted_line_break_that_crosses_a_read_block_stays_in_its_value(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = self.tmp_path() / "f.csv"
        path.write_bytes(b'id,"v\nw"\n' + b"".join(b'%d,"x%d\ny,z"\n' % (i, i) for i in range(600)))
        self.assertGreater(path.stat().st_size, 4 * 1024)
        self.assertEqual(url._csv_width(path, 0, ","), 2)
        table = _read(path, "csv")
        self.assertEqual(table.num_rows, 600)
        self.assertEqual(table.num_columns, 2)
        self.assertEqual(table.schema.field(0).type, pa.int64())
        self.assertEqual(table.column(1).to_pylist(), [f"x{i}\ny,z" for i in range(600)])

    def test_a_csv_with_a_value_that_is_not_utf8_is_unreadable(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = tmp_path / "f.csv"
        path.write_bytes(b"id,v\n" + b"1,a\n" * 600 + b"2,caf\xe9\n")
        with self.assertRaisesRegex(Refusal, "is not UTF-8") as raised:
            _read(path, "csv")
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_headerless_csv_is_typed_over_the_whole_file_too(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 1024)
        path = tmp_path / "f.csv"
        path.write_bytes(b"1,1\n" * 600 + b"2,x\n")
        table = _read(path, "csv", header=False)
        self.assertEqual(table.column_names, ["column_0", "column_1"])
        self.assertEqual(table.schema.field("column_0").type, pa.int64())
        self.assertEqual(table.schema.field("column_1").type, pa.string())

    def test_a_parquet_is_read_back_as_batches(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"id": [1, 2, 3]}), path)
        self.assertEqual(_read(path, "parquet").column("id").to_pylist(), [1, 2, 3])

    def test_a_parquet_with_several_row_groups_is_read_whole(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"id": list(range(10))}), path, row_group_size=3)
        self.assertEqual(pq.ParquetFile(path).num_row_groups, 4)
        self.assertEqual(_read(path, "parquet").column("id").to_pylist(), list(range(10)))

    @parametrize(
        "target",
        [
            "https://evil.example\\@10.0.0.1/",
            "https://user:pass@example.test/data",
            "https://example.test@10.0.0.1/data",
            "https://example.test\\.evil.example/data",
            "https://example.test/da ta",
            "https://example.test/data\n",
            "https://example.test/data\x00",
            "https:///data",
        ],
    )
    def test_a_url_the_two_parsers_could_read_differently_is_refused_by_the_check(self, target):
        with self.assertRaises(Refusal):
            _check(_settings(url=target))
        with self.assertRaisesRegex(Refusal, "well-formed https") as raised:
            url.check_url(target)
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_userinfo_in_a_redirect_target_is_refused(self):
        tmp_path = self.tmp_path()
        session = _Session(_Reply(302, {"Location": "https://example.test@10.0.0.1/x"}))
        with self.assertRaisesRegex(Refusal, "well-formed https") as raised:
            url.download("https://example.test/a", tmp_path / "f", 1000, session)
        self.assertEqual(raised.exception.code, "source-error")
        self.assertEqual(session.urls, ["https://example.test/a"])

    def test_the_url_that_is_fetched_is_the_one_that_was_checked(self):
        tmp_path = self.tmp_path()
        session = _Session(_Reply(200, {}, [b"abc"]))
        url.download("HTTPS://Example.TEST:443/a?x=1", tmp_path / "f", 1000, session)
        self.assertEqual(session.urls, [url.check_url("HTTPS://Example.TEST:443/a?x=1")])

    def test_ndjson_is_read_line_by_line(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text('{"id":1,"a":"x"}\n{"id":2,"a":"y"}\n')
        self.assertEqual(_read(path, "json").column("a").to_pylist(), ["x", "y"])

    def test_a_json_array_is_read_one_object_at_a_time_and_a_mixed_column_becomes_text(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"id": 1, "v": 1}, {"id": 2, "v": "two"}, {"id": 3}]))
        table = _read(path, "json")
        self.assertEqual(table.column("id").to_pylist(), [1, 2, 3])
        self.assertEqual(table.column("v").to_pylist(), ["1", "two", None])

    def test_a_boolean_in_a_mixed_json_column_is_written_as_json_writes_it(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"v": True}, {"v": "x"}, {"v": False}]))
        self.assertEqual(_read(path, "json").column("v").to_pylist(), ["true", "x", "false"])

    @parametrize("text", ['[{"id": 1}, {"id": 2}]', '{"id": 1}\n{"id": 2}\n', '\n [{"id": 1}, {"id": 2}]'])
    def test_json_that_starts_with_a_utf8_byte_order_mark_is_read_as_what_it_is(self, text):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_bytes(b"\xef\xbb\xbf" + text.encode())
        self.assertEqual(_read(path, "json").column("id").to_pylist(), [1, 2])

    def test_a_json_array_object_larger_than_a_read_chunk_is_decoded(self):
        tmp_path = self.tmp_path()
        big = "x" * (3 << 20)
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"id": 1, "blob": big}, {"id": 2, "blob": "s"}]))
        table = _read(path, "json", Limits(maxColumns=300, urlMaxBytes=100_000_000))
        self.assertEqual(table.num_rows, 2)
        self.assertEqual(len(table.column("blob")[0].as_py()), 3 << 20)

    def test_a_json_array_after_more_whitespace_than_a_chunk_is_still_an_array(self):
        self.monkeypatch().setattr(url, "DOWNLOAD_CHUNK", 1024)
        path = self.tmp_path() / "f.json"
        path.write_bytes(b"\xef\xbb\xbf" + b" \n" * 3000 + b'[{"id": 1}, {"id": 2}]')
        self.assertEqual(_read(path, "json").column("id").to_pylist(), [1, 2])

    def test_a_json_array_with_whitespace_between_every_token_is_read(self):
        path = self.tmp_path() / "f.json"
        path.write_text(' \n[ \r\n{"id": 1}\n , \t {"id": 2} \n,\n{"id": 3}\n ] \n\n')
        self.assertEqual(_read(path, "json").column("id").to_pylist(), [1, 2, 3])

    def test_an_empty_array_is_read_as_no_rows(self):
        path = self.tmp_path() / "f.json"
        path.write_text(" [ ] \n")
        self.assertEqual(list(url._array_rows(path)), [])

    @parametrize(
        "text",
        ['[{"id":1} {"id":2}]', '[,{"id":1}]', '[{"id":1},]', '[{"id":1},,{"id":2}]', '[{"id":1}] trailing', '[{"id":1}][{"id":2}]', '[{"id":1}],', "[{}]]", "[{}"],
    )
    def test_a_json_array_with_a_missing_or_extra_comma_or_trailing_content_is_malformed(self, text):
        path = self.tmp_path() / "f.json"
        path.write_text(text)
        with self.assertRaises(ValueError):
            _read(path, "json")

    @parametrize("text", ["[1, 2]", '[{"a": 1}', '{"a": 1}, ['])
    def test_a_malformed_array_is_a_value_error_not_a_hang(self, text):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(text)
        with self.assertRaises(ValueError):
            _read(path, "json")

    def test_a_workbook_is_read_by_its_first_sheet_with_blank_and_repeated_headers_renamed(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id", None, "id"], [1, "a", "b"], [2, "c", "d"]])
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["id", "column_1", "id_2"])
        self.assertEqual(table.num_rows, 2)

    def test_a_named_sheet_and_skipped_rows_and_no_header_are_honoured(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["x"]], {"Data": [["note"], ["id"], [1], [2]]})
        table = _read(path, "xlsx", sheet="Data", skip=1)
        self.assertEqual(table.column_names, ["id"])
        self.assertEqual(table.column("id").to_pylist(), [1, 2])
        headerless = _read(path, "xlsx", sheet="Data", skip=2, header=False)
        self.assertEqual(headerless.column_names, ["column_0"])
        self.assertEqual(headerless.num_rows, 2)

    def test_an_empty_sheet_is_a_value_error(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _workbook(path, [])
        with self.assertRaises(ValueError):
            _read(path, "xlsx")

    def test_a_workbook_that_inflates_past_the_cap_is_refused_before_it_is_parsed(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id"], *([i] for i in range(2000))])
        with self.assertRaisesRegex(Refusal, "unzipped") as raised:
            _read(path, "xlsx", Limits(maxColumns=300, urlMaxBytes=1000))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_decoded_bytes_over_the_cap_stop_the_read_for_every_format(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("id\n" + "\n".join(str(i) for i in range(50_000)))
        with self.assertRaisesRegex(Refusal, "decoded") as raised:
            _read(path, "csv", Limits(maxColumns=300, urlMaxBytes=1000))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_workbook_is_refused_when_openpyxl_cannot_use_defusedxml(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id"], [1]])
        monkeypatch.setattr(openpyxl, "DEFUSEDXML", False)
        with self.assertRaisesRegex(Refusal, "defusedxml") as raised:
            _read(path, "xlsx")
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_json_key_keeps_its_name_from_one_batch_to_the_next(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_ROWS", 1)
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"a": 1, "": 2, "A": 3}, {"": 4, "A": 5, "a": 6}]))
        names = [batch.schema.names for batch in url.batches(path, {"format": "json"}, LIMITS)]
        self.assertEqual(names, [["a", "column_1", "A_2"], ["column_1", "A_2", "a"]])

    def pulled(self, path: Path, fmt: str, declared: list[str] | dict[str, str], preview: bool = False, **options):
        """A pull of the file under a type of `declared`, each a number where it is a list of names."""
        self.monkeypatch().setattr(url, "download", lambda target, dest, max_bytes, session=None, params=None: shutil.copy(path, dest))
        settings = _settings(format="json" if fmt in ("array", "ndjson") else fmt, options=options)
        columns = declared if isinstance(declared, dict) else dict.fromkeys(declared, "number")
        return url.pull(dlt_sync_support.PullRequest(settings, columns, None, preview=preview), LIMITS)

    def landed(self, path: Path, fmt: str, declared: dict[str, str], **options) -> dict[str, list]:
        """Each declared column's values as the child stages them."""
        naming = dlt_sync.snake_case()
        batches = [dlt_sync.declared_item(batch, declared, naming, builtin=True) for batch in self.pulled(path, fmt, declared, **options)]
        return {name: [value for batch in batches for value in batch.column(name).to_pylist()] for name in declared}

    @parametrize("header", [True, False])
    def test_a_csv_column_declared_string_lands_each_field_as_the_file_writes_it(self, header):
        fields = ["1.10", "10.00", "+15551234567", "NA", "true", "", " x ", "2024-01-02 03:04:05", "007", "1e3"]
        path = self.tmp_path() / "f.csv"
        path.write_text(("v,n\n" if header else "") + "".join(f"{field},{i}\n" for i, field in enumerate(fields)))
        text, number = ("v", "n") if header else ("column_0", "column_1")
        for some in (fields, fields[:2], ["", ""], ["NA", "NA"], ["true", "false"], ["2024-01-02", "2024-01-03"], ["+15551234567"], ["1.10", ""]):
            path.write_text(("v,n\n" if header else "") + "".join(f"{field},{i}\n" for i, field in enumerate(some)))
            landed = self.landed(path, "csv", {text: "string", number: "number"}, header=header)
            self.assertEqual(landed, {text: some, number: [float(i) for i in range(len(some))]})

    def test_a_csv_column_declared_another_type_still_reads_a_blank_as_null(self):
        path = self.tmp_path() / "f.csv"
        path.write_text("n,b,d,blank\n1.10,true,2024-01-02,\nNA,,,\n")
        types = {"n": "number", "b": "boolean", "d": "date", "blank": "number"}
        self.assertEqual(self.landed(path, "csv", types), {"n": [1.1, None], "b": [True, None], "d": [date(2024, 1, 2), None], "blank": [None, None]})

    def test_a_csv_column_that_a_preview_guesses_is_text_shows_what_a_pull_of_it_as_a_string_lands(self):
        path = self.tmp_path() / "f.csv"
        path.write_text("mixed,blank,spelled\n1.10,,NA\nx,,null\n,,\n")
        guessed = pa.Table.from_batches(list(self.pulled(path, "csv", {}, preview=True))).to_pydict()
        self.assertEqual(guessed, self.landed(path, "csv", dict.fromkeys(guessed, "string")))
        self.assertEqual(guessed, {"mixed": ["1.10", "x", ""], "blank": ["", "", ""], "spelled": ["NA", "null", ""]})

    @parametrize("fmt", ["array", "ndjson"])
    def test_a_json_column_declared_string_is_converted_value_by_value_as_rest_api_converts_it(self, fmt):
        values = ["a", {"b": "c"}, [1, "x"], 5, 1.5, True, None, 9007199254740993, "true"]
        path = self.tmp_path() / "f.json"
        for some in (values, [True, False], [1, 2.5], [{"a": 1}, "s"], [1], ["x", 1]):
            rows = [{"V": value} for value in some]
            path.write_text(json.dumps(rows) if fmt == "array" else "\n".join(map(json.dumps, rows)))
            wanted = [dlt_sync.convert_value(value, "string") for value in some]
            self.assertEqual(self.landed(path, fmt, {"v": "string"}), {"v": wanted})
        self.assertEqual(wanted, ["x", "1"])
        path.write_text(json.dumps([{"v": "s"}, {"v": {"a": True}}, {"v": True}]))
        self.assertEqual(self.landed(path, "array", {"v": "string"}), {"v": ["s", '{"a":true}', "true"]})

    def test_a_json_column_a_preview_guesses_is_text_shows_what_a_pull_of_it_as_a_string_lands(self):
        path = self.tmp_path() / "f.json"
        path.write_text(json.dumps([{"a": "s", "b": 1}, {"a": {"k": [True]}, "b": True}, {"a": 1.5, "b": "x"}]))
        guessed = pa.Table.from_batches(list(self.pulled(path, "array", {}, preview=True))).to_pydict()
        self.assertEqual(guessed, self.landed(path, "array", {"a": "string", "b": "string"}))
        self.assertEqual(guessed, {"a": ["s", '{"k":[true]}', "1.5"], "b": ["1", "true", "x"]})

    def test_an_xlsx_column_declared_string_is_converted_value_by_value(self):
        path = self.tmp_path() / "f.xlsx"
        cells = ["a", 5, 1.5, True, datetime(2024, 1, 2, 3, 4, 5), time(1, 2, 3), timedelta(days=1, seconds=1), "NA"]
        _workbook(path, [["v", "n"], *([cell, i] for i, cell in enumerate(cells))])
        wanted = ["a", "5", "1.5", "true", "2024-01-02T03:04:05", "01:02:03", "86401.0", "NA"]
        self.assertEqual(self.landed(path, "xlsx", {"v": "string"}), {"v": wanted})
        for cell, text in zip(cells, wanted, strict=True):
            _workbook(path, [["v"], [cell]])
            self.assertEqual(self.landed(path, "xlsx", {"v": "string"}), {"v": [text]})

    @parametrize("fmt", ["csv", "parquet", "xlsx", "array", "ndjson"])
    def test_a_file_with_none_of_the_declared_columns_is_refused_but_in_a_preview(self, fmt):
        path = _named_file(self.tmp_path(), fmt, ["Renamed", "b"])
        with self.assertRaisesRegex(Refusal, "none of the declared columns") as refused:
            next(self.pulled(path, fmt, ["name", "other"]))
        self.assertEqual(refused.exception.code, "type-mismatch")
        self.assertEqual(len(list(self.pulled(path, fmt, ["name"], preview=True))), 1)
        self.assertEqual(len(list(self.pulled(path, fmt, ["name", "b"]))), 1)

    def test_a_json_row_with_none_of_the_declared_columns_is_refused_whatever_the_other_rows_hold(self):
        path = self.tmp_path() / "f.json"
        for row in ({"error": "x"}, {}):
            path.write_text(json.dumps([{"id": 1}, row]))
            with self.assertRaisesRegex(Refusal, "a row holds none of the declared columns"):
                list(self.pulled(path, "array", ["id", "n"]))
        path.write_text(json.dumps([{"id": 1}, {"ID": None}, {"n": 2, "error": "x"}]))
        with self.assertRaisesRegex(Refusal, "two fields in the file"):
            list(self.pulled(path, "array", ["id", "n"]))
        path.write_text(json.dumps([{"id": 1}, {"id": None}, {"n": 2, "error": "x"}]))
        self.assertEqual(sum(batch.num_rows for batch in self.pulled(path, "array", ["id", "n"])), 3)

    def test_an_empty_file_passes_where_its_header_or_its_shape_allows(self):
        directory = self.tmp_path()
        for fmt, body in (("csv", b"id,b\n"), ("csv", b"id,b"), ("array", b"[]"), ("ndjson", b"")):
            path = directory / "f"
            path.write_bytes(body)
            self.assertEqual(sum(batch.num_rows for batch in self.pulled(path, fmt, ["id"])), 0)
        pq.write_table(pa.table({"id": pa.array([], pa.int64())}), path)
        self.assertEqual(sum(batch.num_rows for batch in self.pulled(path, "parquet", ["id"])), 0)
        _workbook(path, [["id", "b"]])
        self.assertEqual(list(self.pulled(path, "xlsx", ["id"])), [])
        for fmt, write in (("csv", lambda: path.write_bytes(b"x,y\n")), ("parquet", lambda: pq.write_table(pa.table({"x": pa.array([], pa.int64())}), path)), ("xlsx", lambda: _workbook(path, [["x", "y"]]))):
            write()
            with self.subTest(fmt), self.assertRaisesRegex(Refusal, "none of the declared columns"):
                list(self.pulled(path, fmt, ["id"]))

    @parametrize(
        ("text", "options", "closed"),
        [
            ('id,v\n1,"a"\n2,"b, c', {}, False),
            ('id,v\n1,"a"\n2,"b\n3,c\n', {}, False),
            ('id,v\n1,a\n2,"', {}, False),
            ('id,v\n1,a\n2,"b""', {}, False),
            ('id,"v\n1,a\n', {}, False),
            ('v\n"a\nb\n', {}, False),
            ('1;"a\n', {"delimiter": ";", "header": False}, False),
            ('id,v\n1,"a"\n2,"b"', {}, True),
            ('id,v\n1,a\n2,"b""c"\r\n', {}, True),
            ('id,v\n1,a"b\n2,"c"d"e\n', {}, True),
            ('id,v\n1,"a\nb"\n2,""', {}, True),
            ('id,v\r1,a\r2,b\r', {}, True),
            ('v\na\n""\n', {}, True),
            ('say "hi\nid,v\n1,a\n2,b\n', {"skip": 1}, True),
        ],
    )
    def test_a_csv_that_ends_inside_a_quoted_field_is_refused_and_no_row_is_added_or_lost(self, text, options, closed):
        path = self.tmp_path() / "f.csv"
        path.write_text(text, newline="")
        if closed:
            self.assertEqual(sum(batch.num_rows for batch in self.pulled(path, "csv", {}, **options)), 2)
            return
        with self.assertRaisesRegex(Refusal, "quote") as refused:
            list(self.pulled(path, "csv", {}, **options))
        self.assertEqual(refused.exception.code, "source-error")

    def test_a_quoted_field_left_open_blocks_before_the_end_of_a_csv_is_refused_too(self):
        self.monkeypatch().setattr(url, "READ_BLOCK", 1 << 12)
        path = self.tmp_path() / "f.csv"
        for tail in (10, 2000):
            path.write_text("id,v\n" + "".join(f"{i},a\n" for i in range(3000)) + '3000,"a\n' + "9,b\n" * tail)
            with self.assertRaisesRegex(Refusal, "quote") as refused:
                list(self.pulled(path, "csv", ["id"]))
            self.assertEqual(refused.exception.code, "source-error")

    @parametrize("fmt", ["csv", "parquet", "xlsx", "array", "ndjson"])
    def test_two_fields_that_are_one_declared_column_are_refused_by_the_names_the_file_writes(self, fmt):
        clashes = [(["a__b", "a_b"], "a_b"), (["Amount", "amount"], "amount")]
        if fmt not in ("array", "ndjson"):  # a json object's repeated key is one key to its parser
            clashes.append((["id", "id"], "id"))
        for names, column in clashes:
            with self.subTest(names=names):
                path = _named_file(self.tmp_path(), fmt, names)
                with self.assertRaises(Refusal) as refused:
                    next(self.pulled(path, fmt, [column]))
                self.assertEqual(refused.exception.code, "type-mismatch")
                self.assertEqual(str(refused.exception), f"two fields in the file are both the column {column}: `{names[0]}` and `{names[1]}`")
                self.assertEqual(refused.exception.fix, "rename one in the file")
                table = pa.Table.from_batches(list(self.pulled(path, fmt, {})))  # a repeat the type does not declare loads
                self.assertEqual(table.column_names, [names[0], f"{names[1]}_1"])

    def test_a_blank_header_is_named_as_its_generated_column(self):
        path = _named_file(self.tmp_path(), "csv", ["", "column_0"])
        with self.assertRaisesRegex(Refusal, "`column_0` and `column_0`"):
            next(self.pulled(path, "csv", ["column_0"]))

    def test_a_suffix_that_holds_a_declared_column_is_a_second_field_of_it_and_one_passed_over_is_not(self):
        path = _named_file(self.tmp_path(), "csv", ["x", "x", "x_1"])
        with self.assertRaisesRegex(Refusal, "both the column x_1"):
            next(self.pulled(path, "csv", ["x_1"]))
        path = _named_file(self.tmp_path(), "csv", ["x_2", "x", "x"])
        self.assertEqual(next(self.pulled(path, "csv", ["x_2"])).schema.names, ["x_2", "x", "x_2_2"])

    def test_a_json_key_first_seen_in_a_later_batch_is_named_with_the_rest_before_any_row(self):
        self.monkeypatch().setattr(url, "BATCH_ROWS", 1)
        path = self.tmp_path() / "f.json"
        path.write_text(json.dumps([{"Amount": 1}, {"amount": 2}]))
        with self.assertRaisesRegex(Refusal, "both the column amount"):
            next(self.pulled(path, "array", ["amount"]))
        self.assertEqual([batch.schema.names for batch in self.pulled(path, "array", {})], [["Amount"], ["amount_1"]])

    @parametrize(
        ("text", "options", "names"),
        [
            ("a,,a\n1,2,3\n", {}, ["a", "column_1", "a_2"]),
            ("Name,name\n1,2\n", {}, ["Name", "name_1"]),
            (" a ,a\n1,2\n", {}, ["a", "a_1"]),
            ("1,2\n", {"header": False}, ["column_0", "column_1"]),
        ],
    )
    def test_a_csv_names_its_columns_as_a_workbook_does(self, text, options, names):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text(text)
        self.assertEqual(_read(path, "csv", **options).column_names, names)

    def test_a_parquet_with_blank_and_repeated_names_is_renamed_without_losing_a_column(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.Table.from_arrays([pa.array([1]), pa.array([2]), pa.array([3])], names=["a", "", "A"]), path)
        table = _read(path, "parquet")
        self.assertEqual(table.column_names, ["a", "column_1", "A_2"])
        self.assertEqual([c[0].as_py() for c in table.columns], [1, 2, 3])

    def test_a_json_array_whose_objects_hold_more_keys_than_the_cap_is_refused_before_a_batch_is_built(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{f"k{i}": i} for i in range(20_000)]))

        def build(*_a, **_k):
            raise AssertionError("a batch was built")

        monkeypatch.setattr(url, "_batch", build)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "json")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_json_array_with_exactly_the_cap_of_distinct_keys_is_read(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{f"k{i}": i} for i in range(300)]))
        self.assertEqual(_read(path, "json").num_columns, 300)

    def test_a_public_ipv6_literal_host_is_accepted(self):
        self.assertTrue(url.check_url("https://[2606:2800:220:1:248:1893:25c8:1946]/x").endswith("/x"))

    def test_a_parquet_with_more_columns_than_the_cap_is_refused_from_its_footer(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({f"k{i}": [1] for i in range(301)}), path)
        monkeypatch.setattr(pq.ParquetFile, "iter_batches", _refuse)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "parquet")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_parquet_with_exactly_the_cap_of_columns_is_read(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({f"k{i}": [1] for i in range(300)}), path)
        self.assertEqual(_read(path, "parquet").num_columns, 300)

    def test_a_csv_whose_header_holds_more_fields_than_the_cap_is_refused_before_it_is_opened(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.csv"
        path.write_text(",".join(f"k{i}" for i in range(301)) + "\n" + ",".join("1" for _ in range(301)) + "\n")
        monkeypatch.setattr(pacsv, "open_csv", _refuse)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "csv")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_csv_with_exactly_the_cap_of_columns_is_read_and_a_quoted_delimiter_is_not_a_column(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text(",".join(f"k{i}" for i in range(299)) + ',"a,b"\n' + ",".join("1" for _ in range(300)) + "\n")
        self.assertEqual(_read(path, "csv").num_columns, 300)

    def test_a_headerless_csv_counts_its_first_data_row_after_the_skipped_ones(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.csv"
        path.write_text("junk;" * 1000 + "\n" + ";".join(str(i) for i in range(301)) + "\n")
        monkeypatch.setattr(pacsv, "open_csv", _refuse)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "csv", header=False, skip=1, delimiter=";")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_skipped_csv_row_is_not_counted_against_the_cap(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("junk," * 1000 + "\nid,name\n1,a\n")
        self.assertEqual(_read(path, "csv", skip=1).column_names, ["id", "name"])

    def test_skipping_past_the_end_of_a_csv_leaves_no_row_to_count_and_is_unreadable(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("a,b\n1,2\n")
        with self.assertRaisesRegex(Refusal, "no first row") as raised:
            _read(path, "csv", skip=10**9)
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_csv_whose_probe_holds_only_blank_lines_is_unreadable_not_zero_wide(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 4096)
        monkeypatch.setattr(url, "CSV_PROBE_BYTES", 4096, raising=False)
        path = tmp_path / "f.csv"
        path.write_text("\n" * 10_000 + WIDE + "\n" + WIDE_ROW + "\n")
        monkeypatch.setattr(pacsv, "open_csv", _refuse)
        with self.assertRaisesRegex(Refusal, "no first row") as raised:
            _read(path, "csv")
        self.assertEqual(raised.exception.code, "source-error")

    def test_a_first_row_that_runs_past_the_probe_cannot_be_counted_and_is_unreadable(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "READ_BLOCK", 4096)
        monkeypatch.setattr(url, "CSV_PROBE_BYTES", 4096, raising=False)
        path = tmp_path / "f.csv"
        path.write_text(",".join(f"c{i}" for i in range(3000)) + "\n1\n")
        monkeypatch.setattr(pacsv, "open_csv", _refuse)
        with self.assertRaisesRegex(Refusal, "first row is over") as raised:
            _read(path, "csv")
        self.assertEqual(raised.exception.code, "source-error")

    @parametrize(
        ("text", "skip", "header"),
        [
            ('"a\nb",x\nh1,h2,h3\n1,2,3\n', 2, True),
            ('x\n\nh1,h2,h3\n1,2,3\n', 2, True),
            ('x\n\nh1,h2,h3\n1,2,3\n', 3, True),
            ('x\n\n\n\nh1,h2,h3\n1,2,3\n', 1, True),
            ('x\r\n\r\nh1,h2,h3\r\n1,2,3\r\n', 3, True),
            ("x\ry\rh1,h2,h3\r1,2,3\r", 2, True),
            ('"a\nb",x\nh1,h2,h3\n1,2,3\n', 2, False),
            ('"a\nb",x,y\n"p\nq",1\n', 0, True),
        ],
    )
    def test_the_width_probe_counts_the_row_arrow_takes_as_the_header(self, text, skip, header):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_bytes(text.encode())
        read = pacsv.ReadOptions(skip_rows=skip, autogenerate_column_names=not header)
        try:
            arrow = len(pacsv.open_csv(path, read_options=read).schema.names)
        except pa.ArrowInvalid:
            self.skipTest("arrow itself refuses this file")
        self.assertEqual(url._csv_width(path, skip, ","), arrow)

    def test_a_csv_field_longer_than_the_stdlib_default_limit_does_not_hide_the_width(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("a" * 200_000 + "," + ",".join(f"k{i}" for i in range(301)) + "\n1\n")
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "csv")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_ndjson_objects_with_more_keys_than_the_cap_are_refused_before_a_batch_is_built(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.json"
        path.write_text(json.dumps({f"k{i}": i for i in range(301)}) + "\n")
        monkeypatch.setattr(url, "_batch", _refuse)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "json")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_ndjson_keys_that_add_up_past_the_cap_across_lines_are_refused(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text("".join(json.dumps({f"k{i}": i}) + "\n" for i in range(301)))
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "json")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_ndjson_with_blank_lines_and_nested_values_is_read(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text('{"id":1,"n":{"a":1.5}}\n\n{"id":2,"n":{"a":2.5}}\n')
        table = _read(path, "json")
        self.assertEqual(table.column("id").to_pylist(), [1, 2])
        self.assertEqual(table.column("n").cast(pa.string()).to_pylist(), ['{"a":1.5}', '{"a":2.5}'])

    @parametrize("text", ["[1]\n", '{"a":\n', "1\n"])
    def test_an_ndjson_line_that_is_not_an_object_is_a_value_error(self, text):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(text)
        with self.assertRaises(ValueError):
            _read(path, "json")

    def test_an_ndjson_line_longer_than_an_object_may_be_is_too_large_without_being_read_whole(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "MAX_OBJECT_BYTES", 1000)
        path = tmp_path / "f.json"
        path.write_text(json.dumps({"id": 1, "blob": "x" * 5000}) + "\n")
        with self.assertRaisesRegex(Refusal, "object or line") as raised:
            _read(path, "json")
        self.assertEqual(raised.exception.code, "stream-too-large")

    @parametrize("shape", ["array", "ndjson"])
    def test_a_batch_is_cut_by_its_size_as_well_as_its_rows(self, shape):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_BYTES", 2_000)
        rows = [{"id": i, "text": "x" * 200} for i in range(60)]
        path = tmp_path / "f.json"
        path.write_text(json.dumps(rows) if shape == "array" else "".join(json.dumps(r) + "\n" for r in rows))
        sizes = [batch.num_rows for batch in url.batches(path, {"format": "json"}, LIMITS)]
        self.assertEqual(sum(sizes), 60)
        self.assertGreaterEqual(len(sizes), 5)
        self.assertLessEqual(max(sizes), 2_000 // 200 + 1)

    def test_a_workbook_batch_is_cut_by_its_size_as_well_as_its_rows(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_BYTES", 2_000)
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id", "text"], *([i, "x" * 200] for i in range(60))])
        sizes = [batch.num_rows for batch in url.batches(path, {"format": "xlsx"}, LIMITS)]
        self.assertEqual(sum(sizes), 60)
        self.assertGreaterEqual(len(sizes), 5)

    def test_a_single_array_value_larger_than_the_cap_is_too_large_though_it_is_valid_json(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        _small_value_cap(monkeypatch)
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"id": 1, "blob": "x" * 1_200_000}]))
        with self.assertRaisesRegex(Refusal, "object or line") as raised:
            _read(path, "json", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_single_array_value_just_under_the_cap_is_still_decoded(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        _small_value_cap(monkeypatch)
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"id": 1, "blob": "x" * 900_000}, {"id": 2, "blob": "y"}]))
        self.assertEqual(_read(path, "json", JSON_LIMITS).num_rows, 2)

    def test_the_array_buffer_never_holds_more_than_a_value_may_be_and_one_chunk(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        _small_value_cap(monkeypatch)
        seen: list[int] = []
        real = json.JSONDecoder.raw_decode

        def watch(self, text, pos=0):
            seen.append(len(text) - pos)
            return real(self, text, pos)

        monkeypatch.setattr(json.JSONDecoder, "raw_decode", watch)
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"id": 1, "blob": "x" * 1_500_000}]))
        with self.assertRaisesRegex(Refusal, "object or line") as raised:
            _read(path, "json", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")
        self.assertLessEqual(max(seen), (1 << 20) + (1 << 18))

    def test_a_value_that_does_not_end_while_the_buffer_has_room_is_malformed_not_too_large(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        _small_value_cap(monkeypatch)
        path = tmp_path / "f.json"
        path.write_text('[{"id": 1, "blob": "' + "x" * 100)
        with self.assertRaises(json.JSONDecodeError):
            _read(path, "json", JSON_LIMITS)

    def test_a_sheet_that_skips_to_a_huge_row_number_is_refused_once_its_filler_rows_pass_the_limit(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_MAX_ROWS", 1000)
        _fail_if_rows_pass(monkeypatch, 10 * url.XLSX_MAX_ROWS)
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(1, [1]) + _cells(2_000_000_000, [2]))
        with self.assertRaisesRegex(Refusal, "over 1000 rows") as raised:
            _read(path, "xlsx", header=False)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_rows_padded_to_a_far_right_styled_blank_are_refused_once_their_cells_pass_the_budget(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_MAX_CELLS", 100_000)
        _fail_if_rows_pass(monkeypatch, 100)
        path = tmp_path / "f.xlsx"
        rows = "".join(f'<row r="{r}"><c r="A{r}"><v>{r}</v></c><c r="XFD{r}" s="1"/></row>' for r in range(1, 51))
        _sheet_workbook(path, rows)
        with self.assertRaisesRegex(Refusal, "over 100000 cells") as raised:
            _read(path, "xlsx", header=False)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_stale_dimension_does_not_cut_the_rows_and_columns_past_it(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, "".join(_cells(r, [r, r * 10, r * 100]) for r in (1, 2, 3)), '<dimension ref="A1:A1"/>')
        table = _read(path, "xlsx", header=False)
        self.assertEqual(table.column_names, ["column_0", "column_1", "column_2"])
        self.assertEqual(table.column("column_2").to_pylist(), [100, 200, 300])
        self.assertEqual(table.column("column_0").to_pylist(), [1, 2, 3])

    def test_a_wide_dimension_does_not_widen_every_row_of_a_narrow_sheet(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(1, [7, 8]) + _cells(2, [1, 2]), '<dimension ref="A1:XFD2"/>')
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["7", "8"])
        self.assertEqual(table.column("8").to_pylist(), [2])

    @parametrize("at", ["D3", "ZZ3", "XFD3"])
    def test_a_styled_blank_cell_past_the_header_adds_no_column_and_cannot_pass_the_column_limit(self, at):
        tmp_path = self.tmp_path()
        self.assertLess(LIMITS.maxColumns, 702, "ZZ is past the column limit")
        path = tmp_path / "f.xlsx"
        row = f'<row r="3"><c r="A3"><v>3</v></c><c r="B3"><v>4</v></c><c r="{at}" s="1"/></row>'
        _sheet_workbook(path, _cells(1, [7, 8]) + _cells(2, [1, 2]) + row)
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["7", "8"])
        self.assertEqual(table.column("7").to_pylist(), [1, 3])

    def test_a_value_past_the_header_names_its_column_by_position_though_a_styled_blank_lies_further_out(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        row = '<row r="2"><c r="A2"><v>1</v></c><c r="C2"><v>5</v></c><c r="ZZ2" s="1"/></row>'
        _sheet_workbook(path, _cells(1, [7, 8]) + row)
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["7", "8", "column_2"])
        self.assertEqual(table.column("column_2").to_pylist(), [5])

    def test_a_value_under_a_blank_header_cell_is_named_by_its_position_with_earlier_rows_null_there(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(1, [7]) + _cells(2, [1]) + _cells(3, [2, 3]))
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["7", "column_1"])
        self.assertEqual(table.column("column_1").to_pylist(), [None, 3])

    @parametrize("blank", ["", '<row r="1"/>', '<row r="1"><c r="A1" s="1"/><c r="B1" s="1"/></row>'])
    def test_blank_rows_before_the_header_are_skipped_and_the_first_row_with_a_value_is_the_header(self, blank):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, blank + _cells(2, [7, 8]) + _cells(3, [1, 2]))
        table = _read(path, "xlsx")
        self.assertEqual(table.column_names, ["7", "8"])
        self.assertEqual(table.column("8").to_pylist(), [2])

    def test_skip_counts_sheet_rows_though_one_is_blank(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(2, [9]) + _cells(3, [7]) + _cells(4, [1]))
        self.assertEqual(_read(path, "xlsx", skip=2).column("7").to_pylist(), [1])

    def test_a_row_number_the_sheet_skips_is_not_a_row(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(1, [7]) + _cells(3, [1]))
        self.assertEqual(_read(path, "xlsx").column("7").to_pylist(), [1])

    def test_a_row_of_styled_empty_cells_between_data_rows_adds_no_row(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        styled = '<row r="3"><c r="A3" s="1"/><c r="B3" s="1"/></row>'
        _sheet_workbook(path, _cells(1, [7, 8]) + _cells(2, [1, 2]) + styled + _cells(4, [3, 4]))
        table = _read(path, "xlsx")
        self.assertEqual(table.column("7").to_pylist(), [1, 3])
        self.assertEqual(table.column("8").to_pylist(), [2, 4])

    def test_trailing_styled_empty_rows_add_no_rows(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        trailing = "".join(f'<row r="{r}"><c r="A{r}" s="1"/></row>' for r in (3, 4, 5))
        _sheet_workbook(path, _cells(1, [7]) + _cells(2, [1]) + trailing)
        self.assertEqual(_read(path, "xlsx").column("7").to_pylist(), [1])

    def test_without_a_header_a_blank_first_data_row_is_skipped_too(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, '<row r="1"><c r="A1" s="1"/></row>' + _cells(2, [5]))
        self.assertEqual(_read(path, "xlsx", header=False).column("column_0").to_pylist(), [5])

    def test_without_a_header_a_later_wider_row_adds_positional_columns_and_earlier_rows_are_null_there(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _sheet_workbook(path, _cells(1, [1]) + _cells(2, [2, 3, 4]))
        table = _read(path, "xlsx", header=False)
        self.assertEqual(table.column_names, ["column_0", "column_1", "column_2"])
        self.assertEqual(table.column("column_0").to_pylist(), [1, 2])
        self.assertEqual(table.column("column_2").to_pylist(), [None, 4])

    def test_a_workbook_whose_shared_strings_outgrow_their_cap_is_refused_though_the_file_is_small(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_PART_MAX_BYTES", 100_000)
        path = tmp_path / "f.xlsx"
        _shared_strings_workbook(path, 100, 2000)
        self.assertLess(path.stat().st_size, 10_000)
        with self.assertRaisesRegex(Refusal, "shared strings") as raised:
            _read(path, "xlsx", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    @parametrize("part", ["xl/strings.bin", "xl/sharedStrings.XML", "xl/worksheets/strings.xml", "xl/worksheets/sheet2.xml"])
    def test_shared_strings_are_capped_by_their_content_type_not_by_their_name_or_folder(self, part):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_PART_MAX_BYTES", 100_000)
        path = tmp_path / "f.xlsx"
        _shared_strings_workbook(path, 100, 2000, part)
        with self.assertRaisesRegex(Refusal, "shared strings") as raised:
            _read(path, "xlsx", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_content_types_part_that_is_not_small_xml_is_refused(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_CONTENT_TYPES_MAX_BYTES", 100)
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id"], [1]])
        with self.assertRaisesRegex(Refusal, "list of parts") as raised:
            _read(path, "xlsx", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_workbook_whose_shared_strings_fit_their_cap_is_read(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_PART_MAX_BYTES", 400_000)
        path = tmp_path / "f.xlsx"
        _shared_strings_workbook(path, 100, 2000)
        self.assertEqual(_read(path, "xlsx", JSON_LIMITS).num_rows, 99)

    def test_skipping_past_the_end_of_a_sheet_stops_at_its_end(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        class Counted:
            nexts = 0

            def __init__(self, rows):
                self.rows = iter(rows)

            def __iter__(self):
                return self

            def __next__(self):
                Counted.nexts += 1
                return next(self.rows)

        real = openpyxl.worksheet._read_only.ReadOnlyWorksheet.iter_rows
        monkeypatch.setattr(openpyxl.worksheet._read_only.ReadOnlyWorksheet, "iter_rows", lambda *a, **k: Counted(real(*a, **k)))
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id"], [1]])
        with self.assertRaises(ValueError):
            _read(path, "xlsx", skip=1_000_000)
        self.assertLessEqual(Counted.nexts, 5)

    def test_a_retry_does_not_wait_out_a_retry_after_header(self):
        retry = url._session().get_adapter("https://example.test/").max_retries
        self.assertIs(retry.respect_retry_after_header, False)
        self.assertEqual(retry.total, 3)
        self.assertFalse(retry.status_forcelist)  # urllib3 drains a failed body whole before it retries a status

    @parametrize(
        ("text", "options"),
        [
            ("\n" + WIDE + "\n" + WIDE_ROW + "\n", {}),
            ("\r\n" + WIDE + "\r\n" + WIDE_ROW + "\r\n", {}),
            ("junk\n\n\n" + WIDE + "\n" + WIDE_ROW + "\n", {"skip": 1}),
            ("\n\n" + WIDE_ROW + "\n" + WIDE_ROW + "\n", {"header": False}),
        ],
    )
    def test_a_blank_line_does_not_hide_the_width_of_a_csv_from_the_check(self, text, options):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.csv"
        path.write_text(text)
        monkeypatch.setattr(pacsv, "open_csv", _refuse)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(path, "csv", **options)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_csv_with_blank_lines_before_a_narrow_header_is_read_as_arrow_reads_it(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.csv"
        path.write_text("\n\na,b\n1,2\n")
        self.assertEqual(_read(path, "csv").column_names, ["a", "b"])

    def test_nested_json_values_become_json_text_typed_json_and_a_key_inside_them_is_not_a_column(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text("".join(json.dumps({"id": i, "props": {f"p{i}": i}}) + "\n" for i in range(2000)))
        table = _read(path, "json")
        self.assertEqual(table.column_names, ["id", "props"])
        self.assertEqual(table.schema.field("props").type, pa.json_())
        self.assertEqual(table.column("props").cast(pa.string())[5].as_py(), '{"p5":5}')

    def test_a_column_that_mixes_nested_and_scalar_values_holds_each_as_its_text(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text(json.dumps([{"v": {"a": 1}}, {"v": 3}, {"v": "s"}, {"v": None}, {"v": [1, "x"]}]))
        column = _read(path, "json").column("v")
        self.assertEqual(column.to_pylist(), ['{"a":1}', "3", "s", None, '[1,"x"]'])

    def test_a_parquet_struct_list_and_map_column_become_json_text(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        table = pa.table(
            {
                "n": pa.array([{"a": 1}], type=pa.struct([("a", pa.int64())])),
                "t": pa.array([["x"]], type=pa.list_(pa.string())),
                "m": pa.array([[("k", 1)]], type=pa.map_(pa.string(), pa.int64())),
                "id": [7],
            }
        )
        pq.write_table(table, path)
        read = _read(path, "parquet")
        self.assertEqual([read.schema.field(n).type for n in ("n", "t", "m")], [pa.json_()] * 3)
        self.assertEqual(read.schema.field("id").type, pa.int64())
        self.assertEqual([read.column(n).cast(pa.string())[0].as_py() for n in ("n", "t", "m")], ['{"a":1}', '["x"]', '{"k":1}'])

    def test_a_parquet_is_capped_by_its_top_level_columns_not_its_nested_leaves(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        leaves = pa.struct([(f"leaf{i}", pa.int64()) for i in range(200)])
        pq.write_table(pa.table({f"s{i}": pa.array([{f"leaf{j}": j for j in range(200)}], type=leaves) for i in range(3)}), path)
        self.assertEqual(pq.ParquetFile(path).metadata.num_columns, 600)
        self.assertEqual(_read(path, "parquet").num_columns, 3)
        wide = tmp_path / "wide.parquet"
        pq.write_table(pa.table({f"k{i}": [1] for i in range(301)}), wide)
        with self.assertRaisesRegex(Refusal, "over 300 columns") as raised:
            _read(wide, "parquet")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_parquet_with_delta_length_byte_array_is_read(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"s": ["a", "bb", "ccc"]}), path, use_dictionary=False, column_encoding={"s": "DELTA_LENGTH_BYTE_ARRAY"})
        self.assertEqual(_read(path, "parquet").column("s").to_pylist(), ["a", "bb", "ccc"])

    def test_a_parquet_is_decoded_in_small_batches_and_rebatched_by_what_was_decoded(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_BYTES", 200_000)
        monkeypatch.setattr(url, "PARQUET_DECODE_ROWS", 100)
        path = tmp_path / "f.parquet"
        blob = pa.DictionaryArray.from_arrays(pa.array([0] * 5000, type=pa.int32()), pa.array(["x" * 1000]))
        pq.write_table(pa.table({"id": list(range(5000)), "blob": blob}), path, store_schema=False)
        self.assertLess(path.stat().st_size, 50_000)
        sizes = [batch.nbytes for batch in url.batches(path, {"format": "parquet"}, JSON_LIMITS)]
        self.assertGreater(len(sizes), 10)
        self.assertLess(max(sizes), 200_000 + 100 * 1100)

    def test_a_dictionary_encoded_parquet_that_decodes_past_the_cap_is_refused_after_a_small_batch(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.parquet"
        blob = pa.DictionaryArray.from_arrays(pa.array([0] * 20_000, type=pa.int32()), pa.array(["x" * 4096]))
        pq.write_table(pa.table({"blob": blob}), path, store_schema=False, row_group_size=20_000)
        decoded = []
        real = pq.ParquetFile.iter_batches

        def watch(self, *args, **kwargs):
            for batch in real(self, *args, **kwargs):
                decoded.append(batch.num_rows)
                yield batch

        monkeypatch.setattr(pq.ParquetFile, "iter_batches", watch)
        with self.assertRaisesRegex(Refusal, "decoded") as raised:
            _read(path, "parquet", Limits(maxColumns=300, urlMaxBytes=20_000_000))
        self.assertEqual(raised.exception.code, "stream-too-large")
        self.assertLessEqual(max(decoded), url.PARQUET_DECODE_ROWS)
        self.assertLess(sum(decoded), 20_000)

    def test_a_parquet_dictionary_column_is_counted_by_the_rows_it_decodes_to_not_by_its_dictionary_once_per_batch(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_BYTES", 2_000_000)
        path = tmp_path / "f.parquet"
        rows, kinds = 100_000, 20_000
        codes = pa.array([i % kinds for i in range(rows)], type=pa.int32())
        column = pa.DictionaryArray.from_arrays(codes, pa.array([f"category-{i:030d}" for i in range(kinds)]))
        pq.write_table(pa.table({"c": column}), path, row_group_size=rows)
        self.assertEqual(pq.ParquetFile(path).schema_arrow.field("c").type, column.type)
        table = _read(path, "parquet", limits=Limits(maxColumns=300, urlMaxBytes=20_000_000))
        self.assertEqual(table.schema.field("c").type, pa.string())
        self.assertEqual(table.column("c")[12345].as_py(), f"category-{12345 % kinds:030d}")

    def test_a_dictionary_inside_a_parquet_list_or_struct_is_decoded_too(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        d = pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], type=pa.int32()), pa.array(["a", "b"]))
        lists = pa.ListArray.from_arrays(pa.array([0, 1, 3], type=pa.int32()), d)
        pq.write_table(pa.table({"l": lists, "s": pa.StructArray.from_arrays([d], names=["x"]).slice(0, 2)}), path)
        table = _read(path, "parquet")
        self.assertEqual([c.cast(pa.string()).to_pylist() for c in table.columns], [['["a"]', '["b","a"]'], ['{"x":"a"}', '{"x":"b"}']])

    @parametrize(
        "build",
        [
            lambda d: pa.list_(d),
            lambda d: pa.large_list(d),
            lambda d: pa.list_(d, 2),
            lambda d: pa.struct([("x", d)]),
            lambda d: pa.map_(pa.string(), d),
            lambda d: pa.list_(pa.struct([("x", pa.map_(d, pa.list_(d)))])),
        ],
    )
    def test_a_dictionary_at_any_depth_of_a_nested_type_is_decoded_to_its_values(self, build):
        self.assertEqual(dlt_sync_support.dense_type(build(pa.dictionary(pa.int32(), pa.string()))), build(pa.string()))

    def test_a_parquet_footer_larger_than_its_cap_is_refused_before_it_is_parsed(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "PARQUET_FOOTER_MAX_BYTES", 500)
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({f"k{i}": [1] for i in range(100)}), path)
        monkeypatch.setattr(pq, "ParquetFile", _refuse)
        with self.assertRaisesRegex(Refusal, "footer is over") as raised:
            _read(path, "parquet")
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_parquet_that_decodes_past_the_cap_is_refused_as_it_is_read(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"id": [f"{i:08d}" * 10 for i in range(200_000)]}), path)
        with self.assertRaisesRegex(Refusal, "decoded") as raised:
            _read(path, "parquet", limits=Limits(maxColumns=300, urlMaxBytes=1_000_000))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_every_entry_that_types_a_part_as_shared_strings_caps_that_part(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_PART_MAX_BYTES", 100_000)
        path = tmp_path / "f.xlsx"
        extra = '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
        _shared_strings_workbook(path, 3000, 1, extra=extra)
        self.assertTrue(zipfile.ZipFile(path).getinfo("xl/worksheets/sheet1.xml").file_size > 100_000 > zipfile.ZipFile(path).getinfo("xl/sharedStrings.xml").file_size)
        with self.assertRaisesRegex(Refusal, "shared strings") as raised:
            _read(path, "xlsx", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_nested_columns_are_converted_to_json_in_slices_of_a_bounded_arrow_size(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(dlt_sync_support, "NESTED_SLICE_BYTES", 20_000)
        lists = pa.ListArray.from_arrays(pa.array(range(0, 1000 * 200 + 1, 200), type=pa.int32()), pa.repeat(1.5, 1000 * 200))
        batch = pa.RecordBatch.from_arrays([pa.array(range(1000)), lists], names=["id", "l"])
        slices = list(dlt_sync_support.nested_to_json(batch))
        self.assertEqual(sum(b.num_rows for b in slices), 1000)
        self.assertGreaterEqual(len(slices), 80)
        self.assertTrue(all(b.num_rows == 1 or b.column(1).storage.nbytes < 20_000 * 8 for b in slices))
        self.assertTrue(all(b.schema.field("l").type == pa.json_() for b in slices))

    @parametrize("shape", ["array", "ndjson"])
    @parametrize(
        ("later", "kind"),
        [
            ([{"v": 0.5}], pa.float64()),
            ([{"v": "A1"}], pa.string()),
            ([{"v": {"a": 1}}], pa.string()),
            ([{"v": 2**70}], pa.string()),
        ],
    )
    def test_a_json_key_has_one_type_for_the_whole_file_not_the_one_its_first_batch_suggests(self, shape, later, kind):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = _after_the_first_batch(tmp_path, monkeypatch, shape, _EARLY + later)
        batches = list(url.batches(path, {"format": "json"}, JSON_LIMITS))
        self.assertEqual(len(batches), 2)
        self.assertEqual({b.schema.field("v").type for b in batches}, {kind})

    @parametrize("shape", ["array", "ndjson"])
    def test_a_json_string_key_that_turns_into_an_object_after_the_first_batch_is_text_with_the_string_as_it_is(self, shape):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = _after_the_first_batch(tmp_path, monkeypatch, shape, [{"v": "x"}] * 10 + [{"v": {"a": 1}}])
        table = pa.Table.from_batches(list(url.batches(path, {"format": "json"}, JSON_LIMITS)))
        self.assertEqual(table.column("v").to_pylist(), ["x"] * 10 + ['{"a":1}'])

    def test_a_json_key_that_is_null_throughout_stays_null_and_one_first_seen_late_is_typed(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = _after_the_first_batch(tmp_path, monkeypatch, "ndjson", [{"n": None, "v": i} for i in range(10)] + [{"n": None, "late": 2.5}, {"late": 3}])
        batches = list(url.batches(path, {"format": "json"}, JSON_LIMITS))
        self.assertEqual([b.schema.field("n").type for b in batches], [pa.null(), pa.null()])
        self.assertEqual(batches[1].schema.field("late").type, pa.float64())
        self.assertEqual(batches[1].column("late").to_pylist(), [2.5, 3.0])

    def test_a_workbook_column_of_whole_numbers_then_a_fraction_is_float_throughout(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "BATCH_ROWS", 10)
        path = tmp_path / "f.xlsx"
        _workbook(path, [["price"], *([i] for i in range(10)), [0.5]])
        batches = list(url.batches(path, {"format": "xlsx"}, JSON_LIMITS))
        self.assertEqual([b.schema.field("price").type for b in batches], [pa.float64(), pa.float64()])

    @parametrize(("values", "kind"), TYPE_MIXES)
    @parametrize("order", ["as written", "reversed"])
    def test_a_key_has_the_type_its_set_of_kinds_names_whatever_order_they_came_in(self, values, kind, order):
        values = values if order == "as written" else values[::-1]
        self.assertEqual(url._key_types(iter([({"v": v}, 1) for v in values]), 300), {"v": kind})

    def test_a_json_key_of_floats_and_an_int_a_float_cannot_hold_is_text_with_the_ints_digits(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text('{"v": 1.5}\n{"v": 9007199254740993}\n{"v": 3}\n')
        table = _read(path, "json")
        self.assertEqual(table.schema.field("v").type, pa.string())
        self.assertEqual(table.column("v").to_pylist(), ["1.5", "9007199254740993", "3"])

    @parametrize("shape", ["array", "ndjson"])
    def test_a_json_key_with_a_number_a_double_would_round_is_text_with_the_digits_the_file_had(self, shape):
        tmp_path = self.tmp_path()
        rows = ['{"v": 1.5, "w": 0.25}', '{"v": 0.1000000000000000055511151231257827, "w": 0.30000000000000004}', '{"v": 2, "w": 1e3}']
        path = tmp_path / "f.json"
        path.write_text("[" + ",".join(rows) + "]" if shape == "array" else "\n".join(rows) + "\n")
        table = _read(path, "json")
        self.assertEqual(table.schema.field("v").type, pa.string())
        self.assertEqual(table.column("v").to_pylist(), ["1.5", "0.1000000000000000055511151231257827", "2"])
        self.assertEqual(table.schema.field("w").type, pa.float64())
        self.assertEqual(table.column("w").to_pylist(), [0.25, 0.30000000000000004, 1000.0])

    def test_a_json_number_a_double_would_overflow_arrives_as_the_text_it_was_written_with(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text('{"v": 1e400}\n{"v": 2.5E+3}\n')
        table = _read(path, "json")
        self.assertEqual(table.column("v").to_pylist(), ["1e400", "2500.0"])

    def test_a_number_a_double_would_round_inside_a_nested_json_value_keeps_its_digits_as_text(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.json"
        path.write_text('{"o": {"v": 0.1000000000000000055511151231257827, "w": 0.5}}\n')
        table = _read(path, "json")
        self.assertEqual(table.column("o").cast(pa.string())[0].as_py(), '{"v":"0.1000000000000000055511151231257827","w":0.5}')

    @parametrize(("unit", "ticks", "seconds"), [("s", 5, 5.0), ("ms", 1500, 1.5), ("us", 1_500_000, 1.5), ("ns", 2_500_000_000, 2.5)])
    def test_a_parquet_duration_is_float_seconds_in_every_unit(self, unit, ticks, seconds):
        path = self.tmp_path() / "f.parquet"
        pq.write_table(pa.table({"d": pa.array([ticks, None, -ticks], pa.duration(unit))}), path)
        table = _read(path, "parquet")
        self.assertEqual(table.schema.field("d").type, pa.float64())
        self.assertEqual(table.column("d").to_pylist(), [seconds, None, -seconds])

    @parametrize(("unit", "ticks"), DURATIONS_THAT_CONVERT)
    def test_a_parquet_duration_whose_shortest_decimal_is_the_value_in_the_file_converts_whatever_its_size(self, unit, ticks):
        path = self.tmp_path() / "f.parquet"
        pq.write_table(pa.table({"d": pa.array([1, ticks, None], pa.duration(unit))}), path)
        seconds = _read(path, "parquet").column("d").to_pylist()
        exponent = DURATION_EXPONENTS[unit]
        self.assertEqual((seconds[0], seconds[2]), (1 / 10**exponent, None))
        self.assertEqual(Decimal(repr(seconds[1])), Decimal(ticks).scaleb(-exponent))

    @parametrize(("unit", "ticks"), DURATIONS_THAT_ARE_REFUSED)
    def test_a_parquet_duration_whose_shortest_decimal_is_another_value_is_refused_naming_its_column(self, unit, ticks):
        path = self.tmp_path() / "f.parquet"
        pq.write_table(pa.table({"n": pa.array([1], pa.int8()), "took": pa.array([ticks], pa.duration(unit))}), path)
        with self.assertRaisesRegex(Refusal, "column 'took'") as refused:
            _read(path, "parquet")
        self.assertEqual(refused.exception.code, "source-error")

    @parametrize(("unit", "exponent"), list(DURATION_EXPONENTS.items()))
    def test_a_duration_under_10_pow_15_ticks_is_divided_in_arrow_and_agrees_with_the_per_value_rule(self, unit, exponent):
        rng = random.Random(7)
        limit = 10**15
        ticks = [sign * rng.randrange(limit - 10**9, limit) for _ in range(2000) for sign in (1, -1)] + [limit - 1, 1 - limit]
        batch = pa.RecordBatch.from_arrays([pa.array(ticks, pa.duration(unit))], names=["d"])
        for n, seconds in zip(ticks, url._seconds(batch).column(0).to_pylist(), strict=True):
            self.assertEqual(seconds, n / 10**exponent)
            self.assertEqual(Decimal(repr(seconds)), Decimal(n).scaleb(-exponent), n)

    def test_a_duration_is_judged_per_value_so_a_good_value_beside_a_refused_one_neither_saves_it_nor_is_condemned(self):
        path = self.tmp_path() / "f.parquet"
        pq.write_table(pa.table({"d": pa.array([5_000_000_000, 17_280_000_000_000_001], pa.duration("ns"))}), path)
        with self.assertRaisesRegex(Refusal, "column 'd'"):
            _read(path, "parquet")
        pq.write_table(pa.table({"d": pa.array([5_000_000_000, 17_280_000_000_000_000], pa.duration("ns"))}), path)
        self.assertEqual(_read(path, "parquet").column("d").to_pylist(), [5.0, 17_280_000.0])

    def test_an_xlsx_duration_cell_is_float_seconds(self):
        path = self.tmp_path() / "f.xlsx"
        _workbook(path, [["n", "d"], [1, timedelta(hours=1, minutes=2, seconds=3)], [2, timedelta(days=2)], [3, None]])
        table = _read(path, "xlsx")
        self.assertEqual(table.schema.field("d").type, pa.float64())
        self.assertEqual(table.column("d").to_pylist(), [3723.0, 172800.0, None])
        values = [timedelta(hours=1, microseconds=5), timedelta(days=21916, microseconds=123456), None, -timedelta(days=2)]
        seconds = url._column(values, pa.duration("us"), "took").to_pylist()
        self.assertEqual([None if v is None else Decimal(repr(v)) for v in seconds], [Decimal("3600.000005"), Decimal("1893542400.123456"), None, Decimal("-172800.0")])

    def test_a_column_of_dates_and_datetimes_keeps_each_datetimes_time_and_a_date_is_midnight(self):
        column = url._column([date(2024, 1, 2), _NOON, None], pa.timestamp("us"))
        self.assertEqual(column.to_pylist(), [datetime(2024, 1, 2), _NOON, None])

    def test_a_value_that_is_not_the_columns_type_raises_rather_than_becoming_text(self):
        with self.assertRaises((pa.ArrowInvalid, pa.ArrowTypeError)):
            url._column([1, "a"], pa.int64())

    def test_a_workbook_column_of_datetimes_is_a_timestamp(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["at"], [_NOON], [datetime(2024, 1, 3)]])
        table = _read(path, "xlsx")
        self.assertEqual(table.schema.field("at").type, pa.timestamp("us"))
        self.assertEqual(table.column("at").to_pylist(), [_NOON, datetime(2024, 1, 3)])

    @parametrize("constant", ["NaN", "Infinity", "-Infinity"])
    @parametrize("text", ['[{"x": %s}]', '{"x": {"a": [1, %s]}}\n'])
    def test_a_nan_or_infinity_is_not_json_so_the_file_is_refused(self, constant, text):
        path = self.tmp_path() / "f.json"
        path.write_text(text % constant)
        with self.assertRaisesRegex(ValueError, f"{constant} is not JSON"):
            _read(path, "json")

    def test_parquet_bytes_inside_a_nested_value_are_base64_and_a_nan_is_null(self):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        table = pa.table(
            {
                "s": pa.array([{"b": b"\x00\xffab", "f": float("nan")}], type=pa.struct([("b", pa.binary()), ("f", pa.float64())])),
                "l": pa.array([[1.5, float("inf")]], type=pa.list_(pa.float64())),
            }
        )
        pq.write_table(table, path)
        read = _read(path, "parquet")
        self.assertEqual(_text(read, "s"), ['{"b":"AP9hYg==","f":null}'])
        self.assertEqual(_text(read, "l"), ["[1.5,null]"])

    @parametrize(
        ("key_type", "key", "text"),
        [
            (pa.timestamp("us"), datetime(2024, 1, 2, 3, 4, 5), '{"2024-01-02 03:04:05":1}'),
            (pa.binary(), b"\x00\xffab", '{"AP9hYg==":1}'),
            (pa.date32(), date(2024, 1, 2), '{"2024-01-02":1}'),
            (pa.int32(), 7, '{"7":1}'),
            (pa.bool_(), True, '{"true":1}'),
        ],
    )
    def test_a_parquet_map_with_keys_that_are_not_text_is_json_with_its_keys_as_text(self, key_type, key, text):
        tmp_path = self.tmp_path()
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"m": pa.array([[(key, 1)]], type=pa.map_(key_type, pa.int64()))}), path)
        self.assertEqual(_text(_read(path, "parquet"), "m"), [text])

    def test_a_workbook_whose_styles_part_outgrows_its_cap_is_refused_without_being_decoded(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "XLSX_PART_MAX_BYTES", 100_000)
        plain = tmp_path / "plain.xlsx"
        _workbook(plain, [["id"], [1]])
        path = tmp_path / "f.xlsx"
        with zipfile.ZipFile(plain) as source, zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as target:
            for member in source.infolist():
                target.writestr(member.filename, source.read(member) if member.filename != "xl/styles.xml" else "<styleSheet><!--" + "x" * 200_000 + "--></styleSheet>")
        self.assertTrue(zipfile.ZipFile(path).getinfo("xl/styles.xml").file_size > 100_000 > path.stat().st_size)
        monkeypatch.setattr(openpyxl, "load_workbook", _refuse_to_decode)
        with self.assertRaisesRegex(Refusal, "styles") as raised:
            _read(path, "xlsx", JSON_LIMITS)
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_a_workbook_is_opened_without_reading_the_workbooks_it_links_to(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        path = tmp_path / "f.xlsx"
        _workbook(path, [["id"], [1]])
        opened = []
        real = openpyxl.load_workbook
        monkeypatch.setattr(openpyxl, "load_workbook", lambda *a, **k: opened.append(k) or real(*a, **k))
        _read(path, "xlsx")
        self.assertTrue(opened)
        self.assertTrue(all(k.get("keep_links") is False for k in opened))

    @parametrize(("items", "code"), [(10_000, None), (40_000, "stream-too-large")])
    def test_a_single_parquet_row_is_converted_whole_up_to_the_value_cap_and_too_large_past_it(self, items, code):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(dlt_sync_support, "NESTED_SLICE_BYTES", 20_000)
        monkeypatch.setattr(dlt_sync_support, "MAX_NESTED_ROW_BYTES", 200_000)
        path = tmp_path / "f.parquet"
        pq.write_table(pa.table({"l": pa.array([list(range(items))], type=pa.list_(pa.int64()))}), path)
        if code is None:
            self.assertEqual(_read(path, "parquet").num_rows, 1)
            return
        with self.assertRaisesRegex(Refusal, "nested values") as raised:
            _read(path, "parquet")
        self.assertEqual(raised.exception.code, code)

    def test_a_syntax_error_in_a_json_array_is_malformed_however_large_the_file_after_it(self):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "MAX_OBJECT_BYTES", 4_000)
        monkeypatch.setattr(url, "DOWNLOAD_CHUNK", 1_000)
        path = tmp_path / "f.json"
        row = json.dumps({"a": "x" * 100})
        path.write_text('[{"a": 1 2},' + ",".join([row] * 200) + "]")
        with self.assertRaises(json.JSONDecodeError):
            list(url._array_rows(path))

    @parametrize("prefix", ['{"a": "', '{"a": ["x",'])
    def test_a_value_cut_off_by_the_end_of_a_full_buffer_is_too_large(self, prefix):
        tmp_path = self.tmp_path()
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "MAX_OBJECT_BYTES", 4_000)
        monkeypatch.setattr(url, "DOWNLOAD_CHUNK", 1_000)
        path = tmp_path / "f.json"
        path.write_text("[" + prefix + "x" * 9_000 if prefix == '{"a": "' else "[" + prefix + ",".join(['"x"'] * 4_000))
        with self.assertRaisesRegex(Refusal, "object or line") as raised:
            list(url._array_rows(path))
        self.assertEqual(raised.exception.code, "stream-too-large")

    def test_the_cap_on_columns_is_the_childs(self):
        import dlt_sync

        self.assertEqual(url.MAX_COLUMNS, dlt_sync.MAX_COLUMNS)
        self.assertEqual(Limits().maxColumns, dlt_sync.MAX_COLUMNS)

    def test_the_download_is_a_0600_file_straight_in_the_temp_directory_and_removed_after_the_read(self):
        monkeypatch = self.monkeypatch()
        seen = {}

        def download(target, dest, max_bytes, session=None, params=None):
            seen.update(mode=dest.stat().st_mode & 0o777, parent=dest.parent, dest=dest)
            dest.write_bytes(b"id,name\n1,a\n")

        monkeypatch.setattr(url, "download", download)
        batches = list(url.pull(_request(_settings())))
        self.assertEqual(pa.Table.from_batches(batches).column("id").to_pylist(), [1])
        self.assertEqual((seen["mode"], seen["parent"]), (0o600, Path(tempfile.gettempdir())))
        self.assertFalse(seen["dest"].exists())

    def test_the_download_is_removed_when_the_read_fails_too(self):
        monkeypatch = self.monkeypatch()
        seen = {}

        def download(target, dest, max_bytes, session=None, params=None):
            seen["dest"] = dest
            dest.write_bytes(b"not,a\n")

        monkeypatch.setattr(url, "download", download)
        monkeypatch.setattr(url, "batches", lambda *_: (_ for _ in ()).throw(ValueError("unreadable")))
        with self.assertRaises(ValueError):
            list(url.pull(_request(_settings())))
        self.assertFalse(seen["dest"].exists())

    def test_the_staging_check_runs_once_per_chunk_of_the_download_and_a_refusal_stops_it(self):
        monkeypatch = self.monkeypatch()
        tmp_path = self.tmp_path()
        self.assertEqual(url.DOWNLOAD_CHECK_BYTES, 8 << 20)
        monkeypatch.setattr(url, "DOWNLOAD_CHECK_BYTES", 100)
        calls = []
        monkeypatch.setattr(dlt_sync_support, "staging_check", lambda: calls.append(1))

        class Counting(_Reply):
            read = 0

            def iter_content(self, _size):
                for chunk in self._chunks:
                    self.read += 1
                    yield chunk

        reply = Counting(200, {}, [b"x" * 60] * 10)
        url.download("https://example.test/a", tmp_path / "f", 10_000, _Session(reply))
        self.assertEqual((len(calls), reply.read), (6, 10))  # every second chunk takes the written bytes past another 100, and one check follows the close

        calls.clear()
        url.download("https://example.test/a", tmp_path / "f", 10_000, _Session(Counting(200, {}, [b"x" * 60])))
        self.assertEqual(len(calls), 1)  # under one interval, only the check after the file is closed sees the bytes

        def refuse():
            raise RuntimeError("the staging is full")

        monkeypatch.setattr(dlt_sync_support, "staging_check", refuse)
        reply = Counting(200, {}, [b"x" * 60] * 10)
        with self.assertRaises(RuntimeError):
            url.download("https://example.test/a", tmp_path / "f", 10_000, _Session(reply))
        self.assertEqual(reply.read, 2)

        reply = Counting(200, {}, [b"x" * 60])
        with self.assertRaises(RuntimeError):
            url.download("https://example.test/a", tmp_path / "f", 10_000, _Session(reply))

    def test_the_runners_staging_budget_stops_a_download_through_the_support_hook(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "DOWNLOAD_CHECK_BYTES", 100)
        monkeypatch.setattr(dlt_sync, "STAGING_BUDGET", dlt_sync.Budget(limit=100, used=1000))  # already over: the first check refuses

        class Counting(_Reply):
            read = 0

            def iter_content(self, _size):
                for chunk in self._chunks:
                    self.read += 1
                    yield chunk

        reply = Counting(200, {}, [b"x" * 60] * 10)
        with self.assertRaises(dlt_sync.StagingFull):
            url.download("https://example.test/a", self.tmp_path() / "f", 10_000, _Session(reply))
        self.assertEqual(reply.read, 2, "the download went on past the first check")

    def test_the_address_space_is_held_to_the_bound_while_the_file_is_read_and_put_back_after(self):
        directory = self.tmp_path()
        script = tmp_script(directory)
        done = subprocess.run([sys.executable, str(script), str(SCRIPTS)], cwd=directory, capture_output=True, text=True, timeout=120)
        self.assertEqual((done.returncode, done.stdout.strip()), (0, "bounded"), done.stderr[-2000:])

    def test_a_benign_file_is_read_inside_the_bound_on_a_host_with_many_cores(self):
        directory = self.tmp_path()
        script = tmp_script(directory, THREADS_SCRIPT)
        env = {**os.environ, "OMP_NUM_THREADS": "64"}
        done = subprocess.run([sys.executable, str(script), str(SCRIPTS), "warm"], cwd=directory, env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual((done.returncode, done.stdout.split()[:1]), (0, ["read"]), done.stderr[-2000:])

    def test_a_read_starts_no_arrow_threads_even_on_a_host_with_many_cores(self):
        directory = self.tmp_path()
        script = tmp_script(directory, THREADS_SCRIPT)
        env = {**os.environ, "OMP_NUM_THREADS": "64"}
        done = subprocess.run([sys.executable, str(script), str(SCRIPTS), "cold"], cwd=directory, env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual((done.returncode, done.stdout.split()[:1]), (0, ["read"]), done.stderr[-2000:])

    def test_a_bound_that_cannot_be_applied_says_so_once_on_stderr_and_reads_unbounded(self):
        import contextlib
        import io
        import resource

        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "virtual_size", lambda: None)
        before = resource.getrlimit(resource.RLIMIT_AS)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            with url.memory_bound():
                self.assertEqual(resource.getrlimit(resource.RLIMIT_AS), before)
        self.assertEqual(err.getvalue().splitlines(), ["url: the address-space bound could not be applied, so this read is unbounded"])

    def test_a_read_that_runs_out_of_memory_is_too_large_where_a_bare_memory_error_is_not(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(url, "download", lambda *_, **__: "text/csv")

        def out_of_memory(*_):
            raise MemoryError

        monkeypatch.setattr(url, "batches", out_of_memory)
        with self.assertRaisesRegex(Refusal, "takes over 3072 MiB of memory") as raised:
            list(url.pull(dlt_sync_support.PullRequest({"url": "https://example.test/f"}, {}, None)))
        self.assertEqual(raised.exception.code, "stream-too-large")
        self.assertEqual(dlt_sync.child_code(MemoryError()), "source-error")
