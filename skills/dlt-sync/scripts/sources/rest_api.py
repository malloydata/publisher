"""One resource of a REST API, read through dlt's `rest_api_resources`, as one stream `rows`.

    settings: base_url          https, with no user, query or fragment
              path              under base_url, which this module joins it to
              method            optional: GET or POST
              params, headers   optional: names to strings; no two settings send one query parameter
              json              optional, with POST: the body
              data_selector     the path to a page's rows: `$`, keys and single indexes, a key with other characters written `['a b']`,
                                with at most one `[*]`. A page fails where it finds nothing, not even an empty list, or not one row in
                                each element of the `[*]` list; an index reads that one element and no other
              missing_is_empty  optional: a page that holds the selector's parent but not its last key, or null
                                for the list, is empty, and so is a 204
              columns           optional: column to the path of its field in a row, with no `[*]`; else the field whose snake_case name matches
              primary_key       optional: the merge key with a cursor, else the key of the replace
              cursor            optional: the column the request is bounded by; the stream is then merged
              cursor_param, cursor_end_param, cursor_format
                                optional: the parameters the bounds go in, and how one is written; the start goes in cursor_param or a placeholder
              paginator         `type` and that paginator's options, as dlt names them; a `*_path` is a path as a column's is,
                                and a `*_body_path` is keys joined by dots
    secrets:  the fields of a bearer, api_key, http_basic or oauth2_client_credentials credential; only the session reads them

A start is sent one unit of `cursor_format` early, since an API may give only what comes after it. Under `date`, and for
a `date` or `timestamp` cursor in any format, both bounds are sent a day wider too, since an API may read a day, or show
a day or a time with no offset, in its own zone. The bounds may also stand in a string of `params`, `headers` or `json`
as `{incremental.start_value}` and `{incremental.end_value}`. The module fills them in and gives dlt no `incremental`,
whose comparison of a row's value as text drops rows; the child drops the rows outside a range itself. Every other brace
is sent as written.

A pull lands every row the API gives for the range or fails: each row is an object that holds a declared column, and a
paginator that would loop, or read more than EMPTY_PAGES_MAX pages in a row with no rows, fails it. However it stops, a
pull is held to the newest `has_more_path` and `total_path` the API sent: a true, a total above the position reached, or
one below the rows read fails it. `total_path` counts rows under `offset` and pages under `page_number`, as a whole
number or its digits; leave it out if the API counts one page too many. `maximum_page` and `maximum_offset` truncate: a
pull that reaches one passes, with the rows after it left out, so neither goes with a `cursor`.
`references/builtin-sources.md` lists what an API can leave out or get wrong and not be caught.
An `offset` of 1 means that the API counts from 1; a larger one skips rows, as a `page` above `base_page` does, so
neither goes with a `cursor`.
`offset` and `page_number` count from the front, so a row that moves to a page already read is missed: a `total_path`
that falls fails the pull, and nothing else shows it.
Under `offset`, set `limit` to the API's documented maximum and give `total_path` or `has_more_path`: a page under
`limit`, before any full one, fails if either says there is more, or if the next page with rows is under it too. Else
nothing shows the rows it lacks.
`keyset` pages a list sorted by the `cursor`, from the last row read. Every request it makes sends a start, 1970-01-01
with no boundary. Set its `limit` to the API's maximum too: a last page that the API caps below `limit` can hide rows.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import math
import re
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, time, timedelta
from fractions import Fraction
from typing import Any

import dlt_sync_credentials
import dlt_sync_support
from dlt.common import jsonpath
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.common.utils import str2bool
from dlt.sources.helpers import requests as dlt_requests
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    BaseReferencePaginator,
    HeaderCursorPaginator,
    HeaderLinkPaginator,
    JSONLinkPaginator,
    JSONResponseCursorPaginator,
    OffsetPaginator,
    PageNumberPaginator,
    RangePaginator,
    SinglePagePaginator,
)
from dlt.sources.rest_api import rest_api_resources
from jsonpath_ng.jsonpath import Child, Fields, Root, Wildcard

Refusal = dlt_sync_support.Refusal

START, END = "{incremental.start_value}", "{incremental.end_value}"
_PLACEHOLDER = re.compile(f"({re.escape(START)}|{re.escape(END)})")
_STRAY = ("{incremental.", "{resources.")
# The most a page may hold once decoded: it is parsed whole.
PAGE_MAX_BYTES = 128 << 20
# The most pages in a row that may hold no rows: a source that always says there are more would else not end.
EMPTY_PAGES_MAX = 1000
# Where a pull with no boundary starts if its request must hold one: a placeholder cannot be left out, and an API may answer `keyset` with only its newest rows.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)
UNITS = {"rfc3339": timedelta(seconds=1), "date": timedelta(days=1), "unix": timedelta(seconds=1), "unix_ms": timedelta(milliseconds=1)}


def _any_case(word: str) -> str:
    """`word` as a pattern that takes either case and `_` for `-`, without a flag, which not every regex dialect has."""
    return "".join(f"[{c.upper()}{c}]" if c.isalpha() else "[-_]" if c == "-" else c for c in word)


_X, _HTTP, _OVERRIDE = _any_case("x-"), _any_case("http-"), _any_case("-override")
_REFUSED_HEADERS = "|".join(
    [*map(_any_case, ("authorization", "cookie", "host", "content-length", "transfer-encoding", "connection")), f"(?:{_X})?(?:{_HTTP})?{_any_case('method')}(?:{_OVERRIDE})?"]
)
# An HTTP token, so no space or colon dresses a refused name up as another.
HEADER_NAME = rf"^(?!(?:{_REFUSED_HEADERS})$|{_any_case('proxy-')})[!#$%&'*+.^_`\|~0-9A-Za-z\-]+$"
# `_method`, which some APIs read as the method; nor, as a key, a placeholder.
PARAM_NAME = rf"^(?!_{_any_case('method')}$)(?![\s\S]*\{{(?:incremental|resources)\.)[\s\S]+$"
# No `{incremental.` or `{resources.` starts here but one of the two placeholders.
_NO_STRAY = r"(?!\{incremental\.(?!(?:start|end)_value\})|\{resources\.)"
VALUE = rf"^(?:{_NO_STRAY}[\s\S])*$"
# As VALUE, and only what a header line carries as written: no control character, no space at an end, nothing past Latin-1.
HEADER_VALUE = rf"^(?! )(?![\s\S]* $)(?:{_NO_STRAY}[\x20-\x7e\xa0-\xff])*$"
TEXT = r"^[\s\S]+$"
BASE_URL = r"^https://[^\s\x00-\x1f\x7f/?#@\\{}]+(/[^\s\x00-\x1f\x7f?#{}]*)?$"
# No scheme, `//`, `?`, `#`, brace or `..` segment, written plainly or percent-encoded.
PATH = r"^(?![A-Za-z][A-Za-z0-9+.\-]*:)(?![\s\S]*//)(?!(?:[\s\S]*/)?(?:\.|%2[Ee]){2}(?:/|$))[^\s\x00-\x1f\x7f?#{}]+$"

# One key: a bare name, or a quoted one in brackets. `where` and `wherenot` are the parser's own words.
_NAME = r"(?!(?:where|wherenot)(?![A-Za-z0-9_@-]))@?[A-Za-z_][A-Za-z0-9_@-]*"
_BRACKET = r"""\[(?:-?[0-9]+|'(?!\*')[^'"`\\\x00-\x1f\x7f]+'|"(?!\*")[^'"`\\\x00-\x1f\x7f]+")\]"""
_STEP = rf"(?:\.{_NAME}|{_BRACKET})"
FIELD_PATH = rf"^(?:\$|{_NAME}|{_BRACKET}){_STEP}*$"
ROWS_PATH = rf"^(?:(?:\$|{_NAME}|{_BRACKET}){_STEP}*(?:\[\*\]{_STEP}*)?|\[\*\]{_STEP}*)$"
# dlt writes these by splitting on dots, so a bracket or `$` would be sent as part of a key.
BODY_PATH = r"^[A-Za-z_@][A-Za-z0-9_@-]*(?:\.[A-Za-z_@][A-Za-z0-9_@-]*)*$"


def _default(value: Any, *paginators: str, unless: str | None = None) -> dict[str, Any]:
    return {"value": value, "when": {"type": list(paginators), **({unless: None} if unless else {})}}


def _required(*paginators: str) -> dict[str, Any]:
    return {"required": True, "when": {"type": list(paginators)}}


def _option(kind: str, *defaults: Mapping[str, Any], **rule: Any) -> dict[str, Any]:
    """An option of `paginator`: it belongs to the types its `defaults` name."""
    return {"type": kind, **rule, "defaults": list(defaults)}


class KeysetPaginator(BasePaginator):
    """Pages a list that the API sorts by the cursor and bounds by an inclusive start: each page starts at the last row of the one before, rounded down to a unit of `cursor_format`.

    It fails a list it cannot tell is whole. An instant is a whole number of microseconds since the epoch."""

    def __init__(self, limit: int, limit_param: str | None = None, limit_body_path: str | None = None) -> None:
        super().__init__()
        if limit_param and limit_body_path:
            raise ValueError("either 'limit_param' or 'limit_body_path' must be provided, not both")  # as dlt's own paginators refuse it
        self.limit, self.limit_param, self.limit_body_path = limit, limit_param, limit_body_path
        self._last: set[tuple[int, str]] | None = None  # the rows of the last page
        self._size = self._largest = 0  # the rows in the last page, and in the largest
        self._capped = False  # new rows followed a page under `limit`, so the API's own cap is lower
        self._probes = 0  # the requests sent past the last page, to prove it whole
        self._stop = 0  # the start of that last page

    def bind(self, request: dlt_sync_support.PullRequest, paths: Mapping[str, Any]) -> None:
        """Gives it the range and how to read a row and write a start, as functions, which dlt's deep copy of a paginator leaves as they are."""
        self._cursor = cursor = request.settings["cursor"]
        kind, cursor_format = request.columns[cursor], _cursor_format(request)
        self._unit, self._end = UNITS["date" if kind == "date" else cursor_format] // MICROSECOND, _micros(request.window[1])
        # An API that takes milliseconds may still compare or show whole seconds.
        self._whole = max(self._unit, UNITS["unix"] // MICROSECOND)
        self._finer = "" if kind == "date" or cursor_format == "unix_ms" else "use a finer cursor_format if the API accepts one, "
        # An API may start a day in another time zone, or filter on milliseconds and show whole seconds.
        self._slack = self._unit if cursor_format in ("date", "unix_ms") else 0
        read = dict.fromkeys([cursor, *request.settings["primary_key"]], "")

        def row_of(row: Any) -> tuple[int, str]:
            cut = _columns(row, read, paths, False, set())
            value = dlt_sync_support.convert_value(cut.get(cursor), kind, True, cursor)
            if value is None:
                raise Refusal(f"a row has no value for the cursor {cursor}, so its place in the list is not known", "use a cursor that every row has, or another paginator", "type-mismatch")
            return _micros(value), json.dumps([cut.get(column) for column in read], sort_keys=True, default=str)

        self._row_of = row_of
        self._parts = lambda start: _request_parts(request, EPOCH + start * MICROSECOND)
        self._text = lambda start: _bound(EPOCH + start * MICROSECOND, cursor_format, kind)
        start = _bounds(request, {})[1][START]
        sent = start * (UNITS[cursor_format] // MICROSECOND) if isinstance(start, int) else _micros(datetime.fromisoformat(start))
        self._sent = sent // self._unit * self._unit  # the start of the page asked for

    def init_request(self, request: Any) -> None:
        if self.limit_body_path:
            RangePaginator._update_request_with_body_path(request, self.limit_body_path, self.limit)
        else:
            RangePaginator._update_request_with_param_name(request, self.limit_param, self.limit)

    def update_request(self, request: Any) -> None:
        parts = self._parts(self._sent)
        request.params = {**(request.params or {}), **parts["params"]}
        if "headers" in parts:
            request.headers = {**(request.headers or {}), **parts["headers"]}
        if "json" in parts:
            request.json = parts["json"]
        self.init_request(request)

    def update_state(self, response: Any, data: list[Any] | None = None) -> None:
        rows = [self._row_of(row) for row in data or ()]
        if any(later < earlier for (earlier, _), (later, _) in itertools.pairwise(rows)):
            raise Refusal(f"the list is not sorted by {self._cursor}, oldest first, as the keyset paginator needs", "ask the API to sort by it, ascending, or use another paginator")
        if rows and rows[0][0] < self._sent - self._slack:
            raise Refusal(f"the API ignores the start of the range: a page asked for from {self._text(self._sent)} holds older rows", "check where the start goes and cursor_format against what the API takes, or use another paginator")
        new = set(rows) - (self._last or set())
        if self._probes:
            if any(at < self._end for at, _ in new):
                raise self._full(self._stop, self._unit if self._probes == 1 else self._whole)
            if data:
                data.clear()  # dlt hands this list on, and the page was asked for only to prove the last one whole
            # Rows already read may fill the page, and prove nothing of a later second or day: ask once more, from past theirs.
            later = -(-self._sent // self._whole) * self._whole
            self._has_next_page = bool(self._probes == 1 and rows and not new and later < self._end)
            self._probes, self._sent = 2, (self._sent // self._whole + 1) * self._whole
            return
        overlaps = self._last is None or len(new) < len(set(rows))
        if data and self._last:
            data[:] = [row for row, key in zip(data, rows) if key in new]  # dlt hands this list on, and the page before held the rest
        self._capped = self._capped or bool(self._last is not None and self._size < self.limit and new)
        self._last, self._size, self._largest = set(rows), len(rows), max(self._largest, len(rows))
        start = rows[-1][0] // self._unit * self._unit if rows else self._sent
        full = start <= self._sent and self._size >= (self._largest if self._capped else self.limit)
        if not overlaps:
            if full:  # an API with no stable order inside a unit gives other rows of it each time
                raise self._full(self._sent, self._unit)
            raise Refusal(
                "a page holds no row of the page before, though it starts at that page's last row: the row changed between the two requests, or the API leaves out the rows at the start",
                "run again; if it repeats, the API's start is exclusive, so use another paginator",
            )
        if not rows or rows[-1][0] >= self._end:
            self._has_next_page = False
            return
        if start > self._sent:
            self._sent = start
            return
        # The same start again would bring the same page, so either it is all there is or its unit holds more than a page.
        if full:
            raise self._full(self._sent, self._unit)
        self._stop = self._sent
        self._sent += self._unit
        self._has_next_page = self._sent < self._end
        self._probes = 1

    def _full(self, start: int, unit: int) -> Exception:
        name = next(name for name, width in (("day", "date"), ("second", "unix"), ("millisecond", "unix_ms")) if UNITS[width] // MICROSECOND == unit)
        return Refusal(
            f"the {name} from {self._text(start // unit * unit)} holds at least {self._size} rows, a full page, so rows may be missing",
            f"raise paginator.limit to the API's maximum, {self._finer}run again if rows arrived during the pull, or use another paginator",
        )


PAGINATORS: dict[str, type[BasePaginator]] = {
    "single_page": SinglePagePaginator,
    "page_number": PageNumberPaginator,
    "offset": OffsetPaginator,
    "keyset": KeysetPaginator,
    "cursor": JSONResponseCursorPaginator,
    "header_cursor": HeaderCursorPaginator,
    "header_link": HeaderLinkPaginator,
    "json_link": JSONLinkPaginator,
}
_PARAM_OPTION = {"pattern": PARAM_NAME, "role": "param_name"}
_TEXT_OPTION = {"pattern": TEXT}
_FIELD_OPTION = {"pattern": FIELD_PATH}
_BODY_OPTION = {"pattern": BODY_PATH}

# A `defaults` case applies where every entry of its `when` holds: `type` or `$cursorType` (the cursor column's declared type)
# is one listed, or the named sibling is unset (None). It gives a `value`, the sibling it is taken `from`, or says the option is `required`.
MANIFEST: dict[str, Any] = {
    "auth": ["bearer", "api_key", "http_basic", "oauth2_client_credentials"],
    "settings": {
        "base_url": {"type": "string", "required": True, "role": "address", "pattern": BASE_URL, "maxLength": 2048},
        "path": {"type": "string", "required": True, "pattern": PATH},
        "method": {"type": "string", "required": False, "role": "method", "enum": ["GET", "POST"], "default": "GET"},
        "params": {"type": "object", "required": False, "role": "params", "propertyNames": {"pattern": PARAM_NAME}, "additionalProperties": {"type": "string", "pattern": VALUE}},
        "headers": {"type": "object", "required": False, "role": "headers", "propertyNames": {"pattern": HEADER_NAME}, "additionalProperties": {"type": "string", "pattern": HEADER_VALUE}},
        "json": {"type": "object", "required": False},
        "data_selector": {"type": "string", "required": True, "pattern": ROWS_PATH},
        "missing_is_empty": {"type": "boolean", "required": False, "default": False},
        "columns": {"type": "object", "required": False, "additionalProperties": {"type": "string", "pattern": FIELD_PATH}},
        "primary_key": {"type": "array", "required": False, "role": "key"},
        "cursor": {"type": "string", "required": False, "role": "cursor", "pattern": TEXT},
        "cursor_param": {"type": "string", "required": False, **_PARAM_OPTION},
        "cursor_end_param": {"type": "string", "required": False, **_PARAM_OPTION},
        "cursor_format": {
            "type": "string",
            "required": False,
            "enum": ["rfc3339", "date", "unix", "unix_ms"],
            "defaults": [
                {"value": "unix", "when": {"$cursorType": ["number"]}},
                {"value": "date", "when": {"$cursorType": ["date"]}},
                {"value": "rfc3339", "when": {"$cursorType": ["timestamp", "timestamptz"]}},
            ],
        },
        "paginator": {
            "type": "object",
            "required": True,
            "valueKey": "type",
            "additionalProperties": False,
            "properties": {
                "type": {"type": "string", "enum": list(PAGINATORS)},
                "base_page": _option("integer", _required("page_number"), minimum=0),
                "page": _option("integer", {"from": "base_page", "when": {"type": ["page_number"]}}, minimum=0),
                "page_param": _option("string", _default("page", "page_number", unless="page_body_path"), **_PARAM_OPTION),
                "page_body_path": _option("string", _default(None, "page_number"), **_BODY_OPTION),
                "limit": _option("integer", _required("offset", "keyset"), minimum=1),
                "offset": _option("integer", _default(0, "offset"), minimum=0),
                "offset_param": _option("string", _default("offset", "offset", unless="offset_body_path"), **_PARAM_OPTION),
                "offset_body_path": _option("string", _default(None, "offset"), **_BODY_OPTION),
                "limit_param": _option("string", _default("limit", "offset", "keyset", unless="limit_body_path"), **_PARAM_OPTION),
                "limit_body_path": _option("string", _default(None, "offset", "keyset"), **_BODY_OPTION),
                "total_path": _option("string", _default(None, "page_number", "offset"), **_FIELD_OPTION),
                "maximum_page": _option("integer", _default(None, "page_number"), minimum=1),
                "maximum_offset": _option("integer", _default(None, "offset"), minimum=1),
                "stop_after_empty_page": _option("boolean", _default(True, "page_number", "offset"), _default(False, "cursor")),
                "has_more_path": _option("string", _default(None, "page_number", "offset", "cursor"), **_FIELD_OPTION),
                "cursor_path": _option("string", _required("cursor"), **_FIELD_OPTION),
                "cursor_param": _option("string", _default("cursor", "cursor", "header_cursor", unless="cursor_body_path"), **_PARAM_OPTION),
                "cursor_body_path": _option("string", _default(None, "cursor"), **_BODY_OPTION),
                "cursor_key": _option("string", _default("next", "header_cursor"), **_TEXT_OPTION),
                "links_next_key": _option("string", _default("next", "header_link"), **_TEXT_OPTION),
                "next_url_path": _option("string", _required("json_link"), **_FIELD_OPTION),
            },
        },
    },
    "secrets": {name: {"required": False} for name in ("token", "apiKey", "username", "password", "clientId", "clientSecret")},
    # With no `cursor`; with one the stream is merged, by `primary_key`.
    "streams": [{"name": "rows", "mode": "replace", "key": None, "cursor": None}],
}
_SETTINGS = MANIFEST["settings"]
# dlt's default naming, which the child matches a declared column with too.
_NAMING = NamingConvention()


def plan(settings: Mapping[str, Any]) -> dlt_sync_support.StreamPlan:
    """The stream's mode, and a refusal of every setting that only shows as a fault once read with another."""
    method, cursor = settings.get("method", _SETTINGS["method"]["default"]), settings.get("cursor")
    options: dict[str, Any] = {}
    if "paginator" in settings:
        options = _paginator_options(settings["paginator"])
        _paginator(settings["paginator"])
        body = next((name for name, value in options.items() if name.endswith("_body_path") and value), None)
        if method != "POST" and body:
            raise Refusal(f"paginator.{body} writes into the body, which only a POST has", "set method to POST, or use the parameter")
    if "json" in settings and method != "POST":
        raise Refusal("json is the body of a POST", "set method to POST, or remove json")
    maximum = next((name for name in ("maximum_page", "maximum_offset") if options.get(name) is not None), None)
    if cursor is not None and maximum:  # the next pull starts from the newest row landed, which may be past the ones left out
        raise Refusal(f"paginator.{maximum} leaves rows out of a pull, and with a cursor later pulls may never read them", "remove it, or leave cursor out")
    begins = next((name for name, first in (("page", options.get("base_page")), ("offset", 1)) if options.get(name) is not None and options[name] > first), None)
    if cursor is not None and begins:
        fix = "set paginator.base_page to the API's first number" if begins == "page" else "remove it"
        raise Refusal(f"paginator.{begins} starts past the first page, and with a cursor every pull leaves out the rows before it", f"{fix}, or leave cursor out")
    if "paginator" in settings and settings["paginator"]["type"] == "keyset":
        if cursor is None:
            raise Refusal("cursor is needed by the keyset paginator", "set cursor, or use another paginator")
        if options["limit"] < 2:
            raise Refusal("paginator.limit is under 2, and the keyset paginator would read every page of one row as full", "set it to the API's maximum")
    used: set[str] = set()
    for side in ("params", "headers", "json"):
        for text, key in _strings(settings.get(side, {})):
            parts = [text] if key else _PLACEHOLDER.split(text)
            used.update(part for part in parts if part in (START, END))
            if any(stray in part for part in parts for stray in _STRAY if part not in (START, END) or key):
                raise Refusal(f"{side} holds a placeholder that is not {START} or {END} in a value", "the two are the only ones")
    if cursor is None:
        for name in ("cursor_param", "cursor_end_param", "cursor_format"):
            if name in settings:
                raise Refusal(f"{name} is a setting of a cursor", "set cursor, or remove it")
        if used:
            raise Refusal("cursor is not set, and a bound placeholder needs it", "set cursor, or remove the placeholder")
    elif "cursor_param" not in settings and START not in used:
        raise Refusal("cursor_param or a start placeholder is needed to send the start of the range", f"set cursor_param, or write {START} in params, headers or json")
    sent: dict[str, str] = {}
    for setting, name in _query_parameters(settings, options):
        if name in sent:
            raise Refusal(f"{setting} and {sent[name]} send the same query parameter {name}", "rename one")
        sent[name] = setting
    ends = cursor is None or "cursor_end_param" in settings or END in used
    return dlt_sync_support.StreamPlan("replace" if cursor is None else "merge", tuple(settings.get("primary_key", ())), cursor, ends)


def pull(request: dlt_sync_support.PullRequest) -> Iterator[Any]:
    """The rows of one range, or of the whole stream, each cut to the declared columns."""
    settings = request.settings
    credential = request.session or dlt_sync_credentials.CredentialSession()
    paginator = settings["paginator"]
    columns = {column: path for column, path in settings.get("columns", {}).items() if path is not None}  # a null is unset
    if request.preview:  # its columns are what the author declares, so each must be a name the preview can give
        unfit = next((c for c in columns if not c.strip() or _NAMING.normalize_identifier(c) != c), None)
        if unfit is not None:
            use = _NAMING.normalize_identifier(unfit) if unfit.strip() else "a name with a letter or digit"
            raise Refusal(f"columns.{unfit} is not a column name in snake_case", f"name it {use}", "type-mismatch")
    else:
        undeclared = next((column for column in columns if column not in request.columns), None)
        if undeclared is not None:
            raise Refusal(f"columns.{undeclared} is a column the stream's type does not declare", "declare it, or remove the entry", "type-mismatch")
    _refuse_what_the_credential_sends(settings, _paginator_options(paginator), credential.sends)
    paths = {column: _jsonpath(path, f"columns.{column}") for column, path in columns.items()}
    pager = _paginator(paginator)
    if isinstance(pager, KeysetPaginator):
        pager.bind(request, paths)
    selector = _jsonpath(settings.get("data_selector", "$"), "data_selector")
    endpoint = {
        "path": f"{settings['base_url'].rstrip('/')}/{settings['path'].lstrip('/')}",
        "method": settings.get("method", _SETTINGS["method"]["default"]),
        "data_selector": settings["data_selector"],
        "paginator": _Checked(pager),
        "response_actions": [_page_check(selector, settings.get("missing_is_empty", False))],
        **_request_parts(request),
    }
    session = credential.open(dlt_requests.Client(raise_for_status=False).session, origin=settings["base_url"], page_max=PAGE_MAX_BYTES)
    (resource,) = rest_api_resources({"client": {"base_url": settings["base_url"], "session": session}, "resources": [{"name": "rows", "endpoint": endpoint}]})
    for row in resource:
        yield _columns(row, request.columns, paths, request.preview, credential.forms)


# ---------------------------------------------------------------------------- the request


def _request_parts(request: dlt_sync_support.PullRequest, start: datetime | None = None) -> dict[str, Any]:
    """The params, headers and json that ask for the range; from `start` where it is given, and then as dlt sends them, not as it reads them."""
    settings = request.settings
    params = dict(settings.get("params", {}))
    text, typed = _bounds(request, params, start)
    formats = start is None
    parts = {"params": _fill(params, text, formats=formats)}
    if "headers" in settings:
        parts["headers"] = _fill(settings["headers"], text, formats=formats)
    if "json" in settings:
        parts["json"] = _fill(settings["json"], text, typed, formats)
    return parts


def _cursor_format(request: dlt_sync_support.PullRequest) -> str:
    kind = request.columns[request.settings["cursor"]]
    return request.settings.get("cursor_format") or next(case["value"] for case in _SETTINGS["cursor_format"]["defaults"] if kind in case["when"]["$cursorType"])


def _micros(value: Any) -> int:
    """A cursor value or window end, seconds or a date or a time, as whole microseconds since the epoch, rounded down."""
    instant = dlt_sync_support.as_instant(value)
    return (instant - EPOCH) // MICROSECOND if isinstance(instant, datetime) else math.floor(Fraction(instant) * 10**6)


def _bounds(request: dlt_sync_support.PullRequest, params: dict[str, Any], start_at: datetime | None = None) -> tuple[Mapping[str, str], Mapping[str, Any]]:
    """What stands for each placeholder, as text and as a json value's whole string; the bounds a parameter takes go in `params`. `start_at` is sent as it is."""
    settings = request.settings
    if request.window is None:
        return {}, {}
    kind, cursor_format = request.columns[settings["cursor"]], _cursor_format(request)
    low, high = request.window
    # An API may read a date it is sent, or show a row's date or a time with no offset, in its own zone; the child drops what falls outside.
    margin = timedelta(days=1 if cursor_format == "date" or kind in ("date", "timestamp") else 0)
    # An API may send only what comes after its start, which would lose the rows on it for good.
    early = -margin - UNITS[cursor_format]
    if start_at is not None:
        low, early = start_at, timedelta()
    keyset = settings["paginator"]["type"] == "keyset"
    start = _bound(EPOCH, cursor_format, kind) if low is None else _bound(low, cursor_format, kind, early)
    if keyset and start_at is None:
        start = start or 1  # an API may read 0 as no start, and answer with its newest rows only
    end = _bound(high, cursor_format, kind, margin, upper=True)
    if "cursor_param" in settings and (low is not None or keyset):
        params[settings["cursor_param"]] = str(start)
    if request.send_end and "cursor_end_param" in settings:
        params[settings["cursor_end_param"]] = str(end)
    typed = {START: start, END: end}
    return {name: str(value) for name, value in typed.items()}, typed


def _bound(value: int | date | datetime, cursor_format: str, kind: str, margin: timedelta = timedelta(), upper: bool = False) -> int | str:
    """A bound, seconds or a date or an instant, as `cursor_format` writes it; a date is coarser than a bound, so an upper one rounds up to it."""
    if isinstance(value, int):
        moment = datetime.fromtimestamp(value, UTC)
    else:
        moment = value if isinstance(value, datetime) else datetime.combine(value, time(), UTC)
    if cursor_format == "date":
        day = moment.date()
        if upper and moment.time() != time():
            day += timedelta(days=1)
        return (day + margin).isoformat()
    moment += margin
    if cursor_format == "rfc3339":
        # A `timestamp` column holds no zone, so its bound is written with none.
        return moment.replace(tzinfo=None).isoformat() if kind == "timestamp" else moment.isoformat().replace("+00:00", "Z")
    return (moment - EPOCH) // UNITS[cursor_format]


def _strings(value: Any, key: bool = False) -> Iterator[tuple[str, bool]]:
    """Every string in `value`, with whether it is a key."""
    if isinstance(value, Mapping):
        for name, item in value.items():
            yield from _strings(name, True)
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)
    elif isinstance(value, str):
        yield value, key


def _fill(value: Any, text: Mapping[str, str], typed: Mapping[str, Any] | None = None, formats: bool = True) -> Any:
    """`value` with each placeholder replaced and, where dlt `formats` the request, every other brace doubled, which its `str.format` undoes."""
    if isinstance(value, Mapping):
        return {_fill(name, text, formats=formats): _fill(item, text, typed, formats) for name, item in value.items()}
    if isinstance(value, list):
        return [_fill(item, text, typed, formats) for item in value]
    if not isinstance(value, str):
        return value
    if typed and value in typed:
        return typed[value]
    return "".join(text[part] if part in text else part.replace("{", "{{").replace("}", "}}") if formats else part for part in _PLACEHOLDER.split(value))


def _query_parameters(settings: Mapping[str, Any], options: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Each query parameter the settings send, a paginator's default included, as (setting, name)."""
    named = [(f"paginator.{option}", name) for option, name in options.items() if option.endswith("_param")]
    named += [(setting, settings[setting]) for setting in ("cursor_param", "cursor_end_param") if setting in settings]
    return named + [("params", name) for name in settings.get("params", {})]


def _refuse_what_the_credential_sends(settings: Mapping[str, Any], options: Mapping[str, Any], sends: tuple[str, str] | None) -> None:
    """A header or parameter of the tag's that the credential's auth sends: one would replace the other, or both would go."""
    if sends is None:
        return
    where, name = sends
    if where == "header":
        taken = "headers" if name.lower() in {header.lower() for header in settings.get("headers", {})} else None
    else:
        taken = next((setting for setting, sent in _query_parameters(settings, options) if sent == name), None)
    if taken:
        raise Refusal(f"{taken} sends the {'header' if where == 'header' else 'parameter'} {name}, which the credential sends too", "remove it from the settings")


# ---------------------------------------------------------------------------- pagination


def _paginator_options(paginator: Mapping[str, Any]) -> dict[str, Any]:
    """Every option of the paginator, the settings' or else the manifest's default, so dlt is left to default none."""
    kind = paginator["type"]
    given = {name: value for name, value in paginator.items() if name != "type" and value is not None}
    options: dict[str, Any] = {}
    for name, rule in _SETTINGS["paginator"]["properties"].items():
        if name == "type":
            continue
        cases = [case for case in rule["defaults"] if kind in case["when"]["type"]]
        if not cases:
            if name in given:
                raise Refusal(f"paginator.{name} is not an option of the {kind} paginator", "remove it")
        elif name in given:
            options[name] = given[name]
        elif not any(other in given for other, value in cases[0]["when"].items() if value is None):
            if cases[0].get("required"):
                raise Refusal(f"paginator.{name} is needed by the {kind} paginator", "set it")
            options[name] = options[cases[0]["from"]] if "from" in cases[0] else cases[0]["value"]
    return options


def _paginator(paginator: Mapping[str, Any]) -> BasePaginator:
    options = _paginator_options(paginator)
    try:
        made = PAGINATORS[paginator["type"]](**options)
    except Exception as error:  # noqa: BLE001 - dlt's own refusal of options that do not go together
        raise Refusal(f"paginator options that dlt does not take: {error}", "fix the sync's settings") from None
    if isinstance(made, OffsetPaginator) and made.initial_value == 1:
        made.base_index = 1  # the API counts from 1, so its last row is at the total: dlt would stop before it
    return made


class _Checked(BasePaginator):
    """A dlt paginator that fails a pull which would not end, or would end short of the source's rows.

    An empty next reference ends it: dlt would send it, and an API reads an empty cursor as the first page."""

    def __init__(self, paginator: BasePaginator) -> None:
        super().__init__()
        self.paginator = paginator
        self._sent: set[bytes] = set()
        self._read: set[bytes] = set()
        self._response: Any = None
        self._rows = 0  # in the last page
        self._row_count = 0  # in every page
        self._empty = 0  # pages in a row with no rows
        self._short: int | None = 0  # the rows of an offset page under `limit`; None once a page holds `limit`
        self._at = 0  # the offset or number of the last page
        self._total: int | None = None  # what `total_path` last read
        self._more: bool | None = None  # what `has_more_path` last read

    @property
    def has_next_page(self) -> bool:
        return self._has_next_page and self.paginator.has_next_page

    def init_request(self, request: Any) -> None:
        self.paginator.init_request(request)
        self._new_request(request)

    def update_state(self, response: Any, data: list[Any] | None = None) -> None:
        self._response, self._rows = response, len(data or ())
        self._row_count += self._rows
        self._empty = 0 if data else self._empty + 1
        if self._empty > EMPTY_PAGES_MAX:
            raise Refusal(f"paginator reads {self._empty} pages in a row with no rows, so the pull may not end", "check the paginator's settings against what the API sends")
        if isinstance(self.paginator, RangePaginator):
            if data and not self._new(self._read, data):
                raise self._repeats()
            self._at = self.paginator.current_value
        more, total = self._says_more(), self._says_total()
        if more is not None:
            self._more = more
        if total is not None:
            self._check_fall(total)
            self._total = total
        if isinstance(self.paginator, JSONResponseCursorPaginator) and response.status_code == 204:  # no body to hold a cursor or a has_more
            self._has_next_page = False
            return
        try:
            self.paginator.update_state(response, data)
        except ValueError:  # a total or a has_more the page does not hold, in a message that quotes the page
            option = "total_path" if total is None and getattr(self.paginator, "total_path", None) else "has_more_path"
            if getattr(self.paginator, option, None) is None:
                raise
            raise self._unreadable(option) from None
        if isinstance(self.paginator, OffsetPaginator) and data:
            self._check_limit()
        if isinstance(self.paginator, BaseReferencePaginator) and not self.paginator._next_reference:
            self._has_next_page = False

    def update_request(self, request: Any) -> None:
        """dlt calls this after each page, the last one too, before it hands over the page's rows."""
        if self.has_next_page:
            self.paginator.update_request(request)
            if self._new_request(request):
                return
            if self._rows:
                raise self._repeats()
            self._has_next_page = False
        self._check_end()

    def _check_fall(self, total: int) -> None:
        if self._total is None or total >= self._total:
            return
        fell = f"total_path fell from {self._total} to {total} during the pull"
        if isinstance(self.paginator, PageNumberPaginator) and not self._rows:  # a count of rows reads 0 past the last page
            raise Refusal(f"{fell}, on a page with no rows, so it may count rows", "give paginator.total_path a count of pages, not of rows, or run again if it is one")
        raise Refusal(f"{fell}, so a row not yet read may have moved to a page already read", "run again; if it keeps falling, use the API's own cursor, or sort by a field that never changes")

    def _check_limit(self) -> None:
        """Fails a short page that may be the API's own cap, past which stepping by `limit` would skip rows."""
        limit = self.paginator.limit
        if self._short is None:
            return
        if self._rows >= limit:  # only this shows the API takes the limit: a longer short page may be a cap less hidden rows
            self._short = None
        elif self._short or self._more or (self._total or 0) + self.paginator.base_index > self._at + self._rows:
            most = max(self._short, self._rows)
            raise Refusal(f"the API returned {most} rows for limit={limit}; set paginator.limit to {most}", "set paginator.limit to at most what the API returns")
        else:
            self._short = self._rows

    def _check_end(self) -> None:
        """Holds a pull that stops, however it does, to the newest `has_more_path` and `total_path` the API sent; only the author's maximum may cut it short."""
        pager = self.paginator
        maximum = getattr(pager, "maximum_value", None)
        if maximum is not None and pager.current_value >= maximum:
            return
        stopped = f", after {self._row_count} rows), and the paginator stops here"
        past_empty = None
        if not self._rows and getattr(pager, "stop_after_empty_page", False):
            past_empty = "run again, or, only if the API sends empty pages by design, set paginator.stop_after_empty_page: false: a page that comes back empty by mistake is then skipped without an error"
        if self._more:
            if self._says_more() is None:
                fix = "run again, or leave paginator.has_more_path out if the API sends true on its last page: a pull that ends early may then show nothing"
            else:
                fix = past_empty or "fix the paginator's settings"
            raise Refusal(f"has_more_path says there are more rows (true{stopped}: {fix}", fix)
        if self._total is None:
            return
        pages = isinstance(pager, PageNumberPaginator)
        unit = "page" if pages else "row"
        read = self._at - pager.initial_value + min(self._rows, pager.value_step)
        if self._total < read:
            raise Refusal(
                f"total_path reads {self._total} and the pull is already at {unit} {read}, so it probably points at the wrong field",
                f"point paginator.total_path at the count of all the range's {unit}s, or run again if it is there: rows may have been deleted during the pull{self._counts_from_1()}",
            )
        # A page with rows is read whole, as rows it lacks are ones the API hides; an empty one is not read.
        reached = self._at - pager.base_index + (pager.value_step if self._rows else 0)
        if self._total <= (max(reached, 1) if pages else reached):  # an empty range may count as one page
            return
        no_total = f"leave paginator.total_path out if the API counts {'one page too many' if pages else 'rows it does not send'}: a pull that ends early may then show nothing"
        if self._rows:
            fix = f"leave out paginator.has_more_path, which reads false there, if that is wrong, or {no_total}"
        elif past_empty and self._says_total() is not None and self._total > reached + pager.value_step:
            fix = past_empty
        else:
            fix = f"run again, or {no_total}"
        if pages:
            fix = f"check that paginator.base_page is the number the API gives its first page, and that paginator.total_path counts pages, not rows; if both are right, {fix}"
        raise Refusal(f"total_path says there are more {unit}s ({self._total} in all{stopped}: {fix}", fix)

    def _says(self, option: str) -> Any:
        """What the paginator's `option` path finds in the last page, or None where it finds nothing."""
        path = getattr(self.paginator, option, None)
        return next(iter(jsonpath.find_values(path, self._response.json())), None) if path else None

    def _says_total(self) -> int | None:
        """The total in the last page: a whole number of zero or more, or its digits as text. dlt reads the same one with `int()`, which would cut 2.5 to 2."""
        total = self._says("total_path")
        if total is None:
            return None
        if isinstance(total, str):
            whole = total.isascii() and total.isdigit()
        else:
            whole = (type(total) is int or (type(total) is float and total.is_integer())) and total >= 0
        try:
            if whole:
                return int(total)
        except ValueError:  # more digits than int() takes
            pass
        raise self._unreadable("total_path")

    def _says_more(self) -> bool | None:
        """What dlt reads as has_more in the last page, on an empty one too, where dlt may not look."""
        more = self._says("has_more_path")
        try:
            return None if more is None else str2bool(more)
        except (AttributeError, ValueError):  # no boolean or text, or text that is neither, which it quotes
            raise self._unreadable("has_more_path") from None

    @staticmethod
    def _unreadable(option: str) -> Exception:
        return Refusal(f"paginator.{option} finds no {'number' if option == 'total_path' else 'true or false'} in a page", f"point paginator.{option} at a field every page holds")

    def _counts_from_1(self) -> str:
        """What to add to a fix where an API that counts from 1 and reads 0 as 1 gives its first row twice."""
        zero = isinstance(self.paginator, OffsetPaginator) and self.paginator.initial_value == 0
        return "; if the API counts from 1, as SCIM does, set paginator.offset: 1" if zero else ""

    def _new_request(self, request: Any) -> bool:
        return self._new(self._sent, [request.url, request.params or None, request.json, request.headers or None])  # a followed link leaves None where the first sent {}

    @staticmethod
    def _new(seen: set[bytes], value: Any) -> bool:
        digest = hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).digest()
        if digest in seen:
            return False
        seen.add(digest)
        return True

    def _repeats(self) -> Exception:
        return Refusal("the source repeats a next link, a cursor or a page, so the pull would not end", f"check the paginator's settings against what the API sends{self._counts_from_1()}")


# ---------------------------------------------------------------------------- the page


def _jsonpath(text: str, name: str) -> Any:
    try:
        return jsonpath.compile_path(text)
    except Exception:  # noqa: BLE001 - the parser raises plain Exception subclasses
        raise Refusal(f"{name} is not a JSONPath", "fix the sync's settings") from None


def _list_walked(path: Any) -> Any:
    """The path to the list the selector's `[*]` walks, or None without one."""
    if isinstance(path, Wildcard):
        return Root()
    if not isinstance(path, Child):
        return None
    return path.left if isinstance(path.right, Wildcard) else _list_walked(path.left)


def _page_check(selector: Any, missing_is_empty: bool) -> Any:
    """A response hook that parses a page and fails one where `selector` finds nothing, which dlt reads as an empty one, or misses an element of its list.

    requests runs it on each redirect and retry too: a redirect is followed, and dlt raises a 4xx or 5xx itself."""

    walked = _list_walked(selector)

    def check(response: Any, *args: Any, **kwargs: Any) -> None:
        if response.is_redirect and response.request.method == "POST" and response.status_code not in (307, 308):
            raise Refusal(f"a {response.status_code} redirect drops the body of a POST", "set base_url and path to where it points", "source-inaccessible")
        if response.is_redirect or response.status_code >= 400:
            return
        if not 200 <= response.status_code < 300:
            raise Refusal(f"the source answered {response.status_code}, which is not a page")
        no_content = response.status_code == 204
        if no_content and not missing_is_empty:
            raise Refusal("the source answered 204, which holds no page", "set missing_is_empty if that is how it sends an empty list")
        try:
            # A number a double would round stays as written.
            body = None if no_content else json.loads(response.content.decode("utf-8-sig"), parse_float=dlt_sync_support.exact_float, parse_constant=dlt_sync_support.refuse_constant)
        except ValueError:
            raise Refusal("the source's answer is not UTF-8 JSON") from None
        response.json = lambda **_: body  # dlt and each paginator read this parse
        found = [match.value for match in selector.find(body)]
        listed = [] if walked is None else [match.value for match in walked.find(body)]
        null = (found if walked is None else listed) == [None]  # which dlt reads as no rows
        # So the paginator counts what the API pages: a missing match is a row short, and dlt takes a lone list match for the page.
        if listed and not null and (not isinstance(listed[0], list) or len(found) != len(listed[0]) or any(isinstance(value, list) for value in found)):
            raise Refusal("data_selector does not find one row in each element of a list", "end it at the list the API pages, and land a list inside a row as a `string` column")
        empty = listed == [[]] or (missing_is_empty and (no_content or null or (not found and _leaves_out_the_list(selector, body))))
        if not empty and found in ([], [None]):
            raise Refusal("data_selector finds nothing in a page, not even an empty list", "point it at the rows" + ("" if missing_is_empty else ", or set missing_is_empty"))

    return check


def _leaves_out_the_list(path: Any, body: Any) -> bool:
    """Whether the body holds the parent of the selector's last key but not the key, a closing `[*]` aside."""
    if isinstance(path, Child) and isinstance(path.right, Wildcard):
        path = path.left
    parent, key = (path.left, path.right) if isinstance(path, Child) else (Root(), path)
    if not isinstance(key, Fields):
        return False
    found = [match.value for match in parent.find(body)]
    return bool(found) and all(isinstance(value, dict) and key.fields[0] not in value for value in found)


# ---------------------------------------------------------------------------- the row


def _columns(row: Any, columns: Mapping[str, str], paths: Mapping[str, Any], preview: bool, forms: set[str]) -> Any:
    """The row as declared column to value (in a preview, every column): by the column's JSONPath, else the field whose snake_case name it is."""
    if not isinstance(row, dict):
        found = "a list" if isinstance(row, list) else "no object"
        raise Refusal(f"data_selector finds {found} where a row should be", "point data_selector at the rows", "type-mismatch")
    named: dict[str, list[Any]] = {}
    for name, value in row.items():
        if name.strip():  # dlt's naming takes no blank name
            # A preview keeps every field, and snake_case would hide a secret in its name from the later scan.
            if preview and any(form in name for form in forms):
                raise Refusal("a field name holds the sync's secret", None, "secret-in-rows")
            named.setdefault(_NAMING.normalize_identifier(name), []).append(value)
    cut = {}
    for column in dict.fromkeys([*named, *paths]) if preview else columns:
        found = [match.value for match in paths[column].find(row)] if column in paths else named.get(column, [])
        if len(found) > 1:
            raise Refusal(f"two or more fields of a row are the column {column}", "name the one to take in columns", "type-mismatch")
        if found:
            cut[column] = found[0]
    if not cut:
        raise Refusal("a row holds none of the declared columns", "point data_selector at the rows, or name their fields in columns", "type-mismatch")
    return cut
