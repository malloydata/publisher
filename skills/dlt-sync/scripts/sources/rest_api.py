"""One resource of a REST API, read through dlt's `rest_api_resources`, as one stream `rows`.

    settings: base_url          https, with no user, query or fragment
              path              under base_url, which this module joins it to
              method            optional: GET or POST
              params, headers   optional: names to strings; no two settings send one query parameter
              json              optional, with POST: the body
              data_selector     the path to a page's rows: `$`, keys and single indexes, a key with other characters written `['a b']`,
                                with at most one `[*]`. A page fails where it finds nothing, not even an empty list, or not one row in
                                each element of the `[*]` list; an index reads that one element and no other
              missing_is_empty  optional: a page that holds the selector's parent but not its last key is empty
              columns           optional: column to the path of its field in a row, with no `[*]`; else the field whose snake_case name matches
              primary_key       optional: the merge key with a cursor, else the key of the replace
              cursor            optional: the column the request is bounded by; the stream is then merged
              cursor_param, cursor_end_param, cursor_format
                                optional: the parameters the bounds go in, and how one is written; the start goes in cursor_param or a placeholder
              paginator         `type` and that paginator's options, as dlt names them; a `*_path` is a path as a column's is,
                                and a `*_body_path` is keys joined by dots
    secrets:  the fields of a bearer, api_key, http_basic or oauth2_client_credentials credential; only the session reads them

The bounds may also stand in a string of `params`, `headers` or `json` as `{incremental.start_value}` and
`{incremental.end_value}`. The module fills them in and gives dlt no `incremental`, whose comparison of a row's value
as text drops rows; the child drops the rows outside a range itself. Every other brace is sent as written.

A pull lands every row the API has for the range or fails: each row is an object that holds a declared column, and a
paginator that would loop, read more than EMPTY_PAGES_MAX pages in a row with no rows, or stop while `has_more_path`
reads true, fails it. So does `offset` where a page under `limit`, before any full one, is followed by another or has
more after it by `has_more_path` or `total_path`, and where an empty page ends the pull below `total_path`.
Under `offset`, set `limit` to the API's documented maximum and give `total_path` or `has_more_path`: without them a page the API caps or empties can read as the end.
A page the API cuts short after a full one, for its size say, reads as hidden rows, so the rows it left out are not read: keep `limit` low enough that it cuts none.
`maximum_page` and `maximum_offset` truncate: a pull that reaches one passes, with the rows after it left out.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, time, timedelta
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
# A bound written inside a request cannot be left out, so a pull with no boundary starts here.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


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


def _option(kind: str, *defaults: Mapping[str, Any], **rule: Any) -> dict[str, Any]:
    """An option of `paginator`: it belongs to the types its `defaults` name."""
    return {"type": kind, **rule, "defaults": list(defaults)}


PAGINATORS: dict[str, type[BasePaginator]] = {
    "single_page": SinglePagePaginator,
    "page_number": PageNumberPaginator,
    "offset": OffsetPaginator,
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
                "base_page": _option("integer", _default(0, "page_number"), minimum=0),
                "page": _option("integer", {"from": "base_page", "when": {"type": ["page_number"]}}, minimum=0),
                "page_param": _option("string", _default("page", "page_number", unless="page_body_path"), **_PARAM_OPTION),
                "page_body_path": _option("string", _default(None, "page_number"), **_BODY_OPTION),
                "limit": _option("integer", {"required": True, "when": {"type": ["offset"]}}, minimum=1),
                "offset": _option("integer", _default(0, "offset"), minimum=0),
                "offset_param": _option("string", _default("offset", "offset", unless="offset_body_path"), **_PARAM_OPTION),
                "offset_body_path": _option("string", _default(None, "offset"), **_BODY_OPTION),
                "limit_param": _option("string", _default("limit", "offset", unless="limit_body_path"), **_PARAM_OPTION),
                "limit_body_path": _option("string", _default(None, "offset"), **_BODY_OPTION),
                "total_path": _option("string", _default(None, "page_number", "offset"), **_FIELD_OPTION),
                "maximum_page": _option("integer", _default(None, "page_number"), minimum=1),
                "maximum_offset": _option("integer", _default(None, "offset"), minimum=1),
                "stop_after_empty_page": _option("boolean", _default(True, "page_number", "offset"), _default(False, "cursor")),
                "has_more_path": _option("string", _default(None, "page_number", "offset", "cursor"), **_FIELD_OPTION),
                "cursor_path": _option("string", _default("cursors.next", "cursor"), **_FIELD_OPTION),
                "cursor_param": _option("string", _default("cursor", "cursor", "header_cursor", unless="cursor_body_path"), **_PARAM_OPTION),
                "cursor_body_path": _option("string", _default(None, "cursor"), **_BODY_OPTION),
                "cursor_key": _option("string", _default("next", "header_cursor"), **_TEXT_OPTION),
                "links_next_key": _option("string", _default("next", "header_link"), **_TEXT_OPTION),
                "next_url_path": _option("string", _default("next", "json_link"), **_FIELD_OPTION),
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
# What each path pattern takes, and how to write what it refuses.
_PATHS = {
    ROWS_PATH: ("takes `$`, keys and single indexes, with at most one [*]", "write a key with other characters as ['a b'], name a one-element wrapper by its index (results[0].hits[*]), or select the outer list and land the inner one as a column"),
    FIELD_PATH: ("takes `$`, keys and single indexes", "write a key with other characters as ['a b']; to pick from a list, land the list as a column and pick the value in the model"),
    BODY_PATH: ("takes keys of letters, digits, `_`, `@` and `-`, joined by dots", "name a nested key as page.after, with no index, bracket or `$`"),
}


def explain(setting: str, value: Any) -> None:
    """Refuses a path its pattern does not take, naming the column or option at fault, which the manifest check's own message does not."""
    rule = _SETTINGS[setting]
    if isinstance(value, Mapping):
        named = [(f"{setting}.{name}", item, rule.get("properties", {}).get(name) or rule.get("additionalProperties")) for name, item in value.items()]
    else:
        named = [(setting, value, rule)]
    for name, item, inner in named:
        said = _PATHS.get(inner.get("pattern")) if inner else None
        if said and isinstance(item, str) and not re.fullmatch(inner["pattern"], item):
            raise Refusal(f"{name} {said[0]}", said[1])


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
    if request.preview:  # its columns are what the author declares, so each must be a name the preview can give
        unfit = next((c for c in settings.get("columns", {}) if not c.strip() or _NAMING.normalize_identifier(c) != c), None)
        if unfit is not None:
            use = _NAMING.normalize_identifier(unfit) if unfit.strip() else "a name with a letter or digit"
            raise dlt_sync_support.mismatch(f"columns.{unfit} is not a column name in snake_case: name it {use}")
    else:
        undeclared = next((column for column in settings.get("columns", {}) if column not in request.columns), None)
        if undeclared is not None:
            raise dlt_sync_support.mismatch(f"columns.{undeclared} is a column the stream's type does not declare")
    _refuse_what_the_credential_sends(settings, _paginator_options(paginator), credential.sends)
    params = dict(settings.get("params", {}))
    text, typed = _bounds(request, params)
    selector = _jsonpath(settings.get("data_selector", "$"), "data_selector")
    endpoint = {
        "path": f"{settings['base_url'].rstrip('/')}/{settings['path'].lstrip('/')}",
        "method": settings.get("method", _SETTINGS["method"]["default"]),
        "params": _fill(params, text),
        "data_selector": settings["data_selector"],
        "paginator": _Checked(_paginator(paginator)),
        "response_actions": [_page_check(selector, settings.get("missing_is_empty", False))],
    }
    if "headers" in settings:
        endpoint["headers"] = _fill(settings["headers"], text)
    if "json" in settings:
        endpoint["json"] = _fill(settings["json"], text, typed)
    session = credential.open(dlt_requests.Client(raise_for_status=False).session, origin=settings["base_url"], page_max=PAGE_MAX_BYTES)
    (resource,) = rest_api_resources({"client": {"base_url": settings["base_url"], "session": session}, "resources": [{"name": "rows", "endpoint": endpoint}]})
    paths = {column: _jsonpath(path, f"columns.{column}") for column, path in settings.get("columns", {}).items()}
    for row in resource:
        yield _columns(row, request.columns, paths, request.preview, credential.forms)


# ---------------------------------------------------------------------------- the request


def _bounds(request: dlt_sync_support.PullRequest, params: dict[str, Any]) -> tuple[Mapping[str, str], Mapping[str, Any]]:
    """What stands for each placeholder, as text and as a json value's whole string; the bounds a parameter takes go in `params`."""
    settings = request.settings
    if request.window is None:
        return {}, {}
    kind = request.columns[settings["cursor"]]
    cursor_format = settings.get("cursor_format") or next(case["value"] for case in _SETTINGS["cursor_format"]["defaults"] if kind in case["when"]["$cursorType"])
    low, high = request.window
    # An API may read a date in its own zone, so one made from a time is a day wider; the child drops what falls outside.
    margin = timedelta(days=0 if kind == "date" else 1)
    start = _bound(EPOCH, cursor_format, kind) if low is None else _bound(low, cursor_format, kind, -margin)
    end = _bound(high, cursor_format, kind, margin, upper=True)
    if low is not None and "cursor_param" in settings:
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
    if cursor_format == "rfc3339":
        # A `timestamp` column holds no zone, so its bound is written with none.
        return moment.replace(tzinfo=None).isoformat() if kind == "timestamp" else moment.isoformat().replace("+00:00", "Z")
    return int(moment.timestamp()) * (1000 if cursor_format == "unix_ms" else 1)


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


def _fill(value: Any, text: Mapping[str, str], typed: Mapping[str, Any] | None = None) -> Any:
    """`value` with each placeholder replaced and every other brace doubled, which dlt's `str.format` of the request undoes."""
    if isinstance(value, Mapping):
        return {_fill(name, text): _fill(item, text, typed) for name, item in value.items()}
    if isinstance(value, list):
        return [_fill(item, text, typed) for item in value]
    if not isinstance(value, str):
        return value
    if typed and value in typed:
        return typed[value]
    return "".join(text[part] if part in text else part.replace("{", "{{").replace("}", "}}") for part in _PLACEHOLDER.split(value))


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
    if "page" in given and "base_page" not in given:  # dlt counts `total_path` from base_page, not from page
        raise Refusal("paginator.base_page, the number of the first page, is needed beside paginator.page", "set paginator.base_page")
    return options


def _paginator(paginator: Mapping[str, Any]) -> BasePaginator:
    options = _paginator_options(paginator)
    try:
        return PAGINATORS[paginator["type"]](**options)
    except Exception as error:  # noqa: BLE001 - dlt's own refusal of options that do not go together
        raise Refusal(f"paginator options that dlt does not take: {error}", "fix the sync's settings") from None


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
        self._empty = 0  # pages in a row with no rows
        self._short: int | None = 0  # the rows of an offset page under `limit`; None once a page holds `limit`

    @property
    def has_next_page(self) -> bool:
        return self._has_next_page and self.paginator.has_next_page

    def init_request(self, request: Any) -> None:
        self.paginator.init_request(request)
        self._new_request(request)

    def update_state(self, response: Any, data: list[Any] | None = None) -> None:
        self._response, self._rows = response, len(data or ())
        self._empty = 0 if data else self._empty + 1
        if self._empty > EMPTY_PAGES_MAX:
            raise Refusal(f"paginator reads {self._empty} pages in a row with no rows, so the pull may not end", "check the paginator's settings against what the API sends")
        counts = isinstance(self.paginator, RangePaginator)
        if counts and data and not self._new(self._read, data):
            raise self._repeats()
        offset = self.paginator.current_value if isinstance(self.paginator, OffsetPaginator) else None
        self.paginator.update_state(response, data)  # first, as it refuses a total or a has_more it cannot read
        if offset is not None and data:
            self._check_limit(offset)
        if isinstance(self.paginator, BaseReferencePaginator) and not self.paginator._next_reference:
            self._has_next_page = False
        maximum = self.paginator.maximum_value if counts else None
        if not self.has_next_page and (maximum is None or self.paginator.current_value < maximum):
            self._refuse_more()

    def update_request(self, request: Any) -> None:
        if not self.has_next_page:
            return
        self.paginator.update_request(request)
        if not self._new_request(request):
            if self._rows:
                raise self._repeats()
            self._refuse_more()
            self._has_next_page = False

    def _check_limit(self, offset: int) -> None:
        """Fails a short page that may be the API's own cap, past which stepping by `limit` would skip rows."""
        limit = self.paginator.limit
        if self._short is None:
            return
        if self._rows >= limit:  # only this shows the API takes the limit: a longer short page may be a cap less hidden rows
            self._short = None
        elif self._short or self._says_more() or self._total_past(offset + self._rows):
            most = max(self._short, self._rows)
            raise Refusal(f"the API returned {most} rows for limit={limit}; set paginator.limit to {most}", "set paginator.limit to at most what the API returns")
        else:
            self._short = self._rows

    def _refuse_more(self) -> None:
        """Fails a stop the source says is short of its rows."""
        said = "has_more_path" if self._says_more() else None
        # `page_number`'s total counts pages, and authors who give it an item count end on the empty page.
        if said is None and not self._rows and isinstance(self.paginator, OffsetPaginator) and self._total_past(self.paginator.current_value):
            said = "total_path"
        if said:
            after_empty = not self._rows and getattr(self.paginator, "stop_after_empty_page", False)
            fix = "set paginator.stop_after_empty_page: false" if after_empty else "fix the paginator's settings"
            raise Refusal(f"{said} says there are more rows, and the paginator stops here: {fix}", fix)

    def _says(self, option: str) -> Any:
        """What the paginator's `option` path finds in the last page, or None."""
        path = getattr(self.paginator, option, None)
        return next(iter(jsonpath.find_values(path, self._response.json())), None) if path else None

    def _says_more(self) -> bool:
        more = self._says("has_more_path")
        return more is not None and str2bool(str(more))

    def _total_past(self, offset: int) -> bool:
        try:
            return int(self._says("total_path")) > offset
        except (TypeError, ValueError):  # no total_path, or a total that is no number, which dlt refuses on a page with rows
            return False

    def _new_request(self, request: Any) -> bool:
        return self._new(self._sent, [request.url, request.params or None, request.json])  # a followed link leaves None where the first sent {}

    @staticmethod
    def _new(seen: set[bytes], value: Any) -> bool:
        digest = hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).digest()
        if digest in seen:
            return False
        seen.add(digest)
        return True

    @staticmethod
    def _repeats() -> Exception:
        return Refusal("the source repeats a next link, a cursor or a page, so the pull would not end", "check the paginator's settings against what the API sends")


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


def _refuse_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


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
        try:
            # A number a double would round stays as written.
            body = json.loads(response.content.decode("utf-8-sig"), parse_float=dlt_sync_support.exact_float, parse_constant=_refuse_constant)
        except ValueError:
            raise Refusal("the source's answer is not UTF-8 JSON") from None
        response.json = lambda **_: body  # dlt and each paginator read this parse
        found = [match.value for match in selector.find(body)]
        listed = [] if walked is None else [match.value for match in walked.find(body)]
        # So the paginator counts what the API pages: a missing match is a row short, and dlt takes a lone list match for the page.
        if listed and (not isinstance(listed[0], list) or len(found) != len(listed[0]) or any(isinstance(value, list) for value in found)):
            raise Refusal("data_selector does not find one row in each element of a list", "end it at the list the API pages, and land a list inside a row as a column")
        empty = not found and (listed == [[]] or (missing_is_empty and _leaves_out_the_list(selector, body)))
        if found == [None] or not (found or empty):
            raise Refusal("data_selector finds nothing in a page, not even an empty list", "point it at the rows, or set missing_is_empty")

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
        raise dlt_sync_support.mismatch(f"data_selector finds {found} where a row should be: point data_selector at the rows")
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
        raise dlt_sync_support.mismatch("a row holds none of the declared columns: point data_selector at the rows, or name their fields in columns")
    return cut
