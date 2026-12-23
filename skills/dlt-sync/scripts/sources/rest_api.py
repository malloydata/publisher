"""One resource of a REST API, read through dlt's `rest_api_resources`, as one stream `rows`.

    settings: base_url          https, with no user, query or fragment
              path              under base_url, which this module joins it to
              method            optional: GET or POST
              params, headers   optional: names to strings
              json              optional, with POST: the body
              data_selector     the JSONPath to a page's rows; a page where it finds nothing, not even an empty list, fails
              missing_is_empty  optional: a page that holds the selector's parent but not its last key is empty
              columns           optional: column to the JSONPath of its field in a row; else the field whose snake_case name matches
              primary_key       optional: the merge key with a cursor, else the key of the replace
              cursor            optional: the column the request is bounded by; the stream is then merged
              cursor_param, cursor_end_param, cursor_format
                                optional: the parameters the bounds go in, and how one is written
              paginator         `type` and that paginator's options, as dlt names them
    secrets:  the fields of a bearer, api_key, http_basic or oauth2_client_credentials credential; only the session reads them

The bounds may also stand in a string of `params`, `headers` or `json` as `{incremental.start_value}` and
`{incremental.end_value}`. The module fills them in and gives dlt no `incremental`, whose comparison of a row's value
as text drops rows; the child drops the rows outside a range itself. Every other brace is sent as written.
"""

from __future__ import annotations

import functools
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
from jsonpath_ng.ext.filter import Filter
from jsonpath_ng.jsonpath import Child, Fields, Root, Slice, Wildcard

Refusal = dlt_sync_support.Refusal

START, END = "{incremental.start_value}", "{incremental.end_value}"
_PLACEHOLDER = re.compile(f"({re.escape(START)}|{re.escape(END)})")
_STRAY = ("{incremental.", "{resources.")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
# Past six places of a second a datetime cuts, so only zeros may follow.
_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d{1,6}0*)?)?(Z|[+-]\d{2}(:?\d{2})?)?")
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
# A string with no `{incremental.` or `{resources.` but the two placeholders.
VALUE = r"^(?:(?!\{incremental\.(?!(?:start|end)_value\})|\{resources\.)[\s\S])*$"
TEXT = r"^[\s\S]+$"
BASE_URL = r"^https://[^\s\x00-\x1f\x7f/?#@\\{}]+(/[^\s\x00-\x1f\x7f?#{}]*)?$"
# No scheme, `//`, `?`, `#`, brace or `..` segment, written plainly or percent-encoded.
PATH = r"^(?![A-Za-z][A-Za-z0-9+.\-]*:)(?![\s\S]*//)(?!(?:[\s\S]*/)?(?:\.|%2[Ee]){2}(?:/|$))[^\s\x00-\x1f\x7f?#{}]+$"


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
_PARAM_OPTION = {"pattern": PARAM_NAME}
_TEXT_OPTION = {"pattern": TEXT}

# A `defaults` case applies where every entry of its `when` holds: `type` or `$cursorType` (the cursor column's declared type)
# is one listed, or the named sibling is unset (None). It gives a `value`, the sibling it is taken `from`, or says the option is `required`.
MANIFEST: dict[str, Any] = {
    "auth": ["bearer", "api_key", "http_basic", "oauth2_client_credentials"],
    "settings": {
        "base_url": {"type": "string", "required": True, "role": "address", "pattern": BASE_URL, "maxLength": 2048},
        "path": {"type": "string", "required": True, "pattern": PATH},
        "method": {"type": "string", "required": False, "role": "method", "enum": ["GET", "POST"], "default": "GET"},
        "params": {"type": "object", "required": False, "role": "params", "propertyNames": {"pattern": PARAM_NAME}, "additionalProperties": {"type": "string", "pattern": VALUE}},
        "headers": {"type": "object", "required": False, "role": "headers", "propertyNames": {"pattern": HEADER_NAME}, "additionalProperties": {"type": "string", "pattern": VALUE}},
        "json": {"type": "object", "required": False},
        "data_selector": {"type": "string", "required": True, "pattern": TEXT},
        "missing_is_empty": {"type": "boolean", "required": False, "default": False},
        "columns": {"type": "object", "required": False, "additionalProperties": {"type": "string", "pattern": TEXT}},
        "primary_key": {"type": "array", "required": False},
        "cursor": {"type": "string", "required": False, "pattern": TEXT},
        "cursor_param": {"type": "string", "required": False, "pattern": PARAM_NAME},
        "cursor_end_param": {"type": "string", "required": False, "pattern": PARAM_NAME},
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
                "base_page": _option("integer", _default(0, "page_number")),
                "page": _option("integer", {"from": "base_page", "when": {"type": ["page_number"]}}),
                "page_param": _option("string", _default("page", "page_number", unless="page_body_path"), **_PARAM_OPTION),
                "page_body_path": _option("string", _default(None, "page_number"), **_TEXT_OPTION),
                "limit": _option("integer", {"required": True, "when": {"type": ["offset"]}}),
                "offset": _option("integer", _default(0, "offset")),
                "offset_param": _option("string", _default("offset", "offset", unless="offset_body_path"), **_PARAM_OPTION),
                "offset_body_path": _option("string", _default(None, "offset"), **_TEXT_OPTION),
                "limit_param": _option("string", _default("limit", "offset", unless="limit_body_path"), **_PARAM_OPTION),
                "limit_body_path": _option("string", _default(None, "offset"), **_TEXT_OPTION),
                "total_path": _option("string", _default(None, "page_number", "offset"), **_TEXT_OPTION),
                "maximum_page": _option("integer", _default(None, "page_number")),
                "maximum_offset": _option("integer", _default(None, "offset")),
                "stop_after_empty_page": _option("boolean", _default(True, "page_number", "offset"), _default(False, "cursor")),
                "has_more_path": _option("string", _default(None, "page_number", "offset", "cursor"), **_TEXT_OPTION),
                "cursor_path": _option("string", _default("cursors.next", "cursor"), **_TEXT_OPTION),
                "cursor_param": _option("string", _default("cursor", "cursor", "header_cursor", unless="cursor_body_path"), **_PARAM_OPTION),
                "cursor_body_path": _option("string", _default(None, "cursor"), **_TEXT_OPTION),
                "cursor_key": _option("string", _default("next", "header_cursor"), **_TEXT_OPTION),
                "links_next_key": _option("string", _default("next", "header_link"), **_TEXT_OPTION),
                "next_url_path": _option("string", _default("next", "json_link"), **_TEXT_OPTION),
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
    if "paginator" in settings:
        options = _paginator_options(settings["paginator"])
        _paginator(settings["paginator"])
        if method != "POST" and any(name.endswith("_body_path") and value for name, value in options.items()):
            raise Refusal("a paginator writes into the body only where method is POST", "set method to POST, or use the parameter")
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
            raise Refusal("a bound placeholder needs a cursor", "set cursor, or remove it")
    elif "cursor_param" not in settings and not used:
        raise Refusal("the cursor's bounds are sent nowhere", f"set cursor_param, or write {START} in params, headers or json")
    _jsonpath(settings.get("data_selector", "$"), "data_selector")
    for column, path in settings.get("columns", {}).items():
        _jsonpath(path, f"columns.{column}")
    ends = cursor is None or "cursor_end_param" in settings or END in used
    return dlt_sync_support.StreamPlan("replace" if cursor is None else "merge", tuple(settings.get("primary_key", ())), cursor, ends)


def pull(request: dlt_sync_support.PullRequest) -> Iterator[Any]:
    """The rows of one range, or of the whole stream, each cut to the declared columns."""
    settings = request.settings
    credential = request.session or dlt_sync_credentials.CredentialSession()
    paginator = settings["paginator"]
    _refuse_what_the_credential_sends(settings, _paginator_options(paginator), credential.sends)
    params = dict(settings.get("params", {}))
    text, typed = _bounds(request, params)
    selector = _jsonpath(settings["data_selector"], "data_selector")
    endpoint = {
        "path": f"{settings['base_url'].rstrip('/')}/{settings['path'].lstrip('/')}",
        "method": settings.get("method", _SETTINGS["method"]["default"]),
        "params": _fill(params, text),
        "data_selector": settings["data_selector"],
        "paginator": _NoRepeat(_paginator(paginator)),
        "response_actions": [_page_check(selector, settings.get("missing_is_empty", False))],
    }
    if "headers" in settings:
        endpoint["headers"] = _fill(settings["headers"], text)
    if "json" in settings:
        endpoint["json"] = _fill(settings["json"], text, typed)
    session = credential.open(dlt_requests.Client(raise_for_status=False).session, origin=settings["base_url"])
    (resource,) = rest_api_resources({"client": {"base_url": settings["base_url"], "session": session}, "resources": [{"name": "rows", "endpoint": endpoint}]})
    paths = {column: _jsonpath(path, f"columns.{column}") for column, path in settings.get("columns", {}).items()}
    for row in resource:
        yield _columns(row, request.columns, paths)


# ---------------------------------------------------------------------------- the request


def _bounds(request: dlt_sync_support.PullRequest, params: dict[str, Any]) -> tuple[Mapping[str, str], Mapping[str, Any]]:
    """What stands for each placeholder, as text and as a json value's whole string; the bounds a parameter takes go in `params`."""
    settings = request.settings
    if request.window is None:
        return {}, {}
    cursor_format = settings.get("cursor_format") or next(
        case["value"] for case in _SETTINGS["cursor_format"]["defaults"] if request.columns[settings["cursor"]] in case["when"]["$cursorType"]
    )
    low, high = request.window
    start = _bound(EPOCH if low is None else low, cursor_format)
    end = _bound(high, cursor_format, upper=True)
    if low is not None and "cursor_param" in settings:
        params[settings["cursor_param"]] = str(start)
    if request.send_end and "cursor_end_param" in settings:
        params[settings["cursor_end_param"]] = str(end)
    typed = {START: start, END: end}
    return {name: str(value) for name, value in typed.items()}, typed


def _bound(value: int | date | datetime, cursor_format: str, upper: bool = False) -> int | str:
    """A bound, seconds or a date or an instant, as `cursor_format` writes it; a date is coarser than a bound, so an upper one rounds up to it."""
    if isinstance(value, int):
        moment = datetime.fromtimestamp(value, UTC)
    else:
        moment = value if isinstance(value, datetime) else datetime.combine(value, time(), UTC)
    if cursor_format == "date":
        day = moment.date()
        return (day + timedelta(days=1) if upper and moment.time() != time() else day).isoformat()
    if cursor_format == "rfc3339":
        return moment.isoformat().replace("+00:00", "Z")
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


def _refuse_what_the_credential_sends(settings: Mapping[str, Any], options: Mapping[str, Any], sends: tuple[str, str] | None) -> None:
    """A header or parameter of the tag's that the credential's auth sends: one would replace the other, or both would go."""
    if sends is None:
        return
    where, name = sends
    if where == "header":
        taken = name.lower() in {header.lower() for header in settings.get("headers", {})}
    else:
        own = [value for option, value in options.items() if option.endswith("_param")]
        taken = name in {*settings.get("params", {}), settings.get("cursor_param"), settings.get("cursor_end_param"), *own}
    if taken:
        raise Refusal(f"the credential sends the {'header' if where == 'header' else 'parameter'} {name}, and the settings set it too", "remove it from the settings")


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
                raise Refusal(f"the {kind} paginator needs paginator.{name}", "set it")
            options[name] = options[cases[0]["from"]] if "from" in cases[0] else cases[0]["value"]
    return options


def _paginator(paginator: Mapping[str, Any]) -> BasePaginator:
    options = _paginator_options(paginator)
    try:
        return PAGINATORS[paginator["type"]](**options)
    except Exception as error:  # noqa: BLE001 - dlt's own refusal of options that do not go together, or of a JSONPath
        raise Refusal(f"dlt does not take these paginator options: {error}", "fix the sync's settings") from None


class _NoRepeat(BasePaginator):
    """A dlt paginator that fails a pull which would not end: a request already sent, or for one that counts, a page already read.

    An empty next reference ends it: dlt would send it, and an API reads an empty cursor as the first page."""

    def __init__(self, paginator: BasePaginator) -> None:
        super().__init__()
        self.paginator = paginator
        self._sent: set[bytes] = set()
        self._read: set[bytes] = set()

    @property
    def has_next_page(self) -> bool:
        return self._has_next_page and self.paginator.has_next_page

    def init_request(self, request: Any) -> None:
        self.paginator.init_request(request)
        self._new(self._sent, [request.url, request.params, request.json])

    def update_state(self, response: Any, data: list[Any] | None = None) -> None:
        if isinstance(self.paginator, RangePaginator) and data:
            self._new(self._read, data)
        self.paginator.update_state(response, data)
        if isinstance(self.paginator, BaseReferencePaginator) and not self.paginator._next_reference:
            self._has_next_page = False

    def update_request(self, request: Any) -> None:
        if not self.has_next_page:
            return
        self.paginator.update_request(request)
        self._new(self._sent, [request.url, request.params, request.json])

    def _new(self, seen: set[bytes], value: Any) -> None:
        digest = hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).digest()
        if digest in seen:
            raise Refusal("the source repeats a next link, a cursor or a page, so the pull would not end", "check the paginator's settings against what the API sends")
        seen.add(digest)


# ---------------------------------------------------------------------------- the page


def _jsonpath(text: str, name: str) -> Any:
    try:
        return jsonpath.compile_path(text)
    except Exception:  # noqa: BLE001 - the parser raises plain Exception subclasses
        raise Refusal(f"{name} is not a JSONPath", "fix the sync's settings") from None


def _page_check(selector: Any, missing_is_empty: bool) -> Any:
    """A response hook that fails a page where `selector` finds nothing, which dlt reads as an empty one.

    requests runs it on each redirect and retry too: a redirect is followed, and dlt raises a 4xx or 5xx itself."""

    def check(response: Any, *args: Any, **kwargs: Any) -> None:
        if response.is_redirect or response.status_code >= 400:
            return
        if not 200 <= response.status_code < 300:
            raise Refusal(f"the source answered {response.status_code}, which is not a page")
        # dlt and each paginator read the body through this too, so a number a double would round stays as written.
        response.json = functools.partial(response.json, parse_float=dlt_sync_support.exact_float)
        try:
            body = response.json()
        except ValueError:
            raise Refusal("the source's answer is not JSON") from None
        found = [match.value for match in selector.find(body)]
        empty = not found and (_walks_an_empty_list(selector, body) or (missing_is_empty and _leaves_out_the_list(selector, body)))
        if found == [None] or not (found or empty):
            raise Refusal("data_selector finds nothing in a page, not even an empty list", "point it at the rows, or set missing_is_empty")

    return check


def _walks_an_empty_list(path: Any, body: Any) -> bool:
    """Whether `path` finds nothing because a list it walks is empty, or because its filter keeps none of one."""
    if isinstance(path, Child):
        parent, step = path.left, path.right
    elif isinstance(path, (Wildcard, Slice, Filter)):
        parent, step = Root(), path
    else:
        return False
    found = [match.value for match in parent.find(body)]
    if found and isinstance(step, (Wildcard, Slice, Filter)):
        return all(isinstance(value, list) and (not value or isinstance(step, Filter)) for value in found)
    return not found and _walks_an_empty_list(parent, body)


def _leaves_out_the_list(path: Any, body: Any) -> bool:
    """Whether the body holds the parent of the selector's last key but not the key, `[*]` and the like aside."""
    while isinstance(path, Child) and isinstance(path.right, (Wildcard, Slice, Filter)):
        path = path.left
    parent, key = (path.left, path.right) if isinstance(path, Child) else (Root(), path)
    if not isinstance(key, Fields) or len(key.fields) != 1:
        return False
    found = [match.value for match in parent.find(body)]
    return bool(found) and all(isinstance(value, dict) and key.fields[0] not in value for value in found)


# ---------------------------------------------------------------------------- the row


def _columns(row: Any, columns: Mapping[str, str], paths: Mapping[str, Any]) -> Any:
    """The row as declared column to value: by the column's JSONPath, else the field whose snake_case name it is."""
    if not isinstance(row, dict):
        return row  # the child refuses what is no row
    named: dict[str, list[Any]] = {}
    for name, value in row.items():
        if name.strip():  # dlt's naming takes no blank name
            named.setdefault(_NAMING.normalize_identifier(name), []).append(value)
    cut = {}
    for column in columns:
        found = [match.value for match in paths[column].find(row)] if column in paths else named.get(column, [])
        if len(found) > 1:
            raise dlt_sync_support.mismatch(f"two or more fields of a row are the column {column}")
        if found:
            cut[column] = _typed(found[0], columns[column])
    return cut


def _typed(value: Any, kind: str) -> Any:
    """JSON has no date or time, so ISO 8601 text under one of those types is read as one; else the value goes on as sent."""
    if isinstance(value, str) and kind in ("date", "timestamp", "timestamptz"):
        try:
            if kind == "date" and _DATE.fullmatch(value):
                return date.fromisoformat(value)
            if _INSTANT.fullmatch(value):
                return datetime.fromisoformat(value)
        except ValueError:
            pass  # the shape of one, and no such day
    return value
