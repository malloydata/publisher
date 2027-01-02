"""What the skill's own sources share with the runner: what a source's `plan` returns and its `pull` is given, the refusal a value that breaks its type raises, the staging check, the rule that types a value as declared, the manifest's rules, the forms a secret takes, the code of an HTTP answer and the JSON helpers for nested columns.

Internal to the skill. `dlt_sync.py` runs as `__main__`, so a source cannot import it: it loads this file by path and registers it in
`sys.modules`, and the skill's sources `import dlt_sync_support`. Nothing here imports `dlt_sync`, and dlt and pyarrow load inside the functions that need them.
"""
from __future__ import annotations

import base64
import itertools
import json
import math
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Callable
from urllib.parse import quote, quote_plus

INTEGER_TEXT = re.compile(r"[+-]?[0-9]+")
HEX_TEXT = re.compile(r"0x[0-9a-fA-F]+")
DECIMAL_TEXT = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
MAX_EXACT_INT = 2**53
# A number written in at most this many characters is at most 15 digits, which a double always prints back as written.
EXACT_CHARS = 15
# The JSON types a manifest rule's `type` names.
MANIFEST_TYPES = {"string": str, "object": dict, "boolean": bool, "integer": int, "array": list}
# Arrow bytes of nested values converted to Python objects at once: those objects run from 4 to over 100 times the arrow size.
NESTED_SLICE_BYTES = 1 << 20
# Arrow bytes of the nested values of one row that can be converted.
MAX_NESTED_ROW_BYTES = 16 << 20
MIN_SECRET_SCAN = 8  # a shorter secret would refuse an id it merely happens to be inside
MAX_PRINTED = 2000  # one message, fix or sample row


def escapes(text: str) -> set[str]:
    """`text` as JSON text or `repr` writes it."""
    # The second `repr` is what a longer string holding both quotes writes.
    return {json.dumps(text, ensure_ascii=False)[1:-1], json.dumps(text)[1:-1], repr(text)[1:-1], repr('"' + text)[2:-1]}


def lower_hex(quoted: str) -> str:
    """Percent-encoded text with its hex pairs, and nothing else, in lower case."""
    return re.sub(r"%[0-9A-F]{2}", lambda pair: pair[0].lower(), quoted)


def quotings(text: str) -> set[str]:
    """`text` percent-encoded as Python, JavaScript (`encodeURIComponent`, `encodeURI`) and Java (`URLEncoder`) do, its hex pairs in either case."""
    java = quote_plus(text, safe="*")  # with its `~` as `%7E`, which requests turns back in a link it follows
    quoted = {quote(text), quote(text, safe=""), quote_plus(text), quote(text, safe="!'()*"), quote(text, safe="!'()*;/?:@&=+$,#"), java, java.replace("~", "%7E")}
    return quoted | {lower_hex(form) for form in quoted}


def encodings(value: str) -> set[str]:
    """`value` as a row or a message may hold it: raw, percent-encoded once or twice, as `escapes` writes any of those once or twice, and within the base64 a binary value is staged as."""
    once = quotings(value)
    texts = {value, *once}.union(*map(quotings, once))
    for _ in range(2):  # JSON text inside a nested value is escaped again when that value is staged
        texts |= {escaped for text in texts for escaped in escapes(text)}
    data = value.encode()
    for pad in range(3):  # at each offset in a longer value, less the characters that its neighbours change
        texts.add(base64.b64encode(bytes(pad) + data).decode()[(0, 2, 3)[pad] : (pad + len(data)) * 4 // 3])
    return {text for text in texts if len(text) >= MIN_SECRET_SCAN}


def causes(error: BaseException | None, *, context: bool = True) -> Iterator[BaseException]:
    """`error` and what it was raised from (`__cause__`, else with `context` its `__context__`), outermost first; a cycle ends the walk."""
    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        yield error
        error = error.__cause__ or (error.__context__ if context else None)


def host_port(host: str, port: Any) -> str:
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


class Refusal(Exception):
    """A rule the run breaks, with the fix; printed, and the run exits 1. `code` is what `sync` reports it as, and `detail` the `host:port` of a refused request."""

    def __init__(self, message: str, fix: str | None = None, code: str = "source-error", detail: str | None = None) -> None:
        super().__init__(message)
        self.fix = fix
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class StreamPlan:
    """What a source's `plan` says of its stream."""

    mode: str
    key: tuple[str, ...] = ()
    cursor: str | None = None
    ends: bool = True  # whether the source can be asked for an end


@dataclass(frozen=True)
class PullRequest:
    """What a source's `pull` is given."""

    settings: Mapping[str, Any]
    columns: Mapping[str, str]  # the stream's declared columns, name to Malloy type
    window: tuple[Any, Any] | None  # [from, to) of a cursor stream, `from` None for no lower bound; the child drops the rows outside it
    send_end: bool = True  # False where `to` must not be sent as a request parameter
    preview: bool = False
    session: Any = None  # the run's `CredentialSession`, which makes the sessions requests go through; None only where a source is called without the runner


def http_code(status: int, headers: Mapping[str, str]) -> str:
    """The code of an HTTP answer that failed; a 403 that says to wait, or that a rate limit is spent, is no refusal of access."""
    if status == 401:
        return "credential-rejected"
    limited = any(name.lower() == "retry-after" or (name.lower().endswith("ratelimit-remaining") and value == "0") for name, value in headers.items())
    if status == 404 or (status == 403 and not limited):
        return "source-inaccessible"
    return "source-error"


def _no_staging_check() -> None:
    """Standalone there is no staging to check."""


# The runner sets this to its own check, so a download stops at staging.maxBytes; a source calls it as `dlt_sync_support.staging_check()`.
staging_check: Callable[[], None] = _no_staging_check


def mismatch(what: str) -> Refusal:
    return Refusal(what, None, "type-mismatch")


def exact_integer(value: int) -> float:
    if abs(value) > MAX_EXACT_INT:
        raise mismatch("an integer past 2**53 has no exact double")
    return float(value)


def exact_fraction(value: float, exact: Decimal) -> float:
    """A double for a non-integer number only when it is finite and prints back as the same number, so `0.1` passes and `1e400` does not."""
    if not math.isfinite(value) or Decimal(repr(value)) != exact:
        raise mismatch("a number that a double cannot hold exactly")
    return value


def number_of_text(text: str) -> float:
    """A numeric string as a number: an integer literal (ASCII decimal, or `0x` and hex digits) within 2**53, or a finite fraction that a double holds exactly; space around it is ignored.

    The literals are matched before Python reads them, since `int` and `float` take more than a number is written with: an underscore, another script's digits, a sign after `0x`."""
    trimmed = text.strip(" \t\r\n\f\v")
    try:
        if INTEGER_TEXT.fullmatch(trimmed):
            return exact_integer(int(trimmed))
        if HEX_TEXT.fullmatch(trimmed):
            return exact_integer(int(trimmed, 16))
        if DECIMAL_TEXT.fullmatch(trimmed):
            return exact_fraction(float(trimmed), Decimal(trimmed))
        raise ValueError(trimmed)
    except (ValueError, ArithmeticError):
        # Whole and unescaped or not at all, so its printer can mask a secret; a huge text would not fit the read's memory limit.
        named = f"'{text}'" if len(text) <= MAX_PRINTED else f"a text of {len(text)} characters"
        raise mismatch(f"{named} is not a number a double holds exactly") from None


def exact_float(text: str) -> float | str:
    """A JSON number that has a fraction or an exponent: a double when it prints back as written, else its own text, which types its key text and so keeps its digits as written."""
    if len(text) <= EXACT_CHARS and "e" not in text and "E" not in text:
        return float(text)
    try:
        return number_of_text(text)
    except Exception:  # noqa: BLE001 - the child's refusal: a double would round or overflow
        return text


def number_of_decimal(value: Decimal) -> float:
    if not value.is_finite():
        raise mismatch("a decimal that is not finite is not a number")
    if value.adjusted() > 15:  # 1e16 and up is past 2**53, and int() of a huge exponent would be a huge number
        raise mismatch("an integer past 2**53 has no exact double")
    if value == value.to_integral_value():
        return exact_integer(int(value))
    return exact_fraction(float(value), value)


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
        return text_of(value)
    if kind == "number":
        if isinstance(value, bool):
            raise mismatch("a boolean is not a number")
        if isinstance(value, int):
            return exact_integer(value)
        if isinstance(value, float):
            return value
        if isinstance(value, Decimal):
            return number_of_decimal(value)
        if isinstance(value, str):
            return number_of_text(value)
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


def as_instant(value: Any) -> Any:
    """A cursor value or window end in one comparable form: a date or time as an aware UTC datetime, a number as it is."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime(value.year, value.month, value.day, tzinfo=UTC) if isinstance(value, date) else value


def dense_type(kind: Any) -> Any:
    import pyarrow as pa

    if pa.types.is_dictionary(kind):
        return dense_type(kind.value_type)
    if pa.types.is_struct(kind):
        return pa.struct([field_.with_type(dense_type(field_.type)) for field_ in kind])
    if pa.types.is_map(kind):
        return pa.map_(dense_type(kind.key_type), dense_type(kind.item_type))
    if pa.types.is_fixed_size_list(kind):
        return pa.list_(kind.value_field.with_type(dense_type(kind.value_type)), kind.list_size)
    if pa.types.is_large_list(kind):
        return pa.large_list(kind.value_field.with_type(dense_type(kind.value_type)))
    if pa.types.is_list(kind):
        return pa.list_(kind.value_field.with_type(dense_type(kind.value_type)))
    return kind


def dense(item: Any) -> Any:
    """The item with every dictionary decoded to its values, as the url built-in does."""
    kinds = [dense_type(column.type) for column in item.columns]
    columns = [c if c.type == kind else c.cast(kind) for c, kind in zip(item.columns, kinds, strict=True)]
    return type(item).from_arrays(columns, names=item.schema.names)


def refuse_constant(name: str) -> Any:
    """`json`'s `parse_constant` for a reader that takes no NaN or infinity."""
    raise ValueError(f"{name} is not JSON")


def _scalar(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(value).decode("ascii")
    return format(value, "f") if isinstance(value, Decimal) else str(value)


def map_key(key: Any) -> str:
    if isinstance(key, str):
        return key
    return json.dumps(key) if key is None or isinstance(key, (bool, int, float)) else _scalar(key)


def _jsonable(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {map_key(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


def dumps(value: Any) -> str:
    kwargs: dict[str, Any] = {"separators": (",", ":"), "default": _scalar, "ensure_ascii": False, "allow_nan": False}
    try:
        return json.dumps(value, **kwargs)
    except (ValueError, TypeError):
        return json.dumps(_jsonable(value), **kwargs)


def text_of(value: Any) -> str:
    """A value as text: a string as is, a boolean as JSON writes it, a nested value as compact JSON, a date or time as ISO 8601, bytes as base64, a decimal as plain digits, else `str`."""
    if isinstance(value, str):
        return value
    if isinstance(value, (bool, dict, list, tuple)):
        return dumps(value)
    if isinstance(value, date):
        return value.isoformat()
    return _scalar(value)


def json_text(values: list[Any], map_type: bool = False) -> Any:
    import pyarrow as pa

    text = [None if v is None else dumps({map_key(k): x for k, x in v} if map_type else v) for v in values]
    return pa.ExtensionArray.from_storage(pa.json_(), pa.array(text, type=pa.string()))


def nested_as_json(item: Any) -> Any:
    """The batch or table with each struct, list and map column as JSON text typed json, converted whole."""
    import pyarrow as pa

    columns = [json_text(c.to_pylist(), map_type=pa.types.is_map(c.type)) if pa.types.is_nested(c.type) else c for c in item.columns]
    return type(item).from_arrays(columns, names=item.schema.names)


def nested_to_json(item: Any) -> Iterator[Any]:
    """The batch or table with each struct, list and map column as JSON text typed json, in slices whose nested columns are at most NESTED_SLICE_BYTES of arrow, or one row of at most MAX_NESTED_ROW_BYTES."""
    import pyarrow as pa

    nested = [column for column in item.columns if pa.types.is_nested(column.type)]
    size = sum(column.nbytes for column in nested)
    if not nested:
        yield item
    elif size > NESTED_SLICE_BYTES and item.num_rows > 1:
        half = item.num_rows // 2
        yield from nested_to_json(item.slice(0, half))
        yield from nested_to_json(item.slice(half))
    elif size > MAX_NESTED_ROW_BYTES:
        raise Refusal("one row's nested values are too large to convert", "narrow what the source yields", "stream-too-large")
    else:
        yield nested_as_json(item)


def rule_breach(rule: Mapping[str, Any], value: Any, path: str) -> str | None:
    """What a present value breaks of its manifest rule (type, enum, pattern, maxLength, minimum and, for an object, properties, additionalProperties, valueKey and propertyNames), as text that names `path` and the key at fault and never quotes a value."""
    kind = MANIFEST_TYPES.get(rule.get("type", ""))
    if kind and (not isinstance(value, kind) or (kind is not bool and isinstance(value, bool))):
        return f"{path} must be of type {rule['type']}"
    if kind is list and not all(isinstance(item, str) for item in value):
        return f"{path} must be a list of strings"
    if "enum" in rule and value not in rule["enum"]:
        return f"{path} is not one of its allowed values"
    if isinstance(value, str):
        if "pattern" in rule and not re.fullmatch(rule["pattern"], value):
            return f"{path} is malformed"
        if len(value) > rule.get("maxLength", len(value)):
            return f"{path} is over {rule['maxLength']} characters"
    if isinstance(value, int) and not isinstance(value, bool) and value < rule.get("minimum", value):
        return f"{path} is under {rule['minimum']}"
    if isinstance(value, dict):
        known, others = rule.get("properties", {}), rule.get("additionalProperties")
        if others is False and set(value) - set(known):
            return f"{path} holds a key the source does not read"
        if "valueKey" in rule and value.get(rule["valueKey"]) in (None, ""):
            return f"{path}.{rule['valueKey']} is missing"
        if "propertyNames" in rule and any(rule_breach(rule["propertyNames"], name, path) for name in value):
            return f"{path} holds a key that is not allowed"
        for name, inner in known.items():
            if value.get(name) is not None and (fault := rule_breach(inner, value[name], f"{path}.{name}")):  # a null is unset
                return fault
        if isinstance(others, Mapping):
            for name, item in value.items():
                if name not in known and item is not None and (fault := rule_breach(others, item, f"{path}.{name}")):
                    return fault
    return None


def changed_defaults(older: Mapping[str, Any], current: Mapping[str, Any]) -> list[str]:
    """Each setting, nested ones included, whose default the current manifest changes, drops or adds, as `<source>.<setting>`, and each source or setting it no longer has, as `<path> (gone)`.

    A `default` moved into `defaults` is reported, as a condition can be unset; a case added to a setting that has some is no change."""

    def defaults_of(rule: Mapping[str, Any]) -> dict[tuple, str]:
        """The default under each combination of conditions, `()` for an unconditional one; as text, so False is not 0."""
        found = {(): json.dumps({"value": rule["default"]}, sort_keys=True)} if "default" in rule else {}
        for case in rule.get("defaults", ()):
            outcome = json.dumps({name: value for name, value in case.items() if name != "when"}, sort_keys=True)
            for conditions in itertools.product(*([(name, value) for value in allowed or [None]] for name, allowed in sorted(case["when"].items()))):
                found[conditions] = outcome
        return found

    def defaults(manifest: Mapping[str, Any]) -> dict[str, dict[tuple, str]]:
        found: dict[str, dict[tuple, str]] = {}
        pending = [(entry["name"], {"properties": entry.get("settings", {})}) for entry in manifest["builtins"]]
        while pending:
            path, rule = pending.pop()
            found[path] = defaults_of(rule)
            pending += [(f"{path}.{name}", inner) for name, inner in rule.get("properties", {}).items()]
        return found

    def kept(old: dict[tuple, str], new: dict[tuple, str]) -> bool:
        if not old:
            return not new  # gaining one changes what a sync that left the setting out reads
        return all(new.get(key) == value for key, value in old.items())

    before, after = defaults(older), defaults(current)
    changed = [path for path, found in before.items() if path in after and not kept(found, after[path])]
    gone = [f"{path} (gone)" for path in before.keys() - after.keys() if (parent := path.rpartition(".")[0]) in after or not parent]
    return sorted(changed + gone)
