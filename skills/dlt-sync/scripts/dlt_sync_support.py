"""What the skill's own sources share with the runner: the refusal a value that breaks its type raises, the staging check, the number rule and the JSON helpers for nested columns.

Internal to the skill. `dlt_sync.py` runs as `__main__`, so a source cannot import it: it loads this file by path and registers it in
`sys.modules`, and the skill's sources `import dlt_sync_support`. Nothing here imports `dlt_sync`, and dlt and pyarrow load inside the functions that need them.
"""
from __future__ import annotations

import base64
import json
import math
import re
from decimal import Decimal
from typing import Any, Callable

INTEGER_TEXT = re.compile(r"[+-]?[0-9]+")
HEX_TEXT = re.compile(r"0x[0-9a-fA-F]+")
DECIMAL_TEXT = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
MAX_EXACT_INT = 2**53


class Refusal(Exception):
    """A rule the run breaks, with the fix; printed, and the run exits 1. `code` is what `sync` reports it as."""

    def __init__(self, message: str, fix: str | None = None, code: str = "source-error") -> None:
        super().__init__(message)
        self.fix = fix
        self.code = code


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
        raise mismatch(f"{text[:40]!r} is not a number a double holds exactly") from None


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


def _scalar(value: Any) -> str:
    return base64.b64encode(value).decode("ascii") if isinstance(value, (bytes, bytearray)) else str(value)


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


def json_text(values: list[Any], map_type: bool = False) -> Any:
    import pyarrow as pa

    text = [None if v is None else dumps({map_key(k): x for k, x in v} if map_type else v) for v in values]
    return pa.ExtensionArray.from_storage(pa.json_(), pa.array(text, type=pa.string()))
