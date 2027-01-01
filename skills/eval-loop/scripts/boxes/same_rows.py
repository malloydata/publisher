"""Whether two results of one query hold the same rows. Stdlib only.

A stored table adds the same numbers in another order, so the last digits of a floating-point sum differ. That is not
another answer. Two numbers are the same when they differ by at most REL of the larger one, or by ABS. Whole numbers,
text, dates, nulls and the number of rows are compared exactly.

The server names a floating-point column and an exact decimal one alike ("decimal"), and sends both as a JSON number.
So an exact decimal that is off by less than REL of its value reads as rounding here.
"""
from __future__ import annotations

import json
import re
from typing import Any, Callable

REL = 1e-9
ABS = 1e-12
WHOLE = 2 ** 53         # a larger whole number arrives as text when it is exact, so one sent as a number is not


def is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def gap(a: Any, b: Any, where: str = "") -> tuple[float, str, str | None]:
    """How far apart two values are: (largest relative difference, what differs there, why they are not the same).
    The last is None when they are the same. A list inside a row is compared like the rows, in any order."""
    if is_number(a) and is_number(b):
        if a == b:
            return 0.0, "", None
        off, said = abs(a - b) / max(abs(a), abs(b)), f"{where} {a!r} and {b!r}".strip()
        exact = all(float(x).is_integer() and abs(x) < WHOLE for x in (a, b))
        return off, said, said if exact or (off > REL and abs(a - b) > ABS) else None
    if isinstance(a, dict) and isinstance(b, dict) and a.keys() == b.keys():
        found = [gap(a[k], b[k], f"{where}.{k}" if where else str(k)) for k in a]
        return next((f for f in found if f[2]), max(found, default=(0.0, "", None), key=lambda f: f[0]))
    if isinstance(a, list) and isinstance(b, list):
        got = match(a, b)
        return got[0], f"{where} {got[1]}" if got[1] else "", f"{where}: {got[2]}" if got[2] else None
    same = type(a) is type(b) and a == b
    return 0.0, "", None if same else f"{where} {a!r} and {b!r}".strip()


def exact_part(v: Any) -> Any:
    """A value without its numbers, which may be rounded: what two rows share before their numbers are compared."""
    if is_number(v):
        return 0
    if isinstance(v, dict):
        return {k: exact_part(x) for k, x in v.items()}
    return len(v) if isinstance(v, list) else v


def label(row: Any) -> str:
    """What a person knows a row by: its text."""
    return ", ".join(str(v) for v in row.values() if isinstance(v, str))[:80] if isinstance(row, dict) else ""


def match(a: list[Any], b: list[Any]) -> tuple[float, str, str | None]:
    """`gap` for two lists of rows, in any order: each row is paired with one of the other side."""
    if len(a) != len(b):
        return 0.0, "", f"{len(a)} rows and {len(b)} rows"
    left: dict[str, list[Any]] = {}
    for row in b:
        left.setdefault(json.dumps(exact_part(row), sort_keys=True), []).append(row)
    worst: tuple[float, str] = (0.0, "")
    for row in a:
        rest, near = left.get(json.dumps(exact_part(row), sort_keys=True)) or [], None
        for i, other in enumerate(rest):
            off, said, why = gap(row, other)
            if why is None:
                rest.pop(i)
                worst = max(worst, (off, f"{label(row)}: {said}" if label(row) else said), key=lambda x: x[0])
                break
            near = near or why
        else:
            who = label(row) or json.dumps(row)[:200]
            return 0.0, "", f"{who}: {near}" if near else f"the row {who} is on one side only"
    return worst[0], worst[1], None


def compare(old: list[Any], new: list[Any], order: Callable[[], list[str]]) -> dict[str, Any]:
    """{"same", "largest": the largest relative difference, "said": where it is, or what is not the same}. `order` gives
    the columns the query orders its rows by, and is asked only when the order differs. Rows that tie on those columns
    may come in any order, and so may every row of a query that orders none."""
    largest, said, why = match(old, new)
    if why is None and any(gap(a, b)[2] for a, b in zip(old, new)):
        by = order()
        moved = next((n for n, (a, b) in enumerate(zip(old, new), 1) if any(gap(a.get(c), b.get(c))[2] for c in by)), None)
        why = f"the rows are the same and their order by {', '.join(by)} is not, from row {moved}" if moved else None
    return {"same": why is None, "largest": largest, "said": why or said}


def verdict(hashes: bool | None, pair: bool | None, itself: bool | None) -> str:
    """What is known of a query's rows on the old and the new version, from three readings:

      hashes   the row hashes of the timed calls: equal, different, or None when they changed from call to call
      pair     the rows of one more call on each version: the same or not, None when they were not read
      itself   the old version's rows against its own of another call, None when that was not read

    "same", "different", or one of two that say neither. "unread": a difference was seen and not settled, so a person
    has to look. "blind": the query does not repeat itself, or was not read, and nothing says that it differs."""
    if pair is None:
        return "same" if hashes else "blind" if hashes is None else "unread"
    if pair:
        return "blind" if hashes is None and not itself else "same"
    if itself is None or hashes is None and itself:
        return "unread"
    if itself:
        return "different"
    return "unread" if hashes is False else "blind"


def ordered_by(result: dict[str, Any]) -> list[str]:
    """The columns the server ordered a result by, from the full form of that result. Empty when it ordered by none."""
    for note in result.get("annotations") or []:
        hit = re.search(r"\bordered_by = \[(.*?)\]", note.get("value") or "")
        if hit:
            return [(m[1] or m[2]).strip() for m in re.finditer(r'\{\s*(?:[`"]([^`"]+)[`"]|(\w+))', hit[1])]
    return []
