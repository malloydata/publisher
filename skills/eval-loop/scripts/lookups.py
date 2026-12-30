"""Lookup measures: a stored figure that cannot be added up, read back one row at a time.

A model may store a unique count once per key (`unique_visitors` per site, week and region) and guard its
measure so that it answers only when one row is read:

    unique_visitors_one is pick null when count(unique_visitors) > 1 else unique_visitors.max()

That is a lookup: one stored row, or null. It is no distinct count, and a rollup at the full key can answer it
once the model has the row count and the figure as measures of their own. This file recognises the guard; the agent edits the model.
"""

import re
from typing import Any

WHY = "a lookup: one stored row for the full key, or null"

_NAME = r"`?[A-Za-z_][\w.]*`?"
_GUARD_MANY = re.compile(rf"pick null when (?P<n>count ?\( ?(?:{_NAME})? ?\)|{_NAME}) ?(?:> ?1|>= ?2|!= ?1) else (?P<v>.+)")
_GUARD_ONE = re.compile(rf"pick (?P<v>.+) when (?P<n>count ?\( ?(?:{_NAME})? ?\)|{_NAME}) ?(?:= ?1|<= ?1|< ?2) else null")
_COUNT = re.compile(rf"count ?\( ?(?P<x>{_NAME})? ?\)")
_VALUE = re.compile(rf"(?P<x>{_NAME})\.(?P<agg>max|min) ?\( ?\)|(?P<agg2>max|min) ?\( ?(?P<x2>{_NAME}) ?\)")


def _flat(expr: str | None) -> str:
    return re.sub(r"\s+", " ", (expr or "").strip().rstrip("}, \n")).replace("`", "")


def read(defs: dict[str, str]) -> dict[str, dict[str, Any]]:
    """The lookups among one source's measures (name -> expression), each with the `field` it reads and how (`agg`),
    and the measures it is built on when the model names them: `rows` (a `count()`) and `stored` (`x.max()`).
    The guard may be `> 1` or `= 1`, over `count(x)` or `count()`, and either half may be a measure of its own."""
    out = {}
    for name, expr in defs.items():
        text = _flat(expr)
        m = _GUARD_MANY.fullmatch(text) or _GUARD_ONE.fullmatch(text)
        if not m:
            continue
        n, v = m["n"], m["v"].strip()
        counted = _COUNT.fullmatch(n) or _COUNT.fullmatch(_flat(defs.get(n)))
        value = _VALUE.fullmatch(v) or _VALUE.fullmatch(_flat(defs.get(v)))
        if not counted or not value:
            continue
        field = value["x"] or value["x2"]
        if counted["x"] and counted["x"] != field:      # it counts something else: not one row of this field
            continue
        out[name] = {"field": field, "agg": value["agg"] or value["agg2"],
                     "rows": n if n in defs and not counted["x"] else None, "stored": v if v in defs else None}
    return out


def written(m: dict[str, Any]) -> bool:
    """Whether the measure is already written over named measures a rollup can store, so only their `#(rollup)`
    lines can be missing."""
    return bool(m["rows"] and m["stored"])
