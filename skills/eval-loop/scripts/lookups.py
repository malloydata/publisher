"""Lookup measures: a stored figure that cannot be added up, read back one row at a time.

A model may store a unique count once per key (`unique_visitors` per site, week and region) and guard its
measure so that it answers only when one row is read:

    unique_visitors_one is pick null when count(unique_visitors) > 1 else unique_visitors.max()

That is a lookup: one stored row, or null. It is no distinct count, and a rollup at the full key can answer it
once the model is written as `pattern` shows. This file recognises the guard, says what to write and what stands
in the way, and works out the key to check. simulate.py counts the key (--count-rows); the agent edits the model.
"""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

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


def pattern(t: dict[str, Any]) -> list[str]:
    """The measures to write for the lookup table `t`, as Malloy."""
    grain = ", ".join(f'"{g}"' for g in t["grain"])
    ms = t["lookup"]["measures"]
    rows = next((m["rows"] for m in ms.values() if m["rows"]), "lookup_rows")
    out = ["measure:", f"  #(rollup) grain=[{grain}]", f"  {rows} is count()"]
    said = set()
    for name, m in sorted(ms.items()):
        stored = m["stored"] or f"{m['field'].split('.')[-1]}_stored"
        if stored not in said:
            said.add(stored)
            out += [f"  #(rollup) grain=[{grain}]", f"  {stored} is {m['field']}.{m['agg']}()"]
    return out + [f"  {name} is pick null when {rows} > 1 else {m['stored'] or m['field'].split('.')[-1] + '_stored'}"
                  for name, m in sorted(ms.items())]


def propose(rows: list[dict[str, Any]], obj: dict[str, Any]) -> list[dict[str, Any]]:
    """One table per source whose live queries read a lookup measure (`row["lookup"]`): a rollup over the full key,
    which is every field those queries group or filter by, and the fields the source's own access gate reads. The key
    is not checked here. `lookup.blocked` says why the source as declared cannot have it."""
    by: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        if r.get("lookup"):
            by.setdefault(r["shape"]["sourceName"], []).append(r)
    out = []
    kinds = obj.get("source_measure_kinds") or {}
    for src, rs in sorted(by.items()):
        grain = {f for r in rs for k in ("groupedBy", "filteredBy") for f in r["shape"].get(k) or []}
        grain |= set((obj.get("gate_fields") or {}).get(src) or [])
        blocked = ((obj.get("gate_refusals") or {}).get("stored") or {}).get(src)
        defs = (obj.get("source_filters") or {}).get(src) or {}
        note = (f"{src} adds a where: to {defs['parent']}, so no rollup on {defs['parent']} answers it: write these "
                f"measures on {src} itself" if defs.get("parent") and defs.get("where") and not blocked else None)
        measures = {n: m for r in rs for n, m in r["lookup"].items()}
        also = sorted({m for r in rs for m in r["shape"].get("measures") or []
                       if m not in measures and m in (kinds.get(src) or {})})
        out.append({"kind": "rollup", "source": src, "name": f"lookup rollup of {src}", "grain": sorted(grain),
                    "measures": sorted(measures), "tier": "estimate", "model_change": True,
                    "answers": sorted(str(r["qid"]) for r in rs),
                    "lookup": {"measures": measures, "also": also, "blocked": blocked, "note": note}})
    return out


def lines(found: list[dict[str, Any]]) -> list[str]:
    """What the report says of each lookup table: the queries, the key check, and what to write or what stops it."""
    out: list[str] = []
    for t in found:
        lk = t["lookup"]
        key, src = ", ".join(t["grain"]), t["source"]
        out += ["", f"lookup measures on {src} ({', '.join(t['measures'])}; {', '.join(t['answers'][:8])}"
                    + (", ..." if len(t["answers"]) > 8 else "") + "): each reads one stored row for the full key, or null. "
                    "Never add one up or average it."]
        if lk.get("most") is None:
            out.append(f"  not proposed yet: the key ({key}) is not checked"
                       + (f", because the check failed: {lk['failed']}" if lk.get("failed") else "")
                       + ". Fix: simulate --count-rows (one query: the most rows any key holds)")
            continue
        seen = f" ({lk['seen_by']})" if lk.get("seen_by") else ""
        if lk["most"] != 1:
            out.append(f"  not proposed: a key ({key}) holds up to {lk['most']:,} rows{seen}, so it is not the full key. "
                       + (f"With {' or '.join(lk['completes'])} added, every key holds one row: a query that does "
                          f"not also fix it reads several rows and gets null" if lk.get("completes") else
                          "The key is incomplete, and no other field checked completes it alone"))
            continue
        out.append(f"  the key ({key}) holds one row each, {t['rows']:,} keys{seen}.")
        if lk.get("blocked"):
            out.append(f"  {src} cannot have the rollup: {lk['blocked']}. It needs a new source, over the table itself, "
                       f"that declares its access gate on its own and holds these measures; the queries then read it:")
        else:
            out.append(f"  a rollup over it can answer them. Write these on {src} in the model, then replay on a "
                       f"simulating server:")
            if lk.get("note"):
                out.append(f"  {lk['note']}.")
        out += [f"    {l}" for l in pattern(t)]
        if lk.get("also"):
            out.append(f"  Their queries also read {', '.join(lk['also'])}: give each the same #(rollup) line.")
        out.append("  The #(rollup) lines go on the two stored measures, never on the pick measure, which Publisher then "
                   "answers live. count() is stricter than count(x): two rows holding the same value passed "
                   "the old guard and give null under this one, so compare the answers of both.")
    return out
