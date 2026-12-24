"""The keys several slow queries on one source share: evidence that the model lacks a source with one row per key.

When slow queries count one field distinct (`count(order_id)`), or first group by the same fields and then summarize
the groups, each of them works out those groups from the raw rows again. A source that holds one row per key, stored,
would do that once. This file reports the key, the queries, their share of the slow runs, and how many rows the key
has. It proposes no table and writes no Malloy: an agent writes the source and the rewritten queries, and a person
approves them (workflows/improve-latency.md, "A new source for a shared key").
"""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import re
from typing import Any

import rules

SHOWN = 6       # keys the report names, those of the most slow runs first
_COUNTED = re.compile(r"\bcount\s*\(\s*`?([A-Za-z_][\w.]*)`?\s*\)")
_BARE = re.compile(r"`?([A-Za-z_]\w*)`?")
_THEN = re.compile(r"\}\s*->\s*\{")


def root_of(source: str, extends: dict[str, str]) -> str:
    """The source `source` extends, followed to the first one that extends none."""
    seen = {source}
    while extends.get(source) and extends[source] not in seen:
        source = extends[source]
        seen.add(source)
    return source


def _column(field: str, defs: dict[str, str]) -> str:
    """`field`, or the field it only gives another name to (`checklist_id is SUB_ID`)."""
    seen = {field}
    while (m := _BARE.fullmatch((defs.get(field) or "").strip())) and m[1] not in seen:
        field = m[1]
        seen.add(field)
    return field


def _grouped(row: dict[str, Any], src: str, model: dict[str, Any]) -> frozenset[str] | None:
    """The key a query of several stages groups its first stage by. A joined field is left out when the key holds
    the columns its join matches on (`sites.feeders` beside the site and season). None when another joined field is
    in it, since the source's own columns do not hold that key, or when there is one stage."""
    if not _THEN.search(rules.code_only(row.get("query") or "")):
        return None
    defs, joins = model["fields"].get(src) or {}, model["joins"].get(src) or {}
    fields = (row.get("shape") or {}).get("groupedBy") or []
    key = {_column(f, defs) for f in fields if "." not in f}
    for alias in {f.split(".")[0] for f in fields if "." in f}:
        on = {_column(c, defs) for c in (joins.get(alias) or ("", set(), set()))[1]}
        if not on or not on <= key:
            return None
    return frozenset(key) or None


def _keys(row: dict[str, Any], src: str, model: dict[str, Any], measures: dict[str, Any]) -> set[frozenset[str]]:
    """Each key of `src` one query works its answer out by: a field it counts distinct, in its text or through a
    measure of the model, and the key its first stage groups by."""
    defs = model["fields"].get(src) or {}
    counted = set(_COUNTED.findall(rules.code_only(row.get("query") or "")))
    for m in (row.get("shape") or {}).get("measures") or []:
        counted |= measures.get(m) or set()
    grouped = _grouped(row, src, model)
    return {frozenset([_column(f, defs)]) for f in counted if "." not in f and f not in measures} | (
        {grouped} if grouped else set())


def find(rows: list[dict[str, Any]], model: dict[str, Any], measures: dict[str, dict[str, Any]],
         slow_ms: float) -> list[dict[str, Any]]:
    """Every key two or more slow live queries on one source share, those of the most slow runs first. `model` is
    extracts.read_model's, `measures` each source's measures with the fields they count distinct
    (simulate.source_distinct_needs). A query on a source that extends another counts with it."""
    live = [r for r in rows if rules.kind(r) == rules.LIVE and (r.get("shape") or {}).get("sourceName")]
    runs = lambda rs: sum(r.get("count") or 1 for r in rs)  # noqa: E731
    slow = [r for r in live if r["median_ms"] > slow_ms]
    by: dict[tuple[str, frozenset[str]], list[dict[str, Any]]] = {}
    for r in live:
        src = r["shape"]["sourceName"]
        root = root_of(src, model["extends"])
        known = {**(measures.get(root) or {}), **(measures.get(src) or {})}
        for key in _keys(r, src, model, known):
            by.setdefault((root, key), []).append(r)
    out = []
    for (root, key), rs in by.items():
        mine = [r for r in rs if r["median_ms"] > slow_ms]
        if len(mine) > 1:
            out.append({"source": root, "key": sorted(key), "queries": sorted(str(r["qid"]) for r in rs),
                        "slow": [str(r["qid"]) for r in sorted(mine, key=lambda r: -r["median_ms"])],
                        "slow_share": runs(mine) / runs(slow),
                        "through": sorted({r["shape"]["sourceName"] for r in rs} - {root})})
    return sorted(out, key=lambda k: (-k["slow_share"], k["source"], k["key"]))


def _fine(found: list[dict[str, Any]], row_grain: float) -> list[dict[str, Any]]:
    """The keys with a row for `row_grain` or more of the source's rows: a row per key saves a query little."""
    return [k for k in found if k.get("rows") and k.get("source_rows") and k["rows"] >= row_grain * k["source_rows"]]


def beyond_fastest(found: list[dict[str, Any]], sped_up: float, row_grain: float) -> str | None:
    """What to read beside `fastest`, which speeds up the share `sped_up` of the slow runs: the first key more of them
    share. None when no key does."""
    fine = _fine(found, row_grain)
    k = next((k for k in found if k not in fine and k["slow_share"] > sped_up), None)
    if not k:
        return None
    return (f"fastest speeds up {sped_up:.0%} of the slow runs, and {k['slow_share']:.0%} of them share one key: "
            f"{k['source']} by {', '.join(k['key'])} ({len(k['slow'])} slow queries). No table on the sources as they "
            f"are holds one row per key: a new source would, which a person approves (improve-latency.md, \"A new "
            f"source for a shared key\")")


def lines(found: list[dict[str, Any]], row_grain: float) -> list[str]:
    """What the report says of the shared keys. The ones that save a query little (_fine) are only named as such."""
    fine = _fine(found, row_grain)
    kept = [k for k in found if k not in fine]
    if not found:
        return []
    out = ["", "keys the slow queries share (evidence, no option: a stored source with one row per key would need a "
               "new source and rewritten queries, which a person approves):"] if kept else [""]
    for k in kept[:SHOWN]:
        size = (f"{k['rows']:,} keys" + (f" in {k['source_rows']:,} rows" if k.get("source_rows") else "")
                if k.get("rows") else f"its rows could not be counted: {k['failed']}" if k.get("failed")
                else "how many keys is not known (simulate --count-rows)")
        out.append(f"  {k['source']} by {', '.join(k['key'])}: {len(k['slow'])} slow queries, "
                   f"{k['slow_share']:.0%} of the slow runs; {len(k['queries'])} queries in all; {size}"
                   + (f"; some read it through {', '.join(k['through'])}" if k["through"] else ""))
        out.append(f"    slow, slowest first: {', '.join(k['slow'])}")
    if len(kept) > SHOWN:
        out.append(f"  and {len(kept) - SHOWN} more, in options.json (shared_keys)")
    if kept:
        out.append("  Before you write one, read each query: one that also groups or filters by a field with several "
                   "values per key (a species on a checklist) cannot be answered from one row per key.")
    out += [f"  {k['source']} by {', '.join(k['key'])} is shared too, but it has {k['rows']:,} keys in "
            f"{k['source_rows']:,} rows, so a row per key saves little" for k in fine]
    return out
