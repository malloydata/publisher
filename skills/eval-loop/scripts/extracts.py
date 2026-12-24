#!/usr/bin/env python3
"""The `extract` table kind for simulate.py: a copy of a source's columns in
the managed DuckLake, built from the warehouse and read in place of it.
Stdlib only.

How to write one, and when to choose it over `#(materialize)` or
`#(rollup)`, is the `malloy-materialization` skill's `reference/serving.md`;
Publisher's contract is its `docs/extracts.md`. The rules simulate applies:

1. **The column list comes from the workload.** The copy holds the union of
   the columns the workload's queries on the source read: the fields they
   group, filter and aggregate by, each traced through the model's dimension
   and measure definitions to the columns underneath, plus the columns the
   source's joins match on. A wider list fails fewer new questions and costs
   more to build and store.
2. **Builds a day come from `freshness.window`,** which is when a refresh is
   due. `max_staleness_hours` is mapped to it. `freshness.max` is not a
   schedule: past it (or past twice the window when it is absent) queries
   fail with `SOURCE_REFUSED` (`load-table-expired`), so it is left out of
   the suggested annotation.
3. **A query the extract cannot answer fails.** It never falls back to live.
   A query that needs a column the copy lacks is a compile error, because the
   source is now the query, and the column does not exist on it.
4. **The join closure.** Two extracts join; an extract joined to a live
   warehouse table is a join across two connections, which Malloy refuses.
   So every source a workload query reads must be extracted with it, or the
   query fails. A source that extends an extracted source (`fw is
   observations extend { … }`) reads the same copy, so it counts as
   extracted.
5. **A warehouse table that reads an extracted source is refused**
   (`extract_reader_stored`): a rollup or a stored copy on it, on a source
   that extends it, or on one that joins it.
6. **A source written on a table must be rewritten into query form**
   (`extract-not-query`), so an extract of it is a change to the model's
   shape. A source already written as a query (`x -> { select: … } extend
   { … }`) takes the annotation as it is: no model change, and its copy
   holds the columns its query outputs.
"""
from __future__ import annotations

import pathlib
import re
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import rules  # noqa: E402
from boxes import measure_rules  # noqa: E402

KIND = "extract"

FIELD_BLOCK = re.compile(r"\b(?:dimension|measure):(.*?)(?=\n\s*(?:dimension:|measure:|view:|join_\w+:|"
                         r"primary_key:|where:|rename:|except:|accept:|query:|source:|\})|\Z)", re.S)
FIELD_NAME = re.compile(r"(?:^|,)\s*([A-Za-z_]\w*)\s+is\s+", re.M)
SOURCE_HEAD = re.compile(r"\bsource:\s*(\w+)\s+is\s+(\w+)?(\s*->)?")
JOIN = re.compile(r"\bjoin_(?:one|many|cross):\s*(\w+)(?:\s+is\s+(\w+))?([^\n]*)")
PRIMARY_KEY = re.compile(r"\bprimary_key:\s*(\w+)")
# Words in an expression that are never a column.
NOT_COLUMNS = {"is", "and", "or", "not", "null", "true", "false", "pick", "when", "else", "then",
               "case", "end", "where", "distinct", "all", "cast", "as", "on", "with", "in",
               "day", "week", "month", "quarter", "year", "hour", "minute", "second", "now",
               "string", "number", "boolean", "date", "timestamp"}


def field_defs(text: str) -> dict[str, str]:
    """Every dimension and measure the text declares, name -> expression."""
    defs: dict[str, str] = {}
    for block in FIELD_BLOCK.finditer(text):
        body = "\n".join(l for l in block.group(1).splitlines()
                         if not l.strip().startswith(("#", "//")))
        starts = list(FIELD_NAME.finditer(body))
        for i, m in enumerate(starts):
            end = starts[i + 1].start() if i + 1 < len(starts) else len(body)
            expr = body[m.end():end].strip().rstrip(",").strip()
            if expr:
                defs[m.group(1)] = expr
    return defs


STAGE_KEY = re.compile(r"\b(select|group_by|aggregate|project|calculate|where|having|order_by|limit|"
                       r"nest|index|declare|top|timezone|sample|partition_by)\s*:")
OUTPUT_KEYS = ("select", "group_by", "aggregate", "project", "calculate")


def _block_end(text: str, i: int) -> int:
    """The index just past the bracket that closes the one at `i`, skipping
    quoted strings; len(text) when it never closes."""
    depth, quote = 0, None
    for j in range(i, len(text)):
        ch = text[j]
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch in "({[":
            depth += 1
        elif ch in ")}]":
            depth -= 1
            if depth == 0:
                return j + 1
    return len(text)


def stage_outputs(body: str) -> list[str] | None:
    """The output names of one query stage's body (`select:`, `group_by:`,
    `aggregate:`, `project:`, `calculate:`), in order; None when they cannot
    be read off the text (`*`, a `nest:`, no output at all)."""
    keys = list(STAGE_KEY.finditer(body))
    out: list[str] = []
    for i, k in enumerate(keys):
        part = body[k.end():keys[i + 1].start() if i + 1 < len(keys) else len(body)]
        if k.group(1) == "nest":
            return None
        if k.group(1) not in OUTPUT_KEYS:
            continue
        items, depth, cur = [], 0, ""
        for ch in part:
            depth += ch in "({[" and 1 or ch in ")}]" and -1 or 0
            if depth == 0 and ch in ",\n":
                items.append(cur)
                cur = ""
            else:
                cur += ch
        items.append(cur)
        for item in (s.strip() for s in items):
            if not item:
                continue
            if "*" in item.split(" is ")[0]:
                return None
            m = re.match(r"([A-Za-z_][\w.]*)(?:\s+is\b|$)", item)
            if not m:
                return None
            out.append(m.group(1).rsplit(".", 1)[-1])
    return out or None


def query_head(text: str, start: int) -> tuple[bool, list[str] | None]:
    """Whether the source whose definition starts at `start` (just after
    `is`) is written as a query (`x -> { … }`, before any `extend`), and the
    columns its last stage outputs, None when they cannot be read off the
    text. A source written on a table (`conn.table('t') extend { … }`) is
    (False, None)."""
    i, shaped, cols = start, False, None
    while i < len(text):
        ch = text[i]
        if text.startswith("->", i):
            j = i + 2
            while j < len(text) and text[j].isspace():
                j += 1
            if j < len(text) and text[j] == "{":
                end = _block_end(text, j)
                shaped, cols = True, stage_outputs(text[j + 1:end - 1])
                i = end
                continue
            i = j
            continue
        if ch in "({[":
            if ch == "{":
                return shaped, cols
            i = _block_end(text, i)
            continue
        if ch in "'\"`":
            close = text.find(ch, i + 1)
            i = close + 1 if close >= 0 else len(text)
            continue
        if re.match(r"\b(extend|source|query|run|import)\b", text[i:i + 7]) and (i == 0 or not text[i - 1].isalnum()
                                                                                and text[i - 1] != "_"):
            return shaped, cols
        i += 1
    return shaped, cols


def read_model(repo: pathlib.Path | None) -> dict[str, Any]:
    """From the model's text: each source's fields (`fields`: name ->
    expression, its own over its parent's), its joins (`joins`: alias ->
    (source, its own key columns, the joined source's key columns)), its
    primary key, the source it extends (`extends`), and each source written
    as a query (`query_shaped`: name -> the columns its query outputs, None
    when the text does not say). An estimate, as every reading of the text
    is."""
    out: dict[str, Any] = {"fields": {}, "joins": {}, "keys": {}, "query_shaped": {}, "extends": {}}
    if not repo or not repo.is_dir():
        return out
    own: dict[str, dict[str, str]] = {}
    parent: dict[str, str] = {}
    joins: dict[str, dict[str, tuple[str, set[str], set[str]]]] = {}
    for f in config.malloy_files(repo):
        text = rules.code_only(f.read_text())
        heads = list(SOURCE_HEAD.finditer(text))
        for i, h in enumerate(heads):
            name = h.group(1)
            if h.group(2) and h.group(2) != name and not h.group(3) and text[h.end():h.end() + 1] != ".":
                parent[name] = h.group(2)
            seg = text[h.end():heads[i + 1].start() if i + 1 < len(heads) else len(text)]
            shaped, cols = query_head(text, h.start(2) if h.group(2) else h.end())
            if shaped:
                out["query_shaped"][name] = cols
            own.setdefault(name, {}).update(field_defs(seg))
            pk = PRIMARY_KEY.search(seg)
            if pk:
                out["keys"][name] = pk.group(1)
            for m in JOIN.finditer(seg):
                alias, target, rest = m.group(1), m.group(2) or m.group(1), m.group(3)
                mine, theirs = set(), set()
                w = re.search(r"\bwith\s+(\w+)", rest)
                if w:
                    mine.add(w.group(1))
                on = re.search(r"\bon\s+(.+)", rest)
                for ident in re.findall(r"[A-Za-z_][\w.]*", on.group(1) if on else ""):
                    head, _, tail = ident.partition(".")
                    if tail and head == alias:
                        theirs.add(tail)
                    elif not tail and ident not in NOT_COLUMNS:
                        mine.add(ident)
                joins.setdefault(name, {})[alias] = (target, mine, theirs)

    def resolve(name: str, table: dict[str, Any], seen: frozenset[str] = frozenset()) -> dict[str, Any]:
        base = (resolve(parent[name], table, seen | {name})
                if name in parent and name not in seen and parent[name] not in seen else {})
        return {**base, **table.get(name, {})}

    out["extends"] = parent
    for n in set(own) | set(joins):
        out["fields"][n] = resolve(n, own)
        out["joins"][n] = resolve(n, joins)
    # `with key` matches the joined source's primary key.
    for n, js in out["joins"].items():
        for alias, (target, mine, theirs) in list(js.items()):
            if mine and not theirs and out["keys"].get(target):
                js[alias] = (target, mine, {out["keys"][target]})
    return out


def base_columns(name: str, defs: dict[str, str], seen: frozenset[str] = frozenset()) -> set[str]:
    """The columns a field reads: itself when the model does not define it,
    else every name its expression reads, traced the same way. `amount.sum()`
    reads amount; `created_at.day` reads created_at; `users.name` is a field
    of a joined source, left to that source; `upper(x)` reads x."""
    if name not in defs or name in seen:
        return {name}
    expr = re.sub(r"'[^']*'|\"[^\"]*\"", "", defs[name]).replace("`", "")
    out: set[str] = set()
    for m in re.finditer(r"(?<![\w.])([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)(\s*\()?", expr):
        parts, call = m.group(1).split("."), m.group(2) is not None
        if len(parts) == 1:
            if not call and parts[0] not in NOT_COLUMNS:
                out |= base_columns(parts[0], defs, seen | {name})
            continue
        # A method (`.sum()`) or a truncation (`.day`) on one field reads it;
        # anything longer is a path through a join.
        if len(parts) == 2 and (call or parts[1] in NOT_COLUMNS):
            out |= base_columns(parts[0], defs, seen | {name})
    return out


def query_fields(row: dict[str, Any]) -> set[str]:
    """Every field a query reads (measure_rules.query_fields, the one reader),
    from a measured row's shape."""
    return set(measure_rules.query_fields(row.get("shape")))


def needs(row: dict[str, Any], model: dict[str, Any]) -> dict[str, set[str]]:
    """The columns a query reads from each source, by source: its own
    source's, and each joined source's (through the join's alias), with the
    columns every join it uses matches on."""
    src = (row.get("shape") or {}).get("sourceName")
    if not src:
        return {}
    joins = model["joins"].get(src, {})
    out: dict[str, set[str]] = {src: set()}
    for f in query_fields(row):
        head, _, rest = f.partition(".")
        if rest and head in joins:
            target, mine, theirs = joins[head]
            out[src] |= mine
            out.setdefault(target, set()).update(theirs)
            out[target] |= base_columns(rest.split(".")[0], model["fields"].get(target, {}))
        else:
            out[src] |= base_columns(f, model["fields"].get(src, {}))
    return out


def copy_read(source: str | None, model: dict[str, Any], extracted: dict[str, dict[str, Any]]) -> str | None:
    """The extracted source whose copy `source` reads: itself, or the nearest
    source it extends that is extracted. None when it reads no copy."""
    seen: set[str] = set()
    while source and source not in seen:
        if source in extracted:
            return source
        seen.add(source)
        source = (model.get("extends") or {}).get(source)
    return None


def least(copies: list[dict[str, Any]], model: dict[str, Any]) -> list[dict[str, Any]]:
    """The extracts `copies` without each one whose source extends another of them: its queries read that copy. An
    extract that needs one left out needs the copy read in its place."""
    by = {t["source"]: t for t in copies}
    parent = lambda s: copy_read((model.get("extends") or {}).get(s), model, by)  # noqa: E731

    def read_from(s: str) -> str:
        at, seen = s, {s}
        while up := parent(at):
            if up in seen:  # two files' sources of one name form a ring, so nothing says which copy holds another
                return s
            seen.add(up)
            at = up
        return at
    first = {s: read_from(s) for s in by}
    name = {t["name"]: by[first[s]]["name"] for s, t in by.items() if t.get("name")}
    return [{**t, "requires": sorted({name.get(r, r) for r in t.get("requires") or []} - {t.get("name")})}
            for s, t in by.items() if first[s] == s]


def propose(live: list[dict[str, Any]], model: dict[str, Any],
            skip: set[str] | None = None,
            why: list[str] | None = None) -> list[dict[str, Any]]:
    """One extract per source the live queries `live` read, their own or
    through a join: the columns those queries read (rule 1), and `requires`,
    the extracts of the sources its queries join (rule 4). Each source left
    out is said, with why, in `why` when given. A source's copy also holds
    the columns read through each source that extends it, and needs their joins."""
    cols: dict[str, set[str]] = {}
    joined: dict[str, set[str]] = {}
    for r in live:
        got = needs(r, model)
        src = (r.get("shape") or {}).get("sourceName")
        for s, c in got.items():
            cols.setdefault(s, set()).update(c)
        if src:
            joined.setdefault(src, set()).update(s for s in got if s != src)
    for s in [*cols]:
        base, seen = (model.get("extends") or {}).get(s), {s}
        while base and base not in seen:
            if base in cols:
                cols[base] |= cols[s]
                joined.setdefault(base, set()).update(joined.get(s, set()) - {base})
            seen.add(base)
            base = (model.get("extends") or {}).get(base)
    out = []
    for s in sorted(set(cols) & (skip or set())):
        if why is not None:
            why.append(f"{s}: already extracted")
    for s in sorted(set(cols) - (skip or set())):
        if not cols[s]:
            if why is not None:
                why.append(f"{s}: no column of it could be read off the queries' fields")
            continue
        # Rule 6: a source on a table is rewritten into query form. One
        # already written as a query takes the annotation as it is, and its
        # copy holds what its query outputs, not only what the workload reads.
        shaped = s in model.get("query_shaped", {})
        written = model.get("query_shaped", {}).get(s)
        out.append({"kind": KIND, "source": s, "name": f"extract of {s}",
                    "columns": sorted(written) if written else sorted(cols[s]),
                    "grain": [], "measures": [], "tier": "estimate",
                    "model_change": not shaped, "query_shaped": shaped,
                    "requires": sorted(f"extract of {j}" for j in joined.get(s, set()))})
    return out


def fails(row: dict[str, Any], model: dict[str, Any], extracted: dict[str, dict[str, Any]],
          joined: set[str]) -> str | None:
    """Why this query fails under the option's extracts, or None (rules 3
    and 4): a query that reads an extracted source with a source that is not
    extracted fails, and so does one that needs a column the copy lacks. The
    column list is read off the model's text, so the second is an estimate."""
    src = (row.get("shape") or {}).get("sourceName")
    # Each source it reads, with the extracted source whose copy it reads.
    reads = {s: copy_read(s, model, extracted) for s in ({src} if src else set()) | joined}
    if not any(reads.values()):
        return None
    live = sorted(s for s, copy in reads.items() if not copy)
    if live:
        return (f"EXTRACT_JOIN_LIVE: it reads {', '.join(sorted(s for s, copy in reads.items() if copy))} from an "
                f"extract and {', '.join(live)} live, a join across two connections")
    for s, need in needs(row, model).items():
        copy = copy_read(s, model, extracted)
        if copy is None or extracted[copy].get("columns") is None:
            continue
        lacking = sorted(need - set(extracted[copy]["columns"]))
        if lacking:
            return (f"EXTRACT_MISSING_COLUMN: the extract of {copy} does not select {', '.join(lacking)}, "
                    f"so the query does not compile (estimate: the columns are read off the model's text)")
    return None


def annotation(t: dict[str, Any], window_hours: float | None) -> str:
    """The annotation and query part a person would write for this extract,
    in the usual form of the `malloy-materialization` skill's
    `reference/serving.md`: `#(extract) into=` on a source written as a
    query with an explicit column list, its fields in `extend` over the
    copy. The window comes from max_staleness_hours (rule 2); no
    freshness.max. `<managed connection>` is the managed DuckLake connection
    the host names; a source written on a table is
    rewritten into this shape first (rule 6). On a source already written as
    a query, the annotation alone, on the source as it is."""
    window = f' freshness.window="{window_hours:g}h"' if window_hours else ""
    if t.get("query_shaped"):
        return (f'#(extract) into="<managed connection>.{t["source"]}"{window}\n'
                f"on source: {t['source']} as it is written (already a query: no model change)")
    return (f'#(extract) into="<managed connection>.{t["source"]}"{window}\n'
            f"source: {t['source']} is <its table> -> {{ select: {', '.join(t.get('columns') or [])} }} "
            f"extend {{ <its fields> }}")
