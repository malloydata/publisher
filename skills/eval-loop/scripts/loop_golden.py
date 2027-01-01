#!/usr/bin/env python3
"""A golden is an approved value, and one query on the model that gives it. This file reads that query: `audit` says
whether it still gives the value, which fields it uses and which logic it writes itself. Stdlib only.

The server compiles and runs the query, and answers with its shape (`path.query`): every field of the model it reads.
That covers the first step only, which is all that is needed, because a later step reads the step before it and not the model. A
shape cannot tell `min(x)` from a named measure filtered on x, or a ratio from its two measures. So what the query works out
by itself is read from its text, by Malloy's own reserved words, with comments and quoted text taken out first.

WHAT THE TEXT CAN MISS. Two fields on one line with no comma after a calculation are read as part of that calculation.
Logic inside a view or a named query that the golden calls is the model's, and is not listed.
"""
from __future__ import annotations

import itertools
import json
import re
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from boxes.same_rows import gap
from loop_core import Row, Rows, listed, names_of
from rules import code_only

NOT_DEFINED = "not defined in the model: custom query logic"
GIVES, OTHER, FAILS, REFUSED = "the approved value", "another value", "nothing: it does not run", "nothing: it was not run"      # golden.query_gives begins with one
_QUOTED = re.compile(r'"""(.*?)"""|"((?:[^"\\\n]|\\.)*)"|\'((?:[^\'\\\n]|\\.)*)\'', re.S)
_NEVER = ((r"\bjoin_(?:one|many|cross)\b", "a join"), (r"\bextend\b", "an extend"), (r"\bsource\s*:", "a new source"), (r"\bimport\b", "an import"),
          (r"\.\s*(?:table|sql)\s*\(", "a raw table"))
_CLAUSE = re.compile(r"\b(aggregate|calculate|group_by|select|project|nest|where|having|order_by|top|limit|timezone|sample|index|partition_by|declare)\s*:")
_NAME = r"(?:`[^`\n]+`|\w+)"
_PATH = re.compile(rf"{_NAME}(?:\s*\.\s*{_NAME})*")
_IS = rf"({_NAME})\s+is\s+(?!null\b|not\s+null\b)"
_DEFINES = re.compile(rf"\s*{_IS}(.*)", re.S)
# A new line starts another item, unless the line before it or its own first word says that an expression goes on.
_NEXT = re.compile(r"(?<![-+*/%=<>~?&|,(\s])(?<!\band)(?<!\bor)(?<!\bnot)(?<!\bis)(?<!\bpick)(?<!\bwhen)(?<!\belse)[ \t]*\n\s*(?=[\w`])(?!(?:and|or|not|is|pick|when|else|to|for)\b)")


# ------------------------------------------------------------------ the model's fields, as the server lists them

class Fields:
    """Every field of the served model, from the server's own list (GET /entities), by source and name."""

    def __init__(self, files: Rows = ()):
        self.at: dict[tuple[str, str], Row] = {(f["source"], f["name"]): f for m in files for f in m.get("fields") or []}
        self.on: dict[tuple, set[str]] = {}
        for (source, _), f in self.at.items():
            self.on.setdefault(self.same(f), set()).add(source)

    @staticmethod
    def same(f: Row) -> tuple:
        """What makes two fields one: a source that extends another has its fields too, with the same text over the same table."""
        return f["name"], (f.get("table") or {}).get("name") or f["source"], " ".join(code_only(f.get("code") or "").split())

    def reads(self, source: str, join: str) -> str | None:
        """The source a join reads. A join's name is not its source's (`buyer is customers`)."""
        j = (self.at.get((source, join)) or {}).get("join") or {}
        return None if j.get("nested") else j.get("sourceName")

    def find(self, source: str, path: str) -> Row | None:
        join, _, rest = path.partition(".")
        return self.at.get((source, path)) or (self.find(to, rest) if rest and (to := self.reads(source, join)) else None)

    def sources(self, need: str) -> set[str]:
        """The sources that hold the first name of `source.path` as the same field: that source, and those that extend it or it extends."""
        source, _, path = need.partition(".")
        f = self.at.get((source, path)) or self.at.get((source, path.partition(".")[0]))
        return {source, *(self.on[self.same(f)] if f else ())}

    def measures(self, needs: str | None) -> dict[str, tuple]:
        """The named measures among the needed fields, each with what makes it that one."""
        found = {n: self.find(*n.partition(".")[::2]) for n in listed(needs)}
        return {n: self.same(f) for n, f in found.items() if f and f["kind"] == "measure"}


# ------------------------------------------------------------------ the text of a query

def _code(query: str) -> tuple[str, str]:
    """A query with no comment, and the same text with what is quoted blanked out, letter for letter."""
    text = code_only(query)
    return text, _QUOTED.sub(lambda m: "'" + "_" * (len(m[0]) - 2) + "'", text)


def refused(query: str) -> str:
    """What a golden's query may not do, or "". These words are Malloy's own: none of them can be a field's name unless it is in backticks."""
    code = re.sub(r"`[^`\n]*`", "x", _code(query)[1])
    return " and ".join(what for words, what in _NEVER if re.search(words, code))


def logic(query: str) -> list[str]:
    """What a query works out by itself, in order: each field it defines that is not one field of the model under another name,
    alone or with a filter on it. The model does not define it. The query's own filters, sorting and limits are not listed."""
    text, code = _code(query)
    deep, depth = [], 0
    for c in code:
        depth -= c in "})]"
        deep.append(depth)
        depth += c in "{(["
    clauses = list(_CLAUSE.finditer(code))
    out = []
    for n, m in enumerate(clauses):
        if m[1] not in ("aggregate", "calculate", "group_by", "select", "project"):
            continue
        level, start = deep[m.start()], m.end()
        ends = [i for i in range(start, len(code)) if deep[i] < level][:1] + [x.start() for x in clauses[n + 1:] if deep[x.start()] == level][:1]
        end = min(ends, default=len(code))
        cuts = sorted([start, *(i + 1 for i in range(start, end) if code[i] in ",;" and deep[i] == level),
                       *(x.end() for x in _NEXT.finditer(code, start, end) if deep[x.end()] == level), end])
        for a, b in itertools.pairwise(cuts):
            said = _DEFINES.fullmatch(code[a:b].rstrip(";, \n"))
            what = said and re.sub(r"\{\s*where\s*:[^{}]*\}\s*$|::\w+\s*$", "", said[2]).strip()
            if what and (what[0].isdigit() or not _PATH.fullmatch(what)):
                out.append(" ".join(text[a:b].split()).rstrip(";, "))
    return out


def uses(query: str, fields: Fields) -> set[tuple] | None:
    """The model's measures a query uses, by `Fields.same`: those it names, and those that what it names is made of. None when it reads no
    source by name. A name that the query gives to a calculation of its own is not the model's."""
    code = _code(query)[1]
    head = re.search(rf"\brun\s*:\s*({_NAME})", code)
    source = head[1].strip("`") if head else ""
    if not any(s == source for s, _ in fields.at):
        return None
    given = {m[1].strip("`"): code[m.end():] for m in re.finditer(_IS, code)}

    def names(text: str) -> list[str]:
        return [re.sub(r"[`\s]", "", x) for x in _PATH.findall(re.sub(_IS, " ", text))]
    todo = [(source, n) for n in names(code[head.end():]) if n not in given or re.match(rf"`?{re.escape(n)}\b", given[n])]
    found, seen = set(), set()
    while todo:
        at = todo.pop()
        f = None if at in seen else fields.find(*at)
        seen.add(at)
        if f and f["kind"] in ("measure", "view"):
            found |= {fields.same(f)} if f["kind"] == "measure" else set()
            todo += [(f["source"], n) for n in names(_code(f.get("code") or "")[1])]
    return found


def measures_used(needs: str | None, query: str | None, missing: list[str] | None, fields: Fields) -> str | None:
    """`all used`, or the golden's named measures that a try's final query did not use, each with whether search had returned it (`missing`: the
    needed fields it had not, None when that is not known). None when there is nothing to compare: the golden names no measure, or the try ran no query on a source of the model."""
    want, used = fields.measures(needs), uses(query, fields) if query else None
    if not want or used is None:
        return None
    return ", ".join(f"{n}: {'not known' if missing is None else 'not returned' if n in missing else 'returned'}" for n, f in want.items() if f not in used) or "all used"


# ------------------------------------------------------------------ the audit

def _plain(v: Any) -> Any:
    """A value as it is compared: text in any case, and true as 1."""
    return ({k: _plain(x) for k, x in v.items()} if isinstance(v, dict) else [_plain(x) for x in v] if isinstance(v, list) else
            int(v) if isinstance(v, bool) else v.casefold() if isinstance(v, str) else v)


def other_value(value: Any, rows: Rows) -> str | None:
    """Why a query's rows are not the approved value, or None. The rows are a set, and a column may have another name."""
    want = [r if isinstance(r, dict) else {"value": r} for r in _plain(value if isinstance(value, list) else [value])]
    rows = _plain(rows)
    if want and rows:
        mine, other = ([k for k in a if k not in b] for a, b in ((want[0], rows[0]), (rows[0], want[0])))
        if len(mine) == len(other) < 6:
            tried = [[{names.get(k, k): v for k, v in r.items()} for r in rows] for to in itertools.permutations(mine) for names in [dict(zip(other, to))]]
            rows = next((r for r in tried if gap(want, r)[2] is None), tried[0])
    return (gap(want[0], rows[0]) if len(want) == len(rows) == 1 else gap(want, rows))[2]


def audit(query: str, value: Any, run: Callable[[str], tuple[Rows, Row, str | None]]) -> Row:
    """What one golden's query does on the served model. `run` answers with (rows, the query's shape, why it did not run). {result: one of the
    four above; said: what is wrong; needs: the fields search has to find}."""
    out: Row = {"result": REFUSED, "said": None, "needs": None}
    if bad := refused(query):
        return {**out, "said": f"it writes {bad}, and a golden's query uses only what the model has"}
    rows, shape, error = run(query)
    if error:
        return {**out, "result": FAILS, "said": error}
    source = shape["sourceName"]
    read = dict.fromkeys(f"{source}.{f}" for k in ("groupedBy", "filteredBy", "measures") for f in shape.get(k) or [])
    why = other_value(value, rows)
    # A query that only counts rows reads no field. Then its source is what search has to find.
    return {**out, "result": OTHER if why else GIVES, "said": why, "needs": ", ".join(read) or source}


def audit_all(host: Any, goldens: dict[str, tuple[str, str | None, Row | None]]) -> dict[str, Row]:
    """`audit` of each question's (query, approved value as JSON, the caller's givens), some at a time."""
    with ThreadPoolExecutor(4) as pool:
        return dict(zip(goldens, pool.map(lambda g: audit(g[0], json.loads(g[1] or "null"), lambda text: host.query(text, g[2])), goldens.values())))


def gives(check: Row) -> str:
    """An audit as golden.query_gives holds it."""
    return check["result"] + (f": {' '.join(check['said'].split())[:400]}" if check["said"] else "")


def told(given: dict[str, str | None], hidden: Iterable[str]) -> list[str]:
    """The questions whose golden's query does not give its approved value (`gives` of each), for a person. A held-out one is counted, and
    nothing is said of its query."""
    hidden, bad = set(hidden), [q for q, x in given.items() if x and x != GIVES]
    return [f"The golden's query does not give the approved value: {names_of(bad, hidden)}.", *(f"  {q}: it gives {given[q]}" for q in bad if q not in hidden)] if bad else []


def answered(golden: Row) -> str:
    """How far the model answers a golden's question. The results package's golden.answered_by says the same."""
    given = golden["query_gives"] or ""
    return ("only a rubric" if golden["golden_query"] is None and golden["golden_value"] is None else
            ("logic in the query" if golden["own_logic"] or for_the_model(golden) else "the model alone") if given.startswith(GIVES) else
            "another value" if given.startswith(OTHER) else "no query")


def counts(goldens: Iterable[Row]) -> str:
    """How many goldens are of each kind (`answered`), in words. The questions are not named, so it may count held-out ones."""
    n = Counter(map(answered, goldens))
    rubric = n["only a rubric"]
    return (f"What the queries of {n.total() - rubric} goldens give on this model: the approved value from the model alone: {n['the model alone']}. The approved value with "
            f"logic the query writes itself: {n['logic in the query']}. Another value: {n['another value']}. No query that runs: {n['no query']}." + (f" Goldens with only a rubric: {rubric}." if rubric else ""))


def own_logic(query: str | None) -> str | None:
    return "; ".join(logic(query or "")) or None


def undecided(query: str, decided: Rows) -> list[str]:
    """What a query works out by itself that nobody has said the home of, in the model or in the query (`golden.logic`)."""
    said = [" ".join(str(x.get("part")).split()) for x in decided]
    return [x for x in logic(query) if not any(part in x or x in part for part in said)]


def drops_logic(shorter: str, before: str, decided: Rows) -> bool:
    """Whether a query writes less than the one before: fewer calculations of its own, or no more of them and without a part, such as a
    filter, that a person said belongs in the model (`golden.logic`)."""
    new, old = ("".join(code_only(q).split()) for q in (shorter, before))
    more = len(logic(shorter)) - len(logic(before))
    parts = ["".join(str(x.get("part")).split()) for x in decided if x.get("home") == "model"]
    return more < 0 or more == 0 and any(part in old and part not in new for part in parts)


def for_the_model(golden: Row) -> str:
    """The logic of a golden's query that a person agreed belongs in the model."""
    return "; ".join(f"{x.get('part')} ({x.get('why')})" for x in json.loads(golden.get("logic") or "[]") if x.get("home") == "model")
