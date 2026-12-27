"""A source whose access gate stops every table: how much of the slow time it holds, and whether a new source written
for it (workflows/improve-latency.md, "When an access gate blocks the tables") keeps the gate. It reads the model's
text and writes no Malloy. `sources` is simulate.declared_sources'."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import re
from typing import Any

import rules

SECTION = 'improve-latency.md, "A new source for a shared key"'
_TABLE = re.compile(r"""\(?\s*(\w+\s*\.\s*(?:table|sql)\s*\(\s*(?:\"{3}.*?\"{3}|'[^']*'|"[^"]*")\s*\))""", re.S)
_STRING = re.compile(r"""\"{3}.*?\"{3}|'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*\"""", re.S)
# What makes a copied row depend on the other callers' rows, or leaves some of them out.
_ACROSS = re.compile(r"\b(?:all|exclude)\s*\(|\b(?:calculate|limit|top)\s*:")
_CLAUSE = re.compile(r"\b([a-z_]+)\s*:(?!:)")


def blocked(rows: list[dict[str, Any]], refused: dict[str, dict[str, Any]], forms: list[str],
            slow_ms: float) -> list[dict[str, Any]]:
    """Each source slow queries read that a gate allows no table over, in any of `forms` (simulate.gate_refusals),
    those of the most slow runs first."""
    runs = lambda rs: sum(r.get("count") or 1 for r in rs)  # noqa: E731
    slow = [r for r in rows if rules.kind(r) == rules.LIVE and r["median_ms"] > slow_ms]
    out = []
    for src in sorted({(r.get("shape") or {}).get("sourceName") for r in slow} - {None}):
        if forms and all(src in refused[f] for f in forms):
            mine = [r for r in slow if (r.get("shape") or {}).get("sourceName") == src]
            fields, inherited = refused["gates"][forms[0]][src]
            out.append({"source": src, "why": refused[forms[0]][src], "fields": fields, "inherited": inherited,
                        "slow": [str(r["qid"]) for r in sorted(mine, key=lambda r: -r["median_ms"])],
                        "slow_share": runs(mine) / runs(slow)})
    return sorted(out, key=lambda b: (-b["slow_share"], b["source"]))


def beyond_fastest(found: list[dict[str, Any]], sped_up: float) -> str | None:
    """What to read beside `fastest`, which speeds up the share `sped_up` of the slow runs: the blocked source that
    holds more of them, where a new source could declare the gate itself. None when there is none."""
    b = next((b for b in found if b["inherited"] and b["slow_share"] > sped_up), None)
    return b and (f"fastest speeds up {sped_up:.0%} of the slow runs, and {b['slow_share']:.0%} of them read "
                  f"{b['source']}, where an access gate (it reads {', '.join(b['fields']) or 'no field'}) blocks every "
                  f"table. A new source that declares the gate itself could have one, which a person approves ({SECTION})")


def lines(found: list[dict[str, Any]]) -> list[str]:
    """What the report says of the blocked sources."""
    return ["", f"sources where an access gate blocks every table (evidence, no option: {SECTION}, says how a new source "
                f"could have one):", *[
        f"  {b['source']}: {len(b['slow'])} slow queries ({', '.join(b['slow'][:6])}), {b['slow_share']:.0%} of the slow "
        f"runs; the gate reads {', '.join(b['fields']) or 'no field'}; {b['why']}"
        + ("" if b["inherited"] else ". The gate is a joined source's: a new source over this table cannot declare it")
        for b in found]] if found else []


def _chain(sources: dict[Any, dict[str, Any]], s: Any) -> list[Any]:
    out: list[Any] = []
    while s and s not in out:
        out.append(s)
        s = sources[s]["parent"]
    return out


def _gates(sources: dict[Any, dict[str, Any]], of: list[Any]) -> set[tuple[str, str]]:
    """The gates written on these sources: (tag, text)."""
    return {(tag, " ".join(text.split())) for x in of for tag, text in sources[x]["gate_text"]}


def _table(body: str) -> str | None:
    m = _TABLE.match(body)
    return "".join(m[1].split()).replace('"', "'") if m else None


def _stages(body: str) -> tuple[str, list[str]]:
    """The copied part of a source written as a query (to the end of its last `-> { ... }`), and each stage in it."""
    text, depth, at, end, after, stages = _STRING.sub("''", body), 0, 0, 0, "", []
    for m in re.finditer(r"->|[{}]|\bextend\b", text):
        w = m.group(0)
        if w == "{":
            depth += 1
            at = m.end() if depth == 1 else at
        elif w == "}":
            depth -= 1
            if depth == 0 and after == "->":
                stages.append(text[at:m.start()])
                end = m.end()
        elif depth == 0:
            after = w
    return text[:end], stages


def _kept(stage: str) -> set[str]:
    """The names a stage gives out one row by: what it groups by, or selects."""
    while (flat := re.sub(r"\{[^{}]*\}", " ", stage)) != stage:
        stage = flat
    heads, out = list(_CLAUSE.finditer(stage)), set()
    for i, h in enumerate(heads):
        if h[1] in ("group_by", "select"):
            for item in re.split(r"[,\n]", stage[h.end():heads[i + 1].start() if heads[i + 1:] else len(stage)]):
                if m := re.match(r"\s*(?:\w+\.)*(\w+)", item):
                    out.add(m[1])
    return out


def check(edited: dict[Any, dict[str, Any]], known: set[str]) -> dict[str, list[str]]:
    """The sources an edit adds (their names are not in `known`) over a table another source reads through a gate:
    `new`, and `problems`, why one would show rows to the wrong people or hold the wrong ones. Read from the text, so
    an estimate."""
    over: dict[str, dict[str, set[tuple[str, str]]]] = {}
    for s in edited:
        table, gates = _table(edited[_chain(edited, s)[-1]]["body"]), _gates(edited, _chain(edited, s))
        if table and gates:
            over.setdefault(table, {})[s[1]] = gates
    out: dict[str, list[str]] = {"new": [], "problems": []}
    for s, d in edited.items():
        up, body = _chain(edited, s), d["body"]
        gated = {n: g for n, g in over.get(_table(edited[up[-1]]["body"]) or "", {}).items() if n != s[1]}
        copied, stages = _stages(body)
        # One that only extends a gated source has its gate, and copies nothing.
        if s[1] in known or not gated or not stages and _gates(edited, up):
            continue
        own = _gates(edited, [s])
        out["new"].append(s[1])
        said = lambda g: " and ".join(f"#({t}) {x}" for t, x in sorted(g)) or "no gate"  # noqa: E731
        bad = lambda why: out["problems"].append(f"{s[1]} ({s[0]}): {why}")  # noqa: E731, B023
        if own not in gated.values():
            name, want = next(iter(gated.items()))
            bad(f"it declares {said(own)}, and {name}, over the same table, has {said(want)}. Fix: write the same text on "
                f"the new source, outside the copied `-> {{ ... }}` part")
        if len(up) > 1:
            bad(f"it reads {up[1][1]}. Fix: read the table inline, `{s[1]} is <connection>.table('...') -> {{ ... }}`, so "
                f"the gate is its own and no source without one gains a name")
        if m := _ACROSS.search(copied):
            bad(f"the copied part has `{m[0].strip()}`, which works over every caller's rows. Fix: leave it to the query")
        if "$" in copied:
            bad("the copied part reads a given, and a table is built for no caller. Fix: read it outside, or in the query")
        lost = sorted(set(d["gate_fields"]) - set.intersection(*map(_kept, stages))) if stages else []
        if lost:
            bad(f"the gate reads {', '.join(lost)}, which the copied part does not group by. Fix: put it in every "
                f"stage's group_by, or one row mixes the rows of several callers")
    return out


def no_fallback(new: list[str], rewritten: list[dict[str, Any]]) -> list[str]:
    """The rewritten queries that read a new gated source and do not say what their caller runs when it has no row."""
    return [str(r.get("qid")) for r in rewritten if not r.get("when_empty")
            and set(re.findall(r"\w+", r.get("query") or "")) & set(new)]
