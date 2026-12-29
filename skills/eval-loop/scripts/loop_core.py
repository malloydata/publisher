#!/usr/bin/env python3
"""The rules of the small loop, as plain functions: what a search found, how a question moved, whether an edit is
kept, and whether a text states an answer. Nothing here reads a file but schema.sql, and nothing asks a server or an
agent. loop.py is the loop. Stdlib only.
"""
from __future__ import annotations

import json
import pathlib
import re
from collections.abc import Iterable, Iterator
from typing import Any

SCHEMA = pathlib.Path(__file__).resolve().parent / "schema.sql"
TRIES = 3            # tries of each question on each model. Nothing is asked again to settle a decision.
MIN_JUDGED = 2        # with fewer judged tries on a side a question is not compared
LOST_FAILS = 2       # a question right on every try before is lost when it is wrong on this many with the edit
UNSCORED_SHARE = 0.05   # with more questions than this without one verdict, a measurement is not one
REASON_CHARS = 20
FIX_OWNERS = ("model", "set", "agent", "engine")
CAUSES = {
    "UNDEFINED-TERM": "the answer rests on a term the model does not define",
    "CONFLICTING-DEFINITIONS": "the model defines the term in more than one way, and nothing says which is meant",
    "WRONG-DEFINITION": "the field was found and used, and its definition, its join or its description is wrong",
    "NOT-RETURNED": "the field exists and was asked for, and search did not return it",
    "NEVER-ASKED": "no search asked for the concept",
    "WRONG-PICK": "the right field came back, and another was used",
    "WENT-AROUND": "a defined field answers it, and the agent rebuilt it from lower fields",
    "WRONG-ROWS": "the right fields over the wrong rows: a filter, a grain, or a value spelled another way",
    "BAD-QUERY": "the agent could not write or run the query",
    "LEFT-OUT": "the figure is right, and a statement the golden requires is missing",
    "BAD-GOLDEN": "the golden is wrong, or its notes do not say what counts",
    "BAD-QUESTION": "the question has no single answer",
    "OTHER": "none of these: the evidence says what",
}
Row = dict[str, Any]
Rows = list[Row]
Tally = tuple[int, int, int]   # right, wrong, tries. A try the judge was not sure of is in the third only.
NONE: Tally = (0, 0, 0)


class Stop(Exception):
    """What was asked for cannot be done, with what to do instead."""


# ------------------------------------------------------------------ the rows

def schema() -> dict[str, dict[str, Any]]:
    """{table: {"columns": {name: type}, "key": [names]}} from schema.sql: the key is in [brackets] beside the
    table's name."""
    out: dict[str, dict[str, Any]] = {}
    for m in re.finditer(r"^create table (\w+) \(\s*-- \[([^\]]+)\](.*?)^\);", SCHEMA.read_text(), re.M | re.S):
        cols = re.findall(r"^  (\w+)\s+(varchar|integer|bigint|double|boolean|timestamp)\b", m.group(3), re.M)
        out[m.group(1)] = {"columns": dict(cols), "key": [k.strip() for k in m.group(2).split(",")]}
    return out


def current_goldens(rows: Rows) -> dict[str, Row]:
    """Each question's golden in force. Exactly one version is neither replaced nor retired: two is refused."""
    out: dict[str, Row] = {}
    for g in rows:
        if g["status"] in ("replaced", "retired"):
            continue
        if g["question_id"] in out:
            raise Stop(f"{g['question_id']} has two goldens in force, versions {out[g['question_id']]['version']} and "
                       f"{g['version']}. A person marks the older one replaced")
        out[g["question_id"]] = g
    return out


def notes_text(notes: str | None) -> str:
    """golden.scoring_notes in words: what counts as right, what is a trap, and what the terms mean."""
    n = json.loads(notes or "{}")
    rubric = n.get("rubric") if isinstance(n.get("rubric"), dict) else {"notes": n.get("rubric")}
    out = [str(rubric.get("notes") or "").strip()]
    for x in rubric.get("readings") or []:
        out.append(f"Right reading: {x.get('reading') or 'the answer'}" + (f", {json.dumps(x['value'])}" if "value" in x else "")
                   + (f". It must say {x['mustSay']}" if x.get("mustSay") else ""))
    for x in rubric.get("traps") or []:
        out.append(f"Wrong: {x.get('name') or 'a trap'}" + (f", {json.dumps(x['value'])}" if "value" in x else "")
                   + (f". {x['why']}" if x.get("why") else ""))
    for name, words in (("tolerance", "Tolerance"), ("mustState", "The answer must state"), ("mustNotUse", "The query must not use"),
                        ("definitions", "Definitions")):
        said = rubric.get(name) or n.get(name)
        if said:
            out.append(f"{words}: {said if isinstance(said, str) else json.dumps(said)}")
    return "\n".join(x for x in out if x)


def listed(text: str | None) -> list[str]:
    return [x.strip() for x in (text or "").split(",") if x.strip()]


def names_of(qids: Iterable[str], hidden: Iterable[str]) -> str:
    """Questions by name, for the conducting agent: a held-out one is counted and never named."""
    qids, hidden = list(qids), set(hidden)
    shown = [q for q in qids if q not in hidden]
    held = f"{len(qids) - len(shown)} held out" if len(shown) < len(qids) else ""
    return " and ".join(x for x in (", ".join(shown), held) if x)


# ------------------------------------------------------------------ what a search found

def read_search(payload: Any, mode: str | None) -> tuple[list[str], dict[str, set[str]]] | None:
    """One get_context answer: the fields that came back as `source.field`, best first, and the joins each source's
    card listed. None when it is not known what a search returns: nothing readable, or ranked another way than the
    run's other searches (an index being built, embeddings that failed). A listing says no way, and is read."""
    if not isinstance(payload, dict) or payload.get("retrieval") not in (None, mode):
        return None
    names: list[str] = []
    joins: dict[str, set[str]] = {}
    for s in payload.get("sources") or []:
        info = s.get("source_info") or {}
        source = (info.get("resource_id") or {}).get("source")
        if source:
            names += [source, *(f"{source}.{e['name']}" for e in s.get("entities") or [] if e.get("name"))]
            joins.setdefault(source, set()).update(j["name"] for j in info.get("joins") or [] if j.get("name"))
    return list(dict.fromkeys(names)), joins


def needs_of(query: str | None, fields: dict[str, dict[str, str]], joins: dict[str, dict[str, str]]) -> str | None:
    """The fields a golden's own query reads, for a golden that names none. None when they cannot be told: it reads
    something other than one source of the model, or it aggregates a column itself, where the model may well have a
    measure under another name. A query that runs a view is right by the view, or by the fields in it."""
    m = re.match(r"\s*(?:run:|query:\s*\w+\s+is)?\s*(\w+)\s*->(.*)", query or "", re.S)
    mine = fields.get(m.group(1), {}) if m else {}
    if not mine:
        return None

    def read(text: str) -> list[str] | None:
        text = re.sub(r"#[^\n]*|(--|//)[^\n]*|\"[^\"]*\"|'[^']*'|order_by:[^\n;}]*|\w+\s+is\b|\w+:|[@$]\w[\w-]*", " ", text)
        if re.search(r"\b(sum|avg|min|max|count|stddev)\s*\(", text):
            return None
        out = []
        for path in re.findall(r"[a-zA-Z_][\w.]*", text):
            name, _, rest = path.partition(".")
            joined = fields.get(joins.get(m.group(1), {}).get(name, ""), {})
            rest = rest.partition(".")[0]
            out += [f"{m.group(1)}.{name}.{rest}"] if rest in joined else [f"{m.group(1)}.{name}"] if name in mine else []
        return list(dict.fromkeys(out)) or None
    view = m.group(2).strip()
    inside = read(mine[view].partition(" is ")[2]) if re.fullmatch(r"\w+", view) and view in mine else None
    return " | ".join(", ".join(w) for w in ([f"{m.group(1)}.{view}"] if inside else read(view), inside) if w) or None


def lacking(way: list[str], seen: list[tuple[list[str], dict[str, set[str]]]], reads: dict[str, dict[str, str]]) -> list[str]:
    """The needed fields that did not come back. A field reached through a join counts too when the source's card
    lists the join and the joined source's own card holds the field (`reads`: which source each join reads). The
    same name on any other source does not count."""
    names = {n for got, _ in seen for n in got}

    def came(need: str) -> bool:
        source, _, path = need.partition(".")
        join, _, rest = path.partition(".")
        return need in names or bool(rest and any(join in j.get(source, ()) for _, j in seen)
                                     and f"{reads.get(source, {}).get(join)}.{rest}" in names)
    return [n for n in way if not came(n)]


def search_rows(key: Row, requests: Rows, payloads: list[Any], needs: str | None, reads: dict[str, dict[str, str]],
                mode: str | None, sent_by: str) -> Rows:
    """One row per search of one try. `found` is what this search returned of the fields needed; `missing` is what
    the try still lacked after it. Of several ways to the answer (split by `|`), the one the try is closest to."""
    ways = [w for w in map(listed, (needs or "").split("|")) if w]
    rows, seen = [], []
    for n, (sent, payload) in enumerate(zip(requests, payloads, strict=True), 1):
        got = read_search(payload, mode)
        seen += [got] if got else []
        way = min(ways, key=lambda w: len(lacking(w, seen, reads)), default=[])
        left, alone = lacking(way, seen, reads), lacking(way, [got] if got else [], reads)
        rows.append({**key, "search_n": n, "sent_by": sent_by, "targets": json.dumps(sent, sort_keys=True),
                     "returned": json.dumps(got[0]) if got else None,
                     "found": ", ".join(x for x in way if x not in alone) or None, "missing": ", ".join(left) or None})
    return rows


def last_search(rows: Rows) -> Row:
    return max(rows, key=lambda r: r["search_n"])


def search_said(rows: Rows, needs: str | None) -> str:
    """How one try's searches got the needed fields, in words."""
    if not needs:
        return "the golden names no field to search for: the model may not have one yet"
    if not rows:
        return f"it sent no search. Needed: {needs}"
    if any(r["returned"] is None for r in rows):
        return "what one of its searches returned is not known"
    if last_search(rows)["missing"]:
        return f"never returned {last_search(rows)['missing']}"
    return "every needed field came back, " + ("on a later search" if min(rows, key=lambda r: r["search_n"])["missing"]
                                               else "on the first search")


# ------------------------------------------------------------------ how a question moved, and what is kept

def tally(verdicts: Iterable[Row]) -> Tally:
    """A verdict with no outcome (the judge could not be read) is not a try."""
    said = [v["outcome"] for v in verdicts if v["outcome"]]
    return said.count("right"), said.count("wrong"), len(said)


def share(t: Tally) -> float:
    return t[0] / (t[0] + t[1]) if t[0] + t[1] else 0.0


def moved(before: Tally, after: Tally) -> str:
    """gained | lost | same: a larger or a smaller share of right tries. "" with nothing right or wrong on a side."""
    if not before[0] + before[1] or not after[0] + after[1]:
        return ""
    return "gained" if share(after) > share(before) else "lost" if share(after) < share(before) else "same"


def counted(before: Tally, after: Tally) -> str:
    """How a question counts for keeping an edit. Right on every try before: lost when wrong on LOST_FAILS tries or
    more (one is noise). Right on some before: gained only when right on every try now, and never lost, since it
    already went both ways. Right on none before: gained when right on any."""
    if not moved(before, after):
        return ""
    if before[0] == before[2]:
        return "lost" if after[1] >= LOST_FAILS else "same"
    return "gained" if (after[0] == after[2] if before[0] else after[0]) else "same"


def decide_answers(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally], aims: list[str],
                   doubted: Iterable[str] = ()) -> dict[str, Any]:
    """Kept, dropped, or waits for a person. When goldens are doubted it is worked out twice, with every question and
    without the doubted ones: the same result stands, a different one waits."""
    both = [q for q in split if min(base.get(q, NONE)[2], cand.get(q, NONE)[2]) >= MIN_JUDGED]

    def once(asked: list[str]) -> dict[str, Any]:
        way = {q: counted(base[q], cand[q]) for q in asked}
        mine = [q for q in asked if split[q] == "working"]
        up, down = ([q for q in mine if way[q] == w] for w in ("gained", "lost"))
        broke = [q for q in asked if split[q] != "working" and way[q] == "lost"]
        # One that went both ways before and does so still says nothing of the edit: it is in no rate.
        read = [q for q in mine if way[q] and (base[q][0] in (0, base[q][2]) or way[q] == "gained")]
        pooled = [tuple(map(sum, zip(NONE, *(side[q] for q in read)))) for side in (base, cand)]
        out = {"gained": len(up), "lost": len(down), "explain": {}, "reason": (
            f"working questions were right on {pooled[0][0]} of {pooled[0][2]} tries before and {pooled[1][0]} of {pooled[1][2]} with "
            f"it; gained {len(up)}, lost {len(down)}")}
        if broke:
            return {**out, "result": "dropped", "reason": f"{len(broke)} held-out question(s) broke"}
        if aims and not set(aims) & set(asked):
            return {**out, "result": "waits", "reason": "no question it aimed at could be compared: too few tries were judged"}
        if len(up) <= len(down) or share(pooled[1]) <= share(pooled[0]):
            return {**out, "result": "dropped"}
        unsure = [q for q in mine if base[q][0] == base[q][2] and cand[q][2] - cand[q][0] - cand[q][1] >= LOST_FAILS]
        return {**out, "result": "kept", "explain": {k: v for k, v in (("lost", down), ("not_sure", unsure)) if v}}

    full, doubts = once(both), [q for q in both if q in set(doubted)]
    if doubts:
        rest = once([q for q in both if q not in doubts])
        if rest["result"] != full["result"]:
            return {**full, "result": "waits", "explain": {}, "reason": (
                f"it depends on {len(doubts)} question(s) whose golden the judge doubts: with them it would be "
                f"{full['result']}, without them {rest['result']}. A person looks at those goldens")}
        full["reason"] += f"; {len(doubts)} golden(s) doubted, and the result is the same without them"
    return full


def decide_search(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally],
                  only_descriptions: bool = False) -> dict[str, Any]:
    """Kept when every needed field comes back on more tries for more questions than it does on fewer. An edit
    that changes only descriptions and loses nothing goes on to the answers when no question gained: a
    description also changes what an agent does with a field it already sees, which no search can show."""
    moves = {q: moved(base[q], cand[q]) for q in split if base.get(q, NONE)[2] and cand.get(q, NONE)[2]}
    up, down = ([q for q in moves if moves[q] == way] for way in ("gained", "lost"))
    hidden = {q for q, s in split.items() if s != "working"}
    said = (f"every needed field came back on more tries for {names_of(up, hidden) or 'no question'} and on "
            f"fewer for {names_of(down, hidden) or 'none'}, of {len(moves)} questions searched again")
    out = {"gained": len(up), "lost": len(down), "explain": {}, "reason": said}
    if len(up) > len(down):
        return {**out, "result": "kept", "explain": {"lost": down} if down else {}}
    if only_descriptions and moves and not down:
        return {**out, "result": "kept", "reason": f"{said}. It changes only descriptions, so the answers decide it"}
    return {**out, "result": "dropped"}


def reason_lacks(explain: dict[str, list[str]], written: str | None, hidden: Iterable[str]) -> str | None:
    """What a written reason still lacks before an edit that cost something is kept: a sentence that names each
    question it lost. A held-out one has no name to give."""
    text, hidden = (written or "").strip(), set(hidden)
    unnamed = [q for q in explain.get("lost", []) if q not in hidden and not re.search(rf"(?<![\w-]){re.escape(q)}(?![\w-])", text)]
    if len(text) < REASON_CHARS:
        return f"a written reason of {REASON_CHARS} characters or more"
    return f"why each question it lost may be lost, by its id: {', '.join(unnamed)}" if unnamed else None


def only_describes(diff: str) -> bool:
    """Whether every line an edit adds or takes out is a description or a comment. One it cannot tell (a line inside
    a block) counts as more than that: the edit is then decided by what search returns. A guide (.md) is one."""
    models = [x for x in re.split(r"^(?=diff --git )", diff, flags=re.M) if not x.partition("\n")[0].endswith(".md")]
    lines = [x[1:].strip() for x in "".join(models).splitlines() if re.match(r"[+-](?![+-]{2} )", x)]
    return bool(diff) and all(not x or re.match(r'##?(\(doc\)|")|//|--', x) for x in lines)


# ------------------------------------------------------------------ does a text state an answer?

_FIGURE = re.compile(r"(?<![\w.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(\s?%|\s?(?:thousand|million|billion|mn|bn|[kKmMbB])(?!\w))?(?![\w])")
_SCALE = {"k": 1e3, "t": 1e3, "m": 1e6, "b": 1e9, "%": 0.01}


def figures(text: str, digits: int = 3) -> Iterator[tuple[float, float, int, int]]:
    """(value, half a unit of its last digit, start, end) of each figure specific enough to be a quoted result: three
    significant digits or more (two with a word such as "million"), and not a year."""
    for m in _FIGURE.finditer(text):
        plain, after = m.group(1).replace(",", ""), (m.group(2) or "").strip().lower()
        by, places = _SCALE.get(after[:1], 1.0), len(plain.partition(".")[2])
        whole = "." not in plain and not after
        if len(plain.replace(".", "").lstrip("0")) < (2 if by > 1 else digits) or whole and 1900 <= int(plain) <= 2100:
            continue
        yield float(plain) * by, 0.5 * 10 ** -places * by, m.start(), m.end()


def numbers(value: Any) -> Iterator[float]:
    """Every number a golden's value holds, and each column's sum."""
    if isinstance(value, bool) or value is None:
        return
    if isinstance(value, (int, float)):
        yield abs(float(value))
    elif isinstance(value, str):
        try:
            yield abs(float(value.replace(",", "")))
        except ValueError:
            yield from (v for v, *_ in figures(value))
    elif isinstance(value, dict):
        for v in value.values():
            yield from numbers(v)
    else:
        for v in value:
            yield from numbers(v)
        rows = [r for r in value if isinstance(r, dict)]
        for k in {k for r in rows for k in r}:
            column = [r[k] for r in rows if isinstance(r.get(k), (int, float)) and not isinstance(r[k], bool)]
            if len(column) > 1:
                yield abs(float(sum(column)))


def answers_of(golden: Row) -> list[float]:
    """The numbers that are an answer to a question: its golden's, those of each right reading, and any other figure
    of its notes with four digits or more (a shorter one may be part of a definition: "365 days")."""
    notes = json.loads(golden["scoring_notes"] or "{}")
    rubric = notes.get("rubric") if isinstance(notes.get("rubric"), dict) else {}
    return [*numbers(json.loads(golden["golden_value"] or "null")), *numbers([x.get("value") for x in rubric.get("readings") or []]),
            *(v for v, *_ in figures(notes_text(golden["scoring_notes"]), digits=4))]


def states(value: float, unit: float, answers: Iterable[float]) -> bool:
    """Whether a written figure gives one of the answers, at the precision it is written: "$489K" gives
    488,970.54. A small count is not one written with decimals: "$25.00" does not give 25."""
    return any(abs(value - a) <= unit or a and abs(value - a) / a < 5e-4 for a in answers
               if not (unit < 0.5 and a < 100 and a == int(a)))


def _one_line(query: str) -> str:
    return " ".join(query.replace(";", " ").split())


def holds_answer(diff: str, goldens: dict[str, Row]) -> list[str]:
    """The questions whose answer, or whole golden query, an edit writes into the model. Every question of the set is
    checked, held-out ones too: an edit that states an answer raises the score and makes no model better."""
    added = "\n".join(x[1:] for x in diff.splitlines() if x.startswith("+") and not x.startswith("+++ "))
    found, text = list(figures(added)), _one_line(added)
    out = []
    for q, g in goldens.items():
        answers, query = answers_of(g), _one_line(g["golden_query"] or "")
        if any(states(v, unit, answers) for v, unit, *_ in found) or len(query) >= 60 and query in text:
            out.append(q)
    return out


def hide(text: str | None, held: dict[str, Row], mark: str = "[held out]") -> str:
    """Text with every held-out question's id, golden query and golden figures taken out: the last fence before
    anything is printed, behind messages that never name one."""
    text = text or ""
    for x in sorted({*held, *(g["golden_query"] for g in held.values() if g["golden_query"])}, key=len, reverse=True):
        text = text.replace(x, mark)
    answers = [a for g in held.values() for a in answers_of(g)]
    for v, unit, a, b in reversed(list(figures(text))):
        if states(v, unit, answers):
            text = text[:a] + mark + text[b:]
    return text
