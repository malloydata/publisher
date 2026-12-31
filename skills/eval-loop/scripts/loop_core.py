#!/usr/bin/env python3
"""The rules of the evaluation loop, as plain functions: what a search found, how a question moved, whether an edit is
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
TRIES = 3            # tries of each question on each model: these, and no others, are its score. A question that slipped is asked
                     # as many times more before the edit is decided (try_n above TRIES), and those tries settle that edit only.
MIN_JUDGED = 2        # with fewer judged tries on a side a question is not compared
MOVED_BY = 2         # a question moved when this many more, or fewer, of its tries are right. One try is noise.
UNSCORED_SHARE = 0.05   # with more questions than this without one verdict, a measurement is not one
PROOF = 9            # tries of a question that is only sometimes wrong, on the model before and on the edit, that settle whether it is mended
SOMETIMES = 3        # it is mended when it was wrong on this many or more of those before, and is right on all of those with the edit
RUN = 6              # words in a row that tell an edited description from any other text
FIX_OWNERS = ("model", "set", "agent", "engine")
CAUSES = {
    "UNDEFINED-TERM": "the answer rests on a term the model does not define",
    "CONFLICTING-DEFINITIONS": "the model defines the term in more than one way, and nothing says which is meant",
    "WRONG-DEFINITION": "the field was found and used, and its definition, its join or its description is wrong",
    "NOT-RETURNED": "the field exists and was asked for, and search did not return it",
    "NEVER-ASKED": "no search asked for the concept: the search guidance the agents read is what mends it",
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


def stored_id(target: str, qid: str) -> str:
    """A question's id in the tables: sales:q1 for q1 of the set about the package sales. A set's own ids are unique
    only in that set, and the tables hold every package's questions."""
    return f"{target}:{qid}"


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


def golden_content(g: Row | None) -> list[Any] | None:
    """What a golden says, and an answer is scored against: its value, the query that gives it, and its rubric. Not when it was
    approved or by whom, nor what was said of where its logic belongs."""
    return None if g is None else [json.loads(g["golden_value"] or "null"), g["golden_query"], json.loads(g["scoring_notes"] or "{}")]


def notes_text(notes: str | None) -> str:
    """golden.scoring_notes, the set's `rubric`, in words: what counts as right, and what is a trap."""
    rubric = json.loads(notes or "{}")
    out = [str(rubric.get("notes") or "").strip()]
    for x in rubric.get("readings") or []:
        out.append(f"Right reading: {x.get('reading') or 'the answer'}" + (f", {json.dumps(x['value'])}" if "value" in x else "")
                   + (f". It must say {x['mustSay']}" if x.get("mustSay") else ""))
    for x in rubric.get("traps") or []:
        out.append(f"Wrong: {x.get('name') or 'a trap'}" + (f", {json.dumps(x['value'])}" if "value" in x else "")
                   + (f". {x['why']}" if x.get("why") else ""))
    for name, words in (("tolerance", "Tolerance"), ("mustState", "The answer must state"), ("mustNotUse", "The query must not use")):
        if said := rubric.get(name):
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
            # A field that renames another comes back under its own name, with the name a golden may use as an alias.
            names += [source, *(f"{source}.{n}" for e in s.get("entities") or [] for n in (e.get("name"), *(e.get("aliases") or [])) if n)]
            joins.setdefault(source, set()).update(j["name"] for j in info.get("joins") or [] if j.get("name"))
    return list(dict.fromkeys(names)), joins


def lacking(needs: list[str], seen: list[tuple[list[str], dict[str, set[str]]]], fields: Any) -> list[str]:
    """The needed fields that did not come back. A field reached through a join counts too when the source's card
    lists the join and the joined source's own card holds the field, and so does the same field on a source that extends its own
    (`fields`: loop_golden.Fields). The same name on any other source does not count."""
    names = {n for got, _ in seen for n in got}

    def came(need: str) -> bool:
        path = need.partition(".")[2]
        join, _, rest = path.partition(".")
        return need in names or any(
            path and f"{source}.{path}" in names or rest and any(join in j.get(source, ()) for _, j in seen) and came(f"{fields.reads(source, join)}.{rest}")
            for source in fields.sources(need))
    return [n for n in needs if not came(n)]


def search_rows(key: Row, requests: Rows, payloads: list[Any], needs: str | None, fields: Any,
                mode: str | None, sent_by: str) -> Rows:
    """One row per search of one try. `found` is what this search returned of the fields needed; `missing` is what
    the try still lacked after it."""
    way, rows, seen = listed(needs), [], []
    for n, (sent, payload) in enumerate(zip(requests, payloads, strict=True), 1):
        got = read_search(payload, mode)
        seen += [got] if got else []
        left, alone = lacking(way, seen, fields), lacking(way, [got] if got else [], fields)
        rows.append({**key, "search_n": n, "sent_by": sent_by, "targets": json.dumps(sent, sort_keys=True),
                     "returned": json.dumps(got[0]) if got else None,
                     "found": ", ".join(x for x in way if x not in alone) or None, "missing": ", ".join(left) or None})
    return rows


def last_search(rows: Rows) -> Row:
    return max(rows, key=lambda r: r["search_n"])


def lacked(rows: Rows, needs: str | None) -> list[str] | None:
    """The needed fields a try's own searches never returned. None when what one of them returned is not known."""
    if any(r["returned"] is None for r in rows):
        return None
    return listed(last_search(rows)["missing"] if rows else needs)


def misses(verdict: Row) -> dict[str, str]:
    """verdict.missed as {field: NEVER-ASKED or NOT-RETURNED}."""
    return causes_of(verdict.get("missed"))


def causes_of(text: str | None) -> dict[str, str]:
    """"orders.region: NEVER-ASKED, orders.total: NOT-RETURNED", as verdict.missed and search_result.causes hold it."""
    return dict(x.split(": ") for x in listed(text))


def search_said(rows: Rows, needs: str | None, missed: dict[str, str]) -> str:
    """How one try's searches got the needed fields, in words."""
    if not rows:
        return "it sent no search"
    if not needs:
        return "the golden has no query that runs, so no field is known to be needed"
    if any(r["returned"] is None for r in rows):
        return "what one of its searches returned is not known"
    if last_search(rows)["missing"]:
        return "never returned " + ", ".join(f"{x} ({missed[x]})" if x in missed else x for x in listed(last_search(rows)["missing"]))
    return "every needed field came back, " + ("on a later search" if min(rows, key=lambda r: r["search_n"])["missing"]
                                               else "on the first search")


# ------------------------------------------------------------------ did the agents see an edit?

def _words(text: str) -> str:
    return " ".join(re.findall(r"\w+", text.lower()))


OPENS = re.compile(r"\s*#?#\|(\(doc\))?(.*)")      # a block annotation, up to a line that starts with `|#`


def read_line(inside: str, line: str) -> tuple[str, str | None]:
    """One line of a .malloy file, `inside` a block annotation ("doc", "note" for any other) or not (""): what the next
    line is inside of, and the description on this one. "" for a line with none that is not code either; None for code."""
    if inside:
        return ("", "") if re.match(r"\s*\|#", line) else (inside, line if inside == "doc" else "")
    if block := OPENS.match(line):
        return ("doc" if block[1] else "note"), block[2] if block[1] else ""
    said = re.match(r"\s*#\(doc\)(.*)", line)
    return "", said[1] if said else "" if re.match(r"\s*(#|/[/*]|--|$)", line) else None


def _hunk_inside(heading: str, rest: Iterable[str]) -> str:
    """What the first line of a hunk is inside of. `diff_of` writes the line that opened the block in the heading. A diff
    without one starts inside a block when a line that closes one comes before any that opens one."""
    if heading:
        return read_line("", heading)[0]
    for x in rest:
        if x.startswith(("@@ ", "diff --git ")) or OPENS.match(x[1:]):
            return ""
        if re.match(r"\s*\|#", x[1:]):
            return "doc"
    return ""


def written(diff: str) -> tuple[list[str], set[str]]:
    """What an edit wrote that an agent can be sent: each run of RUN words of its descriptions, or of a guide, that holds
    a new word and was not there before, and the names it defines. Neither, for a change no reply shows, such as a filter, a
    line taken out, or the same words laid out in another way."""
    # The descriptions of each side, one list of (word, the edit wrote it) for each stretch with no code in between.
    sides: dict[str, list[list[tuple[str, bool]]]] = {"-": [[]], "+": [[]]}
    names, path, inside, lines = set(), "", {"-": "", "+": ""}, diff.splitlines()
    for n, x in enumerate(lines):
        if x.startswith("diff --git "):
            path, inside = x, {}
        elif hunk := re.match(r"@@ [^@]*@@ ?(.*)", x):
            inside = dict.fromkeys("-+", _hunk_inside(hunk[1], lines[n + 1:]))
        elif inside and x[:1] in ("-", "+", " "):
            for side in inside if x[0] == " " else x[0]:
                inside[side], said = read_line(inside[side], x[1:]) if not path.endswith(".md") else ("", x[1:])
                if said is None:
                    sides[side].append([])
                    names |= set(re.findall(r"(\w+)`?\s+is\s+(?!null\b|not\b)", x)) if x[0] == "+" and path.endswith(".malloy") else set()
                else:
                    sides[side][-1] += [(w, x[0] == "+") for w in _words(said).split()]
    before = f" {' | '.join(' '.join(w for w, _ in words) for words in sides['-'])} "
    parts = [words[n:n + RUN] for words in sides["+"] for n in range(max(1, len(words) - RUN + 1))]
    runs = [(len(p), " ".join(w for w, _ in p)) for p in parts if any(mine for _, mine in p)]
    runs = [(n, x) for n, x in runs if f" {x} " not in before]
    # A description of fewer words tells little apart from other text: it counts only when nothing longer was written.
    return list(dict.fromkeys(x for n, x in runs if n == max(m for m, _ in runs))), names


def came_back(diff: str, replies: Iterable[str], returned: Iterable[str]) -> bool | None:
    """Whether what a try was sent (its replies as text, the names its searches returned) held anything the edit wrote.
    None when the edit wrote nothing a reply can show."""
    runs, names = written(diff)
    if not runs and not names:
        return None
    text = f" {_words(' '.join(replies).replace(chr(92) + 'n', ' '))} "
    return any(f" {x} " in text for x in runs) or bool(names & {n.rpartition(".")[2] for n in returned})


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


def change(before: Tally, after: Tally) -> int:
    """How many more of a question's tries are right. A try with no right or wrong might have been either, so it
    counts against the change: it makes neither a gain nor a loss."""
    unknown = [TRIES - t[0] - t[1] for t in (before, after)]
    more = after[0] - before[0]
    return max(0, more - unknown[0]) if more > 0 else min(0, more + unknown[1])


def comparable(before: Tally, after: Tally) -> bool:
    return min(before[0] + before[1], after[0] + after[1]) >= MIN_JUDGED


def slipped(before: Tally, after: Tally) -> bool:
    """Fewer tries right, by one or more. Not when a try with no right or wrong could make up for it."""
    return change(before, after) < 0


def counted(before: Tally, after: Tally) -> str:
    """How a question counts for keeping an edit: gained | lost | same, or "" when too few tries were judged."""
    if not comparable(before, after):
        return ""
    by = change(before, after)
    return "gained" if by >= MOVED_BY else "lost" if by <= -MOVED_BY else "same"


SAID = {"kept": "would be kept", "dropped": "would be dropped", "waits": "could not be decided"}


def settled(before: Tally, after: Tally) -> str:
    """Whether an edit mended a question that is only sometimes wrong: `gained`, `unsure` when it was never wrong with the edit
    but was wrong too seldom before for that to say much, or no word when it did not mend it."""
    if after[1] or not before[1]:
        return ""
    return "gained" if after[0] >= PROOF and before[1] >= SOMETIMES else "unsure"


def decide_answers(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally], aims: list[str],
                   doubted: Iterable[str] = (), again: dict[str, Tally] | None = None, mended: dict[str, str] | None = None,
                   before: dict[str, Tally] | None = None, searched: bool = False) -> dict[str, Any]:
    """Kept, dropped, or waits for a person. Kept when half or more of the questions it aims at gained, more
    working questions gained than lost, the working questions' right tries rose by MOVED_BY or more in all, and no held-out question was
    lost. `again` holds the extra tries of questions that slipped: one wrong try and the question is lost, all right and
    the slip was bad luck, which counts for nothing. An aim that was wrong on fewer than MOVED_BY tries cannot gain so. An edit with other aims
    is decided by those. With no other, `mended` says what PROOF tries on each side showed (`settled`): `gained` counts as a gain, and then right tries in all need only
    not fall. So does `used`: the question was right, by a calculation that every agent wrote again, and with the edit they use the model's. When `unsure` ones are what is missing, a person decides. So does one when all that stands against the edit is a slip on a question that
    was wrong at times on the model before too (`before`: its tries there). When goldens are doubted it is worked out twice, with every question and without the doubted ones: the
    same result stands, a different one waits. The search edits together (`searched`) have gained already, on search. So they are
    kept unless the answers got worse: a held-out question lost, or more working questions lost than gained."""
    both = [q for q in split if comparable(base.get(q, NONE), cand.get(q, NONE))]
    # Not known to be as before: one right on every try and now with too few verdicts, or a held-out one that had been right and now has none.
    gone = [q for q in split if q not in both and (base.get(q, NONE)[0] == TRIES or
                                                   split[q] != "working" and base.get(q, NONE)[0] and not sum(cand.get(q, NONE)[:2]))]
    again, mended = again or {}, mended or {}
    # One that slipped has a say with too few verdicts to be compared too: its extra tries settled it.
    known = [q for q in split if q in both or q in again]

    def once(asked: list[str]) -> dict[str, Any]:
        extra = {q: again[q] for q in asked if q in again}
        worse = [q for q, t in extra.items() if t[1]]
        luck = [q for q, t in extra.items() if t[0] == TRIES]
        way = {q: "lost" if q in worse else "gained" if mended.get(q) in ("gained", "used") else counted(base[q], cand[q]) if q in both else "" for q in asked}
        mine = [q for q in asked if split[q] == "working"]
        up, down = ([q for q in mine if way[q] == w] for w in ("gained", "lost"))
        broke = [q for q in asked if split[q] != "working" and way[q] == "lost"]
        more = sum(change(base[q], cand[q]) for q in mine if q in both and q not in luck)
        out = {"gained": len(up), "lost": len(down), "reason": (
            f"working questions gained {len(up)}" + (f" ({', '.join(up)})" if up else "") + f" and lost {len(down)}"
            + (f" ({', '.join(down)})" if down else "") + f", {more:+d} right tries in all")}
        slips = [q for q in worse if split[q] == "working"]
        if slips:
            out["reason"] += f"; {len(slips)} of the lost slipped by one try and was wrong again when asked {TRIES} more times"
        if luck:
            out["reason"] += f"; {len(luck)} question(s) slipped and were right on all {TRIES} extra tries: bad luck, and not counted"
        if broke:
            return {**out, "result": "dropped", "reason": (
                f"{len(broke)} held-out question(s) broke (gained and lost count working questions only)" if not set(broke) <= set(worse) else
                f"a held-out question got worse: {len(broke)} had fewer right tries than before, and was wrong again when asked {TRIES} more times")}
        aimed = set(aims) & set(asked) & set(both)
        aimed = {q for q in aimed if base[q][1] >= MOVED_BY} or aimed
        if not aimed:
            return {**out, "result": "waits", "reason": "no question it aimed at could be compared: too few tries were judged"}
        if searched and len(down) > len(up):
            return {**out, "result": "dropped"}
        won, used = [q for q in up if q in mended], [q for q in up if mended.get(q) == "used"]
        if used:
            out["reason"] += f"; {', '.join(used)} was right before too, and its agents now use the model's measure, which search had not returned to them"
        if mend := [q for q in won if q not in used]:
            out["reason"] += f"; {', '.join(mend)} was right on all of {PROOF} tries, and wrong on {SOMETIMES} or more of {PROOF} before"
        hit, unsure = aimed & set(up), [q for q in mine if mended.get(q) == "unsure"]
        if unsure and not searched and more >= 0 and len(up) + len(unsure) > len(down) and 2 * len(hit) < len(aimed) <= 2 * (len(hit) + len(unsure)):
            return {**out, "result": "waits", "reason": f"{out['reason']}; {', '.join(unsure)} was not wrong on any try with the edit, but was wrong too seldom "
                                                        "before for that to show it is mended, so a person decides"}
        if not searched and (len(up) <= len(down) or more < (0 if won else MOVED_BY)):
            return {**out, "result": "dropped"}
        if not searched and 2 * len(hit) < len(aimed):
            return {**out, "result": "dropped", "reason": f"{out['reason']}; only {len(hit)} of the {len(aimed)} it aimed at gained, so chance is as likely a cause"}
        if gone:
            return {**out, "result": "waits", "reason": f"{out['reason']}; {len(gone)} question(s) that had been right got too few verdicts with it, so it is not known whether they got worse"}
        if any(t[0] < TRIES for q, t in extra.items() if q not in worse):
            return {**out, "result": "waits", "reason": f"{out['reason']}; a question that slipped got no verdict on one of its {TRIES} extra "
                                                        f"tries, so it is not known whether it got worse"}
        return {**out, "result": "kept"}

    def decided(asked: list[str]) -> dict[str, Any]:
        out = once(asked)
        flaky = [q for q in asked if q in again and again[q][1] and split[q] == "working" and q not in aims and (before or {}).get(q, NONE)[1]]
        if out["result"] != "dropped" or not flaky or once([q for q in asked if q not in flaky])["result"] != "kept":
            return out
        tries = [f"{q}: right on {before[q][0]} of {before[q][2]} tries before, {cand[q][0] + again[q][0]} of {cand[q][2] + again[q][2]} with the edit" for q in flaky]
        return {**out, "result": "waits", "reason": f"{out['reason']}. All that stands against it is a slip on what was wrong at times before too ({'; '.join(tries)}), so a person decides"}

    full, doubts = decided(known), [q for q in known if q in set(doubted)]
    if doubts:
        rest = decided([q for q in known if q not in doubts])
        # A gain that is not there with every question is not found by leaving some out: with too few left to say, it stays dropped.
        if rest["result"] != full["result"] and (full["result"], rest["result"]) != ("dropped", "waits"):
            return {**full, "result": "waits", "reason": (
                f"the judge doubts the golden of {len(doubts)} question(s), and the result rests on them. Counting them, the "
                f"edit {SAID[full['result']]}. Leaving them out, it {SAID[rest['result']]}. A person checks those goldens and "
                f"corrects the wrong ones; a new run can then try the edit again")}
        full["reason"] += f"; {len(doubts)} golden(s) doubted, and the result is the same without them"
    return full


def decide_search(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally]) -> dict[str, Any]:
    """Kept when more of the needed fields that were asked for come back for more questions than fewer do."""
    moves = {q: moved(base[q], cand[q]) for q in split if base.get(q, NONE)[2] and cand.get(q, NONE)[2]}
    up, down = ([q for q in moves if moves[q] == way] for way in ("gained", "lost"))
    hidden = {q for q, s in split.items() if s != "working"}
    return {"gained": len(up), "lost": len(down), "result": "kept" if len(up) > len(down) else "dropped", "reason": (
        f"more of the needed fields that a search asked for came back for {names_of(up, hidden) or 'no question'} and "
        f"fewer for {names_of(down, hidden) or 'none'}, of {len(moves)} questions searched again")}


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
    rubric = json.loads(golden["scoring_notes"] or "{}")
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
    """Text with every held-out question's id and golden query taken out: the last fence before anything is printed,
    behind messages that never name one."""
    text = text or ""
    for x in sorted((g["golden_query"] for g in held.values() if g["golden_query"]), key=len, reverse=True):
        text = text.replace(x, mark)
    ids = "|".join(map(re.escape, sorted(held, key=len, reverse=True)))
    return re.sub(rf"(?<![\w-])(?:{ids})(?![\w-])", mark, text) if ids else text
