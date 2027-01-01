#!/usr/bin/env python3
"""Score: one answer judged against its golden, from the saved transcript. reference/judge.md is what the judge is told.

Nothing is run again. The transcript holds each query the agent ran and the rows the server sent back, which are the
evidence; what the agent says of them is not. Stdlib only.
"""
from __future__ import annotations

import json
import pathlib
import re
from collections import Counter
from typing import Any

from loop_agents import REFUSED, ask_judge, calls_to, query_of
from loop_core import Row, Rows, notes_text
from publisher_client import payload_of

GUIDE = pathlib.Path(__file__).resolve().parents[1] / "reference" / "judge.md"
MODEL_CHARS = 60_000            # of the model's text
ROWS_CHARS, LAST_ROWS_CHARS = 3_000, 12_000   # of one query's rows. The last two an agent ran matter most
UNSURE = 7                      # a judge this sure or less is not taken at its word: others are asked


def cut(text: str, n: int) -> str:
    return text if len(text) <= n else f"{text[:n]}\n(cut here: {len(text)} characters in all)"


def evidence(steps: Rows) -> str:
    """Every query the agent ran, in order, with what came back."""
    out, calls = [], calls_to(steps, "execute_query")
    for n, (sent, got) in enumerate(calls, 1):
        payload = payload_of(got["text"]) if got and not got["is_error"] else None
        rows = payload.get("rows") if isinstance(payload, dict) else None
        room = LAST_ROWS_CHARS if n > len(calls) - 2 else ROWS_CHARS
        said = ("it was stopped before this answered" if not got else f"it failed: {got['text'][:300]}" if got["is_error"] else
                cut(got["text"] if rows is None else json.dumps(rows), room))
        more = "\n(the server cut these rows at its default limit)" if isinstance(payload, dict) and payload.get("_limit_hit") else ""
        out.append(f"[{n}] {query_of(sent)}" + (f"\ngivens: {json.dumps(sent['givens'])}" if sent.get("givens") else "") + f"\n-> {said}{more}")
    return "\n\n".join(out) or "(it ran no query)"


def model_text(files: dict[str, str], about: str) -> str:
    """The model's files when they fit. Else the sources `about` names, then those they are built on or join, while
    they fit, saying that it is not all."""
    whole = "\n\n".join(f"// {p}\n{t}" for p, t in sorted(files.items()))
    if len(whole) <= MODEL_CHARS:
        return whole
    parts = {m.group(1): x for t in files.values() for x in re.split(r"^(?=(?:#[^\n]*\n)*source:)", t, flags=re.M)
             if (m := re.search(r"^source:\s*`?(\w+)", x, re.M))}
    words = lambda text: [w for w in dict.fromkeys(re.findall(r"\w+", text)) if w in parts]  # noqa: E731
    named = words(about)
    out, room = [], MODEL_CHARS
    for name in dict.fromkeys([*named, *(w for n in named for w in words(parts[n]))]):
        if len(parts[name]) <= room:
            out.append(parts[name])
            room -= len(parts[name])
    return "\n".join(out) + "\n(This is not the whole model. Never call a definition missing because it is not here.)"


ASKED = """An agent answered a question by searching a model of a business's data for fields, then querying it. Each search
is a short text saying what it looks for. The fields below are ones the answer needs, and no search returned them. For each,
say whether one of the searches asked for what that field means.

It did when a search text, whatever its type, names that meaning in any words, such as a phrase of the question that stands for it. It did
not when the searches only ask for other things the question also needs, such as another measure, a date, or a wider notion
that somebody could want for other reasons.

Reply with one JSON object and nothing else: {"fields": {"<field>": {"why": "the search text that asks for it, or that none does", "asked": true}}}"""


def why_missed(question: str, fields: list[str], searches: Rows, files: dict[str, str], model: str) -> tuple[str | None, float, str]:
    """For the needed fields that no search of one try returned: `field: NEVER-ASKED` or `field: NOT-RETURNED`, what asking cost, and "".
    When no reply could be read, None and at the end what the judge said instead. Asked apart from the verdict, so that a missing field sways no verdict."""
    sent = [t for r in searches for t in json.loads(r["targets"]).get("search_targets") or []]
    if not sent:
        return ", ".join(f"{x}: NEVER-ASKED" for x in fields), 0.0, ""
    said = list(dict.fromkeys(f"- {t.get('search_text') or '(everything of this type)'} [{t.get('target_type')}]" for t in sent))
    reply, usd, text = ask_judge("\n\n".join([
        ASKED, f"QUESTION: {question}", "WHAT IT SEARCHED FOR:\n" + "\n".join(said), "THE FIELDS:\n" + "\n".join(f"- {x}" for x in fields),
        f"THE MODEL, for what each field means:\n{model_text(files, ' '.join(fields))}"]), model, "fields")
    got = (reply or {}).get("fields")
    asked = {x: got[x].get("asked") for x in fields if isinstance(got[x], dict)} if isinstance(got, dict) and set(fields) <= set(got) else {}
    if not all(isinstance(asked.get(x), bool) for x in fields):
        return None, usd, "the reply does not say it of every field" if reply else text[:300] or "no reply"
    return ", ".join(f"{x}: {'NOT-RETURNED' if asked[x] else 'NEVER-ASKED'}" for x in fields), usd, ""


def judge(question: str, golden: Row, answer: Row, steps: Rows, files: dict[str, str], model: str) -> dict[str, Any]:
    """One verdict: outcome (None when no reply could be read), reason, doubt, doubt_reason, usd. A judge that is not
    sure is joined by up to two more, and two that agree decide; when none do, it is not sure."""
    ran = " ".join(query_of(sent) or "" for sent, _ in calls_to(steps, "execute_query"))
    notes = notes_text(golden["scoring_notes"])
    about = " ".join([question, ran, golden["golden_query"] or "", notes])
    prompt = "\n\n".join([
        GUIDE.read_text(), "# The answer to judge", f"QUESTION: {question}",
        f"GOLDEN: {cut(golden['golden_value'] or 'null', LAST_ROWS_CHARS)}", f"THE QUERY THAT GIVES IT: {golden['golden_query'] or '(none)'}",
        f"SCORING NOTES:\n{notes or '(none)'}", f"THE ANSWER:\n{answer['answer_text'] or '(it said nothing)'}",
        f"THE QUERY IT RESTS ON: {answer['final_query'] or '(none)'}", f"EVERY QUERY IT RAN, AND WHAT CAME BACK:\n{evidence(steps)}",
        f"THE MODEL IT ASKED:\n{model_text(files, about)}",
        "Reply with the JSON object and nothing else."])
    votes: Rows = []
    usd = 0.0
    while len(votes) < 3:
        reply, paid, said = ask_judge(prompt, model)
        usd += paid
        if not reply or reply["outcome"] not in ("right", "wrong", "not_sure"):
            if not votes or not reply and REFUSED.search(said):   # a limit that stops the second judge is no verdict either
                return {"outcome": None, "reason": f"the judge's reply could not be read: {said[:300]}", "doubt": None, "doubt_reason": None, "usd": usd}
            break
        votes.append(reply)
        sure = reply["outcome"] != "not_sure" and int(reply.get("confidence") or 0) > UNSURE
        if len(votes) == 1 and sure or Counter(v["outcome"] for v in votes).most_common(1)[0][1] > 1:
            break
    outcome, n = Counter(v["outcome"] for v in votes).most_common(1)[0]
    outcome = outcome if n > 1 or len(votes) == 1 else "not_sure"
    v = next((v for v in votes if v["outcome"] == outcome), votes[0])
    return {"outcome": outcome, "reason": str(v.get("why") or ""), "doubt": bool(v.get("doubt")),
            "doubt_reason": str(v.get("doubt_reason") or "") or None if v.get("doubt") else None, "usd": usd}
