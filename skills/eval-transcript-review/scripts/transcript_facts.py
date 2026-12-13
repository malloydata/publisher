#!/usr/bin/env python3
"""The checkable facts of one chat transcript, before anyone judges it. Stdlib only.

  python3 transcript_facts.py <transcript.jsonl> [--question TEXT] [--json]

A reviewer (skill:eval-transcript-review) judges whether an agent behaved well:
whether its answer is faithful to what its tools returned, whether it used what
search gave it, whether it wasted calls, and what it did after a poor result.
Most of that needs judgement. Some of it is arithmetic, and an agent reading a
long transcript gets arithmetic wrong. This script does the arithmetic once, so
the reviewer spends its turns on the judgement:

- **calls**: every tool call in order, with its short name, a one-line input,
  and what came back (ok, error, empty, or thin).
- **repeated**: calls made more than once with the same input.
- **listing**: get_context calls that search nothing (no search_targets, or a
  target with no search_text). They list instead of search. Each says whether
  a real search came before it, whether it came back incomplete (a page with
  more to follow, or a cut), and whether a real search came after it.
- **scopes**: every environment and package a get_context or execute_query
  call named, with its version when one was pinned (`versions` when calls
  pinned more than one).
- **after_poor**: each error, empty or thin result, and the call that came
  next (or "answered" when the agent stopped there).
- **names_not_returned**: the source and fields an execute_query read, as the
  served model reports them (eval-loop's one query reader,
  boxes/measure_rules.query_record, from the records Measure kept beside the
  transcript in queries.json), that appear in no get_context result in the
  transcript, nor in any other tool result. A field the query defines itself
  is recorded as the fields it reads. Each one is a lead for the reviewer,
  never a finding. **names_from_files** are the ones the agent could only have
  learned from a file it read, grepped or compiled, not from search. Both are
  None when no record says what the queries read.
- **unmatched_figures**: figures the final answer states that no tool result
  holds, at the precision written. Uses eval-answer's `quoted_figures`, so
  years, small counts and short rates are not figures. A sum, difference or
  share the agent worked out is legitimately absent from every result, so this
  too is a lead, not a finding.

Reads the three transcript shapes the eval skills meet, which share one event
form (`type` user/assistant with `message.content` blocks): a spawned
answerer's stream-json (`artifacts/<qid>/answerer.jsonl`), one rebuilt from
hosted logs (`fetch_transcripts.py`, `log_transcript.py`), and a Claude Code
session file. The final answer is the `result` event's text, else the last
assistant text.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any, Iterable

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
from verify_goldens import figure_matches, quoted_figures  # noqa: E402

IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")
DATE_LIKE = re.compile(r"(19|20)\d\d(0[1-9]|1[0-2])([0-2]\d|3[01])?")


# Earlier Publisher releases named the tools in camel case under a `malloy_`
# prefix; transcripts from those runs are read under today's names.
ALIASES = {"malloy_getContext": "get_context", "malloy_executeQuery": "execute_query",
           "malloy_compile": "compile_model", "malloy_getStatus": "get_status",
           "malloy_reloadPackage": "reload_package", "malloy_searchDocs": "search_malloy_docs"}


def short_name(tool: str) -> str:
    """`mcp__server__get_context` -> `get_context`; old names -> today's."""
    name = tool.split("__")[-1] if tool.startswith("mcp__") else tool
    return ALIASES.get(name, name)


def read_events(path: pathlib.Path) -> list[dict[str, Any]]:
    out = []
    for line in path.read_text(errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if isinstance(e, dict):
            out.append(e)
    return out


def _blocks(e: dict[str, Any]) -> list[dict[str, Any]]:
    m = e.get("message")
    c = m.get("content") if isinstance(m, dict) else None
    return [b for b in c if isinstance(b, dict)] if isinstance(c, list) else []


def result_text(content: Any) -> str:
    """A tool_result's content as one string."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(b.get("text", "") if isinstance(b, dict) else str(b) for b in content)
    return "" if content is None else json.dumps(content)


def _json(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        return None


def final_answer(events: list[dict[str, Any]]) -> str:
    for e in reversed(events):
        if e.get("type") == "result" and isinstance(e.get("result"), str):
            return e["result"]
    for e in reversed(events):
        if e.get("type") == "assistant":
            texts = [b.get("text", "") for b in _blocks(e) if b.get("type") == "text"]
            if any(t.strip() for t in texts):
                return "\n".join(texts)
    return ""


def first_question(events: list[dict[str, Any]]) -> str:
    """The first plain user text: the question, when the transcript holds it."""
    for e in events:
        if e.get("type") != "user":
            continue
        c = (e.get("message") or {}).get("content")
        if isinstance(c, str) and c.strip():
            return c
        texts = [b.get("text", "") for b in _blocks(e) if b.get("type") == "text"]
        if texts and not any(b.get("type") == "tool_result" for b in _blocks(e)):
            return "\n".join(texts)
    return ""


def classify_result(tool: str, text: str, is_error: bool) -> str:
    """ok, error, empty or thin."""
    data = _json(text)
    if is_error or (isinstance(data, dict) and (data.get("error") or data.get("isError"))):
        return "error"
    if tool == "get_context" and isinstance(data, dict):
        sources = data.get("sources")
        if sources == [] and not data.get("packages") and not data.get("environments"):
            return "empty"
        if data.get("unresolved_targets"):
            return "thin"
        return "ok"
    if tool == "execute_query":
        rows = None
        if isinstance(data, dict):
            res = data.get("result", data.get("rows", data.get("data")))
            if isinstance(res, str):
                res = _json(res)
            if isinstance(res, list):
                rows = res
            elif isinstance(res, dict) and isinstance(res.get("rows"), list):
                rows = res["rows"]
        elif isinstance(data, list):
            rows = data
        if rows == []:
            return "empty"
        if re.search(r"\berror\b", text[:400], re.I) and rows is None:
            return "error"
    return "ok"


def list_incomplete(text: str) -> bool:
    """Whether a listing came back as one page of more: a next offset to page
    on, or a warning that results were cut."""
    data = _json(text)
    if isinstance(data, dict):
        if data.get("next_offset") is not None or data.get("next_entity_offset") is not None:
            return True
        for s in data.get("sources") or []:
            if isinstance(s, dict) and s.get("next_entity_offset") is not None:
                return True
        warnings = " ".join(str(w) for w in data.get("warnings") or [])
        return bool(re.search(r"\b(truncated|were cut|cut at)\b", warnings, re.I))
    # Text from an earlier release, or a transcript rebuilt from logs.
    return bool(re.search(r"\b(truncated|were cut|more results)\b", text[:20000], re.I))


def numbers_in(text: str) -> list[float]:
    out = []
    for m in re.finditer(r"-?\d[\d,]*\.?\d*(?:[eE][-+]?\d+)?", text):
        tok = m.group().replace(",", "")
        try:
            out.append(float(tok))
        except ValueError:
            pass
    return out


def _one_line(inp: Any, cap: int = 240) -> str:
    s = json.dumps(inp, ensure_ascii=False, sort_keys=True)
    return s if len(s) <= cap else s[:cap] + "..."


def _scopes(tool: str, inp: dict[str, Any]) -> list[dict[str, Any]]:
    """The environment, package and version a call named (finer parts, a
    model or source, are left out: they narrow a search, not the package)."""
    def pick(s: dict[str, Any]) -> dict[str, Any]:
        out = {"environment": s.get("environment") or s.get("environmentName"),
               "package": s.get("package") or s.get("packageName"),
               "version": s.get("version") or s.get("versionId")}
        return {k: v for k, v in out.items() if v}
    if tool == "get_context":
        found = [pick(s) for s in (inp.get("scopes") or []) if isinstance(s, dict)]
        if not found:
            found = [pick(inp)]
        return [s for s in found if s]
    if tool == "execute_query":
        s = pick(inp)
        return [s] if s else []
    return []


def facts(events: list[dict[str, Any]], question: str = "",
          records: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """The transcript's facts. `records` are its queries' records in the order
    the transcript ran them (boxes/measure_rules.query_record); None when no
    record says what the queries read, which leaves the name leads unknown."""
    uses: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for e in events:
        for b in _blocks(e):
            if b.get("type") == "tool_use" and b.get("id"):
                uses[b["id"]] = {"id": b["id"], "tool": short_name(b.get("name", "")),
                                 "input": b.get("input") or {}}
                order.append(b["id"])
            elif b.get("type") == "tool_result" and b.get("tool_use_id") in uses:
                u = uses[b["tool_use_id"]]
                u["text"] = result_text(b.get("content"))
                u["is_error"] = bool(b.get("is_error"))

    calls, returned, elsewhere, result_numbers = [], set(), set(), []
    seen: dict[str, list[int]] = {}
    for i, cid in enumerate(order, 1):
        u = uses[cid]
        tool, inp, text = u["tool"], u["input"], u.get("text", "")
        status = classify_result(tool, text, u.get("is_error", False)) if "text" in u else "no_result"
        if tool == "get_context":
            # Every identifier in the result, whatever its shape: today's
            # cards name fields under `name`, an earlier release returned
            # text, and a name in a doc string was handed over all the same.
            returned.update(p for tok in IDENT.findall(text) for p in tok.split("."))
        elif tool not in ("execute_query", "Skill"):
            # A model file read, grepped or compiled: a name learned there did
            # not come from search.
            elsewhere.update(p for tok in IDENT.findall(text) for p in tok.split("."))
        if tool not in ("Skill",):
            result_numbers += numbers_in(text)
        key = tool + " " + json.dumps(inp, sort_keys=True)
        seen.setdefault(key, []).append(i)
        calls.append({"n": i, "id": cid, "tool": tool, "input": _one_line(inp),
                      "status": status, "result_chars": len(text), "_key": key})

    def searches(cid: str) -> bool:
        """A get_context call with at least one target that has search text."""
        u = uses[cid]
        if u["tool"] != "get_context":
            return False
        inp = u["input"]
        return bool((inp.get("query") or "").strip()) or any(
            isinstance(t, dict) and (t.get("search_text") or "").strip()
            for t in inp.get("search_targets") or [])

    listing = []
    for c, cid in zip(calls, order):
        inp = uses[cid]["input"]
        if c["tool"] != "get_context":
            continue
        targets = inp.get("search_targets")
        bare = [t.get("target_type") for t in targets or []
                if isinstance(t, dict) and not (t.get("search_text") or "").strip()]
        # An earlier release took one free-text `query` instead of targets.
        if (not targets and not (inp.get("query") or "").strip()) or bare:
            listing.append({"n": c["n"], "bare_target_types": bare or None,
                            "searched_before": any(searches(o) for o in order[:c["n"] - 1]),
                            "incomplete": list_incomplete(uses[cid].get("text", "")),
                            "searched_after": any(searches(o) for o in order[c["n"]:])})

    after_poor = []
    for j, c in enumerate(calls):
        if c["status"] in ("error", "empty", "thin"):
            nxt = calls[j + 1] if j + 1 < len(calls) else None
            same = nxt is not None and nxt["_key"] == c["_key"]
            after_poor.append({"n": c["n"], "tool": c["tool"], "status": c["status"],
                               "next": "answered" if nxt is None else
                               f"#{nxt['n']} {nxt['tool']}" + (" (same input)" if same else "")})

    not_returned: dict[str, list[int]] | None = None if records is None else {}
    from_files: dict[str, list[int]] | None = None if records is None else {}
    runs = [c for c in calls if c["tool"] == "execute_query"]
    for c, rec in zip(runs, records or []):
        used = {p for f in rec.get("fields") or [] for p in str(f).split(".")}
        used |= {x for x in (rec.get("source"), rec.get("view")) if x}
        for name in sorted(used - returned):
            target = from_files if name in elsewhere else not_returned
            target.setdefault(name, []).append(c["n"])

    answer = final_answer(events)
    q = question or first_question(events)
    q_numbers = numbers_in(q)
    unmatched = [f.text for f in quoted_figures(answer)
                 if not DATE_LIKE.fullmatch(f.text)
                 and not figure_matches(f, result_numbers)
                 and not figure_matches(f, q_numbers)
                 and not (f.value <= 100 and figure_matches(f, [x * 100 for x in result_numbers]))]

    # One entry per environment and package. A call that leaves the version
    # out names the same package as one that pins it, not a second one.
    by_pkg: dict[tuple, dict[str, Any]] = {}
    for c, cid in zip(calls, order):
        for s in _scopes(c["tool"], uses[cid]["input"]):
            pkg = by_pkg.setdefault((s.get("environment"), s.get("package")), {})
            for k, v in s.items():
                if k != "version":
                    pkg[k] = v
            if s.get("version"):
                versions = pkg.setdefault("versions", [])
                if s["version"] not in versions:
                    versions.append(s["version"])
    scopes = [{**s, "version": s["versions"][0]} if len(s.get("versions", [])) == 1 else s
              for s in by_pkg.values()]
    for s in scopes:
        if "version" in s:
            s.pop("versions", None)

    for c in calls:
        c.pop("_key", None)
    return {
        "calls": calls,
        "counts": {t: sum(1 for c in calls if c["tool"] == t)
                   for t in sorted({c["tool"] for c in calls})},
        "repeated": [{"calls": ns, "tool": calls[ns[0] - 1]["tool"]}
                     for ns in seen.values() if len(ns) > 1],
        "listing": listing,
        "scopes": scopes,
        "after_poor": after_poor,
        "names_not_returned": None if not_returned is None else
        [{"name": k, "calls": v} for k, v in sorted(not_returned.items())],
        "names_from_files": None if from_files is None else
        [{"name": k, "calls": v} for k, v in sorted(from_files.items())],
        "answer_figures": len(quoted_figures(answer)),
        "unmatched_figures": unmatched,
        "answer_chars": len(answer),
        "has_answer": bool(answer.strip()),
    }


def facts_for(path: pathlib.Path, question: str = "") -> dict[str, Any]:
    return facts(read_events(path), question, records_beside(path))


def records_beside(path: pathlib.Path) -> list[dict[str, Any]] | None:
    """The query records eval-loop's Measure kept beside a transcript (queries.json's `records`), or None."""
    try:
        recs = json.loads((pathlib.Path(path).parent / "queries.json").read_text()).get("records")
    except (OSError, ValueError, AttributeError):
        return None
    return recs if isinstance(recs, list) else None


def render(f: dict[str, Any]) -> str:
    """The facts as short text, for a reviewer's prompt or a terminal."""
    lines = [f"calls: {len(f['calls'])} {f['counts']}"]
    for c in f["calls"]:
        lines.append(f"  #{c['n']} {c['tool']} [{c['status']}] {c['input']}")
    lines.append(f"repeated: {f['repeated'] or 'none'}")
    lines.append(f"listing-mode get_context calls: {f['listing'] or 'none'}")
    lines.append(f"scopes named: {f['scopes'] or 'none'}")
    lines.append(f"after an error, empty or thin result: {f['after_poor'] or 'none'}")
    unknown = "not known: no record of what the queries read"
    lines.append(f"names a query used that no get_context result named (leads): "
                 f"{unknown if f['names_not_returned'] is None else f['names_not_returned'] or 'none'}")
    lines.append(f"names a query used that only a file read or other tool showed: "
                 f"{unknown if f['names_from_files'] is None else f['names_from_files'] or 'none'}")
    lines.append(f"answer figures: {f['answer_figures']}; in no tool result (leads): "
                 f"{f['unmatched_figures'] or 'none'}")
    if not f["has_answer"]:
        lines.append("no final answer text")
    return "\n".join(lines)


def main(argv: Iterable[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("transcript", type=pathlib.Path)
    ap.add_argument("--question", default="")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(list(argv))
    f = facts_for(a.transcript, a.question)
    print(json.dumps(f, indent=1) if a.json else render(f))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
