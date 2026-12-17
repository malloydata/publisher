#!/usr/bin/env python3
"""The rows of what each answer searched for and got back, from a quality
run's events.jsonl. Stdlib only. record.py writes them beside the `answer`
rows, on the same push.

Four tables, one answer (run, qid, attempt) at a time:

  tool_call        each MCP call the answerer made, in order (`seq`).
  search_target    each search target of a get_context call: what it asked
                   for, and how many entities came back for it. A target that
                   got nothing is kept, so "asked and got nothing" stays apart
                   from "never asked".
  search_hit       each entity a get_context call returned, under the target
                   it was returned for: the order its source arrived in
                   (`source_rank`) and its rank among that target's entities
                   in that source (`entity_rank_in_target`). Target 0 holds
                   what matched no target, such as a source card when no
                   source target was sent, so every returned source has a row.
                   `matched` says the same in a column readers can test: 1
                   under a target, 0 for target 0 (the index is in the key,
                   so it cannot be null).

`needs` gives each entity the golden needs (a group of alternatives is one
need): whether search delivered it and, when not, why. The answer run's
Score stores them under its Scorecard (search_need).

Which target a hit belongs to is `score_retrieval.target_hits`, and whether a
need was delivered is `score_retrieval.score_case`, the rules every retrieval
score reads, so the app and the scores cannot disagree.

Ranks are positions, never scores: get_context sends no score, and the
response order is the ranking (sources best first, each card's entities best
first).

`miss_reason` on a need search did not deliver, by `score_rules.miss_cause`,
the rule score_retrieval's attribution reads too:

  no_coverage  coverage was measured as a gap: the model has nothing to
               return.
  never_asked  no target of that entity's kind was sent, so nothing of that
               kind could come back. Certain.
  undecided    a target of the right kind was sent and the entity did not come
               back, or coverage was never measured. The response cannot say
               whether the model's docs or the agent's wording is at fault; a
               person decides on the page.

A call whose response was not recorded (a result spilled to a file) is a
`tool_call` row with `unmeasured` set and no hits. A need is then not called
missed: `found` and `miss_reason` stay empty, as score_retrieval leaves its
recall unknown.
"""
from __future__ import annotations

import json
import pathlib
import sys
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import score_retrieval as sr  # noqa: E402
from boxes import score_rules  # noqa: E402

MODES = ("ranked", "enumerated", "listing", "")
MISS_REASONS = ("never_asked", "undecided", "", "no_coverage")


def targets_of(e: dict[str, Any]) -> list[dict[str, Any]]:
    """The call's search targets as sent. An older event kept only
    `"kind: text"` strings, which are read back into the same shape."""
    got = [t for t in e.get("search_targets") or [] if isinstance(t, dict)]
    if got:
        return got
    out = []
    for t in e.get("targets") or []:
        if isinstance(t, str) and ":" in t:
            kind, text = t.split(":", 1)
            out.append({"target_type": kind.strip(), "search_text": text.strip()})
    return out


def mode(e: dict[str, Any]) -> str:
    """How a get_context call searched: `ranked` when a target carries text,
    `enumerated` when its targets list a type with no text, `listing` with no
    targets at all."""
    if e.get("tool") != "get_context":
        return ""
    ts = targets_of(e)
    if not ts and not e.get("target_shapes"):
        return "listing"
    if any((t.get("search_text") or "").strip() for t in ts):
        return "ranked"
    return "enumerated"


def arguments(e: dict[str, Any]) -> str:
    """The call's arguments as JSON, as the event recorded them."""
    if e.get("tool") == "get_context":
        keep = {"search_targets": targets_of(e), "scopes": e.get("scopes")}
    else:
        keep = {k: e.get(k) for k in ("query", "modelPath", "givens", "environment", "package", "version")
                if e.get(k) is not None}
    return json.dumps(keep, ensure_ascii=False, sort_keys=True)


def scope_columns(e: dict[str, Any]) -> dict[str, Any]:
    """The scope a get_context call was sent under, as two columns: the one
    source it named and the model file it named ("" for a call that named
    neither; None for another tool)."""
    if e.get("tool") != "get_context":
        return {"scope_source": None, "scope_model_path": None}
    scopes = [x for x in e.get("scopes") or [] if isinstance(x, dict)]
    return {"scope_source": next((str(x["source"]) for x in scopes if x.get("source")), ""),
            "scope_model_path": next((str(x["model_path"]) for x in scopes if x.get("model_path")), "")}


def unmeasured(e: dict[str, Any]) -> bool:
    """A get_context call that succeeded and recorded no response: what it
    delivered is unknown (score_retrieval.unmeasured_calls)."""
    return e.get("tool") == "get_context" and e.get("rankedSummary") is None and not e.get("error")


def call_hits(e: dict[str, Any], required: set[str]) -> tuple[list[dict], list[dict]]:
    """One get_context call's target rows and hit rows (no run columns)."""
    rs = e.get("rankedSummary") or {}
    hits = [h for h in rs.get("hits") or [] if isinstance(h, dict) and h.get("entity_id")]
    by_id = {h["entity_id"]: h for h in hits}
    order = sorted(hits, key=lambda h: h.get("position") or 0)
    source_rank: dict[str, int] = {}
    for h in order:
        source_rank.setdefault(str(h.get("source") or ""), len(source_rank) + 1)
    targets, rows, claimed = [], [], set()
    for i, t in enumerate(targets_of(e), 1):
        got, rule = sr.target_hits(t, e) if hits else ([], "kind")
        ids = [eid for eid, _ in got if eid in by_id]
        claimed |= set(ids)
        per_source: dict[str, int] = {}
        for eid in sorted(ids, key=lambda x: (source_rank.get(str(by_id[x].get("source") or ""), 0),
                                              by_id[x].get("position_in_source") or 0)):
            h = by_id[eid]
            src = str(h.get("source") or "")
            per_source[src] = per_source.get(src, 0) + 1
            rows.append(hit_row(i, h, source_rank, per_source[src], required))
        targets.append({"target_index": i, "target_type": str(t.get("target_type") or "").lower(),
                        "search_text": t.get("search_text"),
                        "example_values": json.dumps(t["example_values"], ensure_ascii=False)
                        if t.get("example_values") else None,
                        "entities_returned": len(ids) if hits or not unmeasured(e) else None,
                        "required_returned": len(set(ids) & required) if hits or not unmeasured(e) else None,
                        "attribution": rule if hits else ""})
    per_source = {}
    for h in order:
        if h["entity_id"] in claimed:
            continue
        src = str(h.get("source") or "")
        per_source[src] = per_source.get(src, 0) + 1
        rows.append(hit_row(0, h, source_rank, per_source[src], required))
    return targets, rows


def hit_row(index: int, h: dict[str, Any], source_rank: dict[str, int], rank: int,
            required: set[str]) -> dict[str, Any]:
    eid = h["entity_id"]
    rel = h.get("relevance")
    return {"target_index": index, "matched": index > 0, "entity_id": eid, "entity_kind": sr.split_entity(eid)[0],
            "source": h.get("source"), "source_rank": source_rank.get(str(h.get("source") or "")),
            "entity_rank_in_target": rank, "position": h.get("position"),
            "is_required": eid in required,
            # Kept as the event recorded it. Never a rank: a current server sends none.
            "relevance": rel if isinstance(rel, (int, float)) else None}


def needs(case: dict[str, Any], events: list[dict[str, Any]], key: tuple) -> list[dict[str, Any]]:
    """One row per need the golden names, scored by score_retrieval."""
    exp = case.get("expectedEntities") or {}
    req_groups = sr.groups(exp)
    if not req_groups or case.get("coverage") == "absent":
        return []
    scored = sr.score_case(case, events, key, None)
    route = scored["delivery"]
    asked = set(scored["asked_kinds"])
    unknown = scored["retrieval_unmeasured"]
    out = []
    for g in req_groups:
        routes = [route.get(e, "missing") for e in g]
        found = any(r != "missing" for r in routes)
        best = "exact" if found else "missing"
        kinds = sorted({sr.split_entity(e)[0] for e in g})
        if found:
            reason, f = "", True
        elif unknown:
            reason, f, best = "", None, ""
        else:
            # The kinds of every member, as score_retrieval's attribution
            # reads them, so the two say the same of one miss.
            cause = score_rules.miss_cause(scored["coverage"], kinds, asked)
            reason, f = {"never_asked": "never_asked", "no_coverage": "no_coverage"}.get(cause, "undecided"), False
        out.append({"need": " | ".join(g), "kind": ",".join(kinds), "found": f, "delivery": best,
                    "miss_reason": reason, "unmeasured": bool(unknown)})
    return out


def rows(events: list[dict[str, Any]], cases: dict[str, dict]) -> dict[str, list[dict[str, Any]]]:
    """Every answer's rows of the three tables, keyed by table, each row with
    `qid` and `attempt` and none of the run columns."""
    out: dict[str, list[dict[str, Any]]] = {"tool_call": [], "search_target": [], "search_hit": []}
    seq: dict[tuple, int] = {}
    keys: dict[tuple, tuple] = {}
    for e in events:
        if e.get("kind") != "tool_call":
            continue
        key = sr.attempt_key(e)
        n = seq[key] = seq.get(key, 0) + 1
        who = {"qid": e.get("qid"), "attempt": e.get("sample") or 0}
        keys.setdefault(key, who)
        rs = e.get("rankedSummary") or {}
        out["tool_call"].append({
            **who, "seq": n, "tool": e.get("tool"), "mode": mode(e), "arguments": arguments(e),
            "error": e.get("error") or None, "retrieval_mode": e.get("retrieval_mode"),
            "entities_returned": len(rs.get("entityIds") or []) if e.get("rankedSummary") is not None else None,
            "unmeasured": unmeasured(e), **scope_columns(e),
            # The sending of a search check's stored try the call belongs to (measure_search, repeats).
            "repeat": e.get("repeat")})
        if e.get("tool") != "get_context":
            continue
        case = cases.get(e.get("qid")) or {}
        required = {x for g in sr.groups(case.get("expectedEntities") or {}) for x in g}
        targets, hits = call_hits(e, required)
        out["search_target"] += [{**who, "seq": n, **t} for t in targets]
        out["search_hit"] += [{**who, "seq": n, **h} for h in hits]
    return out
