#!/usr/bin/env python3
"""Does search bring back the fields each question needs? Hand-written searches, sent once each, with no answering agent
and no judge. Stdlib only. reference/search-check.md says what a case holds and what each score means.

  python3 search_check.py run --cases SET/cases.jsonl --mcp http://localhost:4040/mcp --environment E --package P --out base.json
  python3 search_check.py compare base.json new.json
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import sys
import time
from typing import Any

import publisher_client
from loop_core import UNSCORED_SHARE, Row, Rows, Stop

METRICS = ("field_recall", "first_complete", "source_top3", "precision")
WAIT_S = 180        # for a search index that is being built
FIELD = re.compile(r"(source|view|dimension|measure):[^:]+:.+")
# A reply that says a part of its search was not done. What is quoted in a warning is the search text, and is not read.
NOT_DONE = re.compile(r"\b(unavailable|failed|timed out|unfinished|incomplete|not searched|(did|could) not (finish|complete|be (searched|ranked|finished|completed)))\b", re.I)


# ------------------------------------------------------------------ a case

def groups(labels: Row | None) -> list[frozenset[str]]:
    """What a label asks for: each needed field, or a group of which any one will do."""
    return [frozenset([x]) for x in (labels or {}).get("required") or []] + [frozenset(g) for g in (labels or {}).get("requiredAnyOf") or []]


def read_cases(path: pathlib.Path) -> Rows:
    out = []
    for n, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        c = json.loads(line)
        targets = c.get("searchTargets") or []
        labels = [c.get("expectedEntities"), *(t.get("expectedEntities") for t in targets)]
        bad = [x for lab in labels for x in [*(f for g in groups(lab) for f in g), *((lab or {}).get("acceptable") or [])] if not FIELD.fullmatch(x)]
        if bad or not targets or not c.get("qid"):
            raise Stop(f"Invalid case on line {n} of {path}: expected `qid`, `searchTargets` and fields named kind:source:field, "
                       f"got {bad[0] if bad else 'a case without them'}. Fix: write a field as measure:orders:total_sales")
        if not any(groups(lab) for lab in labels) and not all((t.get("expectedEntities") or {}).get("absent") for t in targets):
            raise Stop(c["qid"] + ' names no field. Fix: name what each target must bring back, or give each "expectedEntities": {"absent": true}')
        out.append(c)
    if len({c["qid"] for c in out}) != len(out) or not out:
        raise Stop(f"{path} holds no case, or two with one `qid`")
    return out


def request(case: Row, scope: Row) -> Row:
    sent = [{k: t[k] for k in ("target_type", "search_text", "example_values") if k in t} for t in case["searchTargets"]]
    return {"scopes": [scope], "search_targets": sent, "user_prompt": case.get("question") or "", **({"givens": case["givens"]} if case.get("givens") else {})}


# ------------------------------------------------------------------ the scores

def degraded(payload: Row) -> bool:
    return (payload.get("retrieval") == "indexing" or payload.get("retrieval_reason") not in (None, "no-credential")
            or any(NOT_DONE.search(re.sub(r'"[^"]*"', "", w)) for w in payload.get("warnings") or []))


def cards(case: Row, payload: Row) -> list[tuple[str, dict[str, set[int]]]]:
    """Each source card, best first: its source, and its fields, each with the targets it came back for. Two targets
    with one text cannot be told apart in a reply, so a field that came for that text came for both."""
    out = []
    for s in payload["sources"]:
        source = s["source_info"]["resource_id"]["source"]
        got: dict[str, set[int]] = {}
        for name, x in [(f"source:{source}:{source}", s), *((f"{e['entity_type']}:{source}:{e['name']}", e) for e in s.get("entities") or [])]:
            texts = {m.get("search_text") for m in x.get("matched_targets") or []}
            got.setdefault(name, set()).update(i for i, t in enumerate(case["searchTargets"]) if t.get("search_text") in texts)
        out.append((source, got))
    return out


def score(case: Row, payload: Any) -> Row:
    """One search. `payload` is None when it failed: it then found nothing, and everything it had to find still counts."""
    if not isinstance(payload, dict) or not isinstance(payload.get("sources"), list) or payload.get("retrieval") == "error":
        payload = None
    linked = [(i, g) for i, t in enumerate(case["searchTargets"]) for g in groups(t.get("expectedEntities"))]
    needs = list(dict.fromkeys([*groups(case.get("expectedEntities")), *(g for _, g in linked)]))
    came = cards(case, payload) if payload else []

    def has(on: list[dict[str, set[int]]], group: frozenset[str], target: int | None = None) -> bool:
        return any(f in got and (target is None or target in got[f]) for got in on for f in group)

    def found(group: frozenset[str]) -> bool:
        """On the target the field belongs to, when a target names it. Anywhere, when only the case does."""
        named = [(i, group & g) for i, g in linked if group & g]
        return any(has(everywhere, g, i) for i, g in named) if named else has(everywhere, group)
    everywhere = [got for _, got in came]
    first = everywhere[:1]
    can = set.intersection(*({f.split(":")[1] for f in g} for g in needs)) if needs else set()      # sources that hold every need
    fields = {f for got in everywhere for f in got if not f.startswith("source:")}
    useful = {f for lab in [case, *case["searchTargets"]] for f in (lab.get("expectedEntities") or {}).get("acceptable") or []}.union(*needs)
    counted = [g for g in needs if all(f.startswith(("dimension:", "measure:")) for f in g)]
    said = lambda g: " or ".join(sorted(g))  # noqa: E731
    return {"qid": case["qid"], "failed": payload is None, "degraded": payload is not None and degraded(payload),
            "needs": sorted(map(said, needs)), "found": sorted(said(g) for g in needs if found(g)), "returned": [[s, sorted(got)] for s, got in came],
            "field_recall": [sum(map(found, counted)), len(counted)],
            "first_complete": [int(bool(first) and all(has(first, g) for g in needs) and all(has(first, g, i) for i, g in linked)), 1] if can else [0, 0],
            "source_top3": [int(any(s in can for s, _ in came[:3])), 1] if can else [0, 0],
            "precision": [len(fields & useful), len(fields)] if needs else [0, 0]}


def too_many(cases: Rows) -> bool:
    """Each failed search takes away about its own share of the score. Over one in twenty, that is as much as the change
    a run is meant to show."""
    return sum(c["failed"] for c in cases) > UNSCORED_SHARE * len(cases)


def total(cases: Rows, metric: str) -> str:
    hits, of = (sum(c[metric][i] for c in cases) for i in (0, 1))
    return f"{hits / of:.3f} ({hits} of {of})" if of else "nothing to count"


def told(run: Row) -> str:
    cases = run["cases"]
    failed, part = ([c["qid"] for c in cases if c[k]] for k in ("failed", "degraded"))
    out = [f"{len(cases)} searches, {len(failed)} failed, {len(part)} degraded (answered, with a part of the search not done)."]
    out += [f"  failed: {', '.join(failed)}"] if failed else []
    out += [f"  degraded: {', '.join(part)}"] if part else []
    if too_many(cases):
        return "\n".join([*out, f"No score: more than {UNSCORED_SHARE:.0%} of the searches failed. Fix the server, then run it again."])
    out += [f"  {m:<15}{total(cases, m)}" for m in METRICS]
    out += [f"  {c['qid']}: did not bring back {', '.join(sorted(set(c['needs']) - set(c['found'])))}" for c in cases if len(c["found"]) < len(c["needs"])]
    if none := [c for c in cases if not c["needs"]]:
        wrong = [c["qid"] for c in none if any(not f.startswith("source:") for _, got in c["returned"] for f in got)]
        out.append(f"{len(none)} searches ask for something the model does not hold. {len(wrong)} brought back fields" + (f": {', '.join(wrong)}" if wrong else "."))
    return "\n".join(out)


# ------------------------------------------------------------------ the two commands

def run(cases: Rows, scope: Row, mcp: str, parallel: int) -> Row:
    def one(case: Row) -> Row:
        sent, end = request(case, scope), time.monotonic() + WAIT_S
        while True:
            try:
                got = publisher_client.mcp_call(mcp, "get_context", sent)
            except publisher_client.CannotAsk as e:
                return {**score(case, None), "sent": sent, "why": str(e)[:300]}
            building = isinstance(got, dict) and "indexing" in (got.get("retrieval"), got.get("retrieval_reason", "").replace("vectors-rebuilding", "indexing"))
            if not building or time.monotonic() > end:
                return {**score(case, got), "sent": sent, "retrieval": got.get("retrieval") if isinstance(got, dict) else None}
            time.sleep(2)
    with concurrent.futures.ThreadPoolExecutor(parallel) as pool:
        return {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "mcp": mcp, "scope": scope, "cases": list(pool.map(one, cases))}


def compare(a: Row, b: Row) -> str:
    """The same searches in two runs, one by one. A run with too many failures is no side of a comparison."""
    old, new = ({c["qid"]: c for c in r["cases"]} for r in (a, b))
    # The package may have another name in the second run: that is how two versions are served side by side.
    asked = lambda c: ({k: v for k, v in c["sent"].items() if k != "scopes"}, c["needs"])  # noqa: E731
    if other := sorted({q for q in old.keys() | new.keys() if q not in old or q not in new or asked(old[q]) != asked(new[q])}):
        raise Stop(f"the two runs did not send the same searches, so they cannot be compared: {', '.join(other[:5])}")
    if any(too_many(r["cases"]) for r in (a, b)):
        raise Stop(f"more than {UNSCORED_SHARE:.0%} of the searches of one run failed, so there is nothing to compare")
    out = [f"{len(old)} searches in both. Failed: {' then '.join(str(sum(c['failed'] for c in r['cases'])) for r in (a, b))}. "
           f"Degraded: {' then '.join(str(sum(c['degraded'] for c in r['cases'])) for r in (a, b))}."]
    out += [f"  {m:<15}{total(a['cases'], m)} then {total(b['cases'], m)}" for m in METRICS]
    moves: dict[str, list[str]] = {"gained": [], "lost": [], "same": []}
    for q, x in old.items():
        y = new[q]
        more, less = sorted(set(y["found"]) - set(x["found"])), sorted(set(x["found"]) - set(y["found"]))
        move = "gained" if len(more) > len(less) else "lost" if len(less) > len(more) else "same"
        moves[move].append(f"  {move}: {q}" + (f", now found: {', '.join(more)}" if more else "") + (f", no longer found: {', '.join(less)}" if less else "")
                           + (" (its search failed)" if y["failed"] or x["failed"] else ""))
    out.append(", ".join(f"{len(v)} {k}" for k, v in moves.items()) + ".")
    return "\n".join(out + moves["lost"] + moves["gained"] + [x for x in moves["same"] if "found:" in x])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    do = ap.add_subparsers(dest="cmd", required=True)
    r = do.add_parser("run", help="send each search once, score it and save the run")
    r.add_argument("--cases", type=pathlib.Path, required=True)
    r.add_argument("--mcp", required=True, help="the server's MCP address")
    r.add_argument("--environment", required=True)
    r.add_argument("--package", required=True)
    r.add_argument("--model-path", help="search one model file only")
    r.add_argument("--out", type=pathlib.Path, required=True, help="where the run is saved, for `compare`")
    r.add_argument("--parallel", type=int, default=4)
    c = do.add_parser("compare", help="two saved runs, search by search")
    c.add_argument("old", type=pathlib.Path)
    c.add_argument("new", type=pathlib.Path)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "compare":
            print(compare(json.loads(a.old.read_text()), json.loads(a.new.read_text())))
            return 0
        scope = {"environment": a.environment, "package": a.package, **({"model_path": a.model_path} if a.model_path else {})}
        got = run(read_cases(a.cases), scope, a.mcp, a.parallel)
        a.out.write_text(json.dumps(got, indent=1) + "\n")
        print(told(got))
        return int(too_many(got["cases"]))
    except Stop as e:
        print(e, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
