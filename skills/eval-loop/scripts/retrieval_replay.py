#!/usr/bin/env python3
"""Replay a set's search targets against get_context and score the fields that come back. Stdlib only.

  python3 retrieval_replay.py --set <set-dir> [--label <name>] [--mcp-url URL]
                              [--mcp-header 'Name: value' ...]
                              [--get-context-url URL]   # a REST get_context, no MCP
                              [--set-version 1.2.0 --set-manifest <bundle>/manifest.json]
  # or: python3 eval.py replay --set <set-dir> --label <name>

No answering agent and no judge run. Each case that carries `searchTargets` is
sent as ONE get_context call, with one search target per entry, and the field
ids that come back are scored against the case's labels. Nothing else varies
between two runs, so a retrieval change is measured in minutes.

CASE FORMAT (a line of the set's cases.jsonl; `reference/retrieval-replay.md`)

  {"qid": "...", "question": "...", "tags": ["..."],
   "searchTargets": [{"target_type": "measure", "search_text": "total revenue",
                      "expectedEntities": {"required": ["measure:order_items:total_sales"]}}]}

A case's labels are every target's own label (what that one search should
return), merged, plus what the question's answer needs: the needs of its
closest route on the served model version, when the set holds routes for it
(golden_routes.py; score_rules.search_outcome, whose status is on the row as
`route_search`). A case's own `expectedEntities` is not read: what an answer
needs is the routes'. `required` ids, `requiredAnyOf` groups and `acceptable`
ids mean what eval-answer's ledger-schema.md says. A target may also say
`"absent": true` (nothing in the model answers it; `closest` lists the near
misses a response may offer), and a case may carry its own `scope`, sent in
place of the set's, so one set can span packages and pinned sources. A case's
`givens` and `filter_params` are sent as written, and `scopes` (a list) stands in
for `scope` on a call that searches several packages at once.

PER TARGET. Each target is also scored on its own (`target_outcomes.py`):
recall over required answers, precision over what that target returned, whether
its best pick is a required answer, and whether an `absent` target came back
empty. These pool over targets, not cases, in `summary.json` `per_target`.

SCORING is `score_retrieval.score_case`, the code that scores an answer run, on
a `tool_call` event this script writes. So `precision` and `recall` are the
same numbers an answer run reports. `recall_exact` counts a need only when an
id it names came back exactly; it is the headline. `recall` counts a need
that came back on its own source (score_rules.delivered): the same field name
under another source, or a name only in a returned source's docs, does not
count.

OUTPUT, in <workdir>/runs/<label>/ unless --out says otherwise:
  run.json       the run's pins (ledger.run_config), phase `replay`
  events.jsonl   one `tool_call` event per case, in the shape an answer run writes
  results.jsonl  one scored row per case
  summary.json   pooled means, and the same means per case tag
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import hashlib
import json
import pathlib
import sys
import urllib.error
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE.parent.parent / "eval-import" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import ledger  # noqa: E402
import rules  # noqa: E402
import slices  # noqa: E402
import run_baseline as rb  # noqa: E402
from import_cases import search_target_findings  # noqa: E402
# The request, the call and its event are the Measure box's (boxes/measure_search.py),
# lifted from here; the names stay importable from this module.
from boxes.measure_search import PHASE, ask, call_event, request_for  # noqa: E402,F401
from score_retrieval import score_case  # noqa: E402
# Ready and not stale, which questions go in, and the pins are Pin's; the
# timeout, the void share and whether the check finished are Measure's.
from boxes import measure_rules, pin_rules  # noqa: E402
import target_outcomes  # noqa: E402


# --------------------------------------------------------------------------- inputs

def parse_header(text: str) -> tuple[str, str]:
    """`Name: value` -> (name, value)."""
    name, sep, value = text.partition(":")
    if not sep or not name.strip() or not value.strip():
        raise SystemExit(f"Invalid --mcp-header {text!r}: expected 'Name: value'. "
                         "Fix: --mcp-header 'Authorization: Bearer <token>'")
    return name.strip(), value.strip()


def case_problems(case: dict[str, Any]) -> list[str]:
    """Every reason one case cannot be replayed, phrased so the fix is plain.

    The targets are checked by `import_cases.search_target_findings`, the one
    validator for `searchTargets`, so a set that imports cleanly replays. A
    target with no `search_text` is valid: it lists every entity of its type,
    and is sent that way.
    """
    qid = case.get("qid") or "<no qid>"
    targets = case.get("searchTargets")
    if not isinstance(targets, list) or not targets:
        return [f"{qid}: searchTargets must be a non-empty list of "
                '{"target_type", "search_text"} objects']
    out = search_target_findings(case, "cases.jsonl", qid)
    scope = case.get("scope")
    if scope is not None and not (isinstance(scope, dict) and scope and all(
            isinstance(k, str) and isinstance(v, str) and v for k, v in scope.items())):
        out.append(f"{qid}: scope must be an object of get_context scope fields, such as "
                   '{"environment": "e", "package": "p", "source": "s"}')
    scopes = case.get("scopes")
    # An empty list is allowed: a call that names no scope.
    if scopes is not None and not (isinstance(scopes, list) and all(
            isinstance(x, dict) and x and all(isinstance(k, str) and isinstance(v, str) and v for k, v in x.items())
            for x in scopes)):
        out.append(f"{qid}: scopes must be a list of get_context scope objects (empty for a call with no scope)")
    if scopes is not None and scope is not None:
        out.append(f"{qid}: a case carries `scope` or `scopes`, not both")
    for key in ("givens", "filter_params"):
        if case.get(key) is not None and not isinstance(case[key], dict):
            out.append(f"{qid}: {key} must be an object of name to value, as get_context takes it")
    return out


def label_problems(exp: Any, where: str) -> list[str]:
    if exp is None:
        return []
    if not isinstance(exp, dict):
        return [f"{where}: expected an object, got {json.dumps(exp)}"]
    out = []
    for key in ("required", "acceptable"):
        v = exp.get(key)
        if v is not None and not (isinstance(v, list) and all(isinstance(e, str) for e in v)):
            out.append(f"{where}.{key}: expected a list of entity ids, got {json.dumps(v)}")
    v = exp.get("requiredAnyOf")
    if v is not None and not (isinstance(v, list) and all(
            isinstance(g, list) and g and all(isinstance(e, str) for e in g) for g in v)):
        out.append(f"{where}.requiredAnyOf: expected a list of non-empty lists of entity ids, "
                   f"got {json.dumps(v)}")
    return out


def read_cases(set_dir: pathlib.Path, only: list[str] | None) -> tuple[list[dict[str, Any]], int]:
    """The cases to replay, and how many in the file carry no searchTargets."""
    path = set_dir / "cases.jsonl"
    if not path.is_file():
        raise SystemExit(f"{path} does not exist. Fix: --set must be a set directory holding cases.jsonl.")
    cases = ledger.read_jsonl(path)
    if only:
        unknown = sorted(set(only) - {c.get("qid") for c in cases})
        if unknown:
            raise SystemExit(f"--only names qids not in {path}: {', '.join(unknown)}")
        cases = [c for c in cases if c.get("qid") in only]
    with_targets = [c for c in cases if "searchTargets" in c]
    problems = [p for c in with_targets for p in case_problems(c)]
    if problems:
        raise SystemExit(f"{path}: {len(problems)} problem(s), nothing was sent:\n  "
                         + "\n  ".join(problems))
    return with_targets, len(cases) - len(with_targets)


def labels_of(case: dict[str, Any], needs: list[str] | None = None) -> dict[str, Any]:
    """Every target's own label, merged with `needs`: what the question's
    answer needs, which is its closest route's needs on the served model
    version (`route_needs`), or nothing when the set holds no route for it.
    The case's own `expectedEntities` is not read.

    A need named twice (the same id under two targets, or the same any-of
    group) counts once, and a one-member group that repeats a required id is
    dropped, so a repeated label cannot weigh a case twice.
    """
    parts = [{"required": list(needs or [])}] + [t.get("expectedEntities") or {}
                                                 for t in case["searchTargets"]]
    required = list(dict.fromkeys(e for p in parts for e in p.get("required") or []))
    any_of: list[list[str]] = []
    for p in parts:
        for g in p.get("requiredAnyOf") or []:
            g = list(dict.fromkeys(g))
            if set(g) <= set(required) and len(g) == 1:
                continue
            if not any(set(g) == set(h) for h in any_of):
                any_of.append(g)
    acceptable = list(dict.fromkeys(e for p in parts for e in p.get("acceptable") or []))
    return {"required": required, "requiredAnyOf": any_of, "acceptable": acceptable}


# --------------------------------------------------------------------------- scoring

def response_checks(event: dict[str, Any], targets: list[dict[str, Any]]) -> dict[str, Any]:
    """Promises that hold for every response, whatever the labels say. Each
    check is `None` when this response gives it nothing to check, else a list of
    what broke it (empty = it held).

    not_found_says_so  a target that returned nothing is named in a warning: by
                       its search text, or as "target N". Checked only when the
                       host returns a `warnings` list at all.
    pinned_source_only when the scope pins one source, every returned entity is
                       on that source's card.
    one_card_per_source  no source of one package is returned on two cards (a
                       source several model files import is one source).
    cut_says_so        a response that returns fewer sources than were available
                       (its own `returned` against `total_available`) carries a
                       warning. Checked only when the host reports both counts.
    """
    out: dict[str, Any] = {"not_found_says_so": None, "pinned_source_only": None, "one_card_per_source": None,
                           "cut_says_so": None}
    paging = event.get("paging")
    if paging and paging["returned"] < paging["total_available"]:
        out["cut_says_so"] = [] if event.get("warnings") else [
            f"returned {paging['returned']} of {paging['total_available']} sources with no warning"]
    cards = (event.get("rankedSummary") or {}).get("cards")
    if cards:
        seen: dict[tuple, int] = {}
        for source, package, *_rest in cards:
            seen[(package, source)] = seen.get((package, source), 0) + 1
        out["one_card_per_source"] = sorted(f"{s} on {n} cards" for (_p, s), n in seen.items() if n > 1)
    warnings = event.get("warnings")
    if isinstance(warnings, list):
        text = " \n ".join(warnings).lower()
        empty = [t for t in targets if t["n_returned"] == 0 and t.get("search_text")]
        if empty:
            out["not_found_says_so"] = [
                f"target {t['index']} ({t['target_type']}: {t['search_text']})" for t in empty
                if t["search_text"].lower() not in text and f"target {t['index']} " not in text
                and f"target {t['index']}:" not in text]
    pins = {s.get("source") for s in event.get("scopes") or [] if isinstance(s, dict) and s.get("source")}
    if len(pins) == 1:
        (pin,) = pins
        hits = (event.get("rankedSummary") or {}).get("hits") or []
        out["pinned_source_only"] = sorted({h["entity_id"] for h in hits
                                            if h.get("source") and h["source"] != pin})
    return out


def route_needs(routes: dict[str, Any] | None, event: dict[str, Any]) -> tuple[list[str], dict[str, Any] | None]:
    """(the needs of the question's closest route, Score's reading of them)
    for one response: the one search measure (score_rules.search_outcome) over
    this one ranked call. `routes` is the question's routes line for the
    served model version, None when the set holds none (a request with no
    question behind it, or a version the golden agent has not written routes
    for): then no need, and no reading. The reading's `status` is
    `first_search` when the response put every field of one route on one
    source, `never` when it did not, `no_route` or `undecided`."""
    if routes is None:
        return [], None
    from boxes import score_rules
    got = score_rules.search_outcome([{"mode": score_rules.RANKED_CALL, "retrieval_mode": event.get("retrieval_mode"),
                                      "ids": (event.get("rankedSummary") or {}).get("entityIds") or []}], routes)
    return list(got["needs"]), {"status": got["search_outcome"], "missing": got["missing"], "note": got["note"],
                                "source": got["source"], "rank": got["rank"]}


def score(case: dict[str, Any], event: dict[str, Any], routes: dict[str, Any] | None = None) -> dict[str, Any]:
    """One case's row. An errored request has no score: it is counted, never averaged.
    `routes` is the question's routes line for the served model version (route_needs)."""
    qid = case["qid"]
    base = {"qid": qid, "tags": list(case.get("tags") or [])}
    if event.get("error"):
        return {**base, "error": event["error"], "recall": None, "recall_exact": None,
                "precision": None, "n_returned": None}
    needs, rs = route_needs(routes, event)
    labels = labels_of(case, needs)
    row = score_case({"qid": qid, "coverage": case.get("coverage"), "expectedEntities": labels},
                     [event], (qid, None, PHASE), verdict=None)
    keep = ("recall", "precision", "n_required", "n_returned", "delivery", "missing", "noise")
    out = {**base, "error": None, **{k: row[k] for k in keep}}
    out["scope"] = case.get("scopes") or case.get("scope")
    # Score's status of the question's routes on this response (first_search, never,
    # no_route, undecided), with its note; None for a case with no routes line.
    out["route_search"] = rs and {k: rs[k] for k in ("status", "missing", "note")}
    # The headline: exact recall, by Score's one rule (score_retrieval.score_case
    # reads score_rules.delivered); the credited `recall` is beside it.
    out["recall_exact"] = row["recall_exact"]
    out["returned"] = event["rankedSummary"]["entityIds"]
    # Per target: what each search returned against that target's own golden.
    # Every target is sent as written, so each one is asked; a target with no
    # key of its own has no recall here and still counts in the case's labels.
    out["targets"] = target_outcomes.outcomes(case, event)
    out["checks"] = response_checks(event, out["targets"])
    out["retrieval_mode"] = event.get("retrieval_mode")
    return out


def mean(xs: list[Any]) -> float | None:
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


percentile = rules.percentile


def per_target(rows: list[dict[str, Any]], tag: str | None = None) -> dict[str, Any]:
    """Every answered case's targets pooled as ratios of sums. With `tag`, the
    targets that carry it themselves or sit in a case that does."""
    ok = [r for r in rows if not r.get("error")]
    targets = [t for r in ok for t in r.get("targets") or []
               if tag is None or tag in r["tags"] or tag in (t.get("tags") or [])]
    return target_outcomes.pool(targets)


def pooled(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Means over the rows that have a score. Every case weighs the same.

    `precision` is undefined for a case that returned nothing, so it is left
    out of the precision mean and counted in `empty_responses` instead.
    """
    scored = [r for r in rows if not r.get("error") and r.get("recall") is not None]
    return {
        "scored": len(scored),
        "recall_exact": mean([r["recall_exact"] for r in scored]),
        "recall": mean([r["recall"] for r in scored]),
        "precision": mean([r["precision"] for r in scored]),
        "complete": sum(1 for r in scored if r["recall_exact"] == 1.0),
        "target_recall_exact": mean([t.get("recall_exact") for r in scored for t in r.get("targets") or []]),
        "target_recall": mean([t["recall"] for r in scored for t in r.get("targets") or []]),
        "empty_responses": sum(1 for r in scored if r["n_returned"] == 0),
        "mean_returned": mean([r["n_returned"] for r in scored]),
        "latency_p50_s": percentile([r.get("latency_s") for r in rows if not r.get("error")], 0.5),
        "latency_p90_s": percentile([r.get("latency_s") for r in rows if not r.get("error")], 0.9),
        "latency_p95_s": percentile([r.get("latency_s") for r in rows if not r.get("error")], 0.95),
    }


def summarize(rows: list[dict[str, Any]], skipped: int) -> dict[str, Any]:
    ok = [r for r in rows if not r.get("error")]
    out: dict[str, Any] = {
        "cases": len(rows),
        "errors": len(rows) - len(ok),
        # Answered, but no case label names a need, so there is no recall.
        "unlabelled": sum(1 for r in ok if r.get("recall") is None),
        "skipped_no_search_targets": skipped,
        **pooled(rows),
    }
    out["per_target"] = per_target(rows)
    # Score's status of each question's routes (score_rules.SEARCH_STATUSES), counted;
    # empty when no case has a routes line on the served model version.
    statuses = [r["route_search"]["status"] for r in ok if r.get("route_search")]
    out["routes"] = {k: statuses.count(k) for k in dict.fromkeys(statuses)}
    out["checks"] = {}
    for name in ("not_found_says_so", "pinned_source_only", "one_card_per_source", "cut_says_so"):
        seen = [(r["qid"], r["checks"][name]) for r in ok if (r.get("checks") or {}).get(name) is not None]
        broke = [(q, v) for q, v in seen if v]
        out["checks"][name] = {"checked": len(seen), "failed": len(broke),
                               "examples": [{"qid": q, "what": v[:3]} for q, v in broke[:5]]}
    tags = sorted({t for r in rows for t in r.get("tags") or []}
                  | {g for r in rows for t in r.get("targets") or [] for g in t.get("tags") or []})
    out["by_tag"] = {t: {"cases": sum(1 for r in rows if t in r["tags"]),
                         **pooled([r for r in rows if t in r["tags"]]),
                         "per_target": per_target(rows, t)} for t in tags}
    return out


# --------------------------------------------------------------------------- two replays

def _answers(rows: list[dict[str, Any]]) -> dict[str, dict[tuple, bool]]:
    """Every scored unit of a replay, keyed so two replays line up.

    `recall`: one entry per required answer (case, target, group) and whether it
    came back for its target. `best_pick` and `not_found`: one entry per target
    that has one. `sent`: what each target sent, to tell a changed case apart.
    """
    out: dict[str, dict[tuple, Any]] = {"recall": {}, "best_pick": {}, "not_found": {}, "sent": {}}
    for r in rows:
        if r.get("error"):
            continue
        for t in r.get("targets") or []:
            key = (r["qid"], t["index"])
            out["sent"][key] = (t["target_type"], t.get("search_text"),
                                tuple(sorted((t.get("found") or []) + (t.get("missing") or []))),
                                tuple(t.get("label_ids") or ()), bool(t.get("absent")))
            for g in t.get("found") or []:
                out["recall"][key + (g,)] = True
            for g in t.get("missing") or []:
                out["recall"][key + (g,)] = False
            if t.get("best_pick_ok") is not None:
                out["best_pick"][key] = t["best_pick_ok"]
            if t.get("not_found_ok") is not None:
                out["not_found"][key] = t["not_found_ok"]
    return out


def compare(a_rows: list[dict[str, Any]], b_rows: list[dict[str, Any]],
            qids: list[str] | None = None) -> dict[str, Any]:
    """Two replays of one set, unit by unit: what B gained and lost against A.

    A target counts only where both runs sent the same search and scored it
    against the same label; one that differs, or that errored in either run,
    is set aside and counted, never read as a flip. Run it on two replays of
    one configuration first: those flips are the band a change has to clear.
    """
    if qids is not None:
        keep = set(qids)
        a_rows = [r for r in a_rows if r["qid"] in keep]
        b_rows = [r for r in b_rows if r["qid"] in keep]
    A, B = _answers(a_rows), _answers(b_rows)
    same = {k for k in A["sent"].keys() & B["sent"].keys() if A["sent"][k] == B["sent"][k]}
    out: dict[str, Any] = {
        "targets_compared": len(same),
        "targets_set_aside": len((A["sent"].keys() | B["sent"].keys()) - same),
    }
    for measure in ("recall", "best_pick", "not_found"):
        keys = sorted(k for k in A[measure].keys() & B[measure].keys() if k[:2] in same)
        gained = [k for k in keys if not A[measure][k] and B[measure][k]]
        lost = [k for k in keys if A[measure][k] and not B[measure][k]]
        out[measure] = {"units": len(keys),
                        "a": sum(1 for k in keys if A[measure][k]),
                        "b": sum(1 for k in keys if B[measure][k]),
                        "gained": [list(k) for k in gained], "lost": [list(k) for k in lost]}
    for name, rows in (("a", a_rows), ("b", b_rows)):
        pt = per_target([r for r in rows if not r.get("error")])
        lat = [r.get("latency_s") for r in rows if not r.get("error")]
        out[f"precision_{name}"] = pt["precision"]
        out[f"returned_{name}"] = pt["returned"]
        out[f"latency_p50_{name}"] = percentile(lat, 0.5)
        out[f"latency_p95_{name}"] = percentile(lat, 0.95)
    return out


def fmt_compare(c: dict[str, Any], la: str, lb: str, show: int = 20) -> list[str]:
    names = {"recall": "required answers", "best_pick": "best picks", "not_found": "not-found targets"}
    lines = [f"{la} -> {lb}: {c['targets_compared']} targets compared"
             + (f", {c['targets_set_aside']} set aside (sent or labelled differently, or errored in one run)"
                if c["targets_set_aside"] else "")]
    for m, title in names.items():
        v = c[m]
        if not v["units"]:
            continue
        lines.append(f"  {title:18s} {v['a']} -> {v['b']} of {v['units']}   "
                     f"gained {len(v['gained'])}, lost {len(v['lost'])}")
    lines.append(f"  precision          {fmt(c['precision_a'])} of {c['returned_a']} returned -> "
                 f"{fmt(c['precision_b'])} of {c['returned_b']}")
    lines.append(f"  latency            p50 {fmt(c['latency_p50_a'])} -> {fmt(c['latency_p50_b'])} s   "
                 f"p95 {fmt(c['latency_p95_a'])} -> {fmt(c['latency_p95_b'])} s")
    for m, title in names.items():
        for way in ("lost", "gained"):
            ks = c[m][way]
            if ks:
                lines.append(f"\n{title} {way} ({len(ks)}):")
                lines += [f"  {k[0]}  target {k[1]}" + (f"  {k[2]}" if len(k) > 2 else "") for k in ks[:show]]
                if len(ks) > show:
                    lines.append(f"  ... and {len(ks) - show} more")
    return lines


# --------------------------------------------------------------------------- run

def fmt(x: Any) -> str:
    return "-" if x is None else (f"{x:.3f}" if isinstance(x, float) else str(x))


def print_report(rows: list[dict[str, Any]], s: dict[str, Any], mode: str) -> None:
    print(f"\n{'qid':44s} {'recall':>7s} {'exact':>7s} {'prec':>7s} {'back':>5s}  missing")
    for r in rows:
        if r.get("error"):
            print(f"{r['qid'][:44]:44s} ERROR {r['error'][:80]}")
            continue
        print(f"{r['qid'][:44]:44s} {fmt(r['recall']):>7s} {fmt(r['recall_exact']):>7s} "
              f"{fmt(r['precision']):>7s} {r['n_returned']:>5d}  {'; '.join(r['missing'])[:60]}")
    print(f"\nretrieval {mode}. cases {s['cases']} (scored {s['scored']}, errors {s['errors']}, "
          f"unlabelled {s['unlabelled']}, without searchTargets {s['skipped_no_search_targets']})")
    print(f"recall (exact ids) {fmt(s['recall_exact'])}   recall (credited) {fmt(s['recall'])}   "
          f"precision {fmt(s['precision'])}   complete {s['complete']}/{s['scored']}   "
          f"returned/case {fmt(s['mean_returned'])}   empty {s['empty_responses']}")
    def target_line(pt: dict[str, Any]) -> str:
        return (f"recall {fmt(pt.get('recall_exact'))} exact, {fmt(pt['recall'])} credited, "
                f"of {pt['required_answers']} required answers "
                f"(anywhere in the response {fmt(pt['recall_anywhere'])})   "
                f"precision {fmt(pt['precision'])} of {pt['returned']} returned   "
                f"best pick {fmt(pt['best_pick'])} of {pt['best_pick_targets']}   "
                f"not found {fmt(pt['not_found'])} of {pt['not_found_targets']}")
    if s.get("routes"):
        print("routes on this model version (what each question's answer needs): "
              + ", ".join(f"{k} {n}" for k, n in s["routes"].items()))
    pt = s["per_target"]
    print(f"per target ({pt['labelled']} labelled of {pt['targets']}): {target_line(pt)}")
    print(f"latency p50 {fmt(s['latency_p50_s'])} s   p90 {fmt(s.get('latency_p90_s'))} s   p95 {fmt(s['latency_p95_s'])} s")
    for name, c in (s.get("checks") or {}).items():
        if c["checked"]:
            print(f"check {name}: {c['failed']} of {c['checked']} responses broke it"
                  + (f", e.g. {c['examples'][0]['qid']}: {c['examples'][0]['what'][0]}" if c["examples"] else ""))
    for t, v in s["by_tag"].items():
        if v["cases"]:
            print(f"  tag {t:28s} scored {v['scored']:3d} of {v['cases']:3d}  recall exact {fmt(v['recall_exact'])}  "
                  f"precision {fmt(v['precision'])}")
        else:  # a tag only targets carry
            print(f"  tag {t}")
        if v["per_target"]["labelled"]:
            print(f"      per target ({v['per_target']['labelled']}): {target_line(v['per_target'])}")


def rest_call(url: str, arguments: dict[str, Any], timeout: int,
              headers: dict[str, str]) -> Any:
    """One get_context over plain HTTP: the arguments are the JSON body and the
    reply is the payload an MCP call would have carried. For a host whose
    retrieval service is reachable directly, so a replay can send headers the
    MCP server does not forward."""
    req = urllib.request.Request(url, data=json.dumps(arguments).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raise ValueError(f"HTTP {e.code}: {e.read().decode(errors='replace')[:300]}") from e


def file_sha256(path: pathlib.Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError as e:
        raise SystemExit(f"Invalid --set-manifest {path}: cannot read it ({e}).")


def resolve(a: argparse.Namespace) -> config.Config:
    """Fill the server, names and run directory from flags, then the set's eval.toml.

    As for an answer run, a platform target never reads its environment and
    package from eval.toml, which describes a local server.
    """
    cfg = config.load(a.set_dir)
    if a.get_context_url:
        # A REST endpoint is a host's, never the local Publisher's.
        a.target = "platform"
    if a.target == "platform":
        if not (a.mcp_url or a.get_context_url):
            raise SystemExit("--target platform needs --mcp-url or --get-context-url.")
        if not (a.environment and a.package) and not a.case_scopes:
            raise SystemExit("--target platform needs --environment and --package, or --case-scopes "
                             "when every case carries its own scope; none of them is read from "
                             "eval.toml, which describes a local server.")
    else:
        a.environment = cfg.need(a.environment, "model", "environment", "--environment")
        a.package = cfg.need(a.package, "model", "package", "--package")
        a.mcp_url = a.mcp_url or cfg.model_mcp_url()
        a.publisher = a.publisher or cfg.model_publisher()
    a.set_meta = cfg.set_meta
    a.model_path = a.model_path or a.set_meta.get("targetModelPath")
    if a.out is None:
        runs = cfg.workdir() / "runs"
        a.label = a.label or rb.next_run_label(runs / "_", cfg.set_name, PHASE)
        a.out = runs / a.label
    a.label = a.label or a.out.name
    return cfg


# What a replay records when the set holds routes and none could be read.
ROUTES_SKIPPED = "route scoring skipped: no served content hash"
# ... and when the served version is one the set holds no routes for.
ROUTES_SKIPPED_SERVED = "route scoring skipped: the set holds no routes for the served content hash {served}"


def routes_of_served(a: argparse.Namespace) -> tuple[dict[str, dict[str, Any]], str | None, str | None]:
    """({qid: its routes line}, why none were read, the model version they are of) for the model version
    under test (golden_routes.routes_for, by its content hash). The hash is
    --routes-model when given, which a platform replay needs because a host
    does not say what it serves; else the one the local server serves now.
    With no hash and a set that holds routes, the reason is ROUTES_SKIPPED,
    printed and recorded: each case is then scored by its targets' own labels
    alone, which is not the same number. No routes in the set: ({}, None, hash).

    Refused, before any search is sent: a --routes-model that names no model
    version the set holds routes for (no case would be route-scored, yet the
    run would name that version), and one that differs from the hash a local
    server says it serves (the routes would be another model's)."""
    import golden_routes
    named = getattr(a, "routes_model", None)
    served = None
    if not (a.target == "platform" or a.get_context_url or not getattr(a, "publisher", None)):
        served = pin_rules.served_pins(a.publisher, a.environment, a.package)["packageSha"]
    held = golden_routes.read_routes(a.set_dir)
    if named:
        if served and named != served:
            raise SystemExit(f"--routes-model {named} is not the model version the server serves ({served}), so "
                             f"its routes are another model's. Fix: drop --routes-model (a local replay reads the "
                             f"served one), or serve that version")
        got = golden_routes.routes_for(a.set_dir, named)
        if held and not got:
            known = sorted({str(x.get("model")) for x in held if x.get("model")})
            raise SystemExit(f"--routes-model {named} names no model version the set holds routes for, so no case "
                             f"would be scored by its routes. The set holds routes for: {', '.join(known[:5])}"
                             + (f" and {len(known) - 5} more" if len(known) > 5 else "")
                             + ". Fix: name one of those (the content hash the host serves), or write the routes "
                               "for this version first (golden_routes.py)")
        return got, None, named
    if served:
        got = golden_routes.routes_for(a.set_dir, served)
        if held and not got:
            # The set holds routes, none of the served version: no case is scored by its routes, and the run must
            # not name a version it scored nothing by.
            return {}, ROUTES_SKIPPED_SERVED.format(served=served), None
        return got, None, served
    return {}, (ROUTES_SKIPPED if held else None), None


def replay(a: argparse.Namespace, cfg: config.Config) -> int:
    picked = None
    if a.slice or a.tag:
        picked = slices.narrow(a, a.set_dir, ledger.read_cases(a.set_dir),
                               joined=False)
    cases, skipped = read_cases(a.set_dir, a.only)
    # `is not None`, as in an answer run: 0 means no case, never every case.
    if a.limit is not None:
        cases = cases[: a.limit]
        if not cases:
            raise SystemExit(f"no cases selected (--limit {a.limit})")
    if not cases:
        raise SystemExit(f"{a.set_dir / 'cases.jsonl'}: no case carries searchTargets, so there is "
                         "nothing to replay. Add searchTargets (reference/retrieval-replay.md).")
    held = [f for f in ("run.json", "events.jsonl") if (a.out / f).exists()]
    if held:
        raise SystemExit(f"{a.out} already holds a run ({', '.join(held)}). "
                         "Fix: pass a new --label or --out.")
    # Which package version answers, read before anything is written so a
    # wrong --target-version is refused with nothing spent.
    if a.case_scopes and a.target_version:
        raise SystemExit("--target-version names one package's version, and cases with their "
                         "own scope may span packages. Fix: put the version in each case's "
                         "scope as `version`, and drop --target-version.")
    version = rb.version_pin(a)
    a.out.mkdir(parents=True, exist_ok=True)
    scope = {k: v for k, v in (("environment", a.environment), ("package", a.package)) if v}
    if a.model_path:
        scope["model_path"] = a.model_path
    if a.target_version:
        # A host answers a scope with no version from its default, which would
        # score that version under this one's name.
        scope["version"] = a.target_version
    unscoped = [c["qid"] for c in cases if not (c.get("scope") or c.get("scopes") or c.get("scopes") == [])]
    if a.case_scopes and unscoped:
        raise SystemExit(f"--case-scopes: {len(unscoped)} case(s) carry no scope, first {unscoped[0]}.")
    started = ledger.now()

    # Pin's one readiness check (pin_rules.ready): a stale model is refused
    # where the server has a status route to ask, and search must answer the
    # way it will for the whole check.
    model = pin_rules.model_state(a.publisher, a.environment, a.package) \
        if a.target != "platform" and getattr(a, "publisher", None) else None
    ok, said, _ = pin_rules.ready(None, model=model, where=(a.publisher, a.environment, a.package))
    if not ok:
        raise SystemExit(said)
    if a.get_context_url:
        # No readiness call exists on a bare REST endpoint; an unready index
        # shows as errors or as `retrieval: indexing` on the first cases.
        gate = "not checked (--get-context-url)"
    else:
        # The probe names a package. Under --case-scopes no flag does, so it
        # asks with the first case's own scope.
        probe_ns = a
        if not (a.environment and a.package):
            first = cases[0].get("scope") or next(iter(cases[0].get("scopes") or []), {})
            probe_ns = argparse.Namespace(**{**vars(a), "environment": first.get("environment"),
                                             "package": first.get("package")})
        ready, gate, _ = pin_rules.ready(lambda: rb.retrieval_probe(probe_ns), stall_window=a.ready_stall,
                                         pause=a.ready_pause)
        if not ready:
            raise SystemExit(f"retrieval is not ready: {gate}"
                             + (". Fix: pass credentials with --mcp-header 'Authorization: Bearer <token>'."
                                if "sign-in" in gate else ""))
    print(f"retrieval gate: {gate}", flush=True)

    def send(args: dict[str, Any]) -> Any:
        if a.get_context_url:
            return rest_call(a.get_context_url, args, a.timeout, a.mcp_headers)
        return rb.mcp_call(a.mcp_url, "get_context", args, timeout=a.timeout, headers=a.mcp_headers)

    routes, routes_skipped, routes_model = routes_of_served(a)
    if routes_skipped:
        print(f"! {routes_skipped}. The set holds routes, and none was read, so each case is scored by its "
              "targets' own labels alone. Fix: "
              + ("write the routes for the version served (golden_routes.py), or serve a version the set holds "
                 "routes for." if routes_skipped != ROUTES_SKIPPED else
                 "pass --routes-model <contentHash> naming the model version the host serves."), flush=True)
    events, rows = [], []
    for i, case in enumerate(cases, 1):
        args = request_for(case, scope)
        payload, error, latency = ask(args, send)
        ev = call_event(case["qid"], args, payload, error)
        events.append(ev)
        row = score(case, ev, routes.get(case["qid"]))
        row["latency_s"] = latency
        rows.append(row)
        if i % 10 == 0 or i == len(cases):
            print(f"[{a.label}] {i}/{len(cases)}", flush=True)

    if model:
        other = pin_rules.other_server(a.publisher, model.get("bootId"), pin_rules.model_state(
            a.publisher, a.environment, a.package).get("bootId"))
        if other:
            raise SystemExit(f"stopped: {other}")
    moved = rb.version_moved(a, version)
    mode, calls = rb.retrieval_summary([{"calls": events}])
    summary = summarize(rows, skipped)
    # Measure's one rule (measure_rules.run_status): a check in which too many
    # requests errored measured the harness, not search. Marked complete, it
    # could become the record the next check compares with.
    status = measure_rules.run_status(stopped=False, moved=moved, items=summary["cases"],
                                      void=summary["errors"])
    served = (pin_rules.served_pins(a.publisher, a.environment, a.package,
                                    rb.served_model_bytes(a.publisher, a.environment, a.package, a.model_path)
                                    if a.model_path else None)
              if a.target != "platform" and getattr(a, "publisher", None) else
              pin_rules.served_pins(None, None, None))
    pins: dict[str, Any] = {
        "runId": a.out.name, "label": a.label, "target": a.target, "answererModel": None,
        "phase": PHASE, "mode": "retrieval", "started": started,
        "status": status, **served, "bootId": (model or {}).get("bootId"),
        "packageVersion": version, "targetVersion": a.target_version,
        "setName": a.set_meta.get("name") or cfg.set_name,
        "datasetVersion": a.set_meta.get("datasetVersion"),
        "datasetSha": ledger.dataset_sha(a.set_dir),
        "environment": a.environment, "package": a.package, "modelPath": a.model_path,
        "mcpUrl": ledger.public_url(a.mcp_url), "getContextUrl": ledger.public_url(a.get_context_url),
        "caseScopes": bool(a.case_scopes), "mcpHeaderNames": sorted(a.mcp_headers),
        "retrievalMode": mode, "retrievalCalls": calls, "retrievalGate": gate,
        # The models the answers named (None when none did, as a hosted answer does not), and how many
        # answers came back in search's order because the model's ordering step did not answer.
        **rb.models_of_run([{"calls": events}]),
        "rankingFallback": rb.ranking_fallback([{"calls": events}]),
        "routesModel": routes_model,
        **({"routeScoring": routes_skipped} if routes_skipped else {}),
        "harnessVersion": ledger.skills_git_sha(),
    }
    if picked:
        pins["slice"] = picked
    if moved:
        pins["packageVersionMovedTo"] = moved
    if a.set_version:
        pins["setVersion"] = a.set_version
    if a.set_manifest:
        pins["setManifestSha256"] = file_sha256(a.set_manifest)
    pin_rules.write_pins(a.out, pins)
    ledger.write_events(a.out / "events.jsonl", events)
    ledger.write_events(a.out / "results.jsonl", rows)
    summary["run"] = {k: pins.get(k) for k in ("label", "setName", "datasetVersion", "datasetSha",
                                               "setVersion", "setManifestSha256", "retrievalMode",
                                               "packageVersion", "slice")}
    (a.out / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    print_report(rows, summary, mode)
    print(f"\nrun directory: {a.out}")
    if moved:
        print(f"\n! latest moved from {version['id']} to {moved} during this replay, so its "
              "results mix two package versions. Re-run with nothing publishing.")
        return 1
    if status != "complete":
        print(f"! {summary['errors']} of {summary['cases']} requests errored, more than "
              f"{measure_rules.VOID_SHARE_LIMIT:.0%} of them, so search was not measured. The run is "
              f"marked {status}: it is not a record and is not shared. Fix the first error above and "
              f"replay again.")
        return 1
    if mode in ("mixed", "unavailable"):
        print(f"WARNING: retrieval was {mode} during this run ({calls}); its means mix "
              "results from different retrievers and should not be compared.")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--label", default=None,
                    help="the run's name and directory under <workdir>/runs. Default: <set>-replay-<nn>")
    ap.add_argument("--out", type=pathlib.Path, default=None, help="the run directory, instead of the label's")
    ap.add_argument("--target", choices=("local", "platform"), default="local",
                    help="local: names and server from eval.toml. platform: a hosted MCP server; "
                         "--mcp-url, --environment and --package are then required")
    ap.add_argument("--mcp-url", default=None, help="default: the [model] server in eval.toml")
    ap.add_argument("--environment", default=None)
    ap.add_argument("--package", default=None)
    ap.add_argument("--publisher", default=None,
                    help="the REST URL the package version is read from; default: [model] in eval.toml")
    ap.add_argument("--target-version", default=None,
                    help="the published version under test. Locally it must be the one serving "
                         "latest; the replay is refused if latest moves")
    ap.add_argument("--model-path", default=None, help="default: set.json targetModelPath; omit for the whole package")
    ap.add_argument("--mcp-header", action="append", default=[], metavar="'NAME: VALUE'",
                    help="an extra header on every MCP request, such as auth. Repeatable. "
                         "Only the names are recorded")
    ap.add_argument("--get-context-url", default=None,
                    help="POST each request to this REST get_context endpoint instead of an MCP "
                         "server; --mcp-header values are sent as its headers")
    ap.add_argument("--routes-model", default=None, metavar="CONTENT_HASH",
                    help="score each case by the routes the set holds for this model version (its "
                         "content hash). Needed on a platform target, which does not say what it "
                         "serves; recorded in run.json")
    ap.add_argument("--case-scopes", action="store_true",
                    help="every case carries its own `scope`, so no --environment or --package "
                         "is needed and a case without one is refused")
    ap.add_argument("--set-version", default=None,
                    help="the version the set was published under, recorded in run.json")
    ap.add_argument("--set-manifest", type=pathlib.Path, default=None,
                    help="that version's manifest file; its sha256 is recorded in run.json")
    ap.add_argument("--only", action="append", default=None, metavar="QID", help="replay only this case (repeatable)")
    slices.add_arguments(ap)
    ap.add_argument("--limit", type=int, default=None,
                    help="the first N cases only (smoke test); 0 selects none, as in an answer run")
    ap.add_argument("--timeout", type=int, default=measure_rules.SEARCH_TIMEOUT_S,
                    help="seconds per get_context call")
    ap.add_argument("--ready-stall", type=float, default=pin_rules.STALL_WINDOW_S,
                    help="seconds the index may stop embedding before the gate gives up")
    ap.add_argument("--ready-pause", type=float, default=pin_rules.PROBE_PAUSE_S)
    a = ap.parse_args(argv)
    a.mcp_headers = dict(parse_header(h) for h in a.mcp_header)
    try:
        cfg = resolve(a)
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return 3
    return replay(a, cfg)


if __name__ == "__main__":
    sys.exit(main())
