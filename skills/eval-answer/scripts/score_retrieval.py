#!/usr/bin/env python3
"""Score retrieval per case and attribute the failure. Stdlib only.

  python score_retrieval.py --events events.jsonl --cases cases.jsonl [--json]

An engine-side retrieval skill, which does not ship here, measures the ENGINE:
fixed search terms replayed and judged, answerer-independent, for A/B-ing a
retrieval change.

This is the customer's question. For a case with a known answer, did the agent RECEIVE
the entities the answer needs? It is mechanical, exact, and per-case, and it is
what makes a wrong answer attributable:

  recall 1.0 and the answer is wrong -> retrieval delivered everything, so no
  embedding or ranking work will fix it. Whether the agent misused what it had
  or the docs never said how to use it is eval-diagnose's call, sufficiency
  first, so the row reads "delivered, wrong" and names no owner.

  recall below 1.0 -> the agent never had the entity. Coverage then says whose
  problem that is: `covered` means the entity was there and search missed it,
  which from the customer's side is a documentation finding -- the retrieval
  algorithm is fixed, semantic search over doc strings, so an entity that exists
  and does not come back is one whose docs do not say what people ask
  (eval-diagnose NOT-RETURNED, owner model). `derivable` or `absent` means there
  was nothing to surface. (An earlier version of this text said "no
  query-writing skill would have saved it"; that was false whenever the set
  named one route and the model offered another, which is what `requiredAnyOf`
  below exists to express.) No label at all means nobody has measured it, and
  the row says so instead of asserting a model gap.

Those look identical in an answer score and have different owners. Components
and owners match eval-diagnose's taxonomy so the output drops into `issue` events
without translation; a label that named the engine ("retrieval ranking") did
not, and was corrected.

INPUTS

`--cases` supplies `expectedEntities` per qid:

  {"qid": "...", "coverage": "covered|derivable|absent",
   "expectedEntities": {"required": ["measure:order_items:total_sales"],
                        "requiredAnyOf": [["measure:a:x", "measure:b:y"]],
                        "acceptable": [...]}}

`required` lists entities the answer cannot be produced without. `requiredAnyOf`
lists GROUPS, each satisfied by any one member: the case can be answered through
either route, and naming only one would score the other as a retrieval miss --
which then steers the fix to the docs for an entity whose docs were never the
problem. Every `required` entity is a group of one.

WHAT COUNTS AS DELIVERED

Score's one rule, `score_rules.delivered` (eval-loop scripts/boxes/): an entity
reached the answerer under its exact id (`exact`); under a sibling source with
the same kind and name (`alias`); or by name in a returned source's own
documentation (`in_docs`). Only `missing` is a retrieval miss. `recall_exact`
counts `exact` only and is the headline; `recall` credits all three and is
shown beside it. `delivery` on the row records the route per entity.

`--events` is the run ledger. Read here: `tool_call` (for
`rankedSummary.entityIds`), `attempt` (for `submitted`), and `score` (for
`verdict`). Everything else is ignored.

`--coverage` is optional: a `check_coverage.py --out` report. Its per-case
verdict is a measurement against this build and beats the case's authored
`coverage` label; `coverage_source` on each row says which one attribution
used, and `none` means neither existed and nobody gets charged.

WHAT COUNTS

Recall is over `required`. Precision counts anything outside `acceptable` as
noise, so a defensible alternate reading is not punished -- a model offering two
honest readings of "revenue" should surface both, and choosing between them is a
construction decision.

Entities are pooled across every `get_context` call in the attempt, because the
agent gets to see all of them. A case that needed three calls to find everything
has recall 1.0 and a call count worth looking at separately.

`coverage: absent` cases are excluded from both metrics rather than scored as
all-noise. Retrieval cannot fail when there is nothing to find, and the proxy
entities such a case attracts are expected rather than wrong.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import pathlib
import sys
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-loop" / "scripts"))
from boxes import score_rules  # noqa: E402

# eval-diagnose's taxonomy. Kept as literals so a rename there fails loudly here
# rather than silently mislabelling every issue this script emits. The third
# element is the human label -- "owner" reads like a person, and the value people
# actually want from this column is where to go and fix it.
# Delivered everything and still wrong. eval-diagnose attributes construction
# "only after sufficiency": first establish that the docs said enough to use the
# entity correctly. WRONG-PICK is the model's if the docs did not distinguish the
# candidates, SCOPE is the model's if the rule was undocumented, RULE_UNWRITTEN
# is the model's ("write the rule down"). So this row names no owner. An earlier
# version charged every such case to the agent, which is how a documentation gap
# gets filed as a skills bug and never fixed. An owner nobody can name is the
# empty owner, as a flip's is: the one list of owners is diagnose_rules.OWNERS.
DELIVERED = ("construction", "", "delivered, wrong")
# Covered, asked for by the right KIND of search, and it still did not come
# back. Two live causes, and this run cannot separate them: the docs do not
# describe the entity the way the question phrases it, or the search vocabulary
# was off. They have different owners, so the label names the OUTCOME and
# leaves the owner empty; eval-diagnose separates them (NOT-RETURNED and
# LOW-RANK are the model's, QUESTION-VOCAB and VAGUE the agent's, and its
# RETRIEVAL code needs a rare-token proof that is never assigned mechanically
# here). Two earlier labels are both wrong and are worth naming because each
# looks reasonable: "retrieval ranking" names the engine, which from the
# customer's side is fixed and not the thing anyone can edit; `documentation`
# asserts one of the two causes outright, and was contradicted on the first
# real run.
NOT_RETURNED = ("get_context", "", "not retrieved")
# Never issued a search for that kind of entity at all. eval-diagnose's
# NEVER-ASKED / WRONG-TYPE-OR-SCOPE, owner agent-skill. Mechanical and certain:
# a measure cannot be returned by a search that asked only for dimensions.
NEVER_ASKED = ("get_context/agent-call", "agent-skill", "never asked")
MODEL = ("get_context/model", "model", "model coverage")
# A case whose coverage is `absent` should have been declined. Answering it is
# the answerer's, and documentation cannot help when there is nothing to
# document; its own label because the fix is refusal behaviour, not query-writing.
REFUSAL = ("construction", "agent-skill", "refusal behaviour")
UNATTRIBUTED = ("", "", "")
# Coverage values that were MEASURED and found nothing to surface, and the
# measured `covered`: score_rules' (score_rules.miss_cause reads them).
MEASURED_GAPS = score_rules.MEASURED_GAPS
MEASURED_OK = "MODELLED"
# A failure that is retrieval's or the model's, and nothing measured which. Its
# own bucket, because the alternative was worse: with no authored `coverage`
# label the case fell through to MODEL with the words "coverage is unknown, so
# the entity does not exist" -- a model gap asserted on no evidence, on exactly
# the sets that arrive as bare questions with no labels. `unknown` as the
# conservative reading is eval-diagnose's own convention for `sufficiency`; its
# owner is the empty one: not a new owner, the absence of one.
UNMEASURED = ("get_context", "", "coverage not measured")
# A case whose coverage was measured as fine and which names no required
# entities, so retrieval was never measured for it. Its own label because both
# neighbours assert something this row has no evidence for: REFUSAL says the
# question was unanswerable, DELIVERED says every required entity arrived. It
# used to take REFUSAL, which blamed the answerer for "not declining" a
# perfectly answerable question purely because `expectedEntities` was left out
# -- and case-format.md says to leave it out, so that was the ordinary case.
# The empty owner on purpose: LEVER_BY_OWNER yields no lever for it, which is
# the point. Nothing here knows whose fix this is.
NO_ENTITIES = ("undecided", "", "retrieval not measured")



def read_jsonl(path: str) -> list[dict[str, Any]]:
    out = []
    with open(path) as fh:
        for n, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError as e:
                raise SystemExit(f"{path}:{n}: {e}")
    return out


def attempt_key(e: dict[str, Any]) -> tuple:
    """Identify an attempt. `sample` is required-but-nullable in the schema."""
    return (e.get("qid"), e.get("sample"), e.get("phase"))


# Which entity KINDS each search target type can return. Mirrors
# `KINDS_BY_FIND_TARGET` in the server's retrieval/search/find.ts, and
# `test_kinds_by_target_matches_the_server` pins it against that file, because
# this module stays stdlib-only and cannot import TypeScript. That map, not the
# one in get_context_request.ts, is what a default server answers with: value
# search is on by default (retrieval/defaults.ts), and it answers a value
# target with the dimension that holds the value. Getting this wrong in either
# direction misattributes a miss: too narrow and the agent is blamed for not
# asking when it did, too wide and a real never-asked reads as a retrieval
# failure.
#
# `target_type` is a HARD FILTER on the server, which is what makes a miss of
# this shape mechanical rather than a judgement: no amount of documentation can
# deliver a measure to a search that asked only for dimensions.
KINDS_BY_TARGET = {
    "source": {"source"},
    "dimension": {"dimension"},
    "measure": {"measure"},
    # A model-level named query is a pre-built analysis, which is what the
    # published shape says a `view` target is for.
    "view": {"view", "query"},
    "query": {"query"},
    "join": {"join"},
    "dimensional_value": {"dimension"},
}


def target_hits(target: dict[str, Any], call: dict[str, Any]
                ) -> tuple[list[tuple[str, float | None]], str]:
    """The entities one search target returned in its call, best first, with
    their relevance, and the rule used. The one attribution rule every scorer
    reads, so an answer run and a replay credit a target alike.

    `server` when any hit carries `matched_targets`: a hit of a kind this
    target type can return whose attribution names this target's text, scored
    by that match. A hit with no attribution on such a response is a source
    card from a host that does not attribute cards, and goes to every target of
    its kind. `kind` otherwise (a lexical run, or a target with no text): every
    returned entity of a kind the target can return, which can only
    over-credit. Attribution names the text, not the type, so the kind filter
    keeps the same text sent as two types from sharing hits.
    """
    rs = call.get("rankedSummary") or {}
    hits = [h for h in rs.get("hits") or []
            if isinstance(h, dict) and h.get("entity_id")]
    kinds = KINDS_BY_TARGET.get(
        str(target.get("target_type") or "").lower(), set())
    text = target.get("search_text")
    of_kind = [h for h in hits if split_entity(h["entity_id"])[0] in kinds]
    out: list[tuple[str, float | None]] = []
    if text and any(isinstance(h.get("matched_targets"), list) for h in hits):
        for h in of_kind:
            mt = h.get("matched_targets")
            if mt is None:
                out.append((h["entity_id"], h.get("relevance")))
                continue
            scores = [m.get("relevance") for m in mt
                      if isinstance(m, dict) and m.get("search_text") == text]
            if scores:
                known = [x for x in scores if isinstance(x, (int, float))]
                out.append((h["entity_id"],
                            max(known) if known else h.get("relevance")))
        rule = "server"
    elif hits:
        out = [(h["entity_id"], h.get("relevance")) for h in of_kind]
        rule = "kind"
    else:
        # A run recorded before `hits` carried only the ids.
        out = [(e, None) for e in rs.get("entityIds") or []
               if e and split_entity(e)[0] in kinds]
        rule = "kind"
    out.sort(key=lambda p: -p[1] if isinstance(p[1], (int, float))
             else float("inf"))
    return out, rule


def retrieved(events: list[dict[str, Any]],
              key: tuple) -> tuple[list[str], int, set[str], set[str]]:
    """Entities pooled over the attempt's get_context calls, the call count,
    every identifier named in the returned sources' documentation, and the
    entity KINDS the agent actually searched for.

    The kinds matter: a measure cannot come back from a search that asked only
    for a source and a dimension, and that is the agent's miss rather than the
    model's. `targets` on the tool_call records what was asked, phrased
    `"measure: count of titles"`, so the distinction is mechanical.
    """
    seen: dict[str, None] = {}
    tokens: set[str] = set()
    asked: set[str] = set()
    calls = 0
    for e in events:
        if e.get("kind") != "tool_call" or e.get("tool") != "get_context":
            continue
        if attempt_key(e) != key:
            continue
        calls += 1
        rs = e.get("rankedSummary") or {}
        for eid in rs.get("entityIds") or []:
            seen.setdefault(eid, None)
        tokens.update(rs.get("docTokens") or [])
        # `target_shapes` when the run recorded it: it keeps EVERY target,
        # including one carrying no `search_text`, which `targets` drops
        # because there is no term to record. Reading only `targets` scored an
        # agent that enumerated all measures as never having asked for one.
        shapes = e.get("target_shapes")
        if shapes:
            for t in shapes:
                if isinstance(t, dict) and t.get("type"):
                    asked.add(str(t["type"]).strip().lower())
        else:
            for t in e.get("targets") or []:
                if isinstance(t, str) and ":" in t:
                    asked.add(t.split(":", 1)[0].strip().lower())
                elif isinstance(t, dict) and t.get("target_type"):
                    asked.add(str(t["target_type"]).strip().lower())
    # Expand target types to the kinds they can actually return, so a `view`
    # target counts as having asked for a model-level named query.
    reachable = set().union(*(KINDS_BY_TARGET.get(a, {a}) for a in asked)) \
        if asked else set()
    return list(seen), calls, tokens, reachable


def unmeasured_calls(events: list[dict[str, Any]], key: tuple) -> int:
    """The attempt's get_context calls that succeeded and recorded no
    `rankedSummary`: a spilled result that could not be read back, or a logged
    call whose response no log held. What they delivered is unknown, which is
    not the same as nothing. A FAILED call delivered nothing and is not one."""
    return sum(1 for e in events
               if e.get("kind") == "tool_call" and e.get("tool") == "get_context"
               and attempt_key(e) == key and e.get("rankedSummary") is None
               and not e.get("error"))


# Score's rules: the parts of an entity id, and whether search delivered one.
split_entity = score_rules.split_id
delivery = score_rules.delivered


def groups(exp: dict[str, Any]) -> list[list[str]]:
    """Required groups: each `required` entity alone, plus every `requiredAnyOf` group."""
    out = [[r] for r in (exp.get("required") or [])]
    for g in exp.get("requiredAnyOf") or []:
        if isinstance(g, list) and g:
            out.append(list(g))
    return out


def attribute(recall: float | None, coverage: str, passed: bool | None,
              missing_kinds: set[str] | None = None,
              asked_kinds: set[str] | None = None,
              unmeasured: bool = False) -> tuple:
    """Where to fix this outcome. Returns (component, owner, label, why).

    EVERY failure gets attributed. An earlier version returned nothing when
    recall was null, which silently dropped the `absent`-coverage cases: they
    counted as failures in the score table and appeared under no heading here,
    so the two never summed to the same number.
    """
    # NO short-circuit on `passed`: recall is read before the verdict is. A
    # short-circuit attributes a case that answered correctly while never
    # receiving a required entity to nobody, and `summarise()` then drops it
    # because the empty label is falsy, so no issue can ever be raised for it.
    # Measured on one run: 4 of 5 undelivered entities sat on passing cases.
    #
    # "It worked anyway" is not a reason to leave the gap. The answer being
    # right is recorded on the row (`failed`, `verdict`) and reported
    # separately, so attributing the miss does not move the pass rate.
    if passed is None:
        # needs_human or unscorable. Neither a pass nor a failure, so it must not
        # be attributed -- doing so would inflate whichever bucket it landed in.
        return (*UNATTRIBUTED, "not scored")
    if recall is None:
        # Two different shapes reach here, and they were conflated. `absent`
        # coverage means the model genuinely cannot answer, so declining is the
        # pass and answering is the answerer's fault. A case that simply names
        # no required entities is NOT that: the question may be perfectly
        # answerable, and all that is true is that retrieval went unmeasured.
        if coverage == "absent":
            if passed:
                # It declined a question the model cannot answer, which is the
                # right behaviour and the pass. Nothing to attribute.
                return (*UNATTRIBUTED, "declined an unanswerable question")
            return (*REFUSAL,
                    "the model cannot answer this and the answerer did not decline")
        if unmeasured:
            if passed:
                return (*UNATTRIBUTED,
                        "correct; a get_context response was not recorded, so "
                        "retrieval was not measured")
            return (*NO_ENTITIES,
                    "the answer was wrong and a get_context response was not "
                    "recorded, so nothing here can say whether retrieval "
                    "delivered. Diagnose the failure directly")
        if passed:
            return (*UNATTRIBUTED,
                    "correct; the case names no required entities, so retrieval "
                    "was not measured for it")
        return (*NO_ENTITIES,
                "the answer was wrong and the case names no required entities, "
                "so nothing here can say whether retrieval delivered. Add "
                "`expectedEntities.required` to measure it, or diagnose the "
                "failure directly")
    if recall >= 1.0:
        if passed:
            # Everything arrived and the answer was right. The only shape with
            # genuinely nothing to report.
            return (*UNATTRIBUTED, "delivered and correct")
        return (*DELIVERED,
                "retrieval delivered every required entity; the failure is in how "
                "it was used, or in docs that never said how to use it. Diagnose "
                "decides which, sufficiency first")
    # Below here recall is < 1.0: a required entity did not reach the answerer.
    # That is attributed whether or not the answer came out right, because an
    # answer that was right WITHOUT the entity was right by another route --
    # most often the agent rebuilding the model's own measure inline, which is
    # correct only while the measure is trivial.
    # Why, by score_rules.miss_cause: the rule search_rows' `miss_reason` reads too.
    cause = score_rules.miss_cause(coverage, missing_kinds or set(), asked_kinds or set())
    if cause == "never_asked":
        unasked = sorted((missing_kinds or set()) - (asked_kinds or set()))
        return (*NEVER_ASKED,
                f"no search asked for a "
                f"{'/'.join(unasked)} at all, so nothing of that kind could "
                f"come back (eval-diagnose NEVER-ASKED)")
    if cause == "not_returned":
        return (*NOT_RETURNED,
                "the entity exists, a search of the right kind was issued, and it "
                "did not come back. The docs may not say what this question asks, "
                "or the search wording may be off; eval-diagnose separates "
                "NOT-RETURNED from QUESTION-VOCAB. Assumes a semantic run")
    if cause == "no_coverage":
        return (*MODEL,
                f"nothing to return: coverage is {coverage}, so the entity does not exist")
    return (*UNMEASURED,
            "recall below 1.0 and coverage was never measured for this case; run "
            "check_coverage.py before calling this a model gap or a retrieval miss")


def load_coverage_report(path: str) -> dict[str, str | None]:
    """`qid -> verdict` from a `check_coverage.py --out` report.

    That report used to be written and read by nothing. This is the read. A
    case whose measurement was undecided carries None and falls back to whatever
    else the case has, and `coverage_source` on the row says which won.
    """
    with open(path) as fh:
        data = json.load(fh)
    return {r["qid"]: r.get("verdict") for r in data.get("cases_detail", [])}


def coverage_report_summary(path: str) -> dict[str, Any]:
    """What run.json records about a coverage report it consumed.

    Enough to say which measurement charged the failures: the file, the model
    version it was stamped with, the judge that decided it, and how much of the
    set it actually decided. `decided` of `cases` matters more than the
    percentage: a report that decided 4 of 49 is not a coverage number, it is a
    sample size.
    """
    with open(path) as fh:
        d = json.load(fh)
    return {"path": path, "version": d.get("version"),
            "agentModel": d.get("agentModel"),
            "decided": d.get("decided"), "cases": d.get("cases")}


def score_case(case: dict[str, Any], events: list[dict[str, Any]],
               key: tuple, verdict: str | None,
               measured: str | None = None) -> dict[str, Any]:
    # A measured verdict beats the authored label. The label is a standing hand
    # judgement about the question; the verdict is a measurement against THIS
    # build, which is the thing an attribution is about. Neither present reads
    # "unknown", which attribute() refuses to charge to anyone.
    if measured is not None:
        coverage, coverage_source = measured, "measured"
    elif case.get("coverage") is not None:
        coverage, coverage_source = case["coverage"], "authored"
    else:
        coverage, coverage_source = "unknown", "none"
    exp = case.get("expectedEntities") or {}
    req_groups = groups(exp)
    required = {e for g in req_groups for e in g}
    authored_acceptable = set(exp.get("acceptable") or [])
    acceptable = authored_acceptable | required
    got, calls, tokens, asked = retrieved(events, key)
    got_set = set(got)
    route = {e: delivery(e, got_set, tokens) for e in sorted(required)}
    delivered = {e for e, r in route.items() if r != "missing"}

    # score_rules.passed: a near match and "judges not sure" are neither, like
    # a null verdict, so neither lands in an attribution bucket it has not earned.
    passed = score_rules.passed(verdict)

    exact = {e for e, r in route.items() if r == "exact"}
    if coverage == "absent" or not req_groups:
        recall = precision = recall_exact = None
        missing: list[str] = []
        noise: list[str] = []
    else:
        satisfied = [g for g in req_groups if any(e in delivered for e in g)]
        recall = len(satisfied) / len(req_groups)
        recall_exact = sum(1 for g in req_groups if any(e in exact for e in g)) / len(req_groups)
        precision = (len(got_set & acceptable) / len(got_set)) if got_set else None
        # A missing group is written as its members joined by " | ", so a
        # two-route group reads as one unmet need rather than two.
        missing = sorted(" | ".join(g) for g in req_groups
                         if not any(e in delivered for e in g))
        noise = sorted(got_set - acceptable)

    # Only a group NO member satisfied, the same guard `missing` uses above. A
    # `requiredAnyOf` group names alternate routes to one need, so the routes
    # not taken are not missing and their kinds are not unasked-for. Collecting
    # every undelivered member instead let a satisfied group contribute a
    # phantom kind, and `attribute` read that as NEVER-ASKED: a case whose real
    # miss was a dimension the agent DID search for came back owned by
    # agent-skill, "no search asked for a join at all". That is the
    # charge-the-agent default this file exists to remove.
    # A call whose response was not recorded may have delivered what is
    # missing, so a short recall is unknown rather than short. A full one is
    # still full: more calls can only add.
    unmeasured = bool(unmeasured_calls(events, key)) and recall is not None
    if unmeasured:
        precision = None
        if recall < 1.0:
            recall, missing, noise = None, [], []
        if recall_exact < 1.0:
            recall_exact = None
    unmeasured = unmeasured and recall is None
    missing_kinds = {split_entity(e)[0] for g in req_groups
                     if not any(e in delivered for e in g) for e in g}
    component, owner, where_to_fix, why = attribute(
        recall, coverage, passed, missing_kinds, asked, unmeasured)
    return {
        "qid": case["qid"],
        "sample": key[1],
        "phase": key[2],
        "coverage": coverage,
        "coverage_source": coverage_source,
        "verdict": verdict,
        "failed": passed is False,
        # Credited (exact, alias, in_docs) and exact: exact is the headline.
        "recall": recall,
        "recall_exact": recall_exact,
        "precision": precision,
        "retrieval_unmeasured": unmeasured,
        "n_required": len(req_groups),
        # The needs search delivered, counted as `recall` counts them; None
        # wherever recall is.
        "n_found": None if recall is None else len(req_groups) - len(missing),
        "n_found_exact": None if recall_exact is None else round(recall_exact * len(req_groups)),
        "n_returned": len(got_set),
        # Precision reads everything outside `acceptable` as noise, so a set
        # that never authored one scores every legitimate extra as a miss. The
        # flag travels with the row so a reader knows which they are looking at.
        "has_acceptable": bool(authored_acceptable),
        "delivery": route,
        "n_ranked": sum(1 for r in route.values() if r in ("exact", "alias")),
        "n_get_context": calls,
        # What the agent asked for, so a reader can judge the search rather than
        # take the label's word for it -- and so a set can be surveyed for the
        # vocabulary its questions actually need.
        "asked_kinds": sorted(asked),
        "missing": missing,
        "noise": noise,
        "component": component,
        "owner": owner,
        "where_to_fix": where_to_fix,
        "why": why,
    }


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    scored = [r for r in rows if r["recall"] is not None]
    placed: dict[str, int] = {}
    for r in rows:
        if r["where_to_fix"]:
            placed[r["where_to_fix"]] = placed.get(r["where_to_fix"], 0) + 1
    failures = sum(1 for r in rows if r["failed"])
    mean = lambda xs: (sum(xs) / len(xs)) if xs else None
    return {
        "attempts": len(rows),
        "failures": failures,
        # Must equal `failures`. If it does not, some failure fell through
        # attribute() and the two tables on any report built from this disagree.
        "attributed": sum(placed.values()),
        "retrieval_scored": len(scored),
        "mean_recall": mean([r["recall"] for r in scored]),
        "mean_precision": mean([r["precision"] for r in scored
                                if r["precision"] is not None]),
        "complete_retrievals": sum(1 for r in scored if r["recall"] >= 1.0),
        # How much get_context handed back, and how much of it the answer
        # needed. Unlike precision these do not depend on `acceptable` being
        # authored, so they say something about retrieval on any set.
        "mean_returned": mean([r["n_returned"] for r in scored]),
        "mean_required": mean([r["n_required"] for r in scored]),
        "cases_with_acceptable": sum(1 for r in rows if r.get("has_acceptable")),
        "failures_by_where_to_fix": placed,
    }


def cascade(rows: list[dict[str, Any]]) -> dict[str, int]:
    """The three metrics as a funnel, because each one conditions the next.

    A case the model cannot express has no meaningful retrieval or answer result;
    a case whose entity never arrived has no meaningful answer result. Reported
    as three independent percentages those read as three unrelated problems.
    Reported as a cascade, each failure sits at the one rung that owns it, and
    the rungs sum to the row count so a reader can check the arithmetic.
    """
    c = {"total": len(rows), "not covered": 0, "unmeasured": 0,
         "no entities named": 0, "not retrieved": 0, "delivered, wrong": 0,
         "delivered, right": 0, "not scored": 0,
         # Passes that stop on an earlier rung. Without these the funnel looks
         # like it contradicts the pass rate: a run where every case matched
         # read "correct? 6 yes" because two passed despite a coverage gap and
         # incomplete retrieval, and 6 is exactly the number a reader would
         # mistake for the score.
         #
         # EVERY rung that can hold a pass carries one. The two below were
         # missing, and they are the rungs the ordinary case lands on:
         # `expectedEntities` is "almost never present" per case-format.md, so
         # a passing case with no entities named went into `no entities named`,
         # which had no counter, and vanished from the identity
         # `passes = delivered_right + the passed_* overlays`. The test that
         # pins that identity never caught it because every row it builds
         # supplies a required entity.
         "passed_not_covered": 0, "passed_not_retrieved": 0,
         "passed_unmeasured": 0, "passed_no_entities_named": 0,
         # Recall, tallied OUTSIDE the funnel. The funnel is an elif chain, so a
         # row whose coverage was never measured stops at rung 1 and never
         # reaches the recall check -- `not retrieved` is then structurally 0,
         # and a display that subtracts it from a denominator reports every
         # retrieval as a success. That is what happened: 12 cases, coverage
         # unknown, three of them at recall 0.5, printed "retrieved? 12 yes, 0
         # no". These two count every row whose recall was actually computed and
         # whose coverage is not a KNOWN gap, so the rung says what was measured
         # whether or not coverage ran.
         "recall_scored": 0, "recall_short": 0}
    for r in rows:
        cov = r["coverage"]
        passed = score_rules.passed(r["verdict"]) is True
        if cov in MEASURED_GAPS:
            c["not covered"] += 1
            c["passed_not_covered"] += passed
        elif cov not in score_rules.COVERED:
            c["unmeasured"] += 1
            c["passed_unmeasured"] += passed
        elif r.get("retrieval_unmeasured"):
            c["unmeasured"] += 1
            c["passed_unmeasured"] += passed
        elif r["recall"] is None:
            c["no entities named"] += 1
            c["passed_no_entities_named"] += passed
        elif r["recall"] < 1.0:
            c["not retrieved"] += 1
            c["passed_not_retrieved"] += passed
        elif score_rules.passed(r["verdict"]) is None:
            c["not scored"] += 1
        elif r["failed"]:
            c["delivered, wrong"] += 1
        else:
            c["delivered, right"] += 1
        if cov not in MEASURED_GAPS and r["recall"] is not None:
            c["recall_scored"] += 1
            c["recall_short"] += r["recall"] < 1.0
    return c


# The retrieval split: every scored answer in one of four groups, by whether
# search found everything the answer needed (recall 1.0) and whether the answer
# was right. It leads every quality report, before the pass rate, because the
# groups have different owners. `missed_wrong` is a retrieval or documentation
# gap the model owner can fix. `found_wrong` is the answerer's construction or
# reading of what it had. `missed_right` was right without something the golden
# names: by luck, or because the golden names more than the answer needs. The
# history model (eval-loop/scripts/history_model.py) groups an answer by the
# same codes in SQL. Unlike `cascade`, coverage does not gate it.
SPLIT = {
    "found_right": "search found everything, answer right",
    "found_wrong": "search found everything, answer wrong",
    "missed_right": "search missed something, answer right anyway",
    "missed_wrong": "search missed something, answer wrong",
}
# Not one of the four: the golden names no entity, or a get_context response was
# not recorded (recall None), so whether search found everything is unknown.
# Never counted as found.
NOT_CHECKABLE = "not_checkable"
# No verdict, or one the pass rate leaves out: outside the split altogether.
NOT_SCORED = "not_scored"


def split_code(recall: float | None, passed: bool | None) -> str:
    """Which group one answer is in. `passed` is the caller's pass-rate
    reading of the verdict (None when it is not scored), so the split adds up
    to the pass rate printed beside it."""
    if passed is None:
        return NOT_SCORED
    if recall is None:
        return NOT_CHECKABLE
    return ("found_" if recall >= 1.0 else "missed_") + ("right" if passed else "wrong")


def split_counts(rows) -> dict[str, Any]:
    """Each group's count over (recall, passed) rows, with `checked` (the
    four together), `found` (the first two) and `mean_recall`: over the
    checked answers, the share of the needed entities search delivered. A
    row may carry two more items, the needs search found and the needs the
    golden names (score_case's n_found, n_required); then `entities_found` and
    `entities_needed` pool them over the checked answers. A fifth item, the
    needs found under their exact id (n_found_exact), pools as
    `entities_found_exact`: the headline share, with the credited one beside it."""
    out: dict[str, Any] = {k: 0 for k in (*SPLIT, NOT_CHECKABLE, NOT_SCORED)}
    recalls = []
    found = needed = found_exact = 0
    counted = True
    exact_counted = True
    for row in rows:
        recall, passed = row[0], row[1]
        code = split_code(recall, passed)
        out[code] += 1
        if code in SPLIT:
            recalls.append(recall)
            if len(row) >= 4 and row[3]:
                found += row[2] or 0
                needed += row[3]
                if len(row) >= 5 and row[4] is not None:
                    found_exact += row[4]
                else:
                    exact_counted = False
            else:
                counted = False
    out["checked"] = sum(out[k] for k in SPLIT)
    out["found"] = out["found_right"] + out["found_wrong"]
    out["mean_recall"] = round(sum(recalls) / len(recalls), 4) if recalls else None
    if counted and needed:
        out["entities_found"], out["entities_needed"] = found, needed
        if exact_counted:
            out["entities_found_exact"] = found_exact
    return out


def split_line(c: dict[str, Any], noun: str = "question") -> str:
    """The split in plain words, retrieval first: the sentence a quality
    report leads with, before its pass rate. The history app's searchLine
    (words.js) says the same."""
    def n(k: int) -> str:
        return f"{k} {noun}" + ("" if k == 1 else "s")

    def were(k: int) -> str:
        return "was" if k == 1 else "were"

    def pct(x: float) -> str:
        # Half up, as the history app's pct() rounds, so the two say the same number.
        return f"{int(100 * x + 0.5)}%"
    unknown = c.get(NOT_CHECKABLE) or 0
    if not c.get("checked"):
        return ("Search was not checked: " + (
            f"for the {n(unknown)} scored, the golden names no entity or no search response was recorded."
            if unknown else "no answer was scored."))
    missed = c["missed_right"] + c["missed_wrong"]
    if c.get("entities_needed") and c.get("entities_found_exact") is not None:
        # Exact first, the headline; credited (a sibling source, or a name in
        # a description) beside it (score_rules.delivered).
        line = (f"Search found {pct(c['entities_found_exact'] / c['entities_needed'])} of the entities the "
                f"answers needed under their exact names ({c['entities_found_exact']} of "
                f"{c['entities_needed']}, over {n(c['checked'])}); {pct(c['entities_found'] / c['entities_needed'])} "
                f"counting a sibling source or a name in a description.")
    elif c.get("entities_needed"):
        line = (f"Search found {pct(c['entities_found'] / c['entities_needed'])} of the entities the "
                f"answers needed ({c['entities_found']} of {c['entities_needed']}, over {n(c['checked'])}).")
    elif c.get("mean_recall") is not None:
        # A split stored before the counts were: the mean of each answer's share.
        line = (f"Search found {pct(c['mean_recall'])} of the entities each answer needed, on average "
                f"over {n(c['checked'])}.")
    else:
        line = f"Search was checked for {n(c['checked'])}."
    line += (f" It found every one for {n(c['found'])}; {c['found_right']} of those "
             f"{were(c['found_right'])} answered right.")
    if missed:
        line += (f" For the other {missed} it missed something; "
                 f"{c['missed_right']} of those {were(c['missed_right'])} right anyway.")
    if unknown:
        line += (f" {n(unknown)} could not be checked: the golden names no entity, "
                 f"or a search response was not recorded.")
    return line


def load(events_path, cases_path) -> tuple[dict, dict]:
    """(cases by qid, attempts by key) for anything scoring a run.

    Shared so that a consumer cannot quietly disagree with this file about which
    verdict belongs to which attempt.
    """
    events = read_jsonl(events_path)
    cases = {c["qid"]: c for c in read_jsonl(cases_path)}
    verdicts = {attempt_key(e): e.get("verdict")
                for e in events if e.get("kind") == "score"}
    attempts: dict[tuple, dict] = {}
    for e in events:
        if e.get("kind") != "attempt":
            continue
        k = attempt_key(e)
        attempts[k] = {"attempt": e, "verdict": verdicts.get(k),
                       "calls": [t for t in events
                                 if t.get("kind") == "tool_call"
                                 and attempt_key(t) == k]}
    return cases, attempts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--cases", required=True)
    ap.add_argument("--json", action="store_true", help="emit rows as JSONL")
    ap.add_argument("--coverage", default=None,
                    help="a check_coverage.py --out report; its per-case verdict "
                         "beats the authored `coverage` label")
    a = ap.parse_args(argv)

    events = read_jsonl(a.events)
    cases = {c["qid"]: c for c in read_jsonl(a.cases)}
    measured = load_coverage_report(a.coverage) if a.coverage else {}

    verdicts = {attempt_key(e): e.get("verdict")
                for e in events if e.get("kind") == "score"}

    rows = []
    for e in events:
        if e.get("kind") != "attempt":
            continue
        case = cases.get(e.get("qid"))
        if case is None:
            print(f"warning: no case for qid {e.get('qid')!r}", file=sys.stderr)
            continue
        key = attempt_key(e)
        rows.append(score_case(case, events, key, verdicts.get(key),
                               measured.get(e.get("qid"))))

    rows.sort(key=lambda r: (r["qid"], str(r["sample"])))
    if a.json:
        for r in rows:
            print(json.dumps(r))
        return 0

    pct = lambda x: "  -  " if x is None else f"{100 * x:5.1f}"
    print(f"{'qid':34s} {'cov':10s} {'verdict':11s} {'rec':>5s} {'prec':>5s}  "
          f"where to fix")
    for r in rows:
        print(f"{r['qid']:34s} {r['coverage']:10s} {str(r['verdict']):11s} "
              f"{pct(r['recall'])} {pct(r['precision'])}  "
              f"{r['where_to_fix'] or '-'}")
        if r["missing"]:
            print(f"{'':34s} missing: {', '.join(r['missing'])}")

    s = summarise(rows)
    print()
    print(f"attempts {s['attempts']}, failures {s['failures']}, "
          f"retrieval scored {s['retrieval_scored']}")
    # Each mean is guarded on its own. `mean_precision` is None whenever every
    # scored attempt returned zero entities (score_case leaves precision None
    # for an empty `got_set`), which is total retrieval failure -- the run whose
    # report matters most. Testing only `mean_recall`, which is a float whenever
    # anything scored at all, let that run reach `100 * None`.
    meanpct = lambda x: "n/a" if x is None else f"{100 * x:.1f}%"
    if s["mean_recall"] is not None:
        print(f"complete retrieval {s['complete_retrievals']} of "
              f"{s['retrieval_scored']} (every required entity returned); "
              f"mean recall {meanpct(s['mean_recall'])}, "
              f"mean precision {meanpct(s['mean_precision'])}")
        if s.get("mean_precision") is not None and not s.get("cases_with_acceptable"):
            print("  ! precision is not meaningful for this set: no case authored `acceptable`, so "
                  "every entity beyond the required ones counted as noise, and a low figure is not "
                  "a finding")
    if s["failures_by_where_to_fix"]:
        print("where to fix: " + ", ".join(
            f"{k} {v}" for k, v in sorted(s["failures_by_where_to_fix"].items())))
    if s["attributed"] != s["failures"]:
        print(f"WARNING: {s['failures']} failures but {s['attributed']} "
              f"attributed; these must tie", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
