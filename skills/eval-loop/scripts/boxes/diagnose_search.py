"""Diagnose, search instrument: a Scorecard and its Measurement in, Findings out. Stdlib only.

No model and no call: everything a Finding says is read from the Scorecard
(each item's tries, as Score read them off the search outcome), from the
stored Measurement (what each call returned, in order), and from the fields
Pin stored for the Scorecard's Subject (the served model's fields). It reads
no golden and edits nothing.

A Finding is about a FIRST SEARCH that fell short. For each try whose first
search did not put every field of one route on one source (the try needed a
later search or a listing, or never got its fields), it names the cause of
each field the first search lacked, and groups the items that share a field
and a cause into one Finding. The fields are those of the route the try's
reading names (Score's `first_missing`).

The causes are one fixed list, diagnose_rules.SEARCH_CAUSES, and the rule
that picks one is diagnose_rules.search_cause. This file hands that rule what
the record holds for the try's first search: its targets, the server's own
trace of it (each target's candidates, with where the field ranked and what
cut it), the route, and the field's stored facts. Each cause brings its
eval-diagnose code, its owner and the kinds of edit that can act on it. A
check of a server that sends no trace says so in the cause (`no_trace`) and
reads what the calls alone show.

Each item says how the try got the field in the end (`got`): by a later
search, by a listing, or never. A listing is the sign of a search failure
worth fixing: it does not scale to a large package. It also holds the
evidence in one line (`said`) and the trace's rows about the field (`rows`).

One cause is about a stored value, not a field (diagnose_rules.SEARCH_VALUE_CAUSE):
the field came back, and the value a right answer filters it on did not. It is
read from Score's `stored_values`, on every try, found by the first search or
not (`value_causes`). A value no search looked for is no finding here.

A field that came back on a published source built on the route's source,
where the route's query gives the golden's value, is no finding: that source
is another route for the question (golden_rules, "a route on a copy of its
source"), and the try is read as found there.

Per item a Finding says which searches of the first call could return the
field, the first hits each returned in its place, and the same field on
another source (the same kind and name, or the source a joined path names).
A question with no field to search for is no search miss: it is reported by
Diagnose's model reading, not here.

Per field it says what the record can tell about the model. `published` is
known only when some search in the Measurement returned the field. Whether
the field has its own description (a `#(doc)` line) and whether its values
are indexed (`#(index)`) come from the fields Pin stored for the Subject
(check_findable.field_facts). A doc the field inherits from one it aliases,
or a column description from the database, is not among them, so "no" means
no description of its own. With no fields stored (a Subject pinned before
Pin kept them, or a server Pin could not read), both say "unknown" and why.
"""
from __future__ import annotations

from typing import Any

from boxes import diagnose_rules, measure_search, score_rules, values
from boxes.diagnose_rules import SEARCH_HAZARD_CAUSE, finding_group, sibling_field

import search_rows  # noqa: E402
from score_retrieval import KINDS_BY_TARGET, split_entity, target_hits  # noqa: E402

INSTRUMENT = "search"
FIRST_HITS = 3
# Cause -> (eval-diagnose code, owner), in the order Findings of equal size are listed: the list's own
# (diagnose_rules.SEARCH_CAUSES). The owner of a field no search asked for is search_owner's.
CAUSES = {name: (c["code"], c["owner"]) for name, c in diagnose_rules.SEARCH_CAUSES.items()}
HAZARD_CAUSE = SEARCH_HAZARD_CAUSE
# The search outcomes a Finding is raised for: the first search fell short.
FELL_SHORT = tuple(k for k in score_rules.SEARCH_OUTCOMES if k != "first_search")
# How a try got a field its first search lacked, by its search outcome.
GOT_WORDS = {"later_search": "a later search returned it", "listing": "only a listing returned it",
             "never": "no call returned it"}
VALUE_WORDS = "the field came back, the value did not"
NO_FIELD = "no field: the question asks for something the model lacks"
UNKNOWN_DESCRIPTION = ("unknown: Pin stored no fields for this Subject, and the Measurement keeps the ids "
                       "search returned, not each field's own description")
UNKNOWN_INDEX = "unknown: Pin stored no fields for this Subject, so the record keeps no index settings"


def field_of(entity: str, fields: list[dict[str, Any]]) -> dict[str, Any] | None:
    kind, src, name = split_entity(entity)
    return next((f for f in fields if (f["source"], f["name"], f["kind"]) == (src, name, kind)), None)


def described(ids: list[str], fields: list[dict[str, Any]] | None) -> str:
    if not fields:
        return UNKNOWN_DESCRIPTION
    words = []
    for x in ids:
        f = field_of(x, fields)
        words.append(f"{x}: " + ("not in the served model Pin read" if f is None else
                                 "yes, its own #(doc)" if f["described"] else
                                 "no #(doc) of its own (an alias's or the database's description is not "
                                 "in the record)"))
    return words[0].split(": ", 1)[1] if len(words) == 1 else "; ".join(words)


def indexed(ids: list[str], fields: list[dict[str, Any]] | None) -> str:
    if not fields:
        return UNKNOWN_INDEX
    words = []
    for x in ids:
        f = field_of(x, fields)
        words.append(f"{x}: " + ("not in the served model Pin read" if f is None else
                                 "yes, #(index)" if f["indexed"] else
                                 "no: not tagged #(index)" if f["kind"] == "dimension" else
                                 f"no: a {f['kind']} has no values to index"))
    return words[0].split(": ", 1)[1] if len(words) == 1 else "; ".join(words)


def members(need: str) -> list[str]:
    """The entity ids of a need: one id, or a group of alternatives joined by ' | '."""
    return [m.strip() for m in need.split("|") if m.strip()]


def first_search(events: list[dict[str, Any]]) -> dict[str, Any] | None:
    """A try's first ranked call (search_rows.mode), or None when it made none."""
    return next((e for e in events if e.get("tool") == "get_context" and not e.get("error")
                 and search_rows.mode(e) == score_rules.RANKED_CALL), None)


def hits_of(target: dict[str, Any], event: dict[str, Any] | None) -> list[str]:
    """What one search returned, best first (score_retrieval.target_hits, the rule Score reads)."""
    if not event:
        return []
    return [e for e, _ in target_hits(target, event)[0]]


def search_of(target: dict[str, Any], event: dict[str, Any] | None) -> dict[str, Any]:
    return {"target_type": target.get("target_type"), "search_text": target.get("search_text"),
            "first_hits": hits_of(target, event)[:FIRST_HITS]}


def searches_for(need: str, event: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Every search of one call that could return the need's kind of field."""
    kinds = {split_entity(m)[0] for m in members(need)}
    return [search_of(t, event) for t in search_rows.targets_of(event or {})
            if KINDS_BY_TARGET.get(str(t.get("target_type") or "").lower(), set()) & kinds
            or kinds == {"field"}]


def siblings(need: str, event: dict[str, Any] | None) -> list[str]:
    """Fields one call returned that are the needed field on another source."""
    returned = ((event or {}).get("rankedSummary") or {}).get("entityIds") or []
    return [r for r in returned if r not in members(need) and any(sibling_field(m, r) for m in members(need))]


def model_facts(need: str, m: values.Measurement, fields: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """What the record can tell about a field: `published` from the whole
    Measurement (only yes can be known), its description and its value index
    from the fields Pin stored."""
    ids = {x for x in members(need) if ":" in x}
    if not ids:
        return {}

    def came(it: dict[str, Any], key: str) -> set[str]:
        return {x for e in measure_search.events_of(it) for x in ((e.get("rankedSummary") or {}).get(key) or [])}
    seen = [it["qid"] for it in m.items if ids & came(it, "entityIds")]
    docs = [it["qid"] for it in m.items if {split_entity(x)[2] for x in ids} & came(it, "docTokens")]
    return {
        "published": (f"yes: search returned it for {', '.join(seen[:3])}" + (f" and {len(seen) - 3} more"
                                                                             if len(seen) > 3 else ""))
        if seen else "unknown: no search in this measurement returned it, so the record cannot say",
        "description": described(sorted(ids), fields),
        "named_in_a_source_description": (f"yes, in a source returned for {', '.join(docs[:3])}" if docs
                                          else "not in any source returned in this measurement"),
        "value_index": indexed(sorted(ids), fields),
    }


def first_targets(first: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The targets of a try's first search as the cause rule reads them: each {"index", "type", "text",
    "kinds"}. The trace's own, when the call holds one (the server numbers them); else the call's, in order."""
    def kinds(t: str | None) -> list[str]:
        return sorted(KINDS_BY_TARGET.get(str(t or "").lower(), set()))
    trace = (first or {}).get("trace") or {}
    if trace.get("targets"):
        return [{"index": t.get("index"), "type": t.get("type"), "text": t.get("text"), "kinds": kinds(t.get("type"))}
                for t in trace["targets"]]
    return [{"index": n, "type": t.get("target_type"), "text": t.get("search_text"), "kinds": kinds(t.get("target_type"))}
            for n, t in enumerate(search_rows.targets_of(first or {}))]


def first_candidates(first: dict[str, Any] | None) -> list[dict[str, Any]] | None:
    """The trace's rows of a try's first search, each with its target's index; None when the call holds
    no trace."""
    trace = (first or {}).get("trace")
    if not trace or not trace.get("targets"):
        return None
    return [{**c, "target_index": t.get("index")} for t in trace["targets"] for c in t.get("candidates") or []]


def route_of(reading: dict[str, Any], routes: dict[str, Any] | None) -> dict[str, Any] | None:
    """The route a try's reading names, from the question's item of the Routes value; None with none."""
    at, have = reading.get("route"), (routes or {}).get("routes") or []
    return have[at] if isinstance(at, int) and 0 <= at < len(have) else None


def causes(reading: dict[str, Any], events: list[dict[str, Any]], routes: dict[str, Any] | None = None,
           fields: list[dict[str, Any]] | None = None) -> list[tuple[str, str, dict[str, Any]]]:
    """(cause, need, evidence) for each field the first search of one try
    did not put on the route's source (diagnose_rules.search_cause).
    `reading` is the try's (Score's); `events` the calls it was read from;
    `routes` the question's item of the Routes value; `fields` the served
    model's stored fields."""
    first = first_search(events)
    targets, rows = first_targets(first), first_candidates(first)
    route = route_of(reading, routes)
    trace = (first or {}).get("trace") or {}
    picking = trace.get("picking") or ""
    returned = ((first or {}).get("rankedSummary") or {}).get("entityIds") or []
    # The sentences of each field's doc the index does not hold, when the server's trace reports what it
    # indexed (measure_rules.trace_of, `not_indexed`); else the skill's own reading of the stored doc.
    reported = trace.get("not_indexed")
    out = []
    for need in reading.get("first_missing") or []:
        # A group of alternatives is read by its first member that names a field.
        one = next((m for m in members(need) if ":" in m), need)
        fact = field_of(one, fields or []) or {}
        sentences = next((v for k, v in (reported or {}).items() if score_rules.same_field(one, k)), "") \
            if reported is not None else str(fact.get("rule_sentences") or "")
        got = diagnose_rules.search_cause(
            one, targets=targets, candidates=rows, route=route, picking=picking,
            rule_sentences=sentences, index_reported=reported is not None,
            hazard=(reading.get("hazards") or {}).get(need) or "", returned=returned, searched=first is not None,
            warnings=(first or {}).get("warnings") or [])
        out.append((got["cause"], need, {
            "searches": searches_for(need, first), "siblings": got["siblings"] or siblings(need, first),
            "got": GOT_WORDS[reading["search_outcome"]], "run": reading.get("run") or "",
            "fell_short": reading.get("fell_short"), "said": got["said"], "rows": got["rows"],
            **{k: got[k] for k in ("with", "target", "test", "sentences", "warnings") if got[k]}}))
    return out


def value_causes(reading: dict[str, Any], events: list[dict[str, Any]]) -> list[tuple[str, str, dict[str, Any]]]:
    """(cause, field, evidence) for each field of one try that came back without a stored value the route
    filters it on (Score's `stored_values`, state `missed`). None when the count is not known."""
    read = reading.get("stored_values") or {}
    calls = [e for e in events if e.get("tool") == "get_context" and not e.get("error")]
    missed: dict[str, list[dict[str, Any]]] = {}
    for v in read.get("values") or [] if not read.get("unknown") else []:
        if v["state"] == "missed":
            missed.setdefault(v["field"], []).append(v)
    out = []
    for field, vs in missed.items():
        v = vs[0]
        came = "; ".join(f"\"{example}\" matched '{value}'" for value, example in v["got"][:FIRST_HITS])
        out.append((diagnose_rules.SEARCH_VALUE_CAUSE, field, {
            "searches": searches_for(field, calls[v["call"]] if v["call"] < len(calls) else None), "siblings": [],
            "got": VALUE_WORDS, "run": reading.get("run") or "", "fell_short": None, "rows": [],
            "said": f"the route filters it on {', '.join(repr(x['value']) for x in vs)}; the search looked for "
                    + (", ".join(f'"{x}"' for x in v["looked_for"]) or "a value") + ", and "
                    + (came or "no stored value came back")
                    + ("; the server said it did not check this field's values" if v["not_checked"] else "")}))
    return out


def diagnose(sc: values.Scorecard, m: values.Measurement, at: str = "",
             fields: list[dict[str, Any]] | None = None, routes: values.Routes | None = None) -> list[values.Finding]:
    """One Finding per (field the first search lacked, cause), largest first, and one per field that came
    back without the stored value a right answer filters it on (`value_causes`).
    Every item with a try whose first search fell short is in at least one.
    An item is named once on a Finding, by its worst try that shows the
    cause. `fields` are the served model's fields Pin stored for the Subject
    (Store.subject_fields), or None; `routes` the Routes value the Scorecard
    read, or None: without it no cause is read from a route's query or state."""
    if sc.instrument != INSTRUMENT or m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this Diagnose is for the {INSTRUMENT} instrument, got a {sc.instrument} "
                         f"scorecard and a {m.instrument} measurement.")
    if sc.measurement_id != m.id:
        raise ValueError(f"Refused: scorecard {sc.id} scored measurement {sc.measurement_id}, not {m.id}.")
    by_qid = {it["qid"]: it for it in m.items}
    by_route = {x["qid"]: x for x in (routes.items if routes else [])}
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for v in sc.items:
        item = by_qid.get(v["qid"]) or {"qid": v["qid"]}
        tried = measure_search.tries(item)
        # The worst try first, so the item is named with its worst search outcome.
        order = sorted(enumerate(v.get("tries") or []),
                       key=lambda nt: -score_rules.SEARCH_OUTCOMES.index(nt[1]["search_outcome"])
                       if nt[1]["search_outcome"] in score_rules.SEARCH_OUTCOMES else 1)
        for n, t in order:
            events = (tried[n].get("calls") or []) if n < len(tried) else []
            fell = causes(t, events, by_route.get(v["qid"]), fields) if t["search_outcome"] in FELL_SHORT else []
            for cause, need, evidence in [*fell, *value_causes(t, events)]:
                owner = diagnose_rules.search_owner(cause, item.get("searches_from"), evidence.get("with") or "")
                named = groups.setdefault((need, cause, owner), [])
                if all(i["qid"] != v["qid"] for i in named):
                    named.append({"qid": v["qid"], "status": t["search_outcome"], **evidence})
    order = list(CAUSES)
    keys = sorted(groups, key=lambda k: (-len(groups[k]), order.index(k[1]), k[0], k[2]))
    return [values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id,
                           need=need or NO_FIELD, cause=cause, code=CAUSES[cause][0], owner=owner,
                           items=groups[(need, cause, owner)], model=model_facts(need, m, fields), at=at,
                           failure_group=finding_group(CAUSES[cause][0]))
            for need, cause, owner in keys]


def lines(f: values.Finding, hidden: frozenset[str] | set[str] = frozenset()) -> list[str]:
    """A Finding in plain words, for box.py. A question in `hidden` (a held-out one, when the conductor
    reads this) is counted, and never named with its status, its searches or what came back."""
    words = (diagnose_rules.SEARCH_CAUSES.get(f.cause) or {}).get("words")
    head = f"{f.id}: {f.cause}" + (f" ({words})" if words else "") + f": {f.need} ({len(f.items)} item(s); " \
           + (f"{f.code}, " if f.code else "") + f"owner {f.owner})"
    out = [head]
    for it in f.items:
        if it["qid"] in hidden:
            continue
        label = (score_rules.SEARCH_OUTCOME_WORDS.get(it["status"]) or {}).get("label") or it["status"]
        out.append(f"  {it['qid']} ({label}" + (f": {it['got']}" if it.get("got") else "") + ")")
        if it.get("said"):
            out.append(f"    {it['said']}")
        for s in it["searches"]:
            out.append(f"    {s['target_type']} \"{s['search_text']}\": first hits "
                       + (", ".join(s["first_hits"]) or "nothing"))
        if it["siblings"]:
            out.append(f"    on another source: {', '.join(it['siblings'])}")
    held = sum(1 for it in f.items if it["qid"] in hidden)
    if held:
        out.append(f"  and {held} held-out question(s), not shown")
    for k, v in f.model.items():
        # What the record knows of the field may name the questions a search returned it for.
        said = str(v)
        for q in sorted(hidden, key=len, reverse=True):
            said = said.replace(q, "a held-out question")
        out.append(f"  {k.replace('_', ' ')}: {said}")
    return out
