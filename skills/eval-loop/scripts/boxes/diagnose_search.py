"""Diagnose, search instrument: a Scorecard and its Measurement in, Findings out. Stdlib only.

No model and no call: everything a Finding says is read from the Scorecard
(each item's status, its needs and each target's outcome), from the stored
Measurement (what each search returned, in order), and from the fields Pin
stored for the Scorecard's Subject (the served model's fields). It reads no
golden and edits nothing.

For each item that is `miss` or `shaky` it names each cause, in Score's
words, and groups the items that share a needed field and a cause into one
Finding. The needs are those of the route search came closest to (Score's
`route_search`). The code and owner are eval-diagnose's (its SKILL.md tables),
and each Finding stores its failure group (diagnose_rules.group_of):

  cause                         code           owner
  not returned                  NOT-RETURNED   model     a search of its kind was sent
  never asked                   NEVER-ASKED    (below)   the workload sends no search of its kind
  only under a sibling source   SCOPE          model     the same name came back on another source only:
                                                         the right field from the wrong source
  first hit not needed          LOW-RANK       model     it came back below a field not needed
  only on a copy that gives     SCOPE          model     it came back only on a published source built on
  another answer                                         the route's source, where the route's query gives
                                                         another value: a hazard, and a miss
  copies of a published source  REACHABLE-     model     ONE Finding per source, not per question: the
                                WRONG-ROUTE              package publishes sources built on it, and search
                                                         returned their copies of its fields

A field that came back only on a copy that gives the golden's value is found,
on a copy (Score), so it is in no question's Finding. What it shows is about
the package, and is said once: the sources built on a published source are
published too. One curate edit (an `index.malloy` that publishes only the
sources people query) moves every question on that Finding.

That Finding asks for an `index.malloy`, so it is raised only for a package
that has none. A package that already publishes through one chose what it
exports: a source it exports beside the source it is built on is no Finding.
What is true of it is still said, once, as a note (`surface_copies`): how the
one is built on the other, and how many questions found their fields there.
A copy that gives another value keeps its own per-question Finding either
way. A copy nobody could check is in no Finding: its question is not judged
(Score).

`never asked` is owned by whoever chose the searches
(diagnose_rules.never_asked_owner): `agent-skill` when they are what an
answerer sent in a run, so the agent did not ask; `dataset` when they were
authored in the set.

Per item a Finding says which searches could return the field, the first
hits each returned in its place, and the same field on another source (the
same kind and name, or the source a joined path names). Each need of an item
has one cause: a search whose first hit was not needed is a `first hit not
needed` cause only when its need came back and has no other cause (when it
never came back, `not returned` says so; when only on a sibling source,
`only under a sibling source` does). A question with nothing to find is no
search miss: it is reported by Diagnose's model reading, not here.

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

from boxes import values
from boxes.diagnose_rules import SEARCH_HAZARD_CAUSE, SEARCH_PACKAGE_CAUSE, finding_group, never_asked_owner
from boxes.golden_rules import COPY_BUILT, SURFACE_FILE

from score_retrieval import KINDS_BY_TARGET, split_entity, target_hits  # noqa: E402

INSTRUMENT = "search"
FIRST_HITS = 3
# Cause -> (eval-diagnose code, owner), in the order Findings of equal size are listed.
CAUSES = {
    "not returned": ("NOT-RETURNED", "model"),
    "never asked": ("NEVER-ASKED", "dataset"),  # the set's; diagnose_rules.never_asked_owner for a run's
    "only under a sibling source": ("SCOPE", "model"),
    "first hit not needed": ("LOW-RANK", "model"),
    SEARCH_HAZARD_CAUSE: ("SCOPE", "model"),
    SEARCH_PACKAGE_CAUSE: ("REACHABLE-WRONG-ROUTE", "model"),
}
HAZARD_CAUSE, PACKAGE_CAUSE = SEARCH_HAZARD_CAUSE, SEARCH_PACKAGE_CAUSE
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


def sent_targets(item: dict[str, Any]) -> list[dict[str, Any]]:
    return list(((item.get("request") or {}).get("search_targets")) or [])


def hits_of(target: dict[str, Any], event: dict[str, Any] | None) -> list[str]:
    """What one search returned, best first (score_retrieval.target_hits, the rule Score reads)."""
    if not event:
        return []
    return [e for e, _ in target_hits(target, event)[0]]


def search_of(target: dict[str, Any], event: dict[str, Any] | None) -> dict[str, Any]:
    return {"target_type": target.get("target_type"), "search_text": target.get("search_text"),
            "first_hits": hits_of(target, event)[:FIRST_HITS]}


def searches_for(need: str, item: dict[str, Any]) -> list[dict[str, Any]]:
    """Every search the item sent that could return the need's kind of field."""
    kinds = {split_entity(m)[0] for m in members(need)}
    return [search_of(t, item.get("event")) for t in sent_targets(item)
            if KINDS_BY_TARGET.get(str(t.get("target_type") or "").lower(), set()) & kinds]


def sibling_field(need_id: str, other: str) -> bool:
    """The same kind and name on another source, or the field a joined path names
    (`order_items:customers.customer_id` is `customers:customer_id`)."""
    nk, _, nn = split_entity(need_id)
    ok, osrc, on = split_entity(other)
    return other != need_id and nk == ok and (nn == on or nn == f"{osrc}.{on}")


def siblings(need: str, event: dict[str, Any] | None) -> list[str]:
    """Fields the item's searches returned that are the needed field on another source."""
    returned = ((event or {}).get("rankedSummary") or {}).get("entityIds") or []
    return [r for r in returned if r not in members(need) and any(sibling_field(m, r) for m in members(need))]


def model_facts(need: str, m: values.Measurement, fields: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """What the record can tell about a field: `published` from the whole
    Measurement (only yes can be known), its description and its value index
    from the fields Pin stored."""
    ids = {x for x in members(need) if ":" in x}
    if not ids:
        return {}
    seen = [it["qid"] for it in m.items
            if ids & set((((it.get("event") or {}).get("rankedSummary")) or {}).get("entityIds") or [])]
    docs = [it["qid"] for it in m.items
            if {split_entity(x)[2] for x in ids}
            & set((((it.get("event") or {}).get("rankedSummary")) or {}).get("docTokens") or [])]
    return {
        "published": (f"yes: search returned it for {', '.join(seen[:3])}" + (f" and {len(seen) - 3} more"
                                                                             if len(seen) > 3 else ""))
        if seen else "unknown: no search in this measurement returned it, so the record cannot say",
        "description": described(sorted(ids), fields),
        "named_in_a_source_description": (f"yes, in a source returned for {', '.join(docs[:3])}" if docs
                                          else "not in any source returned in this measurement"),
        "value_index": indexed(sorted(ids), fields),
    }


def causes(verdict: dict[str, Any], item: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    """(cause, need, evidence) for each thing wrong with one item."""
    out = []
    event = item.get("event")
    for n in verdict.get("need_rows") or []:
        if n.get("found") is not False:
            continue
        hazard = (verdict.get("hazards") or {}).get(n["need"])
        if hazard:
            # It came back, on a copy of its source where the same query gives another value.
            out.append((HAZARD_CAUSE, n["need"], {"searches": searches_for(n["need"], item),
                                                  "siblings": [hazard["copy"]], "copy_state": hazard.get("state") or ""}))
            continue
        if n.get("miss_reason") == "never_asked":
            cause = "never asked"
        elif siblings(n["need"], event):
            cause = "only under a sibling source"
        else:
            cause = "not returned"
        out.append((cause, n["need"], {"searches": searches_for(n["need"], item),
                                       "siblings": siblings(n["need"], event)}))
    sent = sent_targets(item)
    # One cause per need: a need that already has one above is not named again.
    named = {m for _, need, _ in out for m in members(need)}
    for t in verdict.get("targets") or []:
        target = sent[t["index"] - 1] if 0 < t["index"] <= len(sent) else t
        # A search that put a field not needed first. When its need never came back at all,
        # "not returned" already says so, and this would only repeat it.
        missed = set(verdict.get("missed_needs") or [])
        need = ", ".join(t.get("found") or t.get("missing") or [])
        if t.get("best_pick_ok") is False and not (set(t.get("missing") or []) & missed and not t.get("found")) \
                and not (set(t.get("found") or t.get("missing") or []) & named):
            out.append(("first hit not needed", need,
                        {"searches": [search_of(target, event)], "siblings": siblings(need, event) if need else []}))
    return out


def package_words(source: str, copies: list[str], questions: int) -> str:
    """The package Finding in one sentence, for R show and the app."""
    return (f"these published sources are built on {source} and return copies of its fields in search: "
            f"{', '.join(copies)}; {questions} question{chr(39) + 's' if questions == 1 else 's' + chr(39)} fields "
            f"came back only as copies")


def through_surface(verdict: dict[str, Any]) -> bool:
    """Whether the copies Score read for one item were asked through the package's published surface
    (golden_rules.SURFACE_FILE): the package has an `index.malloy`, so what it publishes is its choice."""
    return any(f.get("model_path") == SURFACE_FILE for f in (verdict.get("route") or {}).get("copy_facts") or [])


def surface_copies(sc: values.Scorecard) -> list[dict[str, Any]]:
    """What is true of a package that publishes, through its `index.malloy`, a source built on another
    source it publishes: one entry per pair, with how the one is built on the other and the questions
    whose fields came back only there (`found`: the same query gives the golden's value; `hazard`: it
    gives another). No Finding: the file is there, so nothing asks for one."""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for v in sc.items:
        if not through_surface(v):
            continue
        facts = {f["source"]: f for f in (v.get("route") or {}).get("copy_facts") or []}
        pairs = [(n, c, "found") for n, c in (v.get("on_copy") or {}).items()] \
            + [(n, h["copy"], "hazard") for n, h in (v.get("hazards") or {}).items()]
        for need, copy, kind in pairs:
            src, on = split_entity(need)[1], split_entity(copy)[1]
            g = out.setdefault((src, on), {"built_on": src, "source": on, "built": (facts.get(on) or {}).get("built") or "",
                                           "surface": SURFACE_FILE, "found": [], "hazard": []})
            if v["qid"] not in g[kind]:
                g[kind].append(v["qid"])
    return [out[k] for k in sorted(out)]


def surface_copy_words(g: dict[str, Any], found: int, hazard: int) -> str:
    """One surface_copies entry in a sentence, with the counts the caller chose to show (R show counts
    working questions only)."""
    return (f"{g['surface']} publishes {g['source']} and the source it is built on, {g['built_on']}"
            + (f" ({COPY_BUILT[g['built']]})" if g["built"] in COPY_BUILT else "")
            + f". Search returned a needed field only on {g['source']} for {found + hazard} question(s): on "
              f"{found} the same query gives the golden's value there, which counts as found on a copy; on "
              f"{hazard} it gives another value"
            + (", and each of those has its own finding" if hazard else "")
            + f". No finding asks for an index.malloy: the package has one. If people should not query "
              f"{g['source']}, a curate edit takes it out of that file's export")


def package_findings(sc: values.Scorecard, m: values.Measurement, at: str = "") -> list[values.Finding]:
    """One Finding per source the package publishes copies of (PACKAGE_CAUSE): the questions a need of
    which came back only on a copy of it, whether the copy gives the golden's value (found on a copy)
    or another (a hazard). Read from the verdicts Score wrote (`on_copy`, `hazards`, and the copies of
    the route it read). None when no question's fields came back on a copy, and none for a package
    that publishes through an `index.malloy` (through_surface): the Finding's fix is to add that file."""
    by_source: dict[str, dict[str, Any]] = {}
    by_qid = {it["qid"]: it for it in m.items}
    for v in sc.items:
        if through_surface(v):
            continue
        via, hazards = v.get("on_copy") or {}, v.get("hazards") or {}
        for need, copy in [*via.items(), *((n, h["copy"]) for n, h in hazards.items())]:
            src = split_entity(need)[1]
            g = by_source.setdefault(src, {"copies": [], "returned": [], "items": {}})
            g["copies"] += [c for c in (v.get("route") or {}).get("copies") or [] if c not in g["copies"]]
            if split_entity(copy)[1] not in g["returned"]:
                g["returned"].append(split_entity(copy)[1])
            it = g["items"].setdefault(v["qid"], {"qid": v["qid"], "status": v["status"], "siblings": [],
                                                  "searches": [search_of(t, (by_qid.get(v["qid"]) or {}).get("event"))
                                                               for t in sent_targets(by_qid.get(v["qid"]) or {})],
                                                  "on_copy": {}, "hazards": {}})
            it["siblings"].append(copy)
            it["hazards" if need in hazards else "on_copy"][need] = copy
    out = []
    for src in sorted(by_source, key=lambda s: (-len(by_source[s]["items"]), s)):
        g = by_source[src]
        copies = sorted(set(g["copies"]) | set(g["returned"]))
        items = [g["items"][q] for q in sorted(g["items"])]
        code, owner = CAUSES[PACKAGE_CAUSE]
        out.append(values.Finding(
            instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id, need=src, cause=PACKAGE_CAUSE,
            code=code, owner=owner, items=items, at=at, failure_group=finding_group(code),
            model={"said": package_words(src, copies, len(items)), "built_on": src, "copies": ", ".join(copies),
                   "returned_in_search": ", ".join(sorted(g["returned"])),
                   "give_another_answer": ", ".join(sorted({split_entity(c)[1] for it in items
                                                            for c in it["hazards"].values()})) or "none"}))
    return out


def diagnose(sc: values.Scorecard, m: values.Measurement, at: str = "",
             fields: list[dict[str, Any]] | None = None) -> list[values.Finding]:
    """The package's Findings first (package_findings: one per source it publishes copies of), then one
    Finding per (needed field, cause), largest first. Every miss and shaky item is in at least one.
    `fields` are the served model's fields Pin stored for the Subject (Store.subject_fields), or None."""
    if sc.instrument != INSTRUMENT or m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this Diagnose is for the {INSTRUMENT} instrument, got a {sc.instrument} "
                         f"scorecard and a {m.instrument} measurement.")
    if sc.measurement_id != m.id:
        raise ValueError(f"Refused: scorecard {sc.id} scored measurement {sc.measurement_id}, not {m.id}.")
    by_qid = {it["qid"]: it for it in m.items}
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for v in sc.items:
        if v["status"] not in ("miss", "shaky"):
            continue
        item = by_qid.get(v["qid"]) or {"qid": v["qid"]}
        for cause, need, evidence in causes(v, item):
            owner = never_asked_owner(item.get("searches_from")) if cause == "never asked" else CAUSES[cause][1]
            groups.setdefault((need, cause, owner), []).append({"qid": v["qid"], "status": v["status"], **evidence})
    order = list(CAUSES)
    keys = sorted(groups, key=lambda k: (-len(groups[k]), order.index(k[1]), k[0], k[2]))
    return package_findings(sc, m, at) + [
        values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id,
                       need=need or NO_FIELD, cause=cause, code=CAUSES[cause][0], owner=owner,
                       items=groups[(need, cause, owner)], model=model_facts(need, m, fields), at=at,
                       failure_group=finding_group(CAUSES[cause][0]))
        for need, cause, owner in keys]


def lines(f: values.Finding, hidden: frozenset[str] | set[str] = frozenset()) -> list[str]:
    """A Finding in plain words, for box.py. A question in `hidden` (a held-out one, when the conductor
    reads this) is counted, and never named with its status, its searches or what came back."""
    head = f"{f.id}: {f.cause}: {f.need} ({len(f.items)} item(s); " \
           + (f"{f.code}, " if f.code else "") + f"owner {f.owner})"
    out = [head]
    for it in f.items:
        if it["qid"] in hidden:
            continue
        out.append(f"  {it['qid']} ({it['status']})")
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
