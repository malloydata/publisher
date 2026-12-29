"""Diagnose's rules, each in one place. Stdlib only.

Diagnose names a failure's cause and who owns its fix. Every script that needs
one of these rules imports it from here: diagnose.py (the agent replies and
their grouping), perf_findings.py (speed findings), flip_triage.py and `R check`
(why an answer flipped), record.py (the stored issue rows), simulate.py (why a
query missed a table) and the search instrument's Diagnose.

The cause codes are not retyped here. They are the codes in the tables of
eval-diagnose's SKILL.md, which the diagnosing agent reads, parsed by section:
the codes under `### performance` are for a speed finding, every other code is
for a quality case. One list, read from one place.
"""
from __future__ import annotations

import collections
import hashlib
import pathlib
import re
from typing import Any, Iterable

# Measure's: the figure an answer leads with, and what a result holds. Measure is the first box
# that reads an answer, so the rule lives there and is read here.
from boxes import score_rules  # Score's: how a route's query is read
from boxes.measure_rules import (KEY_FIGURE_MIN, answer_figures, answer_values, holds_figure,  # noqa: F401
                                 lead_figure)

SKILL_MD = pathlib.Path(__file__).resolve().parents[3] / "eval-diagnose" / "SKILL.md"

# ------------------------------------------------------------------ owners

# Who fixes a cause. One list for every finding, quality or speed.
#   model          the model's files: a field, a doc line, a join, a table annotation
#   package-skill  a guide the package ships in its default skill set (a file in the model repo)
#   retrieval      Publisher's search (get_context) ranked or grouped wrong
#   agent-skill    the shared answering skills, outside this repo
#   dataset        the question, its golden or its rubric
#   publisher      Publisher's query serving (a speed finding no edit here fixes)
#   platform       a tool or the agent's host failed (a transcript review's finding
#                  only: it is reported, never filed, so nothing is aimed at it)
OWNERS = ("model", "package-skill", "retrieval", "agent-skill", "dataset", "publisher", "platform")
# Who fixes a finding of each owner, in the words a person reads (the
# history app shows them, through rules.json).
OWNER_WORDS = {"model": "The model", "package-skill": "The package’s guide, in the model’s repository",
               "retrieval": "The search tool", "agent-skill": "The agent’s guidance (a skill)",
               "dataset": "A person: the question, its golden or its rubric", "publisher": "Publisher itself",
               "platform": "A tool or the agent’s host, which failed"}
# The owners a finding of each kind may carry.
OWNERS_BY_KIND = {
    "quality": ("model", "package-skill", "retrieval", "agent-skill", "dataset"),
    "performance": ("model", "publisher"),
}
KINDS = tuple(OWNERS_BY_KIND)
# The owners a transcript review may name (eval-transcript-review): a quality
# finding's, and `platform`, which REPORTED_ONLY keeps out of the findings.
REVIEW_OWNERS = (*OWNERS_BY_KIND["quality"], "platform")
REPORTED_ONLY = ("platform",)

# Who owns what Score says happened to an answer run's case
# (eval-answer/scripts/score_retrieval.py what_happened). A cause with no
# owner here ("") is one this run cannot pin on anyone: the diagnosing agent
# decides it, sufficiency first.
#   never_asked      no search of the missing kind was sent: the agent's skills
#   no_coverage      the model has no such field: the model
#   not_declined     answered a question the model cannot answer: the agent's skills
#   not_returned     a search of its kind was sent and it did not come back: the
#                    docs or the search wording, which only a diagnosis separates
#   coverage_unknown nobody measured whether the field exists
#   delivered_wrong  every field arrived and the answer was still wrong
#   no_entities      the golden names no field, so search was not measured
ANSWER_OWNER = {"never_asked": "agent-skill", "no_coverage": "model", "not_declined": "agent-skill",
                "not_returned": "", "coverage_unknown": "", "delivered_wrong": "", "no_entities": ""}


# ------------------------------------------------------------ why a first search fell short
# THE CAUSES OF A SEARCH MISS, one fixed list (SEARCH_CAUSES). A first search fell short when it did not
# put every field of one route on one source. For each field it lacked, Diagnose names one cause from what
# the record holds: the try's calls, the route, the model's stored fields, and the server's own trace of
# that search (measure_rules.trace_of), which says where the field ranked for each target and what cut
# it. A script decides it (`search_cause`), and the evidence it quotes is the trace's rows. What a script
# cannot tell is said on the cause (`judge`): an agent or a person settles that before an edit is aimed.
#
# Each cause names:
#   words         the cause in a few plain words
#   when          the evidence that proves it
#   code          eval-diagnose's code for it (the tables of its SKILL.md)
#   owner         who fixes it (OWNERS): the model, the question (`dataset`), the server (`retrieval`)
#   edits         the kinds of edit that can act on it (propose_rules.KINDS_OF_EDIT), best first; none
#                 when no edit to the model's files can
#   fix           the generic fix (malloy-modeling's reference/same-answer-every-time.md has each as a habit)
#   search_check  whether the search check can see the fix: it sends the searches the stored tries
#                 sent, so it sees a fix that changes what those searches return, and not one that
#                 changes what an agent asks for; nor one that changes only which stored values come
#                 back, which its keep rule does not read
#   judge         what the script cannot tell, "" when the evidence is whole
SEARCH_CAUSES: dict[str, dict[str, Any]] = {
    "server_cut": {
        "words": "the server picked it and left it out of the response",
        "when": "the trace says the server's model picked the field for a target (or the response's own cut "
                "is named), and the response did not hold it",
        "code": "RETRIEVAL", "owner": "retrieval", "edits": (),
        "fix": "not a model fix: report it to whoever runs the search tool, with the trace row",
        "search_check": False, "judge": ""},
    "outside_data": {
        "words": "the question asks past what the data holds, and the search never looked",
        "when": "the route only runs (the golden holds no value to compare with, because the data does not "
                "cover the period or thing asked), and no target of the first search asked for the field "
                "that shows it: a field a target asked for has the cause the trace gives",
        "code": "ASSUMED", "owner": "model", "edits": ("describe",),
        "fix": "say on the source which period and which things the data holds, so an agent looks before it "
               "answers",
        "search_check": False, "judge": ""},
    "needs_absence": {
        "words": "the answer tests for no match through a join",
        "when": "the route's query tests a joined field for null (`sites.site_id is null`), that field is "
                "the one the first search lacked, and the server did not pick it and then drop it",
        "code": "RULE_UNWRITTEN", "owner": "model", "edits": ("structure",),
        "fix": "a yes/no dimension on the source people query that says whether the match exists, so nobody "
               "writes a no-match join",
        "search_check": True, "judge": ""},
    "not_indexed": {
        "words": "the sentence that says what it is, is not in the search index",
        "when": "no model is configured on the server, the field ranked below the cut, and a sentence of its "
                "#(doc) holds a word that files it as a rule (\"only\", \"must\", \"always\", \"never\"), which "
                "such a server leaves out of the index",
        "code": "NOT-RETURNED", "owner": "model", "edits": ("describe",),
        "fix": "keep the sentence that says what the field is first, in the words people search with, and free "
               "of rule words; put the rule in a second sentence",
        "search_check": True, "judge": ""},
    "sibling_won": {
        "words": "the same field on another source was served in its place",
        "when": "a target asked for it (its words name it, or nothing on its source ranked above it), it was "
                "not served, and a field of the same name on another source was",
        "code": "SCOPE", "owner": "model", "edits": ("describe", "curate", "structure"),
        "fix": "say on each of the two which rows it counts; or publish one (index.malloy); a joined field "
               "served only under its own source takes a dimension on the source people query",
        "search_check": True,
        "judge": "a field of the same meaning under another name is not seen by the script: only the same name is"},
    "ranked_below_cut": {
        "words": "search found it and the response cut it",
        "when": "a target asked for it (its words name it, or nothing on its source ranked above it), and "
                "the response cut it: below the top hits a server with no model serves, not picked by the "
                "server's model, its source not kept, or not among the candidates the server kept for a "
                "target that names it",
        "code": "NOT-RETURNED", "owner": "model", "edits": ("describe", "index"),
        "fix": "put the words people search with in the first sentence of its #(doc); #(index) when a value "
               "names it",
        "search_check": True, "judge": ""},
    "asked_other_kind": {
        "words": "the search asked for it as another kind of field",
        "when": "the field is a dimension, no dimension target asked for it, and a measure target whose words "
                "share its name returned nothing the route reads; or the reverse",
        "code": "WRONG-TYPE-OR-SCOPE", "owner": "model", "edits": ("structure",),
        "fix": "add the field of the kind people ask for (a measure for an aggregate people name: the largest, "
               "the smallest, the average of a per-row count), and keep the other",
        "search_check": True,
        "judge": "whether the target meant this field is read from shared words, not from meaning"},
    "never_asked": {
        "words": "no search asked for it",
        "when": "no target of its kind names it or ranked it in the top ranks with nothing of its source "
                "above it. When a field of its source was served for the target it ranked best under, or the "
                "field is a dimension the route's query groups by and a measure target that holds every word of "
                "its name returned a figure the route reads beside it, it goes with that field (the finding "
                "says which)",
        "code": "NEVER-ASKED", "owner": "model", "edits": ("structure", "describe"),
        "fix": "a field that means the whole thing people name, so nobody has to know the second field (a "
               "dimension; for a figure per group, a measure that already groups by the key); or name the second "
               "field in the first sentence of the #(doc) of the field people search for",
        "search_check": True,
        "judge": "whether the two fields always go together is a judgement: the script sees only which field "
                 "the search returned in its place"},
    "no_trace": {
        "words": "it was searched for and did not come back; the check holds no trace of why",
        "when": "the server sent no trace of its ranking (an older or a hosted server), a target of the field's "
                "kind was sent, and the field did not come back on any source",
        "code": "NOT-RETURNED", "owner": "model", "edits": ("describe", "index"),
        "fix": "the words people search with in the field's #(doc), or #(index) when a value names it",
        "search_check": True, "judge": "with no trace nothing says where it ranked or what cut it"},
    "copy_gives_another_answer": {
        "words": "it came back only on a copy of its source that gives another answer",
        "when": "the field came back only on a published source built on the route's source, where the "
                "route's own query ran and gave another value",
        "code": "SCOPE", "owner": "model", "edits": ("curate", "describe"),
        "fix": "take that source out of what the package publishes (index.malloy), or say on it which rows "
               "it holds",
        "search_check": True, "judge": ""},
    "value_not_returned": {
        "words": "the field came back, and the stored value a right answer filters on did not",
        "when": "the route's query filters the field on a stored value, the field came back for a search that "
                "carried a value to look for, and no call of the try returned that stored value on it "
                "(score_rules.value_reading). It is read beside the field causes, on a try whose first search "
                "found every field too",
        "code": "FILTER-LITERAL", "owner": "model", "edits": ("index",),
        "fix": "index the readable name people say, when the model has one, beside the code. Then check that the "
               "name selects the same rows as the code, that a search by the code still works, and that a name "
               "two things share does not silently pick one",
        "search_check": False,
        "judge": "whether the words the search carried mean this value, whether the model has a readable name for "
                 "it, and whether that name means one thing: the script compares no meanings"},
}
# The cause read from the stored values, not from the fields: the search check's keep rule reads fields only.
SEARCH_VALUE_CAUSE = "value_not_returned"
# The cause of a field that came back only on a copy where the route's own query gives another value
# (score_search.hazards): read from the try's reading, not from the trace.
SEARCH_HAZARD_CAUSE = "copy_gives_another_answer"
# Who owns a field no search asked for when nothing that was served goes with it: whoever chose the
# searches (boxes/chain.searched_workload). An answerer's own searches in a run mean the agent did not ask
# (its skills); searches authored in the set mean the set is missing one (dataset).
NEVER_ASKED_OWNER = {"run": "agent-skill", "set": "dataset"}
# The owners whose findings an edit to the model's repository can close (propose_rules.ACTIONABLE_OWNERS
# is the same list, kept there for Propose; a test holds the two equal).
_MODEL_OWNERS = ("model", "package-skill")
# How far down a target's candidates a field still counts as in its top ranks: the first ten of the
# thirty the server keeps for a target. Chosen by judgement.
SEARCH_TOP_RANKS = 10
# Why a picked field is missing from the response (measure_rules.CUT_WORDS). The server keeps every field a
# call picked, so a pick the response does not hold is only ever said to be left out.
RESPONSE_CUTS = ("left_out",)
# Why a candidate was not served, in a few words (measure_rules.CUT_WORDS says each in full).
SEARCH_CUT_SAID = {"top_hits": "below the top hits a server with no model serves",
                   "not_picked": "not picked by the server's model",
                   "source_not_kept": "its source was not kept",
                   "not_offered": "its source did not offer it for this target",
                   "left_out": "picked, and the response did not hold it"}
# A response's `warnings` are text to quote beside a cause, never what decides one: their wording is not a
# contract. The ones quoted are those that hold the words of a target of the field's kind.
WARNING_QUOTED_CHARS = 300
_WORD = re.compile(r"[a-z0-9]+")
# The words of a key's name that say it is a key, not what it is the key of.
_KEY_WORDS = frozenset(("id", "key"))
_SMALL_WORDS = frozenset("a an and at by for in is of on or per the to with".split())


def never_asked_owner(searches_from: str | None, goes_with: str = "") -> str:
    """The owner of a field no search asked for. The model's when a served field goes with it (`goes_with`):
    a dimension that means the whole thing fixes it. Else whoever chose the searches: the agent's skills
    for a run's, the set for its own; a workload that does not say is the set's."""
    return "model" if goes_with else NEVER_ASKED_OWNER.get(searches_from or "set", "dataset")


def search_words(text: str | None) -> set[str]:
    """The words of a search text or a field's name, as the cause rules compare them: lower case, small
    words left out, and a plural or a past ending taken off ("birds counted" and `bird_count` share both
    words)."""
    out = set()
    for w in _WORD.findall(str(text or "").lower().replace("_", " ")):
        if w in _SMALL_WORDS:
            continue
        for end in ("ed", "es", "s"):
            # A two-letter word keeps its plural ("ids" is "id"); a longer ending needs three letters left.
            if len(w) > len(end) + (1 if end == "s" else 2) and w.endswith(end) and not w.endswith("ss"):
                w = w[:-len(end)]
                break
        out.add(w)
    return out


def _leaf(need: str) -> tuple[str, str, str]:
    """(kind, source, the field's own name: the last part of its path) of an entity id."""
    parts = str(need or "").split(":")
    kind, src, path = (parts[0], parts[1], ":".join(parts[2:])) if len(parts) >= 3 else ("", "", parts[-1])
    return kind, src, path.rsplit(".", 1)[-1]


def names_field(text: str | None, need: str) -> bool:
    """Do a target's words name a field: every word of the field's own name is among them."""
    name = search_words(_leaf(need)[2])
    return bool(name) and name <= search_words(text)


def sibling_field(need: str, other: str) -> bool:
    """Is `other` the needed field on another source: the same kind and name there, or the field a joined
    path names (`order_items:customers.customer_id` is `customers:customer_id`)."""
    nk, ns, _ = _leaf(need)
    ok, osrc, on = _leaf(other)
    npath = ":".join(str(need).split(":")[2:])
    opath = ":".join(str(other).split(":")[2:])
    if other == need or osrc == ns or not (nk == ok or "field" in (nk, ok)):
        return False
    return npath == opath or npath == f"{osrc}.{opath}" or npath.rsplit(".", 1)[-1] == on and "." not in opath


def absence_test(query: str | None, need: str) -> str:
    """The test of a route's query that reads a joined field for no match (`sites.site_id is null`), when
    `need` is that field; else "". A field read with no join in its path is not one."""
    path = ":".join(str(need).split(":")[2:])
    if "." not in path or not query:
        return ""
    m = re.search(rf"(?<![\w.]){re.escape(path)}\s+is\s+null\b|(?<![\w.]){re.escape(path)}\s*=\s*null\b", query, re.I)
    return m.group(0) if m else ""


def outside_data(route: dict[str, Any] | None) -> bool:
    """Does a route say the data does not hold all that was asked: it only runs, and not on the judges'
    word (golden_rules: a `runs` route with no value to reproduce, DATA_HOLDS)."""
    return bool(route) and route.get("state") == "runs" and not route.get("attested_by")


def quoted_warnings(warnings: Iterable[str] | None, texts: Iterable[str | None]) -> list[str]:
    """The warnings of a response to quote in a finding's evidence: each that holds the words of one of
    `texts` (the targets a field of this kind could have come back for), cut to WARNING_QUOTED_CHARS. No
    cause is read from a warning's words."""
    texts = [t for t in texts if t and len(t) >= 3]
    return [" ".join(str(w).split())[:WARNING_QUOTED_CHARS] for w in warnings or [] if any(t in str(w) for t in texts)]


def _row_said(row: dict[str, Any]) -> str:
    if row.get("rank") is None:
        return f"not among the candidates the server kept for {row.get('target_type')} \"{row.get('target_text')}\""
    ranks = ", ".join(f"{k} rank {row[c]}" for k, c in (("cosine", "cosine_rank"), ("keyword", "keyword_rank"))
                      if row.get(c) is not None)
    cut = SEARCH_CUT_SAID.get(row.get("cut_by") or "", "served" if row.get("served") else "not served")
    return (f"ranked {row.get('rank')} for {row.get('target_type')} \"{row.get('target_text')}\""
            + (f" ({ranks})" if ranks else "") + f": {cut}")


def search_cause(need: str, *, targets: Iterable[dict[str, Any]] = (), candidates: Iterable[dict[str, Any]] | None = None,
                 route: dict[str, Any] | None = None, picking: str = "", rule_sentences: str = "",
                 hazard: str = "", returned: Iterable[str] = (), searched: bool = True,
                 warnings: Iterable[str] = (), index_reported: bool = False) -> dict[str, Any]:
    """Why the first search of one try did not put `need` (an entity id on the route's source) there: one
    of SEARCH_CAUSES, with the evidence. The first rule that holds decides, in this order:

      1. the reading says a copy gave another answer (`hazard`)
      2. the trace says the server picked the field and the response dropped it: the server's, whatever
         the route says
      3. the route tests the field for no match through a join
      4. a target asked for the field (its words name it, or it ranked in the top ranks with nothing of
         its source above it): the index, a sibling, or the rank
      5. the route says the data does not hold what was asked, and no target asked for the field
      6. a target of another kind asked for it: it returned nothing the route reads
         (`asked_other_kind`), or a field the route reads beside it, which the field then goes with, as
         the key a figure is grouped by does; else no search asked for it

    With no trace, 2 and the rank of 4 cannot be read: the route's causes come first, then what the calls
    alone tell.

      targets         the first search's targets, each {"index", "type", "text", "kinds": the kinds of
                      field it can return}; none when the try sent no search
      candidates      the trace's rows for that search, each {"target_index", "rank", "id", "cosine_rank",
                      "keyword_rank", "served", "for_target", "picked_by_model", "cut_by"}; None when the
                      call holds no trace
      route           the route the try's reading names: its `source`, `needs`, `query`, `state`, `attested_by`
      picking         how the fields of the answer were picked (judged by the model, unjudged)
      rule_sentences  the sentences of the field's #(doc) the index does not hold: the server's own
                      report when its trace gives one (`index_reported`), else the sentences a server
                      with no model files as rules, by the skill's copy of its word list
      hazard          the entity that came back on a copy that gives another answer (the reading's)
      returned        the entity ids the response held (read only when there is no trace)
      warnings        the response's warnings: one that holds the words of a target of the field's kind
                      is quoted in the evidence. No cause is read from a warning

    Returns {"cause", "rows": the trace rows about the field, in words, "with": the served field it goes
    with, "siblings": the same field served on other sources, "target": the target of another kind,
    "test": the absence test, "sentences": the sentences not indexed, "warnings": the response's
    warnings quoted, "said": the evidence in one line}."""
    kind, source, _ = _leaf(need)
    targets = [dict(t) for t in targets]
    by_index = {t.get("index"): t for t in targets}
    out: dict[str, Any] = {"cause": "", "rows": [], "with": "", "siblings": [], "target": "", "test": "",
                           "sentences": "", "warnings": [], "said": ""}
    warned = quoted_warnings(warnings, [t.get("text") for t in targets
                                        if kind in set(t.get("kinds") or [str(t.get("type") or "").lower()])
                                        or kind == "field"])

    def named(cause: str, said: str, **more: Any) -> dict[str, Any]:
        # The response's own words are quoted where the response cut something: never for a route's cause.
        quote = warned if cause not in (SEARCH_HAZARD_CAUSE, "outside_data", "needs_absence") else []
        return {**out, **more, "cause": cause, "warnings": quote,
                "said": said + (f"; the response says: \"{quote[0]}\"" if quote else "")}

    def same(a: str, b: str) -> bool:
        ka, kb = a.split(":")[0], b.split(":")[0]
        return a.split(":")[1:] == b.split(":")[1:] and (ka == kb or "field" in (ka, kb))

    def can_return(t: dict[str, Any]) -> bool:
        kinds = set(t.get("kinds") or [str(t.get("type") or "").lower()])
        return kind in kinds or kind == "field"

    # The trace's rows about the field, best first: quoted in the evidence of every cause, a route's too.
    rows = []
    for c in candidates or []:
        t = by_index.get(c.get("target_index")) or {}
        rows.append({**c, "target_type": t.get("type"), "target_text": t.get("text")})
    mine = sorted((r for r in rows if same(need, str(r.get("id")))),
                  key=lambda r: (r.get("keyword_rank") is None, r.get("rank") or 0))
    said = [_row_said(r) for r in mine]
    seen = f"; in the trace it {said[0]}" if said else ""
    if hazard:
        return named(SEARCH_HAZARD_CAUSE, f"it came back as {hazard}, where the route's query gives another value",
                     siblings=[hazard], rows=said)
    own = [t for t in targets if can_return(t)]
    naming = [t for t in own if names_field(t.get("text"), need)]
    test = absence_test((route or {}).get("query"), need)

    def outside() -> dict[str, Any]:
        return named("outside_data", "the route only runs: the data does not hold all that was asked"
                     + (f" ({route['note']})" if (route or {}).get("note") else "")
                     + ", and no target of the first search asked for this field" + seen, rows=said)

    def absent() -> dict[str, Any]:
        return named("needs_absence", f"the route tests `{test}`" + seen, test=test, rows=said)

    if candidates is None:
        # No trace: what the search did with the field cannot be read, so the route speaks first. A
        # target that names the field did look, and the data's reach is then not why it is missing.
        if outside_data(route) and not (searched and naming):
            return outside()
        if test:
            return absent()
        if not searched or not own:
            return named("never_asked", "the first search sent no target of its kind" if searched
                         else "the try sent no search")
        sib = [r for r in returned if sibling_field(need, r)]
        if sib:
            return named("sibling_won", f"the same field came back as {', '.join(sib)}; the check holds no "
                                        f"trace of where this one ranked", siblings=sib)
        return named("no_trace", "a target of its kind was sent and it did not come back; the check holds no "
                                 "trace of where it ranked")
    picked = [r for r in mine if r.get("picked_by_model") is True or r.get("cut_by") in RESPONSE_CUTS]
    if picked:
        return named("server_cut", _row_said({**picked[0], "cut_by": picked[0].get("cut_by") if picked[0].get("cut_by")
                                              in RESPONSE_CUTS else "left_out"}), rows=said)
    if test:
        return absent()

    def got(x: dict[str, Any]) -> bool:
        """The response holds the row's field because of the row's own target (`for_target`, when the trace
        says it; a trace that does not says only that the response holds it)."""
        return bool(x["for_target"] if "for_target" in x else x.get("served"))

    def above(r: dict[str, Any]) -> list[dict[str, Any]]:
        """The fields of the route's source served for r's target, ranked above r."""
        return sorted((x for x in rows if x.get("target_index") == r.get("target_index") and got(x)
                       and str(x.get("id")).split(":")[1:2] == [source] and (x.get("rank") or 0) < (r.get("rank") or 0)),
                      key=lambda x: x.get("rank") or 0)

    # A target that names the field asked for it, where the server kept it among that target's candidates
    # or not: a field it did not keep ranked below every one it did. That is said only of a target the
    # trace has rows for: with none, nothing says what the server kept for it.
    traced = {r.get("target_index") for r in rows}
    unkept = [{"target_index": t.get("index"), "target_type": t.get("type"), "target_text": t.get("text"),
               "rank": None} for t in naming
              if t.get("index") in traced and not any(r.get("target_index") == t.get("index") for r in mine)]
    asked = [r for r in mine if names_field(r.get("target_text"), need)] or unkept \
        or [r for r in mine if (r.get("rank") or 99) <= SEARCH_TOP_RANKS and not above(r)]
    if asked:
        r = asked[0]
        sib = [str(x.get("id")) for x in rows if x.get("target_index") == r.get("target_index") and got(x)
               and sibling_field(need, str(x.get("id")))]
        # The server's own report of what it indexed stands whoever picks. The skill's copy of the word
        # list holds only for a server with no model: with one, the model splits the doc and indexes it.
        if rule_sentences and (index_reported or picking != "judged"):
            how = "the server reports it is not in the index" if index_reported else "not in the index with no model"
            return named("not_indexed", f"{_row_said(r)}; {how}: \"{rule_sentences}\"",
                         rows=said, sentences=rule_sentences, siblings=sib)
        if sib:
            return named("sibling_won", f"{_row_said(r)}; served in its place: {', '.join(sib)}", rows=said,
                         siblings=sib)
        return named("ranked_below_cut", _row_said(r), rows=said)
    if outside_data(route):
        return outside()
    # No target of its kind asked for it. A target of the other kind whose words share its name, and that
    # returned nothing the route reads, asked for it as that kind.
    needs = list((route or {}).get("needs") or [])
    name = search_words(_leaf(need)[2]) - _KEY_WORDS
    grouped = score_rules.groups_by((route or {}).get("query"), ":".join(str(need).split(":")[2:]))
    beside: tuple[str, str] | None = None
    for t in targets:
        if can_return(t) or not (name & search_words(t.get("text"))):
            continue
        served = [str(x.get("id")) for x in rows if x.get("target_index") == t.get("index") and got(x)]
        words = f"{t.get('type')} \"{t.get('text')}\""
        read = [x for x in served if any(same(n, x) for n in needs)]
        if read:
            # A key a figure is grouped by, never any field that shares a word: the target holds every word of
            # the field's name, and the route's query groups by it.
            if kind == "dimension" and name <= search_words(t.get("text")) and grouped:
                beside = beside or next(((x, words) for x in read if x.split(":")[1:2] == [source]), None)
        else:
            return named("asked_other_kind", f"{words} returned "
                         + (f"{', '.join(served[:3])}, which the route does not read" if served else "nothing")
                         + f"; the field is a {kind}"
                         + (f"; as a {kind} it {said[0]}" if said else ""), rows=said, target=words)
    best = mine[0] if mine else None
    goes = above(best)[0] if best and above(best) else None
    if goes:
        return named("never_asked", f"{_row_said(best)}; the search returned {goes['id']} for that target",
                     rows=said, **{"with": str(goes["id"])})
    if beside:
        return named("never_asked", f"{beside[1]} returned {beside[0]}, which the route reads beside this field"
                     + (f"; as a {kind} it {said[0]}" if said else f"; no search asked for the {kind}"),
                     rows=said, **{"with": beside[0]})
    return named("never_asked", (said[0] + "; nothing of its source was served that it goes with") if said else
                 ("no target of its kind had it among its candidates" if own else
                  "the first search sent no target of its kind"), rows=said)


def search_owner(cause: str | None, searches_from: str | None = None, goes_with: str = "") -> str:
    """Who owns a search finding of this cause (OWNERS)."""
    if cause == "never_asked":
        return never_asked_owner(searches_from, goes_with)
    return (SEARCH_CAUSES.get(cause or "") or {}).get("owner") or "model"


# Why no search edit acts on a search finding (search_fixable).
SEARCH_UNFIXABLE_WORDS = {
    "unknown": "{cause} is no cause of the list (diagnose_rules.SEARCH_CAUSES)",
    "owner": "it is not the model's to fix ({owner}): {fix}",
    "no_edit": "no edit to the model's files acts on it: {fix}",
    "unseen": ("the search check cannot see its fix: it sends the searches the stored tries sent, and the fix "
               "changes what an agent asks for, not what those searches return. What would: {fix}, held for "
               "the answer phase, or measured with fresh searches (R measure --search --probe)"),
    "value": ("the search check cannot keep its fix: its rule reads which fields came back, not which stored "
              "values, so it would drop the edit as no better. What would: {fix}. Hold it for the answer phase"),
}


def search_fixable(cause: str | None, owner: str | None = None) -> str:
    """"" when a search edit can act on a search finding of this cause and the search check can see
    it; else why not, and what would. `owner` is the finding's own (search_owner): a field no search asked
    for, with nothing served that it goes with, is the agent's or the set's."""
    c = SEARCH_CAUSES.get(cause or "")
    if c is None:
        return SEARCH_UNFIXABLE_WORDS["unknown"].format(cause=cause or "no cause")
    owner = owner or c["owner"]
    if owner not in _MODEL_OWNERS:
        return SEARCH_UNFIXABLE_WORDS["owner"].format(owner=OWNER_WORDS.get(owner, owner), fix=c["fix"]
                                                      if owner == c["owner"] else "the agent's skills or the "
                                                      "set's searches, which an answer run tests")
    if not c["edits"]:
        return SEARCH_UNFIXABLE_WORDS["no_edit"].format(fix=c["fix"])
    if not c["search_check"]:
        return SEARCH_UNFIXABLE_WORDS["value" if cause == SEARCH_VALUE_CAUSE else "unseen"].format(fix=c["fix"])
    return ""


# A field with no #(doc) of its own has no description to edit (paid run 8, item 6: "a description can
# move it" was said of `created_at`, a column the model reads and does not declare). What moves it
# depends on whether the model declares it, which the record's fields do not say: the caller reads the
# model's files when it has them (`declared`), and with none the words give both cases.
#   declared  the model declares it with no #(doc): it takes one
#   column    a column the model does not declare: it takes none as it stands, so a dimension is
#             declared for it, which is a structure edit
#   unknown   the model's files are not at hand
SEARCH_EDIT_UNDESCRIBED = {
    "declared": "a description can move it: the model declares it with no #(doc) of its own yet. Add one, in "
                "the words people search with",
    "column": "a description does not move it as the model stands: it is a column the model reads and does "
              "not declare, so it has no #(doc) and cannot take one. What would: a dimension declared for it, "
              "with a #(doc) in the words people search with (--edit-kind structure)",
    "unknown": "it has no #(doc) of its own, and the record does not say whether the model declares it. "
               "If the model declares it, it takes a #(doc): add one, in the words people search with. A "
               "column the model reads and does not declare takes none: declare a dimension for it, with a "
               "#(doc) (--edit-kind structure). Read the model's file to tell which",
}
# The causes a description of the field itself can move: search found it, or would with better words.
_DESCRIBED_CAUSES = ("ranked_below_cut", "not_indexed", "no_trace")


def undescribed(described: bool | None, declared: bool | None) -> str:
    """A SEARCH_EDIT_UNDESCRIBED key for a field with no #(doc) of its own, else "". `described` is the
    field's fact as Pin stored it (None: no fields stored, so nothing is said); `declared` is whether
    the model's files declare it (None: they were not read)."""
    if described is not False:
        return ""
    return "unknown" if declared is None else "declared" if declared else "column"


# The same field served on another source, by how the two are related. Through a join (`customers`, not
# the source people query): a dimension declared for it there, a structure edit (paid run 7, item 9). Not
# through a join: a source built on this one, or one that declares the same name, and a description does
# not choose between copies (paid run 8, item 5).
SEARCH_EDIT_JOINED = ("a description does not move it: search returns the field only under another source. What "
                      "would: a dimension declared for it on the source people query (--edit-kind structure)")
SEARCH_EDIT_COPY = ("search served the same field on another source (one built on this one, or one that "
                    "declares the same name). What would: saying on each which rows it counts (--edit-kind "
                    "describe); or taking that source out of what search returns (the package's discovery "
                    "curation, --edit-kind curate); or a line in the package's search guide naming the source "
                    "to query, which an answer run tests")
SEARCH_EDIT_HAZARD = ("a description does not move it: the field came back only on a source built on this one, "
                      "where the same query ran and gave another answer (that source filters or redefines it). "
                      "That is a hazard to the model's owner: an answerer who queries the copy gets another "
                      "number, and nothing in the field's name says why. What would: taking that source out of "
                      "what the package publishes (the export of its `index.malloy`, --edit-kind curate), or "
                      "saying on it which rows it holds")


def search_edit_words(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> str:
    """What moves an open search finding: the cause's own fix and kinds of edit (SEARCH_CAUSES). For a
    field a description could move that has no #(doc) of its own, SEARCH_EDIT_UNDESCRIBED; for the same
    field served on another source, SEARCH_EDIT_JOINED when it is reached through a join and
    SEARCH_EDIT_COPY when not; for a copy that gives another answer, SEARCH_EDIT_HAZARD."""
    if cause == SEARCH_HAZARD_CAUSE:
        return SEARCH_EDIT_HAZARD
    if cause == "sibling_won":
        return SEARCH_EDIT_JOINED if joined else SEARCH_EDIT_COPY
    key = undescribed(described, declared) if cause in _DESCRIBED_CAUSES else ""
    if key:
        return SEARCH_EDIT_UNDESCRIBED[key]
    c = SEARCH_CAUSES.get(cause or "")
    if c is None:
        return "an edit search can test"
    kinds = " or ".join(search_edit_kinds(cause, described, declared, joined))
    return c["fix"] + (f" (--edit-kind {kinds})" if kinds else "")


def search_edit_kinds(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> tuple[str, ...]:
    """The kinds of edit that move a search finding, by the same facts as search_edit_words, so the words
    and the kinds agree: the cause's own (SEARCH_CAUSES), a structure edit for a column the model does not
    declare, and for the same field served on another source a structure edit when it is reached
    through a join, a describe or curate edit when not."""
    if cause == "sibling_won":
        return ("structure",) if joined else ("describe", "curate")
    key = undescribed(described, declared) if cause in _DESCRIBED_CAUSES else ""
    if key == "column":
        return ("structure",)
    if key == "unknown":
        return ("describe", "structure")
    return tuple((SEARCH_CAUSES.get(cause or "") or {}).get("edits") or ())


def description_moves(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> bool:
    """Can a description edit move a finding with this cause, on a field with these facts: its cause is
    one a description of the field moves, and the field has a #(doc), is declared, or nothing says it is
    not."""
    return cause in _DESCRIBED_CAUSES and undescribed(described, declared) != "column"


def search_edit_order(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> int:
    """Where a search finding stands in the order to aim an edit at: those a description of the field
    can move; then one whose field may or may not be declared; then the other causes, in the list's order."""
    order = list(SEARCH_CAUSES)
    at = order.index(cause) if cause in order else len(order)
    if not description_moves(cause, described, declared):
        return 2 * len(order) + 2 + at
    return at + (len(order) + 1 if undescribed(described, declared) == "unknown" else 0)


def answer_owner(cause: str | None) -> str:
    """The owner of what Score says happened to a case; "" when no rule names one."""
    return ANSWER_OWNER.get(cause or "", "")


COMPONENTS = ("dataset", "agent-call", "get_context/model",
              "get_context/retrieval", "construction", "model-definition")
SUFFICIENCY = ("sufficient", "insufficient", "unknown")
SEVERITY = ("low", "medium", "high")

# ------------------------------------------------------------------ codes

# A code is a backticked SHOUTY-KEBAB token in a table's first column.
# `A-Z_-`: RULE_UNWRITTEN carries an underscore.
CODE_IN_TABLE = re.compile(r"^\|\s*`([A-Z][A-Z_-]+)`\s*\|", re.M)
SECTION = re.compile(r"^#{2,3} .*$", re.M)
PERFORMANCE_HEADING = re.compile(r"^### performance\b", re.M)
# What a stored row holds for a code no list knows.
OTHER = "OTHER"


def parse_codes(text: str) -> dict[str, str]:
    """{code: kind} from the skill's tables, kind `performance` under the
    `### performance` heading and `quality` everywhere else."""
    out: dict[str, str] = {}
    heads = [m.start() for m in SECTION.finditer(text)] + [len(text)]
    starts = [0] + heads
    for a, b in zip(starts, starts[1:]):
        part = text[a:b]
        kind = "performance" if PERFORMANCE_HEADING.match(part) else "quality"
        for code in CODE_IN_TABLE.findall(part):
            out.setdefault(code, kind)
    return out


def load_codes(path: pathlib.Path = SKILL_MD) -> dict[str, str]:
    codes = parse_codes(path.read_text())
    if not codes:
        raise SystemExit(f"parsed zero cause codes from {path}; the table format changed and the "
                         f"checker would silently accept anything")
    return codes


CODES: dict[str, str] = load_codes()
# Every code a stored issue row may hold: the skill's codes, and OTHER.
STORED_CODES: tuple[str, ...] = (*sorted(CODES), OTHER)


# ------------------------------------------------------------------ the framework's groups
# Where to look for a failure, cheapest first (V1 to V4). The query log shows
# a failure; a transcript can only explain it, so the log is read first.
EVIDENCE = {
    "V1": {"name": "model_read", "words": "An agent reads the model",
           "how": "It reads all of it, with the compiler and search at hand. A script only checks what the agent "
                  "claims (that two fields share an expression, that an example fails to compile, that two "
                  "queries return different numbers).",
           "catches": "Conflicting descriptions, two definitions of one thing, a default that is not stated, a "
                      "wrong route left reachable, an example that does not compile",
           "cost": "One agent call. Before any paid step."},
    "V2": {"name": "search_probed", "words": "Search, probed",
           "how": "Send the words people use (from the questions, from the logs, from the model's own names) "
                  "and read what comes back.",
           "catches": "A field not returned, a field ranked under a near-duplicate, two results that cannot be "
                      "told apart, a value that is not searchable",
           "cost": "Free, seconds."},
    "V3": {"name": "queries_run", "words": "The queries that were run",
           "how": "The query log: each `execute_query` with its source, its fields, and whether it failed. It "
                  "exists for live traffic as well as for an eval run, and needs no transcript.",
           "catches": "Going around a definition, the right field from the wrong source, tries that split "
                      "between two fields, the same error again and again, a rule left out",
           "cost": "Free to read. Live logs cost nothing to collect."},
    "V4": {"name": "answer_vs_truth", "words": "The answer against the truth",
           "how": "The judge compares the answer with the golden.",
           "catches": "A wrong value, an unclear question answered against the set's policy",
           "cost": "The paid part."},
}

# The failure groups (X1 to X15), as groups over the cause codes above (the
# tables of eval-diagnose's SKILL.md). Each says the evidence that shows it,
# its usual owner and kind of edit (Propose's KINDS_OF_EDIT, by id), an example
# on a simple store model, and the codes in it. A code's own owner still
# decides who fixes one finding. Being right on some tries and wrong on others
# is not a group: it is a symptom whose cause is one of these.
FAILURE_GROUPS = {
    "X1": {"name": "search_missed_field", "words": "Search did not return a field that exists",
           "evidence": ["V2"], "shows": "Asked for, not returned or ranked low",
           "owner": "The model's descriptions", "fix": "Describe", "kinds": ["K1"],
           "example": "Asked for \"order total\", search returned `order_count` and not `total_sales`.",
           "codes": ["NOT-RETURNED", "LOW-RANK", "QUESTION-VOCAB", "GUIDANCE-NOT-RETRIEVED", "RETRIEVAL"]},
    "X2": {"name": "value_not_searchable", "words": "A value is not searchable",
           "evidence": ["V2"], "shows": "A value search came back empty",
           "owner": "The model", "fix": "Index", "kinds": ["K5"],
           "example": "\"How is Facebook going?\" finds nothing: `traffic_source` holds the value and is not indexed.",
           "codes": ["FILTER-LITERAL"]},
    "X3": {"name": "wrong_similar_term", "words": "Picked the wrong one of several defined terms",
           "evidence": ["V3"], "shows": "The fields its queries used. A sibling question that asks for the other term.",
           "owner": "The model (state the default)", "fix": "Define", "kinds": ["K3"],
           "example": "\"Sales last month\" used `gross_revenue`; the business means `net_revenue`, and the model "
                      "does not say so.",
           "codes": ["AMBIGUOUS", "WRONG-PICK", "GUIDANCE-DECLINED"]},
    "X15": {"name": "wrong_source", "words": "The right field from the wrong source",
            "evidence": ["V3"], "shows": "The source and join path its queries used",
            "owner": "The model (say which source answers which population; hide the one that never should)",
            "fix": "Describe or curate", "kinds": ["K1", "K4"],
            "example": "`customer_count` on `customers` gives 1,000; through `order_items` it gives 974, the "
                       "customers with an order.",
            "codes": ["SCOPE"]},
    "X4": {"name": "went_around", "words": "Went around a definition",
           "evidence": ["V3"], "shows": "The fields used are not the golden's",
           "owner": "The model", "fix": "Curate, else describe", "kinds": ["K4", "K1"],
           "example": "Revenue as `sum(sale_price)`, where the model defines `net_revenue` with returns taken out.",
           "codes": ["WENT-AROUND"]},
    "X5": {"name": "pieces_composed_wrongly", "words": "Composed defined pieces wrongly",
           "evidence": ["V3", "V4"], "shows": "The queries, and the answer against the truth",
           "owner": "The model's descriptions, or a rule to move into the model",
           "fix": "Describe or structure", "kinds": ["K1", "K2"],
           "example": "Sales net of returns combined `total_sales` with `is_cancelled` instead of `is_returned`.",
           "codes": ["GRAIN"]},
    "X6": {"name": "rule_not_in_model", "words": "A rule every query needs is not in the model",
           "evidence": ["V3"], "shows": "Right when the rule is applied by hand, wrong when not",
           "owner": "The model", "fix": "Structure", "kinds": ["K2"],
           "example": "Every query must leave out test orders (`is_test = false`); the agent forgot it.",
           "codes": ["RULE_UNWRITTEN"]},
    "X7": {"name": "business_definition_missing", "words": "A business definition is missing from the model",
           "evidence": [], "shows": "The golden says the authority is an attested definition and the model has no "
                                    "field for it",
           "owner": "The model", "fix": "Define, from the attested source", "kinds": ["K3"],
           "example": "\"Summer sales\": the question list says summer is 4 June to 12 September, and the model "
                      "has no season field.",
           "codes": ["MISSING"]},
    "X8": {"name": "unclear_against_policy", "words": "An unclear question handled against the set's policy",
           "evidence": ["V4"], "shows": "The answer against the set's policy",
           "owner": "The model (say the term is undefined), or the agent's guide", "fix": "Describe", "kinds": ["K1"],
           "example": "\"Who are our best customers?\" got one confident list, with no word on what \"best\" meant.",
           "codes": ["UNDEFINED-TERM", "ASSUMED"]},
    "X9": {"name": "wrong_route_reachable", "words": "A wrong route is reachable",
           "evidence": ["V1", "V3"], "shows": "The model read, or a query that used it",
           "owner": "The model", "fix": "Curate", "kinds": ["K4"],
           "example": "The agent grouped by `created_at_raw`, a timestamp in the wrong time zone that the model "
                      "left public.",
           "codes": ["REACHABLE-WRONG-ROUTE"]},
    "X10": {"name": "definitions_conflict", "words": "Two definitions or two descriptions conflict",
            "evidence": ["V1", "V2", "V3"],
            "shows": "The agent's read; two search results that cannot be told apart; tries split between two fields",
            "owner": "The model", "fix": "Structure or curate", "kinds": ["K2", "K4"],
            "example": "`total_sales` says it includes tax and `net_revenue` says sales never include tax.",
            "codes": ["CONFLICTING-DEFINITIONS"]},
    "X11": {"name": "description_misleads", "words": "A description teaches something that fails",
            "evidence": ["V1", "V3"], "shows": "Its examples do not compile; the same error across questions",
            "owner": "The model's descriptions", "fix": "Describe", "kinds": ["K1"],
            "example": "A description's example filter `status = 'Complete'` matches nothing: the stored value is "
                       "`complete`.",
            "codes": ["MISLED"]},
    "X12": {"name": "fits_one_question", "words": "A fix that fits only the question asked",
            "evidence": [], "shows": "A sibling question fails at the final check",
            "owner": "The edit", "fix": "Replace a canned view with reusable pieces", "kinds": ["K2"],
            "example": "A `summer_sales_2025` view answers its question; \"summer sales in 2024\" still fails.",
            "codes": ["OVERFIT"]},
    "X13": {"name": "golden_wrong", "words": "The golden is wrong, stale or unstructured",
            "evidence": [], "shows": "A route no longer gives the value; the needs name what the model no longer offers",
            "owner": "The set", "fix": "Repair, signed off by a person when it favours an edit", "kinds": [],
            "example": "The golden for orders per customer counts every customer; the question list says a customer "
                       "is someone we delivered to.",
            "codes": ["BAD-GOLDEN", "AMBIGUOUS-GOLDEN", "BAD-QUESTION", "UNDERSPECIFIED", "STALE-ROUTES"]},
    "X14": {"name": "judge_inconsistent", "words": "The judge is inconsistent",
            "evidence": [], "shows": "Same answer, different verdicts",
            "owner": "The set (the rubric) or the judge", "fix": "Repair the rubric", "kinds": [],
            "example": "The same list of top products was called right on one try and wrong on the next.",
            "codes": ["UNSTABLE-JUDGE", "CORRECT-SUPERSET"]},
}
# The order the groups are read in: X15 sits beside X3, the failure it is most
# often taken for.
GROUP_ORDER = ("X1", "X2", "X3", "X15", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11", "X12", "X13", "X14")
# The codes in no group, each with why.
_AGENT = "the agent's own call or query: the shared answering skills, which the loop does not edit"
_SPEED = "a speed finding from a query replay, not a quality failure"
_SYMPTOM = "a symptom (a question right on some tries): its cause is one of the groups, found by diagnosing the tries"
CODES_OUTSIDE_GROUPS = {
    "NEVER-ASKED": _AGENT, "VAGUE": _AGENT, "WRONG-TYPE-OR-SCOPE": _AGENT, "SYNTAX": _AGENT, "STUMBLED": _AGENT,
    "WRONG-DEFINITION": ("a bug in the model's definition: Golden settles it when the model and the raw data "
                         "disagree, before the question is scored"),
    "UNSTABLE-ANSWER": _SYMPTOM, "UNSTABLE-UNSORTED": _SYMPTOM,
    "UNSTABLE-EVIDENCE": ("the harness showed the judges of one try another query's rows: the try is scored "
                          "again, and no edit and no repair fixes it"),
    "TABLE-REFUSED": _SPEED, "TABLE-NOT-BUILT": _SPEED, "SLOW-QUERY": _SPEED, "LIVE-FALLBACK": _SPEED,
    "GATE-BLOCKED": _SPEED, "HOT-SOURCE": _SPEED,
}


# The codes the model reader may report (read_model.py, DI2): what reading the
# model alone can show (framework.md, V1): two definitions or descriptions of
# one thing, a default that is not stated, a wrong route left reachable, an
# example that does not compile.
MODEL_READER_CODES = ("CONFLICTING-DEFINITIONS", "AMBIGUOUS", "REACHABLE-WRONG-ROUTE", "MISLED")
# What a Finding stores as its group when no failure group fits its code: the
# diagnoser says "none of these" rather than forcing one.
NONE_OF_THESE = "none"


def group_of(code: str | None) -> str | None:
    """The failure group (X1 to X15) a cause code is in; None for a code in no group."""
    return next((g for g, x in FAILURE_GROUPS.items() if code in x["codes"]), None)


def finding_group(code: str | None) -> str:
    """The group a Finding stores: `group_of(code)`, or NONE_OF_THESE."""
    return group_of(code) or NONE_OF_THESE


def code_legal(code: Any, kind: str) -> bool:
    """A code is legal only for its own kind of case: a speed code is never
    a quality case's, and a quality code never a speed finding's."""
    return CODES.get(code) == kind


def stored_code(code: Any) -> str:
    """The code a stored row holds: the code itself when a list knows it, else OTHER."""
    return code if code in CODES else OTHER


# ------------------------------------------------------------------ one reply

def worst(values: Iterable[str | None], vocab: tuple[str, ...], fallback: str) -> str:
    """The last-listed value present, with anything off the list read as
    `fallback`. An unreadable `sufficiency` must not read as probed (its
    fallback is `unknown`); an unreadable `severity` is not evidence of a high
    one (its fallback is `low`)."""
    ranked = [v if v in vocab else fallback for v in values]
    return max(ranked, key=vocab.index) if ranked else fallback


def validate(obj: dict[str, Any], kind: str = "quality") -> list[str]:
    """What is wrong with one diagnosis reply, in words: a component, owner,
    sufficiency or code off the lists, or a code or owner of another kind of
    case. Empty when it stays inside the skill's vocabulary. A reply with
    anything here is not grouped (diagnose.py). Whether it is RIGHT is not
    checked here."""
    bad = []
    if kind == "quality" and obj.get("component") not in COMPONENTS:
        bad.append(f"component={obj.get('component')!r}")
    if obj.get("owner") not in OWNERS_BY_KIND[kind]:
        bad.append(f"owner={obj.get('owner')!r}"
                   + (f" (a {kind} case's owner is one of {', '.join(OWNERS_BY_KIND[kind])})"
                      if obj.get("owner") in OWNERS else ""))
    if obj.get("sufficiency") not in SUFFICIENCY:
        bad.append(f"sufficiency={obj.get('sufficiency')!r}")
    code = obj.get("primary_code")
    if not code_legal(code, kind):
        bad.append(f"primary_code={code!r}" + (f" (a {CODES[code]} code, not a {kind} one)"
                                               if code in CODES else ""))
    return bad


def unprobed(obj: dict[str, Any]) -> dict[str, Any]:
    """A reply with no probe recorded is not invalid (a reply salvaged from
    the clustering shape has none), but nothing in it was checked, so its
    sufficiency is `unknown` whatever it said."""
    if obj.get("probes"):
        return obj
    return {**obj, "sufficiency": "unknown", "_unprobed": True}


# ------------------------------------------------------------------ groups

def owner_for(said: Any, held: Iterable[str]) -> str:
    """The owner a group may carry: the one the grouping said, when at least
    one of its members holds it; otherwise the owner most of its members
    hold (ties go to the owner listed first in OWNERS). Each member's owner
    was picked by the skill's one question ("If the model's documentation
    were perfect, would the agent do the right thing?"); a group never
    invents an owner none of its members has."""
    held = [h for h in held if h in OWNERS]
    if said in held:
        return said
    if not held:
        return "unknown"
    count = collections.Counter(held)
    return max(count, key=lambda o: (count[o], -OWNERS.index(o)))


# How far the passes tested a cluster's cause (eval-diagnose Step 5):
# `primary`, the cause; `contributing`, a behaviour the passes show too;
# `unfalsified`, a behaviour with no passes to test it against. Only a primary
# cluster is routed to an edit (propose_rules.open_findings).
STANDINGS = ("primary", "contributing", "unfalsified")
NOT_ROOT_CAUSE = ("contributing", "unfalsified")


def standing(cluster: dict[str, Any]) -> str:
    """A cluster's or issue's `standing`; `primary` when it states none of the
    three, as every cluster read before the field existed."""
    s = cluster.get("standing")
    return s if s in STANDINGS else "primary"


def check_groups(clusters: list[dict[str, Any]], diagnoses: list[dict[str, Any]]
                 ) -> tuple[list[dict[str, Any]], list[str]]:
    """The grouping, made to hold two rules, and what had to change.

    Every diagnosed question is in exactly one group: a question in two is
    kept in the first that names it; a question in none becomes a group of
    its own, from its own diagnosis, so it is never lost from the account.
    A group's owner is one its members hold (`owner_for`). A question the
    grouping names that was not diagnosed is dropped from the group."""
    by_qid = {d["qid"]: d for d in diagnoses if d.get("qid")}
    seen: set[str] = set()
    out, problems = [], []
    for n, c in enumerate(clusters, 1):
        cid = c.get("cluster_id") or f"cluster-{n}"
        qids = []
        for q in c.get("qids") or []:
            if q not in by_qid:
                problems.append(f"{cid}: {q} was not diagnosed, so it is left out of the group")
            elif q in seen:
                problems.append(f"{cid}: {q} is already in an earlier group, so it is left out of this one")
            else:
                qids.append(q)
                seen.add(q)
        if not qids:
            continue
        owner = owner_for(c.get("owner"), [by_qid[q].get("owner") for q in qids])
        if owner != c.get("owner"):
            problems.append(f"{cid}: the grouping said owner {c.get('owner')!r}, which none of its members "
                            f"holds; it is {owner!r}, the owner its members hold")
        out.append({**c, "cluster_id": cid, "qids": qids, "owner": owner})
    for q, d in by_qid.items():
        if q in seen:
            continue
        problems.append(f"{q} was in no group, so it is a group of its own")
        out.append({"cluster_id": f"ungrouped-{q}", "qids": [q], "owner": owner_for(d.get("owner"), [d.get("owner")]),
                    "component": d.get("component"), "codes": [d.get("primary_code")],
                    "rootCause": d.get("diagnosis"), "subject": d.get("subject"),
                    "evidence": "not grouped by the clustering agent", "confidence": d.get("confidence")})
    return out, problems


# ------------------------------------------------------------------ a finding's key

def names_in(subject: str | None) -> set[str]:
    """The field, term and source a subject names: `orders:net_revenue` and "net revenue, on orders" both
    name {orders, net revenue}."""
    parts = re.split(r",?\s+on\s+|[:.,;]", str(subject or "").lower())
    return {n for n in (re.sub(r"[^a-z0-9]+", " ", x).strip() for x in parts) if n}


def fold_issues(issues: list[dict[str, Any]]) -> None:
    """Mark each issue another one covers (`sameAs`): one owner, a field or source both name, and no
    question the other does not have. The covering issue's evidence says what the folded one said, so one
    agent sees both. The issue stays in the run: its term still needs a definition."""
    kept: list[dict[str, Any]] = []
    for e in sorted((e for e in issues if standing(e) not in NOT_ROOT_CAUSE),
                    key=lambda e: (-len(e.get("qids") or []), e.get("primary_code") == "UNDEFINED-TERM")):
        by = next((k for k in kept if k.get("owner") == e.get("owner") and set(e["qids"]) <= set(k["qids"])
                   and names_in(subject_of(k)) & names_in(subject_of(e))), None)
        if not by:
            kept.append(e)
            continue
        e["sameAs"] = by["issue_id"]
        was = by.get("evidence")
        by["evidence"] = [*(was if isinstance(was, list) else [was] if was else []),
                          f"also about this ({e['issue_id']}): {e.get('diagnosis')}"]


def checker_mistake(e: dict[str, Any]) -> bool:
    """A mistake in the model that an agent checking a golden reported (diagnose.py checked_model_issues), on
    questions all answered right: nothing measured would show whether an edit helped, so a person decides."""
    return bool(e.get("passing")) and e.get("diagnosedBy") == "confirming agent"


def to_improve(found: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Of the open findings an edit may act on (propose_rules.open_findings), the ones an edit is
    made for unasked: not a term the judge alone called undefined on questions all answered right, not a
    checker_mistake, and one issue where several cover the same cause. A right answer whose first search missed a
    field, or that took far more effort, is work: the first_search objective is about it. The count diagnose prints
    comes from here."""
    left = [e for e in found if not (e.get("passing") and e.get("primary_code") == "UNDEFINED-TERM")
            and not checker_mistake(e)]
    ids = {e.get("issue_id") for e in left}
    return [e for e in left if e.get("sameAs") not in ids]


def left_out_line(found: list[dict[str, Any]], taken: list[dict[str, Any]]) -> str:
    """What to_improve left of `found`, with each checker_mistake listed by itself."""
    ids = {e.get("issue_id") for e in taken}
    left = [e for e in found if e.get("issue_id") not in ids]
    listed = "".join(f"\n  for a person, a possible mistake in the model: {e['issue_id']}, {subject_of(e)} "
                     f"({', '.join(e.get('qids') or [])}): {e.get('diagnosis')}" for e in left if checker_mistake(e))
    return (f"{len(left)} more open issue(s) left out: a term the judge called undefined on right answers only, a "
            f"mistake a golden's checker reported on right answers only, or another issue covers them. To work on one "
            f"anyway: R candidate --targets <its questions>{listed}")


def finding_key(target: str, code: str | None, component: str | None, subject: str | None) -> str:
    """The same finding's name from run to run: its target, its cause (code
    and component) and what it is about (`subject`: the field, term or
    source). Two findings with one code about different fields get two
    goldens."""
    subj = re.sub(r"\s+", " ", str(subject or "")).strip().lower()
    return hashlib.sha256(f"{target}|{code or ''}|{component or ''}|{subj}".encode()).hexdigest()[:16]


def kind_of(issue: dict[str, Any]) -> str:
    """`performance` for a speed finding (component performance), else `quality`."""
    return "performance" if issue.get("component") == "performance" else "quality"


def subject_of(issue: dict[str, Any]) -> str:
    """What an issue event is about: its `subject`, which every writer sets
    (diagnose.py, its judge-gap issues, perf_findings.py)."""
    return str(issue.get("subject") or "")


# ------------------------------------------------------------------ why an answer flipped

# Why a question's verdict changed between two runs of one model, and who owns
# each, from OWNERS. `run_failed` has no owner: a run that failed says nothing
# about the model, the set or the skills, so it is not a finding. An
# `answerer_slip` is the model's: the answer changed between tries, and a
# semantic model is meant to make it reliable (UNSTABLE_FROM_FLIP below).
FLIP_CLASSES = ("model_ambiguous", "question_or_rubric", "golden_wrong", "run_failed", "answerer_slip")
FLIP_OWNER = {"model_ambiguous": "model", "question_or_rubric": "dataset", "golden_wrong": "dataset",
              "run_failed": "", "answerer_slip": "model"}
# What differed between the two answers.
FLIP_DIMENSIONS = ("period", "population", "measure", "grain", "tie_order", "rounding", "unit", "other")


def flip_owner(cls: str | None) -> str:
    return FLIP_OWNER.get(cls or "", "")


# The version of the rule below (a flip's class and who fixes it), to be stored beside each fact it makes.
FLIP_CLASS_VERSION = 1


def flip_class(reply: dict[str, Any]) -> tuple[str, str]:
    """(class, dimension) of a flip classifier's reply. An answerer_slip
    without a quoted model line is model_ambiguous: the model did not say
    which reading was right. A reply of run_failed is left unclassified
    (""): only the run's own record says a run failed (`failed_run`). On
    2026-12-10 an agent called a holdout flip run_failed when both runs had
    finished cleanly, and that one reply made the check INVALID."""
    cls = reply.get("class") if reply.get("class") in FLIP_CLASSES and reply.get("class") != "run_failed" else ""
    dim = reply.get("dimension") if reply.get("dimension") in FLIP_DIMENSIONS else ""
    if cls == "answerer_slip" and not str(reply.get("quote") or "").strip():
        cls = "model_ambiguous"
    return cls, dim


def failed_run(side: dict[str, Any]) -> bool:
    """A side of a flip the harness, not the answer, explains: an error,
    contamination, or no verdict for any reason but the golden's own state
    (a judge reason starting `golden_`)."""
    if side.get("run_error") or side.get("contaminated"):
        return True
    return side.get("verdict") is None and not str(side.get("judge_reason") or "").startswith("golden_")


# ------------------------------------------------------------------ a question unstable across tries

# A question right on some tries of one model and not on others is a failure,
# never noise: a semantic model is meant to give one reliable answer. Which
# questions those are is Compare's (compare_rules.unstable_series: a try the
# judges left for a person is a try that was not right). Its finding says
# which half is flaky, from the stored answers (unstable_half):
#   answer   the tries gave different answers (they lead with different
#            figures, or another measure, another reading). The model's
#            documentation first: a term it leaves undefined, or two fields
#            that can both answer.
#   judge    the tries gave the same answer and the judging differs: a
#            verdict, or judges that were not sure, about the same evidence.
#            The golden and its rubric: a repair that says what counts, which
#            a person signs off. Never read off the leading figure alone when
#            each try was judged with no doubt (judged_without_doubt): two
#            answers that lead with one figure and were each judged surely,
#            one right and one wrong, differ in something the figure does not
#            carry, and that is `unknown` (paid run 9: one answer said its
#            ranking covered four seasons, the other eight; the judge was
#            right both times, and the finding said "the judge is flaky").
#   evidence the tries gave the same answer, and the judges of a try they
#            left for a person were shown rows that do not hold the figure
#            that answer leads with (mismatched_evidence). The harness ran
#            another query again than the one the answer rests on, so the
#            judges did not disagree about the answer: they were shown the
#            wrong rows. The try is scored again. No rubric repair and no
#            model edit (paid run 8: the summer sales rerun).
#   unknown  the script could not tell; the diagnoser says which.
UNSTABLE_HALVES = ("answer", "judge", "evidence", "unknown")
# Each half's code, from eval-diagnose's tables, its owner and its component.
UNSTABLE_CODE = {"answer": "UNSTABLE-ANSWER", "judge": "UNSTABLE-JUDGE", "evidence": "UNSTABLE-EVIDENCE",
                 "unknown": "UNSTABLE-UNSORTED"}
UNSTABLE_OWNER = {"answer": "model", "judge": "dataset", "evidence": "dataset", "unknown": "model"}
UNSTABLE_COMPONENT = {"answer": "get_context/model", "judge": "dataset", "evidence": "dataset",
                      "unknown": "get_context/model"}
UNSTABLE_CAUSE = {"answer": "the answer is flaky: the tries gave different answers",
                  "judge": "the judge is flaky: the tries gave the same answer and the judging differs",
                  "evidence": "the evidence was mismatched: the tries gave the same answer, and the judges of one "
                              "were shown rows that do not hold the figure it leads with",
                  "unknown": "unstable, and the script could not tell whether the answers differ"}
UNSTABLE_FIX = {"answer": "a model or package-skill edit that makes one answer the model's: define the term, "
                          "or say which field answers",
                "judge": "a golden repair whose rubric says what counts (for an ambiguous question, each "
                         "reading, labelled, or a stated caveat): the repair agent, then R repair, or a judge "
                         "rule. It changes the golden, so a person signs it off. No model edit",
                "evidence": "score that try again. The rows its judges were shown came from another query than "
                            "the one its answer rests on. Reading the stored answer again takes the query whose "
                            "own result holds the leading figure, and tells the judge when the rows are another "
                            "query's (eval.py run --from <that try's run folder> --out <a new folder> --only "
                            "<the question>: one judge call, on a server that serves the model the try was "
                            "measured on). A person then records the outcome with R override. No rubric repair "
                            "and no model edit",
                "unknown": "diagnose both runs (diagnose --both-arms) and say which half is flaky. No rubric "
                           "repair until a diagnosis says the judge is"}
# The flip classifier read both answers: these classes say they differ.
UNSTABLE_FROM_FLIP = ("answerer_slip", "model_ambiguous")
# Two answers that quote figures are told apart by the figure each leads
# with (lead_figure): the same one is the same answer, whatever else either
# goes on to quote (paid run 8: three answers led with one figure, one also
# offered a variant, and the finding said "different answers"). With no
# leading figure on a side, two answers that share less than this share of
# their values (result cells, or figures quoted in the prose) are different
# answers; all of them, the same; anything between, the script cannot tell.
# Chosen by judgement.
SAME_ANSWER_SHARE = 0.5


def _compare(a: set[str] | None, b: set[str] | None) -> str:
    """`same`, `different` or `` (cannot tell) for two sets of values."""
    if a is None or b is None or (not a and not b):
        return ""
    if a == b:
        return "same"
    if not a or not b:
        return "different"
    return "different" if len(a & b) / len(a | b) < SAME_ANSWER_SHARE else ""


def same_answer(x: dict[str, Any], y: dict[str, Any]) -> str:
    """Whether two stored answers are the same answer: `same`, `different`, or
    `` when the stored data cannot tell.

    When both lead with a figure (lead_figure), that decides: the same figure
    is the same answer, though one goes on to quote more or ran one more
    query. Two leading figures are different answers when one answer does not
    quote the other's at all; when each quotes both and they differ only in
    which comes first, the script cannot tell.

    Otherwise: different when the result cells or the key figures share under
    SAME_ANSWER_SHARE; the same when the result cells match and the key
    figures do too (or neither quotes one), or, with no result stored, when
    the key figures match or the prose is word for word the same."""
    vx, vy = answer_values(x.get("rows")), answer_values(y.get("rows"))
    fx, fy = answer_figures(x.get("answer_text")), answer_figures(y.get("answer_text"))
    lx, ly = lead_figure(x.get("answer_text")), lead_figure(y.get("answer_text"))
    if lx and ly:
        if lx == ly:
            return "same"
        return "" if lx in fy and ly in fx else "different"
    rows = _compare(vx, vy)
    figs = _compare(fx, fy)
    if "different" in (rows, figs):
        return "different"
    if rows == "same" and (figs == "same" or not (fx or fy)):
        return "same"
    words = [" ".join(str(t.get("answer_text") or "").split()) for t in (x, y)]
    if vx is None and vy is None and (figs == "same" or (words[0] and words[0] == words[1])):
        return "same"
    return ""


def judged_without_doubt(t: dict[str, Any]) -> bool | None:
    """Whether one try was judged with no doubt: it is right or wrong, not left for a person, and every
    vote the judge took gave the same verdict (`judge_votes`, the votes comma-joined, as Score stores
    them). None when its votes are not stored: then nothing is known of how sure the judging was."""
    votes = [v.strip() for v in str(t.get("judge_votes") or "").split(",") if v.strip()]
    if not votes:
        return None
    return t.get("outcome") in ("pass", "fail") and len(set(votes)) == 1


def same_words(x: dict[str, Any], y: dict[str, Any]) -> bool:
    """Whether two answers' prose is word for word the same."""
    words = [" ".join(str(t.get("answer_text") or "").split()) for t in (x, y)]
    return bool(words[0]) and words[0] == words[1]


def mismatched_evidence(right: list[dict[str, Any]], other: list[dict[str, Any]]) -> tuple[dict[str, Any], str] | None:
    """(try, the figure its answer leads with) for the first try the judges
    left for a person whose stored rows do not hold the figure its answer
    leads with, while a right try that leads with the same figure was judged
    on rows that hold it. Those rows are what the judges were shown as the
    answer's result, so they were shown rows that contradict the answer's own
    figure. None when no try is like that, or a try's rows or leading figure
    are not stored."""
    shown = {lead_figure(t.get("answer_text")) for t in right
             if holds_figure(t.get("rows"), lead_figure(t.get("answer_text")))}
    for t in other:
        lead = lead_figure(t.get("answer_text"))
        if t.get("outcome") == "neither" and lead in shown and isinstance(t.get("rows"), list) \
                and not holds_figure(t["rows"], lead):
            return t, lead
    return None


def unstable_half(tries: list[dict[str, Any]], flip_classes: Iterable[str] = ()) -> tuple[str, str]:
    """(half, why) for a question unstable across `tries`: each a stored
    answer with its `outcome` (pass, fail or neither), `rows`, `answer_text`
    and `run`. Every right try is compared with every other try
    (same_answer): one pair of different answers makes the answer flaky;
    every pair the same makes the judge flaky; else the script cannot tell.
    A try the judges left for a person (`neither`) is compared like a wrong
    one: the same answer judged right once and left undecided once is the
    judge's half, unless the judges of that try were shown rows that do not
    hold its leading figure (mismatched_evidence): then the evidence was
    mismatched, and the try is scored again.
    A right try and a wrong try that read the same by their figures, each
    judged with no doubt (judged_without_doubt) on prose that is not word
    for word the same, are not the judge's half: the judges, sure both
    times, read something in the answers the figure does not carry. The
    script cannot tell what, so the half is unknown and the fix is to
    diagnose both tries, not to repair the rubric.
    The flip classifier's classes in UNSTABLE_FROM_FLIP are evidence of
    different answers: they settle a pair the script cannot tell, and
    against stored answers that read the same they leave it untold."""
    right = [t for t in tries if t.get("outcome") == "pass"]
    other = [t for t in tries if t.get("outcome") not in ("pass", None)]
    said = {(a.get("run"), b.get("run")): same_answer(a, b) for a in right for b in other}
    slip = sorted({c for c in flip_classes if c in UNSTABLE_FROM_FLIP})
    differ = [p for p, v in said.items() if v == "different"]
    leads = {t.get("run"): lead_figure(t.get("answer_text")) for t in [*right, *other]}
    if differ:
        a, b = differ[0]
        return "answer", (f"different answers in {a} and {b} ("
                          + (f"they lead with different figures, {leads[a]} and {leads[b]}" if leads[a] and leads[b]
                             else "result cells or quoted figures") + ")")
    if said and all(v == "same" for v in said.values()):
        if slip:
            return "unknown", (f"the stored answers read the same, and the flip classifier said {slip[0]}: "
                               f"the script could not tell")
        mis = mismatched_evidence(right, other)
        if mis:
            t, fig = mis
            return "evidence", (f"every try leads with the same figure ({fig}), and the rows the judges of "
                                f"{t.get('run')} were shown do not hold it: they are another query's result")
        lead = {x for x in leads.values() if x}
        sure = [(x, y) for x in right for y in other
                if judged_without_doubt(x) and judged_without_doubt(y) and not same_words(x, y)]
        if sure:
            x, y = sure[0]
            return "unknown", ((f"{x.get('run')} and {y.get('run')} lead with the same figure ({sorted(lead)[0]})"
                                if len(lead) == 1 else f"{x.get('run')} and {y.get('run')} read the same by their "
                                "figures") + ", and each was judged with no doubt, one right and one wrong, every "
                               "vote the same. So the judges read more in the two answers than the figure, such as "
                               "what each says the figure covers: the same figure is not the same answer, and the "
                               "script cannot tell which half is flaky")
        return "judge", ((f"every try leads with the same figure ({sorted(lead)[0]})" if len(lead) == 1
                          and all(leads.values()) else "the same result cells and figures in every try")
                         + ", and the judging differs")
    if slip:
        return "answer", f"the flip classifier said {slip[0]}: the two answers differ"
    return "unknown", "the script could not tell from the stored answers whether they differ"


# ------------------------------------------------------------------ why a query missed a table

# Each reason a table does not answer a query has one code. They are tested
# in this order (TABLE_MISS_ORDER), and the first that applies is the reason:
#   ANSWERS_LISTED    (not a miss) a table that answers named queries answers this one
#   NOT_LISTED        a table that answers named queries does not name this one
#   NO_PATH_REPORT    the query has no path report, so its source and shape are unknown
#   OTHER_SOURCE      the table is on another source. Tested before any reason
#                     about the table's contents, so a query's reason never comes
#                     from a table on another source.
#   REFUSED           the router refused this query on this table in a replay under simulation
#   NOT_MERGEABLE     a measure of the query cannot be added up from a rollup
#   DISTINCT_NOT_IN_GRAIN  a distinct count whose field is not in the rollup's grain
#   JOINED_FIELD      a named view returns a joined field under its own path
#   REFUSED_FIELD     a built rollup of this source refused a field the query uses
#   GRAIN_TOO_COARSE  the rollup's grain lacks a field the query groups or filters by
#   MISSING_FIELD     the rollup does not store a measure the query reads
#   JOIN_NOT_STORED   a stored copy answers, but a source the query joins is not stored too
#   COLLATION_PROBE   Publisher's collation probe of the source failed and the query compares strings
#   COLLATION         a replay ran this query live, passing over a table of this kind
# An option can also make a query fail before any table is tried
# (extracts.fails: EXTRACT_JOIN_LIVE, EXTRACT_MISSING_COLUMN), and an option
# none of whose tables serve says so for every query (NO_TABLE_SERVES).
TABLE_MISS_ORDER = ("NOT_LISTED", "NO_PATH_REPORT", "OTHER_SOURCE", "REFUSED", "NOT_MERGEABLE",
                    "DISTINCT_NOT_IN_GRAIN", "JOINED_FIELD", "REFUSED_FIELD", "GRAIN_TOO_COARSE",
                    "MISSING_FIELD", "JOIN_NOT_STORED", "COLLATION_PROBE", "COLLATION")
# Reasons that say only that a table is not for this query, not why it fell short.
NOT_FOR_THIS_QUERY = ("NOT_LISTED", "OTHER_SOURCE")
# When every table of an option was passed over only for one of those.
NO_TABLE_ON_SOURCE = "NO_TABLE_ON_SOURCE"
NOT_LISTED_BY_ANY = "NOT_LISTED"
NO_TABLE_SERVES = "NO_TABLE_SERVES"
# A stage that reads a view by name (`-> by_species`), not one written in braces.
NAMED_VIEW = re.compile(r"->\s*[A-Za-z_]\w*")


def miss_code(reason: str | None) -> str | None:
    """The code at the front of a reason (`GRAIN_TOO_COARSE: ...`)."""
    if not reason:
        return None
    return reason.split(":", 1)[0].strip()


def table_miss(table: dict[str, Any], row: dict[str, Any], *, stored_kinds: Iterable[str],
               code_only=lambda s: s, unstored_joins: Iterable[str] = (),
               probe_gap: str | None = None, replay_refused: dict[str, Any] | None = None) -> str | None:
    """Why `table` does not answer this query, as `CODE: words`, or None when
    it does. The reasons and their order are TABLE_MISS_ORDER's.

    `stored_kinds` are the table kinds that hold a whole source (a stored copy,
    an extract): they answer any query on their source. The rest are the
    option's: `unstored_joins`, the sources the query reads through a join
    that the option does not store; `probe_gap`, why Publisher's collation
    probe of the query's source failed, when it did; `replay_refused`, a
    replay that ran this query live past a table of this kind
    ({"run", "why"}). `code_only` strips comments from query text."""
    if table.get("answers") is not None:
        # A table that answers named queries (a stored result, or a table a
        # model change adds) answers those, whatever its grain.
        return None if row.get("qid") in table["answers"] else "NOT_LISTED: not among the queries it answers"
    shape = row.get("shape")
    if not shape:
        return "NO_PATH_REPORT: no path report for this query, so its source and shape are unknown"
    if shape.get("sourceName") != table["source"]:
        return f"OTHER_SOURCE: the table is on {table['source']}, the query reads {shape.get('sourceName')}"
    if row.get("qid") in (table.get("served_refusals") or []):
        return "REFUSED: refused on this source under simulated materialization"
    rollup = table["kind"] == "rollup"
    if rollup and row.get("unmergeable"):
        return "NOT_MERGEABLE: " + "; ".join(row["unmergeable"])
    lacking = sorted(set(row.get("needs_grain") or []) - set(table.get("grain") or []))
    if rollup and lacking:
        return f"DISTINCT_NOT_IN_GRAIN: a distinct count needs {', '.join(lacking)} in the grain"
    grouped_filtered = set(shape.get("groupedBy") or []) | set(shape.get("filteredBy") or [])
    if table["kind"] not in tuple(stored_kinds):
        # A joined field returned under its own path must carry the notes live's
        # column does. Publisher gives a rollup's stored path columns those
        # notes before any query compiles, so a `group_by: species.x` written in
        # the query is served bare (verified on 0.23.0). It declines only a view
        # the rollup compiled before then, read by name, that returns an
        # annotated path. Which paths are annotated is not read here.
        text = row.get("query") or ""
        bare = sorted(f for f in shape.get("groupedBy") or [] if "." in f
                      and not re.search(r"\w\s+is\s+" + re.escape(f) + r"\b", text))
        if bare and NAMED_VIEW.search(code_only(text)):
            return (f"JOINED_FIELD: the query reads a named view that returns {', '.join(bare)} under its "
                    f"own path, which the router answers live when that joined field is annotated "
                    f"(`group_by: {bare[0]}` written in the query is served)")
        refused = sorted(grouped_filtered & set((table.get("refused_fields") or {}).get(table["source"], [])))
        if refused:
            return f"REFUSED_FIELD: the router refused {', '.join(refused)} on a built rollup"
        missing = sorted(grouped_filtered - set(table["grain"]))
        if missing:
            return f"GRAIN_TOO_COARSE: the grain lacks {', '.join(missing)}"
        # A joined field a filtered measure reads is listed among the
        # measures, but classify_rows moved it to needs_grain: the grain
        # holds it (checked above), so it is no stored measure.
        absent = sorted(set(shape.get("measures") or []) - set(table["measures"])
                        - set(row.get("needs_grain") or []))
        if absent:
            return f"MISSING_FIELD: the table does not store {', '.join(absent)}"
    apart = sorted(unstored_joins) if table["kind"] == "materialized" else []
    if apart:
        return (f"JOIN_NOT_STORED: the query reads {', '.join(apart)} through a join, and this option "
                f"does not store {'it' if len(apart) == 1 else 'them'}")
    if probe_gap and row.get("compares"):
        return (f"COLLATION_PROBE: Publisher's collation probe of {table['source']} did not judge its "
                f"strings ({probe_gap}), so a query comparing {', '.join(row['compares'][:3])} answers live")
    if replay_refused:
        return (f"COLLATION: replay {replay_refused['run']} ran it live, not from a {table['kind']} "
                f"table: {replay_refused['why']}")
    return None
