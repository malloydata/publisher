"""Propose's rules, each in one place. Stdlib only.

Propose makes one change to the model from the Findings. These are its rules:
which findings may be acted on, and the checks every Candidate must pass,
whichever path made it (`eval.py optimize`'s conductor, or a conductor in an agent session running `R candidate`):

  not_working     every target is a working question
  not_actionable  every target is in an open finding owned by the model or a
                  package skill, or, for a search candidate, in an open search
                  finding search can test
  leaked_golden      the edit states no question's key
  repeated_edit   the edit is not one already dropped
  golden_read        the candidate's author read no sealed golden

Every edit states its kind (KINDS_OF_EDIT, `edit_kind`), and a kind brings
its own checks, which a script runs after an agent made the edit
(`edit_refusals`): a define edit names the attested source of the meaning it
adds (`attested_source`), and puts it in the model's files, not only in a
guide; a curate edit leaves the package compiling and the queries people
ran still working; and no edit is measured once the set's sign-off setting
changed during the run (`signoff_changed`). An edit that changed the model's
fields is sent the searches answerers already sent before any
answer of it is paid for (`search_reach`, `unreached`). The script never
writes or chooses the edit.

A latency candidate names the queries it is meant to make faster
(`latency_aims`): the ones given, each a query of the baseline replay, or
else the ones its option's tables are forecast to answer. One that writes an
option already dropped in the run is a repeat (`latency_repeat`).

`check_candidate` runs them and returns each refusal. The golden-read check is
also asked again just before a decision (`R decide`, through record.py's
golden_audit_gate), because a golden can be read after a candidate is recorded: one
function, `golden_reads`, asked from both places.
"""
from __future__ import annotations

import json
import pathlib
import re
import sys
from typing import Any, Callable, Iterable

# The leak check lives with eval-improve, beside the improve script that used
# it first; boxes/__init__ puts eval-loop and eval-answer on the path, not it.
_IMPROVE = pathlib.Path(__file__).resolve().parents[3] / "eval-improve" / "scripts"
if str(_IMPROVE) not in sys.path:
    sys.path.append(str(_IMPROVE))

import attempts  # noqa: E402
import golden_leak  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
from boxes import diagnose_rules, golden_rules, score_rules  # noqa: E402

# The owners an edit in the model's repository can act on: the model's own
# files, and the guides the package ships in its default skill set. Every
# other owner (retrieval, agent-skill, dataset, publisher) is fixed elsewhere.
ACTIONABLE_OWNERS = ("model", "package-skill")
# Speed codes no edit closes: a table to build (TABLE-NOT-BUILT), or a stored
# read that failed at query time (LIVE-FALLBACK), which is the server's log to
# read first.
NO_EDIT_CODES = ("TABLE-NOT-BUILT", "LIVE-FALLBACK")
WORKING_SPLITS = ("dev", None, "")
CHECKS = ("not_working", "not_actionable", "leaked_golden", "repeated_edit", "golden_read")
# The checks an edit's kind adds once the edit is made (edit_refusals).
KIND_CHECKS = ("source_missing", "signoff_changed", "define_outside_model", "curate_compile",
               "curate_workload", "curate_reports", "curate_apps", "search_unreached")

# The kinds of edit (K1 to K5), as the framework names them (eval-loop
# reference/framework.md). When an agent goes around a definition, prefer
# hiding the wrong route, then saying when it is right; never rely on the
# agent remembering. `source` says whether the edit needs an attested source
# (a person or a document that says the business means it). Every quality
# candidate states one of these names (`edit_kind`), kept with it in the record.
KINDS_OF_EDIT = {
    "K1": {"name": "describe", "words": "Describe", "does": "Says what exists, in more or better words",
           "source": "No", "checks": "The search check; one it cannot settle waits for the answer run"},
    "K2": {"name": "structure", "words": "Structure",
           "does": "Builds from defined pieces: a measure over existing fields, a rule moved into a source",
           "source": "No, unless the rule itself is new",
           "checks": "The package compiles. The searches already sent reach a field it added, checked before "
                     "its answer run is paid for"},
    "K3": {"name": "define", "words": "Define",
           "does": "Adds business meaning: a definition, or the default among similar terms",
           "source": "Yes. With none it is flagged to a person; unattended, only a set convention on that term.",
           "checks": "The source is recorded with the edit. The searches already sent reach a field it added, "
                     "checked before its answer run is paid for"},
    "K4": {"name": "curate", "words": "Curate",
           "does": "Removes a wrong route from reach: a private field, a source the package does not publish",
           "source": "Lightly: \"always wrong\" is a business claim",
           "checks": "The whole package still compiles, and the queries people really ran still work "
                     "(the latency loop's workload). Every report of the package still loads its tiles, and "
                     "every model file a data app queries is still queryable"},
    "K5": {"name": "index", "words": "Index", "does": "Makes a field's values searchable",
           "source": "No", "checks": "The search check"},
}
# The kinds that name an attested source. An edit of such a kind with none is
# flagged, not refused (PR1): it states why it goes ahead (`--why`), and is
# kept in the record with no source and the gate UNATTESTED_GATE, so a person
# confirms the definition before anyone relies on it. A script flags and asks
# for a reason; it never decides what the business means.
NEEDS_ATTESTED_SOURCE = ("define",)
UNATTESTED_GATE = "source_missing"
UNATTESTED_WORDS = "No attested source: flagged for a person to confirm"
# What a script checks once an agent made an edit of a kind, by name (EDIT_CHECK_WORDS).
EDIT_CHECKS = {"structure": ("search_reaches",), "define": ("in_the_model", "search_reaches"),
               "curate": ("package_compiles", "workload_runs", "reports_load", "apps_query")}
EDIT_CHECK_WORDS = {
    "in_the_model": "a definition or a default is stated in the model's files (a field's description), "
                    "not only in a package guide",
    "search_reaches": "the searches answerers already sent return every field of a route written for it "
                      "(before its answer run is paid for)",
    "package_compiles": "the whole package still compiles",
    "workload_runs": "the queries people really ran still compile on the edit, each in a model file the "
                     "package still serves",
    # What curation can break that a compile does not show: the compile route is not held to the
    # package's published surface, and a query over a source the edit took off it answers 404.
    "reports_load": "every report of the package still loads its tiles",
    "apps_query": "every model file a data app under public/ queries is still queryable",
    "signoff_unchanged": "the set's sign-off setting is as it was when the run began",
}
# The shortest text that can name a person or a document.
MIN_SOURCE_CHARS = 8

# The search check of an edit before its paid answer check (K2, K3). One
# rule, and it is Propose's: Propose is the first box whose input holds the
# edit, its kind and what it changed. What it reads are facts other boxes
# already made and are not judged again here: the served edit's fields (Pin),
# the routes written again for it (Golden), and the search status of each
# aimed question when the searches answerers already sent are sent to the edit
# (Measure and Score: score_search's verdict).
#
# It runs for an edit that changed the model's fields (`search_reach`): its
# aimed questions get new routes, and a route that reads a field no stored
# search returns will be asked of answerers who never see that field. An edit
# that changed none (a guide, a convention, words in a description) gets none
# here: the stored searches have no new field to reach.
#
# Each stored try is read on its own (`unreached`): answerers do not all
# search alike, and paid run 7's edit was reached by the one try that had
# searched for a season and by none of the others. A field that did not come
# back is still within reach when a description that did come back names it:
# the answerer reads that name and can ask for it. A field neither returned
# nor named is one the answerer never sees.
#
# The edit is held to what it changed. A field the model already had, which
# the same try's searches did not return before the edit either, is not the
# edit's doing: that answerer found it another way (it listed the source),
# and will again. Such a field is said, and stops nothing (`unchanged`).
# Paid run 8's define edit was right on every paid try; sent the scope the
# answerers sent, the check read `total_sales` as not returned for "total
# sales revenue", as it was not on the base. A field the edit added, or one
# that came back before and no longer does, is held.
SEARCH_REACH_GATE = "search_unreached"
# The kinds that change the model's fields by what they are: read only when
# the fields of the model an edit stands on were never stored, so the two
# versions cannot be compared.
FIELD_CHANGING_KINDS = ("structure", "define", "curate")
# The search statuses (score_search.STATUSES) that say a stored try's calls
# returned every field of one route on one source: by the first search, a
# later one or a listing (score_rules.SEARCH_GOT_FIELDS).
REACHED_STATUSES = score_rules.SEARCH_GOT_FIELDS
# The status of a try whose calls never did.
UNREACHED_STATUS = "never"
# How the stop begins, so a caller with nobody to give a reason can tell it from another refusal.
UNREACHED_WORDS = "the searches answerers already sent do not return a field the edit's new route needs"
# The kind whose edit is an answer candidate by what it is: a define edit adds business meaning, so its
# test is the answer check, after this check, never the search rule. A structure edit opened
# while the search phase is open stays a search candidate (a dimension declared so that search finds a
# joined field is decided by the search rule, with no answer run paid for); opened after it, it gets this check too.
ANSWER_KINDS = ("define",)


# ------------------------------------------------------------------ the kind of an edit

def edit_kind(said: str | None) -> tuple[str | None, str | None]:
    """(the KINDS_OF_EDIT name, None), or (None, why not): every edit states
    its kind, in one of the framework's names."""
    names = [k["name"] for k in KINDS_OF_EDIT.values()]
    name = (said or "").strip().lower()
    if name in names:
        return name, None
    if not name:
        return None, "every edit states its kind: " + ", ".join(names)
    return None, f"Invalid edit kind {said!r}: expected one of {', '.join(names)}"


def attested_source(kind: str, said: str | None, conventions: Any = ()) -> tuple[str, str | None]:
    """(the attested source kept with the edit, None), or ("", why there is
    none). A kind in NEEDS_ATTESTED_SOURCE adds business meaning, which the
    loop cannot invent: it names who or what says the business means it. That
    is one of the set's conventions, by its `id` (set.json `conventions`,
    whose own source must say who or which document, and when), or the person
    or the document in words. Another kind needs none; one it gives is kept.

    With nothing said the edit is flagged (`unattested`): a reason lets it go
    ahead. Something said that names no source is an invalid value: it is
    refused, and never kept as a source."""
    text = " ".join((said or "").split())
    if kind not in NEEDS_ATTESTED_SOURCE:
        return text, None
    if not text:
        return "", (f"a {kind} edit adds business meaning, and names no attested source. The loop cannot "
                    f"invent what the business means: a person or a document says it")
    for c in conventions or ():
        if isinstance(c, dict) and c.get("id") == text:
            src = c.get("source") if isinstance(c.get("source"), dict) else {}
            who = src.get("by") or src.get("document")
            if not who:
                return "", (f"the set's convention {text!r} names no source of its own (who or which document "
                            f"says so), so it attests nothing")
            return f"{CONVENTION_SOURCE}{text}: {who}" + (f", {src['when']}" if src.get("when") else ""), None
    if len(text) < MIN_SOURCE_CHARS:
        return "", (f"{text!r} names neither a convention of the set nor a person or a document")
    return text, None


def attested_sources(kind: str, said: Iterable[str] | str | None, conventions: Any = ()
                     ) -> tuple[str, str | None, list[tuple[str, str]]]:
    """(the attested sources kept with the edit, joined by "; ", None, how
    each value was read), or ("", why there is none, []). `said` is every
    source the edit names (`--attested-by` may be given more than once). Each
    value is read by `attested_source`: one that is a convention id of the
    set is `convention`; a value whose comma-separated parts are all
    convention ids is each of those conventions; anything else is taken as
    `words`, a person or a document. One value that names nobody refuses the
    lot. The caller prints how each was read, so a mistyped id is seen."""
    values = [said] if isinstance(said, str) else list(said or [])
    values = [v for v in (" ".join(str(x).split()) for x in values) if v]
    ids = {c.get("id") for c in conventions or () if isinstance(c, dict)}
    out: list[str] = []
    how: list[tuple[str, str]] = []
    for v in values:
        parts = [p.strip() for p in v.split(",") if p.strip()]
        each = parts if len(parts) > 1 and all(p in ids for p in parts) else [v]
        for x in each:
            src, why = attested_source(kind, x, conventions)
            if why:
                return "", why, []
            out += [src] if src not in out else []
            how.append((x, "convention" if x in ids else "words"))
    if not out:
        return attested_source(kind, "", conventions) + ([],)
    return "; ".join(out), None, how


# How an attested source that is a convention of the set is kept with the edit (attested_source).
CONVENTION_SOURCE = "the set's convention "


def attested_conventions(source: str | None, conventions: Any = ()) -> list[str]:
    """The ids of the set's conventions an edit attests, read back from the
    attested source kept with it (`attested_sources`: each source joined by
    "; ", a convention as "the set's convention <id>: <who>", or its id
    alone for an edit of a kind that needs no attested source). A person or a
    document named in words is no convention of the set. The overfit note
    counts these and no other (compare_rules.edit_touched)."""
    ids = sorted((str(c.get("id")) for c in conventions or () if isinstance(c, dict) and c.get("id")),
                 key=len, reverse=True)
    out: list[str] = []
    for part in str(source or "").split("; "):
        # An edit of a kind that needs no attested source keeps what it named as it was said: the id alone.
        rest = part[len(CONVENTION_SOURCE):] if part.startswith(CONVENTION_SOURCE) else part.strip()
        hit = next((i for i in ids if rest == i or (part.startswith(CONVENTION_SOURCE) and rest.startswith(i + ":"))),
                   None)
        if hit and hit not in out:
            out.append(hit)
    return out


def attested_how(how: Iterable[tuple[str, str]]) -> str:
    """How each attested source an edit named was read, in words (`attested_sources`)."""
    how = list(how)
    ids = [v for v, k in how if k == "convention"]
    words = [v for v, k in how if k == "words"]
    return "; ".join(x for x in (
        f"matched to the set's conventions: {', '.join(ids)}" if ids else "",
        "taken as a person or a document, not a convention of the set: " + ", ".join(f'"{w}"' for w in words)
        if words else "") if x)


def unattested(kind: str | None, source: str | None) -> bool:
    """Is this an edit of a kind that names an attested source, with none?
    Then it is flagged to a person (UNATTESTED_WORDS, UNATTESTED_GATE)."""
    return kind in NEEDS_ATTESTED_SOURCE and not (source or "").strip()


# A name a model text gives something: a field, a join, a source. `x is null` is a test, not a name.
_NAMED = re.compile(r"([\w.]+)`?\s+is\s+(?!(?:not\s+)?null\b)", re.I)


def adds_field(diff: str | None) -> bool:
    """Whether an edit gives a name in a model file that it does not also take away: a field, or what holds
    one. Read off the diff, so it asks no server and needs nobody's word. No diff to read counts as yes."""
    if diff is None:
        return True
    names: dict[str, set[str]] = {"+": set(), "-": set()}
    file, text = "", {"+": [], "-": []}
    for line in [*diff.splitlines(), "diff --git"]:
        if line.startswith("diff --git"):
            if file.endswith((".malloy", ".malloynb")):
                for k, ls in text.items():
                    names[k] |= set(_NAMED.findall("\n".join(x for x in ls if not x.lstrip().startswith(("#", "//", "--")))))
            file, text = line.rsplit(" b/", 1)[-1], {"+": [], "-": []}
        elif line[:1] in text and not line.startswith(("+++", "---")):
            text[line[0]].append(line[1:])
    return bool(names["+"] - names["-"])


def unattended_define(kind: str | None, source: str | None, conventions: Any = (), *,
                      goldens: Iterable[dict[str, Any] | None] = (), findings: Iterable[dict[str, Any]] = (),
                      fixed: Iterable[str] = (), new_field: bool = False) -> dict[str, Any] | None:
    """The refusal of an edit that says what a term means in a run no person conducts, or None. It is one when
    its author calls it `define`, and, whatever its author calls it, when it adds a field (`new_field`,
    adds_field) while a question it aims at rests on a term nobody defines: its golden says so (`goldens`, those
    of its targets), or its diagnosis does (`findings`, the open ones that name a target; undefined_by, `fixed`).

    `source` is the attested source kept with the edit (`attested_source`, `attested_sources`). Every part of
    it must be a convention of the set, named by its id, that such a golden cites or that is of a term nobody
    defines: a person wrote that one down, about this, before the run. Another convention, a person or a
    document in words is the agent's own word for it, and a reason is too, so none lets the edit through. An
    attended run never asks: there a person reads what the agent names."""
    goldens = [g for g in goldens if g]
    terms = {one_line(t).casefold() for g in goldens for t in golden_rules.undefined_terms(g)}
    lacks = [t for t in (undefined_by(f, fixed) for f in findings) if t is not None]
    named = kind in NEEDS_ATTESTED_SOURCE
    if not named and not (new_field and (terms or lacks)):
        return None
    terms = (terms | {t.casefold() for t in lacks}) - {""}
    rest = " ".join((source or "").split())
    cited = {str(d.get("convention")) for g in goldens for d in g.get("definitions") or [] if isinstance(d, dict)}
    ids = [str(c["id"]) for c in conventions or () if isinstance(c, dict) and c.get("id")
           and (str(c["id"]) in cited or one_line(c.get("term")).casefold() in terms)
           and attested_source(NEEDS_ATTESTED_SOURCE[0], str(c["id"]), conventions)[0]]
    # Matched as they were kept, longest first: a convention's own source may hold a "; ".
    kept = sorted((attested_source(kind, i, conventions)[0] for i in ids), key=len, reverse=True)
    while rest:
        hit = next((k for k in kept if rest == k or rest.startswith(k + "; ")), None)
        if hit is None:
            break
        rest = rest[len(hit):].removeprefix("; ")
        if not rest:
            return None
    return refusal(UNATTESTED_GATE, ("" if named else f"this {kind} edit adds a field, and a question it aims at rests "
                   f"on a term nobody defines, by its golden or its diagnosis, so it says what the term means. ")
                   + "In an unattended run a define edit rests on a convention of the set, named by its id, that the "
                   "question's golden cites or that is of the term, and on nothing else: no person is here to "
                   "confirm any other source.",
                   "leave the term as it is and go on with another edit. The run proposes the definition itself "
                   "once its last decision is made (R definitions), for a person to approve in the pull request",
                   passable=False)


def search_reach(kind: str | None, fields_changed: bool | None, only_removed: bool = False) -> tuple[bool, str]:
    """(does the search check run before this edit's answer run, why).
    `fields_changed`: whether the served edit's fields differ from those of
    the model it stands on; None when they were never stored, and then the
    kind says (FIELD_CHANGING_KINDS). `only_removed`: they differ, and the
    edit added none: it took fields out of what the model publishes (a
    curate edit that publishes fewer sources). Then no route can read a field
    the old routes could not, so none is written again and there is no new
    field to reach. The script decides this; nobody passes a flag to skip it."""
    if only_removed:
        return False, (f"{'a ' + kind if kind else 'an'} edit that only took fields out of what the model "
                       f"publishes: it added none, so no route was written again and the searches already sent "
                       f"have no new field to reach. A stored route that no longer runs is written again, as "
                       f"after any edit")
    changed = fields_changed if fields_changed is not None else (kind or "") in FIELD_CHANGING_KINDS
    if changed:
        return True, ("the edit changed the model's fields" if fields_changed is not None else
                      f"a {kind} edit changes the model's fields")
    return False, (f"{'a ' + kind if kind else 'an'} edit that changed none of the model's fields: no route was "
                   f"written again, so the searches already sent have no new field to reach. A guide or a "
                   f"convention is tested by the answer run")


def unreached(questions: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The aimed questions whose new route the searches already sent do not
    reach, each {"qid", "missing", "searched", "tries", "of"}. `questions`
    are the aimed questions whose routes were written again on the edit, each
    {"qid", "tries": [one for each stored try that searched for it]}, a try
    being {"status" (Score's search status of it on the served edit),
    "missing" (the needs of its closest route that did not come back on their
    source), "named" (those of them a description that came back names),
    "unchanged" (those of them the model already had and the same try's
    searches did not return before the edit either), "searched" (the search
    texts that were sent)}. A question given as one try (its own `status`,
    `missing`, `searched`) is read as that try.

    A try does not reach the route when its status is `never` and a need
    neither came back, nor is named in what came back, nor was out of reach
    of the same searches before the edit. The question is
    unreached when any stored try is; the first such try is the one named,
    with how many tries of how many. A question with nothing to find, or one
    that could not be judged, is said by its own status."""
    out = []
    for q in questions:
        tries = q.get("tries") if q.get("tries") is not None else [q]
        lost = [(t, [n for n in t.get("missing") or []
                     if n not in (t.get("named") or []) and n not in (t.get("unchanged") or [])])
                for t in tries if t.get("status") == UNREACHED_STATUS]
        lost = [(t, ns) for t, ns in lost if ns]
        if lost:
            t, ns = lost[0]
            out.append({"qid": q["qid"], "missing": ns, "searched": list(t.get("searched") or []),
                        "tries": len(lost), "of": len(tries)})
    return out


def reach_refusal(reach: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """The refusal for an edit whose new route the stored searches do not
    reach (`unreached`), or None. A reason passes it: the conductor may know
    the answerer will find the field another way, such as a package guide the
    same edit changed."""
    missed = unreached(reach)
    if not missed:
        return None
    each = "; ".join(f"{m['qid']}: {', '.join(m['missing']) or 'a need of its route'} did not come back, and no "
                     f"description that came back names it,"
                     + (" for the searches " + ", ".join(f'"{t}"' for t in m["searched"]) if m["searched"] else "")
                     + (f" ({m['tries']} of the {m['of']} stored tries)" if m["of"] > 1 else "")
                     for m in missed)
    return refusal(SEARCH_REACH_GATE,
                   f"{UNREACHED_WORDS}. {each}. An answerer that searches the same way will not see it, so the answer run would "
                   f"be paid to fail for that reason.",
                   "make those words reach the field. For a field the edit added: add the words to its #(doc), or "
                   "tag it #(index) when a value names it. For a field the model already had: the edit moved "
                   "another field above it for those words, so take the words out of that field's #(doc), or "
                   "name the field in a description that does come back. Or say in the package's search guide "
                   "what to search for. Then reload and R measure again: no answer run is paid for the check",
                   passable=True, qid=missed[0]["qid"])


def edit_files(diff: str | None) -> list[str]:
    """The files a unified diff changes."""
    return [m.group(1) for m in re.finditer(r"^diff --git a/.* b/(.*)$", diff or "", re.M)]


def signoff_changed(pinned: dict[str, Any] | None, now: dict[str, Any] | None) -> str | None:
    """Why the set's sign-off setting stops an edit, or None: it is not what
    the run pinned when it began (golden_rules.signoff's reading, `by` and
    `turnedOnBy`). Only a person changes who signs off, and never during a run."""
    if pinned is None or now is None:
        return None
    was = (pinned.get("by") or "person", pinned.get("turnedOnBy") or "")
    is_ = (now.get("by") or "person", now.get("turnedOnBy") or "")
    if was == is_:
        return None
    return (f"the set's [signoff] setting changed during this run (it was {was[0]}"
            + (f", turned on by {was[1]}" if was[1] else "") + f"; it is now {is_[0]}"
            + (f", turned on by {is_[1]}" if is_[1] else "") + ")")


def edit_refusals(kind: str | None, *, diff: str | None = None, compile_errors: list[str] | None = None,
                  workload: dict[str, Any] | None = None, signoff: str | None = None,
                  reach: Iterable[dict[str, Any]] | None = None, reports: dict[str, Any] | None = None,
                  apps: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """What a script found wrong with an edit an agent made, by its kind
    (EDIT_CHECKS), as `refusal`s; empty when it passes. It never changes the
    edit.

    `diff` is the edit as it stands. `compile_errors` are the errors of a
    whole-package compile on the edit (None: it was not run). `workload` is
    {"queries": how many of the queries people ran were compiled on the edit,
    "failed": [{"qid", "why"}], "missing": why there is no workload to check}
    (None: not run). `reports` is {"reports", "tiles", "failed": [{"report",
    "tile", "why"}], "missing"}: each report's tiles run on the edit. `apps`
    is {"models", "failed": [{"model", "why"}], "missing"}: each model file a
    data app names, asked of the server (both edit_checks.py; None: not run).
    `signoff` is `signoff_changed`'s text. `reach` is what
    the search check of the served edit read for each aimed question
    whose routes were written again (`unreached`; None: not run). It is read
    whatever the stated kind: the fields are a fact, the kind is what the
    agent said.

    A changed sign-off setting and a package that does not compile cannot be
    passed. A workload query that stopped compiling, a curate edit with no
    workload to check, a report tile that no longer loads, a data app's model
    file that is no longer queryable (or a data app the script cannot read),
    and a define edit that touches no model file each ask for a reason
    (`--why`): a person may know the query was always wrong, that the report
    is retired, or that the rule spans fields and belongs in a guide."""
    out: list[dict[str, Any]] = []
    if signoff:
        out.append(refusal("signoff_changed", signoff + ", so no edit is measured or decided.",
                           "put [signoff] in the set's eval.toml back as it was; a person changes it "
                           "between runs, never an edit or the loop", passable=False))
    checks = EDIT_CHECKS.get(kind or "", ())
    if "in_the_model" in checks and (diff or "").strip():
        files = edit_files(diff)
        if files and not any(f.endswith(".malloy") for f in files):
            out.append(refusal("define_outside_model",
                               f"a define edit that changes no model file ({', '.join(files[:4])}): a definition or "
                               f"a default among similar terms belongs in the field's description in the model, "
                               f"which reaches every agent, not only in a package guide.",
                               "state it in the field's #(doc); keep the guide for a rule that spans fields",
                               passable=True))
    if "package_compiles" in checks and compile_errors:
        out.append(refusal("curate_compile",
                           f"the package does not compile with the curate edit: {'; '.join(compile_errors[:3])}"
                           + (f" (and {len(compile_errors) - 3} more)" if len(compile_errors) > 3 else "") + ".",
                           "fix what still reads the field or source you removed from reach, then reload",
                           passable=False))
    if "workload_runs" in checks and workload is not None:
        failed = workload.get("failed") or []
        if failed:
            f = failed[0]
            out.append(refusal("curate_workload",
                               f"{len(failed)} of {workload.get('queries')} queries people ran no longer "
                               f"work on the curate edit (first: {f.get('qid')}: {f.get('why')}).",
                               "keep what those queries read in reach, in the model file they are sent to; or "
                               "say why each was always wrong to run, or who moves them to the file the package "
                               "now publishes",
                               passable=True))
        elif workload.get("missing"):
            out.append(refusal("curate_workload",
                               f"the curate edit was not checked against the queries people ran: "
                               f"{workload['missing']}.",
                               "name the workload (the latency loop's workload.jsonl) with --workload, or put "
                               "it in the set's folder; or say why hiding this breaks nobody's query",
                               passable=True))
    if "reports_load" in checks and reports is not None:
        failed = reports.get("failed") or []
        if failed:
            f = failed[0]
            out.append(refusal("curate_reports",
                               f"{len(failed)} of {reports.get('tiles')} tiles of the package's reports no longer "
                               f"load on the curate edit (first: {f.get('report')}, {f.get('tile') or 'its page'}: "
                               f"{f.get('why')}).",
                               "publish the source that tile reads (export it from index.malloy), or build the "
                               "report's own source on a published one; or say why the report is retired",
                               passable=True))
        elif reports.get("missing"):
            out.append(refusal("curate_reports",
                               f"the curate edit was not checked against the package's reports: "
                               f"{reports['missing']}.",
                               "serve the edit and check again; or say why no report reads what the edit hides",
                               passable=True))
    if "apps_query" in checks and apps is not None:
        failed = apps.get("failed") or []
        if failed:
            f = failed[0]
            out.append(refusal("curate_apps",
                               f"{len(failed)} of {len(apps.get('models') or [])} model files a data app under "
                               f"public/ queries are no longer queryable on the curate edit (first: "
                               f"{f.get('model')}: {f.get('why')}).",
                               "export what the app queries from index.malloy and point the app at that file, or "
                               "move its queries to a published source; or say why the app is retired",
                               passable=True))
        elif apps.get("missing"):
            out.append(refusal("curate_apps",
                               f"the curate edit was not checked against the package's data app: "
                               f"{apps['missing']}.",
                               "say which model files the app queries and that each still answers (--why)",
                               passable=True))
    if reach is not None:
        r = reach_refusal(reach)
        out += [r] if r else []
    return out


# ------------------------------------------------------------------ which findings

def statuses(events: Iterable[dict[str, Any]]) -> dict[str, str]:
    """Each issue's latest status, from its issue_status events."""
    out: dict[str, str] = {}
    for e in events:
        if e.get("kind") == "issue_status" and e.get("issue_id"):
            out[e["issue_id"]] = e.get("status") or ""
    return out


def is_open(issue: dict[str, Any], status: dict[str, str]) -> bool:
    """Open when its latest status event says `open`. Every finding is
    written with one (diagnose.py, perf_findings.py)."""
    return status.get(issue.get("issue_id") or "") == "open"


def open_findings(events: list[dict[str, Any]], *, kind: str | None = None,
                  owners: tuple[str, ...] = ACTIONABLE_OWNERS) -> list[dict[str, Any]]:
    """The open findings an edit may act on, in event order: owned by one of
    `owners`, the root cause (diagnose_rules.standing), of `kind` (`quality`, or `performance` for a speed finding;
    None for both), and, for a speed finding, of a code an edit can close."""
    status = statuses(events)
    out = []
    for e in events:
        if e.get("kind") != "issue" or e.get("owner") not in owners or not is_open(e, status):
            continue
        if diagnose_rules.standing(e) in diagnose_rules.NOT_ROOT_CAUSE:
            continue
        perf = diagnose_rules.kind_of(e) == "performance"
        if kind == "quality" and perf or kind == "performance" and not perf:
            continue
        if perf and e.get("primary_code") in NO_EDIT_CODES:
            continue
        out.append(e)
    return out


# ------------------------------------------------------------------ keys in an edit

def golden_keys(cases: dict[str, Any], set_dir: pathlib.Path | None
                ) -> tuple[dict[str, Any], dict[str, list[str]], dict[str, str]]:
    """Every case's key, its golden queries and the answers its rubric and
    mustState accept, for the leak check. A golden whose rows cannot be read is
    left out: there is nothing to look for."""
    keys: dict[str, Any] = {}
    queries: dict[str, list[str]] = {}
    accepted: dict[str, str] = {}
    for qid, c in cases.items():
        g = c.get("golden") or {}
        try:
            keys[qid] = golden_rows.key_value(g, set_dir, qid)
        except golden_rows.GoldenRowsError:
            pass
        # `canonicalQuery` is the field the case format defines; there is no
        # `golden.query`, so reading that left every primary query unchecked.
        qs = [g.get("canonicalQuery"), (g.get("verification") or {}).get("verifyQuery")]
        # And those an agent checked it with (confirm_golden.py), kept in its derivation record.
        confirmed = ((ledger.read_gold_record(set_dir, qid) if set_dir else None) or {}).get("confirmation") or {}
        qs += [confirmed.get("query"), *(x.get("query") for x in confirmed.get("checks") or [])]
        queries[qid] = [q for q in qs if isinstance(q, str)]
        accepted[qid] = golden_leak.accepted_text(g)
    return keys, queries, accepted


HELD_OUT_LEAK = {"qid": None, "heldOut": True, "kind": "value", "found": None, "line": None}


def sealed_leaks(leak: list[dict[str, Any]], held_out: set[str]) -> list[dict[str, Any]]:
    """The leaks as the conductor may see them. A hit on a holdout or test
    case names neither the case nor anything from its record: not its golden, not
    its value, not its golden query. It quotes the EDIT's line, not which
    figure in it matched: naming the figure would let one call test several
    candidate numbers against the held-out goldens at once. One entry per line,
    `heldOut`, which no reason can pass: the edit drops the line's figures or
    rewrites it."""
    out = [x for x in leak if x.get("qid") not in held_out]
    seen = []
    for x in leak:
        if x.get("qid") not in held_out:
            continue
        # A pasted query's text is the held-out record's, so it is not quoted.
        edit = ({"line": x.get("line")} if x.get("kind") == "value"
                else {"kind": x.get("kind")})
        entry = {**HELD_OUT_LEAK, **edit}
        if entry not in seen:
            seen.append(entry)
    return out + seen


def leak_said(x: dict[str, Any]) -> str:
    """One leak in words, never a held-out case's qid or anything from its
    record. A held-out hit quotes the edit's own line, not the figure."""
    if x.get("heldOut"):
        if x.get("line"):
            return (f"an edit states a held-out answer in the line {x['line']!r}: take the figures "
                    f"in that line out")
        if x.get("kind") == "query":
            return "an edit pastes a held-out case's golden query"
        return "an edit states a held-out answer"
    return f"the edit states {x['qid']}'s answer ({x['kind']}: {x['found']})"


def leaks(diff: str, set_dir: pathlib.Path) -> list[dict[str, Any]]:
    """The leaks in `diff` of every golden the set holds, sealed ones included,
    as the conductor may see them (sealed_leaks)."""
    if not (diff or "").strip():
        return []
    cases = {c["qid"]: c for c in ledger.read_cases(set_dir)}
    keys, queries, accepted = golden_keys(cases, set_dir)
    return sealed_leaks(golden_leak.check(diff, keys, queries, accepted),
                        {q for q, c in cases.items() if ledger.is_held_out(c)})


def states_answer(texts: Iterable[str], set_dir: pathlib.Path, known: str = "") -> bool:
    """Whether any of these texts states an answer of the set or holds a golden's query, a held-out one
    included. A person reads them as true, so the rule is `golden_leak.redact`'s, which short figures and text
    values are part of, and not the one an edit's diff is held to (`leaks`). A figure or a word that `known`
    holds as it is written does not count."""
    cases = {c["qid"]: c for c in ledger.read_cases(set_dir)}
    keys, queries, accepted = golden_keys(cases, set_dir)
    pairs = [(keys.get(q), accepted.get(q, "")) for q in cases]
    texts = [t for t in texts if t]
    pasted = golden_leak.check("\n".join("+" + x for t in texts for x in t.splitlines()), {}, queries)
    return bool(pasted) or any(golden_leak.stated(t, pairs, known) for t in texts)


# ------------------------------------------------------------------ definitions proposed at the end of a run

# A term nobody defined stops no run, and the loop never decides what it
# means. Once the last decision is made, the run proposes a definition for a
# person to approve (definitions.py, `R definitions`). These are its rules.

# The diagnose codes that say a definition is not in the model
# (diagnose_rules' X7 and X8): the finding's `subject` names the term.
MISSING_DEFINITION, UNDEFINED_TERM = "MISSING", "UNDEFINED-TERM"
# What a definition may rest on, strongest first, and how each is named to a person.
EVIDENCE_KINDS = {"docs": "the package's own documents", "query": "a query people ran",
                  "field": "a field the model has", "data": "a pattern in the data"}
# Evidence that alone makes a definition a guess, and what the pull request then says.
WEAK_EVIDENCE = ("data",)
WEAK_WORDS = "Weak: this rests only on patterns in the data, so read it as a guess"
# The kinds of field a definition is. A view answers one question; it defines nothing.
DEFINITION_FIELDS = ("dimension", "measure")


def one_line(text: Any) -> str:
    return " ".join(str(text or "").split())


def undefined_terms(cases: Iterable[dict[str, Any]], findings: Iterable[dict[str, Any]], conventions: Any = (),
                    fixed: Iterable[str] = (), defined: Iterable[Iterable[str]] = ()) -> list[dict[str, Any]]:
    """The terms of this run nobody has defined: [{"term", "qids"}], working
    questions only. A golden says so (a definition whose source is `nobody`;
    its term is read and nothing else of it), or an open finding does
    (MISSING_DEFINITION, UNDEFINED_TERM). A term the set's conventions define
    is left out, and so is one a kept define edit defined: `defined` holds the
    questions each aimed at, and its term is the one missing definition found
    on them (with several, nobody says which it wrote, so each is asked about).
    A missing definition whose questions are all in `fixed` is left out too: a
    kept edit aimed at them and closed it."""
    working = {c["qid"]: c for c in cases if c.get("split") in WORKING_SPLITS}
    fixed, findings = set(fixed), list(findings)
    settled = {bare_term(c.get("term")) for c in conventions or () if isinstance(c, dict)}
    for targets in map(set, defined):
        wrote = {bare_term(undefined_by(f)) for f in findings
                 if f.get("primary_code") == MISSING_DEFINITION and targets & set(f.get("qids") or [])}
        settled |= wrote if len(wrote) == 1 else set()
    out: dict[str, dict[str, Any]] = {}

    def add(term: Any, qids: Iterable[str]) -> None:
        term, qids = one_line(term), [q for q in qids if q in working]
        if term and qids and bare_term(term) not in settled:
            e = out.setdefault(term.casefold(), {"term": term, "qids": []})
            e["qids"] += [q for q in qids if q not in e["qids"]]
    for qid, c in working.items():
        for d in (c.get("golden") or {}).get("definitions") or []:
            if isinstance(d, dict) and d.get("source") == "nobody":
                add(d.get("term"), [qid])
    for f in findings:
        add(undefined_by(f, fixed), f.get("qids") or [])
    return list(out.values())


def bare_term(text: Any) -> str:
    """A term as two texts that name it are compared: without the note in brackets a finding adds after it
    ("summer (sales season dates)"), or the word "term:" before it."""
    return re.sub(r"^term: *| *\([^()]*\)$", "", one_line(text).casefold())


def undefined_by(finding: dict[str, Any], fixed: Iterable[str] = ()) -> str | None:
    """The term whose missing definition an open finding gives as the cause ("" when it names none), None when
    its cause is another. A missing definition whose questions are all in `fixed` is closed: a kept edit aimed
    at them."""
    code, term = finding.get("primary_code"), one_line(finding.get("subject"))
    if code != UNDEFINED_TERM and not (code == MISSING_DEFINITION and set(finding.get("qids") or []) - set(fixed)):
        return None
    # The judge names a term as "term, on source" (eval-judge's model_gap): the term is the part before the source.
    term = re.sub(r", on [\w.]+$", "", term)
    if re.fullmatch(r"[\w:.]+", term):
        term = re.split(r"[:.]", term)[-1].replace("_", " ")  # a field's name (`orders:net_revenue`), in words
    return term


def proposal(said: dict[str, Any], term: dict[str, Any], *, docs: dict[str, str], queries: Iterable[str],
             fields: Iterable[str]) -> dict[str, Any]:
    """One term's proposal as a person will read it, from what the agent said.
    Evidence is kept only when it is there: words of a document that are in
    that document (`docs`: path -> text), a query by an id it was given, a
    field the model has (`source.field`). A pattern in the data cannot be
    looked up, and is weak. With no evidence left, or no rule or edit, there
    is a question for a person and no edit."""
    queries, fields = set(queries), set(fields)

    def there(e: dict[str, Any]) -> bool:
        where, says = one_line(e.get("where")), one_line(e.get("says"))
        if e.get("kind") == "docs":
            return bool(says) and says.casefold() in one_line(docs.get(where)).casefold()
        return bool(says and where) and (e.get("kind") == "data" or where in {"query": queries, "field": fields}.get(
            e.get("kind"), ()))
    order = list(EVIDENCE_KINDS)
    given = [e for e in said.get("evidence") or [] if isinstance(e, dict)]
    evidence = sorted(({"kind": e["kind"], "where": one_line(e["where"]), "says": one_line(e["says"])}
                       for e in given if there(e)), key=lambda e: order.index(e["kind"]))
    out = {"term": term["term"], "questions": list(term["qids"])}
    readings = [one_line(r) for r in said.get("readings") or [] if one_line(r)]
    edit = [e for e in said.get("edit") or [] if isinstance(e, dict)]
    if evidence and one_line(said.get("rule")) and edit:
        return {**out, "rule": one_line(said["rule"]), "readings": readings, "evidence": evidence, "edit": edit,
                "weak": all(e["kind"] in WEAK_EVIDENCE for e in evidence)}
    return {**out, "readings": readings,
            "question": one_line(said.get("question")) or f"What does \"{term['term']}\" mean here?"}


# Malloy's comments, strings, quoted names, times and annotations, whichever opens first: what a reading of the
# code must not take a word or a bracket from. An annotation opens at any `#`, a space before it or not.
_NOT_CODE = re.compile(r"""/\*.*?\*/|//[^\n]*|--[^\n]*|\#[^\n]*|@\d[\w.\-]*(?::\d\d[\w.]*)*(?: \d\d:\d\d(?::\d\d[\w.]*)?)?"""
                       r"""|\"{3}.*?\"{3}|'(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*"|`[^`\n]*`""", re.S | re.M)
_FIELD_STATEMENT = re.compile(r"\s*(?:(?:public|internal|private)\s+)?(?:dimension|measure)\s*:(?!:)", re.I)
_STATEMENT = re.compile(r"\s*(?:\}|$|(?:(?:public|internal|private)\s+)?[a-z_]\w*\s*:(?!:))", re.I)
# What spans lines, or could be left open, so that a line after it is no longer read as it was.
_SPANS_LINES = ("/*", "*/", "#|", "|#", '"""')


def _code(text: str) -> str:
    """Malloy text with each string and quoted name as `x`, and no comment or annotation."""
    return _NOT_CODE.sub(lambda m: "x" if m.group(0)[0] in "'\"`@" else " ", text)


# How a line that is only a description or a comment starts, how a block does (`#|(doc) ... |#`), and a string of
# more than one line.
_DOC_LINE = re.compile(r'##?(?:\(doc\)|")|//|--')
_BLOCK_LINE = re.compile(r"(##?)\|")
_TRIPLES = ("'''", '"""')
_TRIPLE = re.compile(r"'{3}|\"{3}")
_UNCLEAR = re.compile(r"\\['\"]{3}|'{4}|\"{4}|%\{")   # escaped, with a plain quote beside it, or Malloy inside SQL
# A character some readers end a line at and others do not.
_ODD_BREAK = re.compile("[\x0b\x0c\x1c-\x1e\x85\u2028\u2029]|\r(?!\n)")


def _undescribed(text: str) -> list[str] | None:
    """The lines of a model file without those that are nothing but a description (`#(doc)`, `#"`, for a field, a
    source or the file, on a line or as a block) or a comment. Any other annotation stays: it can hide a field, index
    its values or say who may query it. None when a line leaves unsure where a description or a string starts or ends:
    this reads whole lines and is no parser, so what it cannot tell is never called a description."""
    if _ODD_BREAK.search(text):
        return None
    out, closes, keep, indent = [], "", True, ""   # inside a block, a comment or a string: what ends it, whether it stays
    for raw in text.splitlines(keepends=True):
        line, at = raw.strip(), raw[:len(raw) - len(raw.lstrip())]
        if closes:
            if closes in _TRIPLES:
                n = len(_TRIPLE.findall(line))
                if n > 1 or n and closes not in line or _UNCLEAR.search(line):
                    return None
                ends = n == 1
            else:
                ends = line.startswith(closes) if closes != "*/" else closes in line
                if ends and closes != "*/" and at != indent:
                    return None   # Malloy ends a block only at the indent it began at
                if ends and not (line == closes or closes == "*/" and line.index(closes) == len(line) - 2):
                    return None
            if keep:
                out.append(raw)   # as it is written: a space in a string is part of it
            closes = "" if ends else closes
        elif not line or _DOC_LINE.match(line):
            continue
        elif block := _BLOCK_LINE.match(line):
            if "|#" in line:
                return None
            indent, closes, keep = at, f"|{block.group(1)}", not line[block.end():].startswith(("(doc)", '"'))
            if keep:
                out.append(line)
        elif line.startswith("/*"):
            if "*/" not in line[2:]:
                closes, keep = "*/", False
            elif line.index("*/", 2) != len(line) - 2:
                return None
        else:
            # A line of code stays as it is written, with any comment after it. One that may open something the lines
            # after it are in, other than a string it plainly opens, is not read further.
            marks = _TRIPLE.findall(line)
            before = line[:_TRIPLE.search(line).start()] if marks else ""
            if (re.search(r"/\*|#\||\|#|\\`", line) or line.count("`") % 2 or len(marks) > 2 or len(set(marks)) > 1 or _UNCLEAR.search(line)
                    or re.search(r"['\"`#\\]|//|--", before)):
                return None
            out.append(raw.lstrip() if len(marks) == 1 else line)
            if len(marks) == 1:
                closes, keep = marks[0], True
    return None if closes else out


def only_describes(changed: Iterable[tuple[str, str | None, str | None]]) -> bool:
    """Whether an edit changed nothing but descriptions, read from the text and never from the kind it was given.
    `changed` holds each file that differs: (path, its text before, its text after), None where there is none. A
    `.md` file (a guide) is a description. A `.malloy` file is one change of descriptions when all else in it is as it was;
    any other file is more than a description, and so is one whose text leaves that unsure, or an edit no file of
    which could be read."""
    changed = list(changed)
    return bool(changed) and all(
        p.endswith(".md") or p.endswith(".malloy") and before is not None and after is not None
        and _undescribed(before) is not None and _undescribed(before) == _undescribed(after) for p, before, after in changed)


def _outside_brackets(code: str) -> str | None:
    """The code that is in no bracket, or None when its brackets do not pair up."""
    out, opened = [], []
    for c in code:
        if c in "([{":
            opened.append({"(": ")", "[": "]", "{": "}"}[c])
        elif c in ")]}":
            if not opened or opened.pop() != c:
                return None
        elif not opened:
            out.append(c)
    return None if opened else "".join(out)


def _last_line(text: str) -> str:
    """Its last line that is no comment."""
    text = _NOT_CODE.sub(lambda m: " " if m.group(0)[0] in "/-" else m.group(0), text)
    return next((x.strip() for x in reversed(text.splitlines()) if x.strip()), "")


def changes_answers(before: str, added: str, after: str) -> str | None:
    """Why `added`, put between `before` and `after` in a model file, may be more than new fields, or None. A
    definition is not measured, so it may hold only whole `dimension:` and `measure:` statements, between
    statements: a `where:` of a source, or a filter put after a field, keeps every line and every field and
    changes what they answer. It holds whole lines, so no comment of its own takes in the code after it and no
    word before it (`private`) is taken from the field it was for."""
    if not added:
        return None
    if any(x in added for x in _SPANS_LINES) or re.search(r"\\['\"`]", added):
        return "write each comment and description it adds on lines that start with `#` or `//`, with no escaped quote"
    if not (re.search(r"(?:\A|\n)[ \t]*\Z", before) or re.match(r"[ \t]*\r?\n", added)) \
            or not (re.search(r"\n[ \t]*\Z", added) or re.match(r"[ \t]*(?:\r?\n|\Z)", after)):
        return "what it adds must be on lines of its own"
    if not added.strip():
        return None
    code = _code(added)
    if not code.strip():
        return "it adds a description to a field the model has, and no field"
    if re.search(r"^\s*##", added, re.M):
        return "it adds a `##` line, which is about the whole file"
    outside = _outside_brackets(code)
    if outside is None:
        return "what it adds does not close each bracket it opens"
    other = [w for w in re.findall(r"([A-Za-z_]\w*)\s*:(?!:)", outside) if w.lower() not in DEFINITION_FIELDS]
    if other:
        return (f"it adds `{other[0]}:`, which can change what the model already answers, and nobody measures a "
                f"definition. It may add only `dimension:` and `measure:`")
    if not _FIELD_STATEMENT.match(code):
        return "what it adds must start with `dimension:` or `measure:`"
    # A description may also be a block, which ends in `|#`.
    if _last_line(before).startswith("#") or _last_line(before).endswith("|#") or _last_line(added).startswith("#"):
        return "it comes between a field and its description"
    if not _STATEMENT.match(_code(after)) or re.search(r"(?:\b(?:public|internal|private)|:)\s*\Z", _code(before), re.I):
        return "it is put in the middle of a statement of the model"
    return None


def definition_edit(edit: list[dict[str, Any]], files: dict[str, str]) -> tuple[dict[str, str], str | None]:
    """(the changed files, None), or ({}, why not): a proposed definition only
    adds fields to a model file the package has (changes_answers), and says
    its rule in a `#(doc)`."""
    out: dict[str, str] = {}
    for e in edit:
        path, old, new = str(e.get("file") or ""), str(e.get("old") or ""), str(e.get("new") or "")
        text = out.get(path, files.get(path))
        if text is None or not path.endswith(".malloy"):
            return {}, f"it edits {path or 'no file'}, which is no model file of the package"
        if not old or text.count(old) != 1:
            return {}, f"the place it names in {path} is not there exactly once"
        if old not in new or old == new:
            return {}, f"it changes or removes what {path} says, and a definition only adds to it"
        if "#(doc)" not in new.replace(old, "", 1):
            return {}, "it adds no #(doc), so nothing in the model states its rule"
        head, tail = text.split(old)
        first, last = new.split(old, 1)
        for before, added, after in ((head, first, old + tail), (head + first + old, last, tail)):
            why = changes_answers(before, added, after)
            if why:
                return {}, why
        out[path] = text.replace(old, new)
    return (out, None) if out else ({}, "it holds no edit")


def new_definition_fields(before: list[dict[str, Any]] | None, after: list[dict[str, Any]] | None
                          ) -> tuple[list[dict[str, Any]], str | None]:
    """(the fields a definition added, None), or ([], why it is no definition),
    from the served model's fields before and after it."""
    if before is None or after is None:
        return [], "the served model's fields could not be read"
    was, now = ({(f["source"], f["name"]) for f in fs} for fs in (before, after))
    new = [f for f in after if (f["source"], f["name"]) not in was]
    if was - now:
        return [], "it took a field away"
    if [f for f in new if f["kind"] not in DEFINITION_FIELDS]:
        return [], "it adds a view, which answers one question and defines nothing"
    return (new, None) if new else ([], "it adds no dimension or measure")


# ------------------------------------------------------------------ the golden-read check

class AuditUnavailable(Exception):
    """The conductor's transcript could not be found among those searched."""

    def __init__(self, msg: str, fix: str):
        super().__init__(msg)
        self.fix = fix


def golden_reads(set_dir: pathlib.Path, *, since: Any, transcripts: list[str] | None = None,
              agent_files: list[pathlib.Path] | None = None, marks: list[Any] = (),
              on_files: Callable[[list[pathlib.Path]], None] | None = None) -> list[dict[str, Any]]:
    """Every read of a sealed golden by the candidate's author since `since`
    (golden_audit.audit's hits; a strong hit is a read). The author's
    transcripts are `agent_files` when `eval.py optimize` conducts (one file
    per call, read whole), else the ones among `transcripts` that carry one
    of the run's `marks`, cut at the last decision (a read after a run was
    decided informed nothing it decided). `on_files` is told which files are
    read. Raises AuditUnavailable when the author's transcript cannot be
    found or read."""
    import golden_audit
    try:
        own = (agent_files if agent_files is not None
               else golden_audit.conductor_files(golden_audit.transcript_files(transcripts or []), list(marks)))
        if on_files:
            on_files(own)
        return golden_audit.audit(set_dir, own, since, scoped=True, before_decision=agent_files is None)
    except golden_audit.NotFound as exc:
        raise AuditUnavailable(
            f"{exc}.", "run R begin --mark in the agent that conducts this run, with its output shown "
            "(no 2>/dev/null, no output sent to a file), so its own transcript holds a mark, then run the "
            "command again; never from another agent") from exc
    except (OSError, ValueError) as exc:
        raise AuditUnavailable(f"{exc}.", "fix what it names and run the command again") from exc


def strong(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [h for h in hits if h.get("strength") == "strong"]


# ------------------------------------------------------------------ the checks

def not_working(targets: list[str], splits: dict[str, Any]) -> list[str]:
    """The targets that are not working questions, or not in the set. With
    no split known at all (a set with no cases file), none."""
    if not splits:
        return []
    return [t for t in targets if t not in splits or splits[t] not in WORKING_SPLITS]


def refusal(check: str, said: str, fix: str, *, passable: bool, qid: str | None = None) -> dict[str, Any]:
    """One check a candidate failed. `passable`: a stated reason (`--why`)
    may go past it; otherwise nothing may."""
    return {"check": check, "said": said, "fix": fix, "passable": passable, "qid": qid}


def check_candidate(*, targets: list[str], splits: dict[str, Any], findings: list[dict[str, Any]] | None,
                    diff: str | None, leaks_of: Callable[[str], list[dict[str, Any]]] | None = None,
                    rejected: list[dict[str, Any]] = (), golden_read: Callable[[], list[dict[str, Any]]] | None = None,
                    search_findings: Iterable[dict[str, Any]] = ()) -> list[dict[str, Any]]:
    """Every check a quality candidate fails, in CHECKS order. Empty when it
    passes them all.

    `targets` are the questions it aims at; `splits` each question's split
    (a question not in it is not in the set). `findings` are the open
    findings of its base runs (`open_findings` over them); None when the
    base was never diagnosed, when the owner check cannot run and the caller
    says so. `diff` is its edit
    from the base, as it stands; `leaks_of(diff)` the leaks in it
    (`leaks`). `rejected` are earlier attempts (attempts.read's rows, and any
    other rejected edit with its `patchSha`). `golden_read()` returns the strong
    reads of a sealed golden by the candidate's author. `search_findings`
    are the open search findings (`cause`, `owner`, `qids`) of a candidate
    the search check will check: a question in one a search edit can act
    on (diagnose_rules.search_fixable) is a target too."""
    out = []
    outside = not_working(targets, splits)
    for t in outside:
        out.append(refusal("not_working", f"{t} is not a working question, so it is never a target.",
                           "name only working (dev) questions in --targets", passable=False, qid=t))
    if findings is not None:
        owned = {q for f in findings if f.get("owner") in ACTIONABLE_OWNERS for q in f.get("qids") or []}
        owned |= {q for f in search_findings if not diagnose_rules.search_fixable(f.get("cause"), f.get("owner"))
                  for q in f.get("qids") or []}
        for t in targets:
            if t not in outside and t not in owned:
                out.append(refusal("not_actionable", f"{t} is in no open finding owned by "
                                   f"{' or '.join(ACTIONABLE_OWNERS)}, so an edit to the model is not "
                                   f"what diagnose says fixes it.",
                                   f"target a question of a model or package-skill finding; or, when you "
                                   f"can say what a model doc would change for the agent, keep it", passable=True, qid=t))
    if (diff or "").strip():
        for x in (leaks_of(diff) if leaks_of else []):
            out.append(refusal("leaked_golden", leak_said(x) + ".",
                               "take the figure or the query out of the edit" + (
                                   "" if x.get("heldOut") else
                                   "; or, when it is a constant of the business and not the answer, say so"),
                               passable=not x.get("heldOut"), qid=x.get("qid")))
        again = attempts.same_edit(list(rejected), diff)
        if again:
            out.append(refusal("repeated_edit", f"the same edit was dropped on {again.get('at')} "
                               f"({again.get('what') or 'no title'}).",
                               "read why it was dropped before paying to drop it again; or say what "
                               "differs this time", passable=True))
    if golden_read is not None:
        hits = golden_read()
        if hits:
            h = hits[0]
            # What the audit can know: a call named the place. It counts that as a read (golden_audit.py).
            out.append(refusal("golden_read", f"a tool call of the candidate's author named a place a held-out "
                               f"golden is kept ({h.get('agent')}, {pathlib.Path(str(h.get('file'))).name} line "
                               f"{h.get('line')}), which the golden audit counts as having read a held-out "
                               f"golden, so the candidate is void.", "start again from a fresh agent session "
                               "that has never read a held-out golden", passable=False))
    return out


# ------------------------------------------------------------------ a latency candidate's tables

def latency_aims(named: list[str], covered: Iterable[str], workload: set[str] | None
                 ) -> tuple[list[str], str | None]:
    """The queries a latency candidate is meant to make faster, checked before
    anything is measured, and why not (None when they hold). `named` are the
    ones it names (--targets); with none named, the ones its option's tables
    are forecast to answer (`covered`, the stored option_query rows).
    `workload` is the baseline replay's query ids, None when it cannot be
    read. Without aims the latency keep rule would keep a table that answers
    any one query of the workload."""
    if named:
        outside = [q for q in named if workload is not None and q not in workload]
        if outside:
            return [], (f"{', '.join(outside)} is not a query of the baseline replay, so the candidate cannot be "
                        f"aimed at it")
        return sorted(set(named)), None
    aims = sorted(set(covered))
    if not aims:
        return [], ("the candidate names no query it is meant to make faster, and its option's forecast answers none "
                    "from a stored table")
    return aims, None


def latency_repeat(option: str, earlier: list[dict[str, Any]]) -> str | None:
    """Why a latency candidate repeats one already dropped (`repeated_edit`),
    or None: `earlier` are this workflow run's candidates (`id`, `option`,
    `last`, `reason`), and one that wrote the same option and was dropped or
    left undecided is a repeat. A repeat goes on only with a reason: what is
    different this time (concepts.md, "Candidate states")."""
    again = [c for c in earlier if c.get("option") == option and c.get("last") in ("dropped", "undecided")]
    if not again:
        return None
    c = again[-1]
    return (f"option {option} was tried in this workflow run and {c['last']}"
            + (f" ({c['reason']})" if c.get("reason") else "") + f" as {c['id']}: say what is different this time.")


def option_mismatch(option: dict[str, Any], before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """What a latency edit's new tables get wrong against the option it names.

    `option` is the stored option row (`kind`, `source`, `grain` as simulate
    writes them: comma-joined, rollup grains joined by "; "). `before` and
    `after` are simulate.declared_tables of the model and of the edit; only
    what the edit adds is compared. Empty when they agree. The agent writes the
    annotation; this only checks it (roles.md, "Who does each step")."""
    name = option.get("option") or "?"
    kinds = {k for k in str(option.get("kind") or "").split(",") if k}
    sources = {x for x in str(option.get("source") or "").split(",") if x}
    grains = [tuple(sorted(g.split(","))) for g in str(option.get("grain") or "").split("; ") if g]
    new_rollups = [r for r in after.get("rollups") or [] if tuple(r) not in {tuple(x) for x in before.get("rollups") or []}]
    out = []
    for g in grains:
        if not any(src in sources and tuple(cols) == g for src, cols in new_rollups):
            out.append(f"the option {name} costs a rollup of {'/'.join(sorted(sources))} at grain {','.join(g)}, "
                       f"which the edit does not declare")
    for src, cols in new_rollups:
        if src not in sources or tuple(cols) not in grains:
            out.append(f"the edit declares a rollup of {src} at grain {','.join(cols)}, which the option {name} "
                       f"did not cost")
    for kind, key, said in (("materialized", "materialized", "stored copy"), ("extract", "extracts", "extract")):
        new = sorted(set(after.get(key) or []) - set(before.get(key) or []))
        for src in new:
            if kind not in kinds or src not in sources:
                out.append(f"the edit declares a{'n' if said[0] in 'ae' else ''} {said} of {src}, which the option "
                           f"{name} did not cost")
        # The row pairs a kind with its source only when it holds one kind.
        if kinds == {kind}:
            for src in sorted(sources - set(new) - set(before.get(key) or [])):
                out.append(f"the option {name} costs a{'n' if said[0] in 'ae' else ''} {said} of {src}, which the "
                           f"edit does not declare")
    return out


# ---- The edit that undoes an edit ----
UNDONE_BY_VERSION = 1


def undone_by(edits: Iterable[dict[str, Any]]) -> dict[str, str]:
    """For each edit a later edit undoes (`model_edit.undoes` names its
    `edit_id`: a candidate's edit, or a flaw a run planted), the candidate
    that undid it: the first, by candidate id."""
    out: dict[str, str] = {}
    for e in sorted(edits, key=lambda e: str(e.get("candidate_id") or "")):
        if e.get("undoes") and e.get("candidate_id"):
            out.setdefault(str(e["undoes"]), str(e["candidate_id"]))
    return out


# ---- The candidate that wrote a simulated option, and the simulation a target's pages show ----
OPTION_WRITER_VERSION = 1


def option_writers(candidates: Iterable[dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
    """For each simulated option a latency candidate of one target wrote, by
    (simulation, option): the candidate the option is shown with, and how
    many wrote it. A kept candidate comes first, then the newest (the highest
    candidate id). Each candidate: `candidate_id`, `kind`, `option_id`,
    `simulation_id`, `kept`."""
    by: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for c in candidates:
        if c.get("kind") == "latency" and c.get("option_id"):
            by.setdefault((str(c.get("simulation_id") or ""), str(c["option_id"])), []).append(c)
    return {k: {"candidate_id": max(cs, key=lambda c: (bool(c.get("kept")), str(c["candidate_id"])))["candidate_id"],
                "candidates": len(cs)} for k, cs in by.items()}


# How the name of a simulation of tables an agent wrote by hand ends (`simulate --tables`, simulate.sim_label). Its
# options are not the run's to choose from. templates/history-package/latency.malloy reads the same ending (hand_written).
HAND_TABLES = "-hand-tables"


def hand_written(simulation: str | None) -> bool:
    """Whether a simulation scored tables an agent wrote by hand, by its name."""
    return str(simulation or "").endswith(HAND_TABLES)


def option_help(options: Iterable[dict[str, Any]]) -> dict[str, list[str]]:
    """Which of these options help, by name: `faster`, the ones within every limit whose tables are forecast to make a
    query faster by more than the noise band; `unknown`, the ones within every limit whose tables answer a query and
    have no forecast that says so. `options` are simulate.py's or the stored rows. Read before any sentence says that
    no table helps: an option can help and not be the simulation's pick."""
    out: dict[str, list[str]] = {"faster": [], "unknown": []}
    for o in options:
        if not has_tables(o) or str(o.get("feasible")).lower() in ("false", "no") or str(o.get("covered")) in ("0", "0.0"):
            continue
        n = o.get("faster_queries")
        if n in (None, ""):
            out["unknown"].append(str(o["option"]))
        elif float(n) > 0:
            out["faster"].append(str(o["option"]))
    return out


def has_tables(option: dict[str, Any] | None) -> bool:
    """Whether an option builds any table: false for the model as it is, and for a search that picked none."""
    return bool(option) and (option.get("kind") or "none") != "none"


def option_help_words(found: dict[str, list[str]]) -> str:
    """option_help in words, the first few options named. Empty when none helps."""
    def named(xs: list[str]) -> str:
        return ", ".join(xs[:3]) + (f" and {len(xs) - 3} more" if len(xs) > 3 else "")
    return "; ".join(filter(None, (
        found["faster"] and f"forecast to make a query faster within the limits: {named(found['faster'])}",
        found["unknown"] and f"answers a query, how fast is not known: {named(found['unknown'])}")))


def shown_simulation(simulations: Iterable[dict[str, Any]], candidates: Iterable[dict[str, Any]]) -> str | None:
    """The simulation one target's domain pages show: the one whose option
    its newest kept latency change wrote, else its newest simulation
    (`simulated_at`, then its id) that is not of tables written by hand,
    when there is another. None with no simulation."""
    writer: dict[str, str] = {}
    for c in candidates:
        if c.get("kind") == "latency" and c.get("kept") and c.get("simulation_id"):
            writer[c["simulation_id"]] = max(writer.get(c["simulation_id"], ""), str(c["candidate_id"]))
    sims = list(simulations)
    if not sims:
        return None
    sims = [s for s in sims if s["simulation_id"] in writer or not hand_written(s["simulation_id"])] or sims
    return max(sims, key=lambda s: (writer.get(s["simulation_id"], ""), str(s.get("simulated_at") or ""),
                                    s["simulation_id"]))["simulation_id"]
