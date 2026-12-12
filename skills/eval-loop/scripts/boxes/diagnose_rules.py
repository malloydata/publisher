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


# Who owns a need the search check's searches never asked for, by where
# those searches came from (boxes/chain.searched_workload): an answerer's own
# searches in a run mean the agent did not ask (its skills); searches
# authored in the set mean the set is missing one (dataset).
NEVER_ASKED_OWNER = {"run": "agent-skill", "set": "dataset"}


def never_asked_owner(searches_from: str | None) -> str:
    """The owner of a search check's "never asked" need; a workload that does not say is the set's."""
    return NEVER_ASKED_OWNER.get(searches_from or "set", "dataset")


# The search check's causes an edit can be checked against by search
# (boxes/diagnose_search.CAUSES): the field was asked for and did not come
# back, came back ranked low, came back only under a sibling source, or only
# in a description. The others need an answer run: "never asked" (the agent
# or the set sent no such search) and "a not-found target returned
# something" (the model lacks the field, so the edit defines it).
SEARCH_TESTABLE_CAUSES = ("not returned", "first hit not needed", "only under a sibling source",
                          "only named in a description")


def search_testable(cause: str | None) -> bool:
    """Whether a search finding's cause is one an edit can be checked against by the free search check."""
    return cause in SEARCH_TESTABLE_CAUSES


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
# about the model, the set or the skills, so it is not a finding.
FLIP_CLASSES = ("model_ambiguous", "question_or_rubric", "golden_wrong", "run_failed", "answerer_slip")
FLIP_OWNER = {"model_ambiguous": "model", "question_or_rubric": "dataset", "golden_wrong": "dataset",
              "run_failed": "", "answerer_slip": "agent-skill"}
# What differed between the two answers.
FLIP_DIMENSIONS = ("period", "population", "measure", "grain", "tie_order", "rounding", "unit", "other")


def flip_owner(cls: str | None) -> str:
    return FLIP_OWNER.get(cls or "", "")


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
