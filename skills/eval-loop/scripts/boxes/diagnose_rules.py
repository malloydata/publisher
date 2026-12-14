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
# back, came back ranked low, came back only under a sibling source, only on
# a copy of its source (one that gives another answer; or, said once for the
# package, on copies at all), or only in a description. The others need an
# answer run: "never asked" (the agent
# or the set sent no such search) and "a not-found target returned
# something" (the model lacks the field, so the edit defines it).
SEARCH_TESTABLE_CAUSES = ("not returned", "first hit not needed", "only under a sibling source",
                          "only on a copy that gives another answer", "copies of a published source")


def search_testable(cause: str | None) -> bool:
    """Whether a search finding's cause is one an edit can be checked against by the free search check."""
    return cause in SEARCH_TESTABLE_CAUSES


# Whether a search edit can act on one search finding (search_fixable): its
# cause is one search can test, and some item sent a search of the needed
# field's kind (diagnose_search.searches_for). With no such search, no edit
# changes what the search check sees for that field. Paid run 4: customer_id
# was "only named in a description", and no answerer sent a dimension search.
# What would fix it is an answer-phase edit (a doc or guide that leads the
# agent to ask for the field), checked by an answer run.
#
# A field ranked below another is no finding to fix when every search that
# did so named the other field word for word and got it first
# (first_hit_fits): "order count" returning `order_count` ahead of
# `orders_per_customer` is search working. Putting the needed field first
# there would mean misdescribing it (paid run 8, item 7).
SEARCH_UNFIXABLE_WORDS = {
    "cause": "{cause} is a cause only an answer run tests; what would: an answer-phase edit",
    "unsearched": ("no answerer searched for it as its kind of field, so no search edit changes what search "
                   "returns for it; what would: an answer-phase edit (a doc or guide that leads the agent to "
                   "ask for it), checked by an answer run"),
    "first_hit_fits": ("not a finding to fix: each search that ranked it low named another field word for word "
                       "and got that field first, which is right. Putting this one first there would mean "
                       "misdescribing it; what would bring it is a search for it, which an answer run tests"),
}


def _name_words(text: Any) -> list[str]:
    """A search text or a field name as its words, in order: lowercased, split on anything that is no
    letter or digit, a plural's final s dropped."""
    return [w[:-1] if len(w) > 3 and w.endswith("s") else w for w in re.split(r"[^a-z0-9]+", str(text or "").lower()) if w]


def first_hit_fits(search: dict[str, Any]) -> bool:
    """Is the first hit of one search the field its words name: the search's text and the hit's name are
    the same words in the same order ("order count" and `order_count`). A joined field is named by its
    last part."""
    hits = search.get("first_hits") or []
    words = _name_words(search.get("search_text"))
    return bool(hits) and bool(words) and words == _name_words(str(hits[0]).rsplit(":", 1)[-1].rsplit(".", 1)[-1])


# What moves an open search finding, by its cause, in the order the next finding to aim an edit at is
# chosen: one a description can move comes first. A field search returns only under another source is
# not moved by any description: it needs a dimension declared on the source people query, which is a
# structure edit (paid run 7, item 9: the finding named as next was one a description could not move).
# These are the words for a field that has a description of its own, or whose fields were never stored;
# a field with none is said by SEARCH_EDIT_UNDESCRIBED (search_edit_words).
SEARCH_EDIT_WORDS = {
    "not returned": "a description can move it: the words people search with in the field's #(doc), or "
                    "#(index) when a value names it",
    "first hit not needed": "a description can move it: the field's #(doc) in the words people search with, "
                            "so it comes first",
    "only under a sibling source": "a description does not move it: search returns the field only under "
                                   "another source. What would: a dimension declared for it on the source "
                                   "people query (--edit-kind structure)",
}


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


def undescribed(described: bool | None, declared: bool | None) -> str:
    """A SEARCH_EDIT_UNDESCRIBED key for a field with no #(doc) of its own, else "". `described` is the
    field's fact as Pin stored it (None: no fields stored, so nothing is said); `declared` is whether
    the model's files declare it (None: they were not read)."""
    if described is not False:
        return ""
    return "unknown" if declared is None else "declared" if declared else "column"


# A field that came back only as another source's copy of it, not through a join: a source built on
# this one carries every field of it, and search returned that copy. There is nothing to declare, so
# the sibling-source words (a dimension declared for a joined field) do not apply. Seen once the search
# check sent the scope the answerers sent (paid run 8, item 5): the report sources that extend the
# fact source took the places of its own fields.
SEARCH_EDIT_COPY = ("a description does not move it: search returned the same field only as another source's "
                    "copy of it (a source built on this one, or one that declares the same name), and a "
                    "description does not choose between copies. What would: taking that source out of what "
                    "search returns (the package's discovery curation, --edit-kind curate), or a line in the "
                    "package's search guide naming the source to query, which an answer run tests")


# The package's finding (diagnose_search.PACKAGE_CAUSE): the package publishes sources built on another
# published source, so search returns the copy of a field in place of the field. It is one finding for
# the package, and the first to aim an edit at while the search phase is open: one curate edit moves
# every question on it (the owner's ruling, 2026-12-13: searching and answering go through the package's
# published surface, its `index.malloy` when it has one). It is the failure group "a wrong route is
# reachable", whose owner is the model and whose fix is a curate edit. Its fix adds an `index.malloy`, so
# Diagnose raises it only for a package that has none (diagnose_search.through_surface).
SEARCH_PACKAGE_CAUSE = "copies of a published source"
SEARCH_EDIT_PACKAGE = ("a description does not move it, and no per-question edit does: one curate edit moves "
                       "every question on this line. Publish only the sources people should query, with an "
                       "`index.malloy` at the package root that imports the model files and exports those "
                       "sources (--edit-kind curate). A report's own source built on a published one still "
                       "works; a plain model file's source that is not exported answers 404, so a data app "
                       "that queries one needs it exported, or its query moved to a published source")
# A field that came back only on a copy where the route's own query gives another value
# (diagnose_search.HAZARD_CAUSE): the copy filters or redefines, so the same field gives another answer
# there. A miss, and a hazard to the model's owner whether or not this question is fixed.
SEARCH_HAZARD_CAUSE = "only on a copy that gives another answer"
SEARCH_EDIT_HAZARD = ("a description does not move it: the field came back only on a source built on this one, "
                      "where the same query ran and gave another answer (that source filters or redefines it). "
                      "That is a hazard to the model's owner: an answerer who queries the copy gets another "
                      "number, and nothing in the field's name says why. What would: taking that source out of "
                      "what the package publishes (the export of its `index.malloy`, --edit-kind curate), or "
                      "saying on it which rows it holds")


def search_edit_words(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> str:
    """What moves an open search finding: SEARCH_EDIT_WORDS by its cause; for a field search could
    return here that has no #(doc) of its own, SEARCH_EDIT_UNDESCRIBED; for a field returned only under
    another source that is not reached through a join (`joined` False), SEARCH_EDIT_COPY; for the
    package's finding SEARCH_EDIT_PACKAGE, and for a copy that gives another answer SEARCH_EDIT_HAZARD."""
    if cause == SEARCH_PACKAGE_CAUSE:
        return SEARCH_EDIT_PACKAGE
    if cause == SEARCH_HAZARD_CAUSE:
        return SEARCH_EDIT_HAZARD
    if cause == "only under a sibling source":
        return SEARCH_EDIT_WORDS[cause] if joined else SEARCH_EDIT_COPY
    key = undescribed(described, declared)
    return SEARCH_EDIT_UNDESCRIBED[key] if key else SEARCH_EDIT_WORDS.get(cause or "", "an edit search can test")


def description_moves(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> bool:
    """Can a description edit move a finding with this cause, on a field with these facts: its cause is
    one a description moves, and the field has a #(doc), is declared, or nothing says it is not."""
    return cause in ("not returned", "first hit not needed") and undescribed(described, declared) != "column"


def search_edit_order(cause: str | None, described: bool | None = None, declared: bool | None = None,
                      joined: bool = True) -> int:
    """Where a search finding stands in the order to aim an edit at: the package's finding before
    every other, because one edit moves all its questions; then those a description can move, by cause
    (SEARCH_EDIT_WORDS); then one whose field may or may not be declared; then those a description
    does not move."""
    if cause == SEARCH_PACKAGE_CAUSE:
        return -1
    order = list(SEARCH_EDIT_WORDS)
    at = order.index(cause) if cause in order else len(order)
    if not description_moves(cause, described, declared):
        return 2 * len(order) + 2 + at
    return at + (len(order) + 1 if undescribed(described, declared) == "unknown" else 0)


def search_fixable(cause: str | None, items: Iterable[dict[str, Any]]) -> str:
    """"" when a search edit can act on a search finding with this cause and
    these items (each with the `searches` Diagnose names); else why it cannot,
    and what would."""
    items = list(items)
    if not search_testable(cause):
        return SEARCH_UNFIXABLE_WORDS["cause"].format(cause=cause or "no cause")
    if cause == SEARCH_PACKAGE_CAUSE:
        return ""    # the copies came back in search, and the search check reads the package without them
    if not any(it.get("searches") for it in items):
        return SEARCH_UNFIXABLE_WORDS["unsearched"]
    if cause == "first hit not needed" and all(first_hit_fits(s) for it in items for s in it.get("searches") or []):
        return SEARCH_UNFIXABLE_WORDS["first_hit_fits"]
    return ""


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
