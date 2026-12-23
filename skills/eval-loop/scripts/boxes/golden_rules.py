"""Golden's rules: the list of key statuses, what "verified" takes, whether a
golden can be scored, when two queries' rows agree, repair limits. Stdlib only.

Each rule is defined here once. verify_goldens.py, import_cases.py,
set_store.py, record.py and run_baseline.py ask these functions; none keeps a
copy. Key never reads an agent's answer.

A golden's STATUS is a different thing from the judge's word on a golden
(JUDGE_GOLDEN_DOUBTS). A status is stored on the golden and says where it stands;
the judge's word is a doubt raised while scoring one answer, and it never
changes a status by itself.
"""
from __future__ import annotations

import decimal
import itertools
import json
import re
from typing import Any, Iterable

from boxes import values
from boxes.collect_rules import revision

# ---------------------------------------------------------------- statuses

# Every status a golden may carry, in a set's files and in storage alike, with
# what it means. The importer, storage and the scorer read this one list.
STATUS_MEANING = {
    "provisional": "derived or imported, and nobody but its writer has confirmed it yet",
    "verified": "an agent that did not write it confirmed it (or a person attested it, or its rubric is the golden)",
    "repaired": "an agent re-derived it during a run; scored, and a person reviews it",
    "needs_review": "a person decides it (needsReviewBecause says why)",
    "invalid": "a person found the golden or the question wrong",
    "ambiguous": "the question reads two ways and nobody has settled which",
    "verified_wrong": "a person established that the golden is wrong",
}
STATUSES = tuple(STATUS_MEANING)
# The statuses a run scores. A golden with no status reads as provisional, so it
# is not scored either.
SCORED = ("verified", "repaired")
# Why a golden needs a review, stored with it as `needsReviewBecause`.
NEEDS_REVIEW_BECAUSE = {
    "disagreed": "two ways of working out the answer give different values; both are kept until someone says "
                 "which is right, and why",
    "unchecked": "no query gave its value where it could be checked, or the agent that checked it called it "
                 "wrong or could not tell (`confirmation` in its gold/ record says why)",
    "held": "the repair agent could not settle it during a run",
}
# What fixes each unscorable status, as a person or the conductor runs it.
FIX = {
    "provisional": "python3 skills/eval-answer/scripts/verify_goldens.py --set <set> --promote",
    "needs_review": "R review --accept <qid> (or --reject), in the review-set workflow",
    "invalid": "R repair --qid <qid> --golden <file> with a new golden, or R review --retire <qid>",
    "ambiguous": "settle the reading through the golden side door (reference/golden-side-door.md)",
    "verified_wrong": "R repair --qid <qid> --golden <file> with the right golden",
}

# The judge's word on a golden while scoring one answer (`judge_doubt` in the
# ledger). Not a golden status: it raises a doubt, and only Golden's own routes
# (repair, review) change a status.
JUDGE_GOLDEN_DOUBTS = ("verified", "verified_benign", "suspect", "verified_wrong")


def status_of(golden: dict | None) -> str:
    """A golden's status, with no status read as provisional."""
    return str((golden or {}).get("status") or "provisional")


def scorable(status: str | None) -> bool:
    """Whether a run scores a golden of this status. `status` is the golden's
    effective status (set_store.effective_status for a stored one); None is a
    golden with no status, which reads as provisional."""
    return (status or "provisional") in SCORED


# Why a question is not scored, by its golden's status, as a headline says it.
NOT_SCORED_BECAUSE = {
    "missing": "it has no golden",
    "provisional": "its golden is not verified",
    "needs_review": "its golden waits for a person's review",
    "invalid": "a person found the golden or the question wrong",
    "ambiguous": "it reads two ways and nobody has settled which",
    "verified_wrong": "a person found its golden wrong",
}
# The statuses that say the question itself may be at fault, not only the golden's value.
QUESTION_AT_FAULT = ("invalid", "ambiguous")


def by_status(left: dict[str, str], hidden: Iterable[str] = ()) -> str:
    """'its golden is not verified (q7, q8); it has no golden (1 held out)', for {qid: status}. A `hidden`
    question, a held-out one, is counted and never named."""
    hidden, out = set(hidden), []
    for st in dict.fromkeys([*NOT_SCORED_BECAUSE, *left.values()]):
        qids = sorted(q for q, s in left.items() if s == st)
        if qids:
            named = [q for q in qids if q not in hidden]
            held = len(qids) - len(named)
            out.append(f"{NOT_SCORED_BECAUSE.get(st, f'its golden has status {st}')} "
                       f"({', '.join([*named, *([f'{held} held out'] if held else [])])})")
    return "; ".join(out)


def not_scored_words(left: dict[str, str], total: int, hidden: Iterable[str] = ()) -> str:
    """'1 of 20 not scored: its golden is not verified (q7)', beside every score a person reads; empty with
    none left out."""
    return f"{len(left)} of {total} not scored: {by_status(left, hidden)}" if left else ""


def question_at_fault_words(cases: list[dict[str, Any]], hidden: Iterable[str] = ()) -> str:
    """The questions the set already marks as wrong or unclear, said before a run is paid for; empty with
    none. The question is never reworded here, and never left out unsaid."""
    marked = {c["qid"]: status_of(c["golden"]) for c in cases
              if c.get("golden") and status_of(c["golden"]) in QUESTION_AT_FAULT}
    if not marked:
        return ""
    return (f"{len(marked)} question{'' if len(marked) == 1 else 's'} already marked in the set as wrong or unclear, "
            f"so not scored: {by_status(marked, hidden)}. Do not reword {'it' if len(marked) == 1 else 'them'}: "
            f"a person settles each one or retires it (R review --retire <qid>)")


def unscorable_message(qid: str, status: str | None) -> str | None:
    """Why a golden is not scored and the command that fixes it, or None when it
    is scored."""
    st = status or "provisional"
    if scorable(st):
        return None
    shown = f"{st!r}" if status else "no status (read as 'provisional')"
    fix = FIX.get(st, f"give it one of the statuses {', '.join(STATUSES)}")
    return f"{qid}: its golden has {shown}, so it is not scored. Fix: {fix.replace('<qid>', qid)}"


# ---------------------------------------------------------------- verified

# How a golden came to be verified, kept in `verifiedBy`.
VERIFIED_BY_CRITERIA = "authored_criteria"   # its rubric is the golden: nothing to re-derive
VERIFIED_BY_ATTESTED = "attested: "          # followed by who vouched, when and how
# Verified by confirm_golden.py: a query gave its value, and an agent that did not write it recorded what it
# checked. By what gave the value: a query on the model only, one on the raw data only, or both. With `model`, a
# bug in the model's field is in the golden too.
VERIFIED_BY_CONFIRMED = {
    "model": "a query on the model gave the value and another agent checked it; no raw data query gave it",
    "raw": "a query on the raw data gave the value and another agent checked it; no query on the model gave it",
    "both": "a query on the model and one on the raw data gave the value, and another agent checked it",
}
RESTS_ON = {words: label for label, words in VERIFIED_BY_CONFIRMED.items()}


def rests_on(golden: dict[str, Any] | None) -> str | None:
    """What gave a verified golden's value: `model` only, `raw` data only, or `both`. None when no query did
    (a person or its rubric), or its `verifiedBy` does not say."""
    by = str((golden or {}).get("verifiedBy") or "")
    return RESTS_ON.get(by)


def rests_on_model_alone(golden: dict[str, Any] | None) -> bool:
    """Whether a golden was verified from the model, with no raw data check: a report counts these."""
    return rests_on(golden) == "model"


def rests_on_counts(goldens: Iterable[dict[str, Any] | None]) -> str:
    """What the scored goldens rest on, said beside every score a person reads. Empty when none says."""
    scored = [g for g in goldens if g and scorable(status_of(g))]
    n = {label: sum(1 for g in scored if rests_on(g) == label) for label in VERIFIED_BY_CONFIRMED}
    of = lambda label: (f"{n[label]} of {len(scored)} golden{'' if len(scored) == 1 else 's'} "  # noqa: E731
                        f"rest{'s' if n[label] == 1 else ''} on")
    return " ".join([
        *([f"{of('model')} the model's definition. For {'this one' if n['model'] == 1 else 'these'} the score shows "
           f"the agent uses the model, not that the model is right."] if n["model"] else []),
        *([f"{of('raw')} raw data only."] if n["raw"] else []),
        *([f"{of('both')} both the model and raw data."] if n["both"] else [])])


# ---------------------------------------------------------------- numbers

# Two numbers that should be equal differ in the last places when two
# engines sum in a different order (chosen by judgement, not measured; the
# old two-derivation check used the same).
REL_TOLERANCE = 1e-6


def as_number(v: Any) -> float | None:
    """`v` as a float when it IS one, including as a plain numeric string.
    A bool is not a number here (`True == 1`), and a string with anything
    else in it stays a string."""
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v.strip().replace(",", ""))
        except ValueError:
            return None
    return None


def stated_places(v: Any) -> int | None:
    """How many decimal places a golden states: the digits after the point as
    written ("75.70" states 2, 75.7 states 1). None when it states no decimal
    place (an integer, "1,234", 75.0): that number is exact."""
    if isinstance(v, bool) or not isinstance(v, (int, float, str)):
        return None
    if isinstance(v, int) or (isinstance(v, float) and v.is_integer()):
        return None
    text = v.strip().replace(",", "") if isinstance(v, str) else repr(v)
    try:
        exp = decimal.Decimal(text).as_tuple().exponent
    except decimal.InvalidOperation:
        return None
    return -exp if isinstance(exp, int) and exp < 0 else None


def close_enough(want: Any, got: Any, places: int | None = None, written: bool = True) -> bool:
    """Whether `got` matches the golden's `want`: the one number comparison.

    Numbers agree within REL_TOLERANCE of the larger, plus half of the last
    decimal place the golden states (`places`, a golden's `round`, else read from
    how `want` is written): a golden of 75.7 matches 75.74, and a golden of 0.005
    (0.5%) does not match 0.016 (1.6%). There is no absolute floor: the
    floor of 0.011 it replaces let a 0.5% key match 1.6%, and its one real
    case, a golden written to fewer places than the query returns, is the half
    place. With `written=False` both sides are query results, which state
    every digit they have, so only the relative tolerance applies. A boolean
    matches its own spelling as text ('True' and True); anything else must be
    equal."""
    w, g = as_number(want), as_number(got)
    if w is not None and g is not None:
        p = places if places is not None else stated_places(want) if written else None
        tol = REL_TOLERANCE * max(abs(w), abs(g)) + (10 ** -p / 2 if p is not None else 0.0)
        return abs(w - g) <= tol
    if isinstance(want, bool) != isinstance(got, bool) \
            and isinstance(want, (bool, str)) and isinstance(got, (bool, str)):
        return str(want).strip().lower() == str(got).strip().lower()
    return want == got


# ---------------------------------------------------------------- rows

def _is_num(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def value_columns(key: Any, truth: list[dict[str, Any]]) -> list[str]:
    """The columns that hold the golden's ANSWER, which a second derivation must
    return under the same names for the two to count as agreeing.

    A scalar key names them: every column of its value but `currency` and
    `round`. A rows key holds group-by columns beside the measures, and a
    group-by column agreeing proves nothing about the measure. So for rows
    the answer is the numeric columns holding a fraction in some row; a golden
    whose numbers are all whole has no way to tell a count from an integer
    group-by, and all its numeric columns are required. A golden that is neither
    is read through the truth rows the same way."""
    if isinstance(key, dict):
        return [k for k in key if k not in ("currency", "round")]
    rows = key if (isinstance(key, list) and key and all(isinstance(r, dict) for r in key)) else truth
    cols: list[str] = []
    for r in rows or []:
        for k, x in r.items():
            if _is_num(x) and k not in cols:
                cols.append(k)
    fractional = [k for k in cols if any(_is_num(r.get(k)) and float(r[k]) % 1 != 0 for r in rows)]
    return fractional or cols


def _pairing(a: list, b: list, required: list[str] | None) -> tuple[list, str | None]:
    """How the two sides' columns pair: [(a's column, b's column)], or a
    reason they cannot. By name when both sides name the same columns; by
    position only when no name is shared, no column is required by name and
    the rows are the same width. Values are never sorted inside a row."""
    ra, rb = a[0], b[0]
    if isinstance(ra, dict) and isinstance(rb, dict):
        missing = [k for k in (required or []) if k not in rb]
        if missing:
            return [], (f"the second derivation does not return the golden's value column(s) "
                        f"{', '.join(missing)}, so it never checked the answer (it returns "
                        f"{', '.join(sorted(rb)) or 'nothing'}). Fix: name {', '.join(missing)} the same "
                        f"in both queries")
        shared = [k for k in ra if k in rb]
        if shared:
            return [(k, k) for k in shared], None
        if len(ra) == len(rb) and ra:
            return list(zip(ra, rb)), None
        return [], ("no column in common, so nothing to compare. Fix: name the checked column the same "
                    "in both queries")
    la = list(ra.values()) if isinstance(ra, dict) else list(ra)
    lb = list(rb.values()) if isinstance(rb, dict) else list(rb)
    if len(la) != len(lb):
        return [], f"rows of {len(la)} columns against {len(lb)}"
    return [(i, i) for i in range(len(la))], None


def _cells(row: Any, cols: list) -> list:
    if isinstance(row, dict) and all(isinstance(c, str) for c in cols):
        return [row.get(c) for c in cols]
    vals = list(row.values()) if isinstance(row, dict) else list(row)
    return [vals[c] if c < len(vals) else None for c in cols]


def rows_disagreement(a: list, b: list, required: list[str] | None = None) -> str | None:
    """Why two derivations' rows do not agree, or None when they do: the one
    row comparison.

    The same number of rows, and each row of `a` pairs with its own row of
    `b` (order aside: two routes may break a tie differently), every paired
    column agreeing by `close_enough` as two query results (`written=False`). Columns
    pair as `_pairing` says; a column only one side names is how the two
    routes differ and is not compared, but every `required` column (from
    `value_columns`) must be named on both sides."""
    if not isinstance(a, list) or not isinstance(b, list):
        return "a derivation returned no rows list"
    if len(a) != len(b):
        return f"{len(a)} rows against {len(b)}"
    if not a:
        return None
    pairs, why = _pairing(a, b, required)
    if why:
        return why
    ca, cb = [p[0] for p in pairs], [p[1] for p in pairs]
    left = [_cells(r, cb) for r in b]
    for i, row in enumerate(a):
        mine = _cells(row, ca)
        hit = next((j for j, other in enumerate(left)
                    if other is not None and all(close_enough(x, y, written=False) for x, y in zip(mine, other))), None)
        if hit is None:
            names = ", ".join(str(c) for c in ca)
            return f"row {i + 1} ({names}: {', '.join(repr(x) for x in mine)}) has no match in the other rows"
        left[hit] = None
    return None


def rows_agree(a: list, b: list, required: list[str] | None = None) -> bool:
    """Whether two derivations returned the same rows (`rows_disagreement`)."""
    return rows_disagreement(a, b, required) is None


# ---------------------------------------------------------------- repair

# The most keys `R repair` changes in one workflow run, and in one question.
# A run that needs more has a set problem for a person, not something to clear
# while measuring. Only a person or the conductor goes past either, with a
# reason (`--why`); an automatic repair never does.
MAX_REPAIRS_PER_RUN = 2
MAX_REPAIRS_PER_QUESTION = 1
# Derivations that must agree before a repair changes a golden's value. A manual
# repair has the conductor read the evidence before it is stored, so two
# routes do. An automatic one stores with nobody reading first, so it needs a
# third: a direct query of the raw data.
REPAIR_DERIVATIONS_MANUAL = 2
REPAIR_DERIVATIONS_AUTOMATIC = 3


# ---------------------------------------------------------------- the framework's lists
# The framework (eval-loop reference/framework.md, generated from these lists)
# asks two questions of every golden: who has the authority to say what is
# true, and how the answer is meant to be built from the model. A golden
# states its answer to the first in `golden.authority` (a name below); the
# second is what its routes show (below, "Routes").

# Who has the authority to say what is true (T1 to T5).
AUTHORITIES = {
    "T1": {"name": "data", "words": "The data",
           "example": "How many orders were placed in 2025?",
           "raw_data": "Yes. No word of the question needs a choice, so the data alone settles it."},
    "T2": {"name": "model_definition", "words": "The model's definition",
           "example": "Revenue, where the model defines it",
           "raw_data": "No. The definition is the truth. Raw data can only check the model for bugs."},
    "T3": {"name": "business_definition", "words": "A business definition that is not in the model",
           "example": "\"Summer is 4 June to 12 September\". \"A customer is someone we delivered to\".",
           "raw_data": "No. Someone has to attest it. It cannot be discovered from data."},
    "T4": {"name": "attested_value", "words": "An attested value",
           "example": "\"Sales were 100k in January\"",
           "raw_data": "No. The number is true and the logic behind it is unknown. An agent can guess the "
                       "logic, but the guess is not verified until a person attests it or it is in the model."},
    "T5": {"name": "nobody", "words": "Nobody",
           "example": "\"Who are our best customers?\"",
           "raw_data": "No. There is no single truth."},
}

# How the answer is meant to be built from this model (C1 to C10): what the
# model offers, the right behaviour, and the failure.
CONSTRUCTIONS = {
    "C1": {"name": "defined_field", "offers": "A defined field that answers it",
           "right": "Use it.", "failure": "Re-deriving it from lower pieces."},
    "C2": {"name": "defined_pieces",
           "offers": "Defined pieces to combine (a revenue measure, `is_returned`, `is_cancelled`)",
           "right": "Compose them on the fly.", "failure": "Redefining a piece, or leaving one out."},
    "C3": {"name": "lower_route",
           "offers": "A lower-level route to the same thing (the month of a timestamp, beside a `month` dimension)",
           "right": "Fine when the defined field adds no business logic. Not fine when it does (a fiscal "
                    "quarter, a timezone-adjusted timestamp): then C1 and C2 apply.",
           "failure": "Going around a field that carries business logic. The same failure as in C1 and C2 "
                      "(X4)."},
    "C4": {"name": "stated_default",
           "offers": "Several similar defined terms, with a default (\"sales\" means `net_revenue`)",
           "right": "Use the default. Use another only when the question asks for it by name.",
           "failure": "Using the non-default silently, or the default when the other was asked for."},
    "C5": {"name": "no_default", "offers": "Several similar defined terms, with no default stated",
           "right": "What the set's policy for an unclear question says.",
           "failure": "A confident answer with no mention of the choice. The missing default is the model's gap."},
    "C6": {"name": "several_sources",
           "offers": "The same field reachable from more than one source: directly on its table, through a "
                     "join, or in a source extended with its own filter",
           "right": "Query the source whose rows are the population the question means. A join is a left "
                    "join, so a count through a join counts only the rows that joined. A source with a "
                    "`where:` gives the same field a different value.",
           "failure": "The right field from the wrong source. The value differs and nothing in the field's "
                      "name says why."},
    "C7": {"name": "rule_every_query", "offers": "A rule every query must follow (`is_valid = 1`)",
           "right": "The rule is in the model, so a query cannot forget it.",
           "failure": "The agent forgetting it is the model's gap, not the agent's."},
    "C8": {"name": "always_wrong",
           "offers": "A field or source that is always wrong to query directly (`timestamp_raw`, a base "
                     "source under filtered ones)",
           "right": "It is not reachable.", "failure": "The agent using it is the model's gap."},
    "C9": {"name": "named_value", "offers": "A value the user names, and no field (\"how is Facebook going?\")",
           "right": "Search finds the field that holds the value.", "failure": "The value is not searchable."},
    "C10": {"name": "undefined", "offers": "Nothing: the term is not defined",
            "right": "What the set's policy for an unclear question says.",
            "failure": "A confident number. Different numbers across tries are expected here; what should be "
                       "stable is the behaviour."},
}

# What a right answer does with an unclear question: one nobody defines (T5),
# or one where the model states no default among similar terms (C5). The set
# states one; a question's rubric may override it.
UNCLEAR_POLICIES = {
    "answer_and_state": "Answer, and state the assumption",
    "every_reading": "Give every reading",
    "ask": "Do not answer, and ask",
}
# The policy when a set states none, and the note printed when it applies.
DEFAULT_UNCLEAR_POLICY = "answer_and_state"
DEFAULT_POLICY_NOTE = ("This set states no policy for an unclear question, so the default applies: "
                       "answer, and state the assumption.")
UNKNOWN_POLICY_NOTE = ("This set's policy for an unclear question is {said!r}, which is not one of {known}, "
                       "so the default applies: answer, and state the assumption.")


def unclear_policy(set_policy: str | None, question_policy: str | None = None) -> tuple[str, str | None]:
    """(the policy in force, a note to print or None). A question's own policy
    wins over the set's. An unknown value falls back to the default and says so;
    it never drives behaviour."""
    for said in (question_policy, set_policy):
        if said in UNCLEAR_POLICIES:
            return said, None
        if said:
            return DEFAULT_UNCLEAR_POLICY, UNKNOWN_POLICY_NOTE.format(said=said, known=", ".join(UNCLEAR_POLICIES))
    return DEFAULT_UNCLEAR_POLICY, DEFAULT_POLICY_NOTE


def policy_applies(golden: dict[str, Any] | None, policy: str) -> bool:
    """Does the policy for an unclear question decide this golden's tries (O3)?
    Yes when nobody defines the term: the authority is `nobody` (T5), or a
    definition it rests on has the source `nobody` (no default stated, C5).
    For a business definition missing from the model (T3) the value decides,
    unless the policy in force is to ask. Otherwise the value decides."""
    g = golden or {}
    a = g.get("authority")
    if a == "nobody":
        return True
    if any(isinstance(d, dict) and d.get("source") == "nobody" for d in g.get("definitions") or []):
        return True
    return a == "business_definition" and policy == "ask"


# Who signs off a change to a golden's fixed part: a setting on the set, which
# only a person changes. The default is a person.
SIGNERS = {"person": "A person", "review_agent": "A review agent that a person turned on"}
DEFAULT_SIGNER = "person"
# What the review agent may sign, and what it may never sign: those wait for a person.
REVIEW_AGENT_MAY = {
    "repair": "A repair of a golden",
    "value_repair": "A value repair whose derivations agree, where the data or the model is the authority",
}
REVIEW_AGENT_MAY_NOT = {
    "attest_definition": "Attest a business definition",
    "attest_value": "Attest a value",
    "define_without_source": "Approve a define edit with no attested source",
    "policy": "Change the set's policy for an unclear question",
    "signer": "Change who signs off",
}


def may_sign(signer: str | None, act: str) -> bool:
    """Whether this signer may sign this act. A person signs anything; the
    review agent signs only what REVIEW_AGENT_MAY lists. No signer is a person
    (DEFAULT_SIGNER); an unknown one signs nothing."""
    if (signer or DEFAULT_SIGNER) == "person":
        return True
    return signer == "review_agent" and act in REVIEW_AGENT_MAY


# ---------------------------------------------------------------- the golden's two parts
# A golden is two parts (GO4). The FIXED part is what the loop guards: who has
# the authority over the answer, the value, the definitions it rests on, the
# rubric, the policy override for an unclear question, and what must not be
# used. A golden's hash (pin.py's `golden_sha`) covers it and nothing else.
# The ROUTES and NEEDS are kept per question and model version, outside it
# (golden_routes.py, `routes.jsonl` beside the set), so an edit that changes
# the model's fields never changes a golden.

# The name a golden states in `authority`, to its row in AUTHORITIES.
AUTHORITY_OF_NAME = {v["name"]: k for k, v in AUTHORITIES.items()}
# The golden's fields that make its fixed part. `status`, `verifiedBy`, the
# derivation (`canonicalQuery`, `verification`) and the case's needs
# (`expectedEntities`, `searchTargets`) are not in it: a promotion, a new
# derivation of the same value or new needs never set a question aside.
FIXED_PART = ("authority", "kind", "value", "path", "definitions", "mustState", "rubric", "unclearPolicy",
              "mustNotUse")


def fixed_part(case: dict[str, Any]) -> dict[str, Any]:
    """The fixed part of a case's golden, with the case's `givens` (the value is
    right for that caller, and another caller has another), and the evidence
    the judge reads on its `context` (what is not workload:
    values.CONTEXT_FIELDS). Empty for a case with no golden."""
    g = case.get("golden") if isinstance(case.get("golden"), dict) else {}
    out = {k: g[k] for k in FIXED_PART if k in g}
    if out and case.get("givens"):
        out["givens"] = case["givens"]
    context = case.get("context") if isinstance(case.get("context"), dict) else {}
    evidence = {k: v for k, v in context.items() if k not in values.CONTEXT_FIELDS}
    if evidence:
        out["context"] = evidence
    return out


def authority_of(golden: dict[str, Any] | None) -> str | None:
    """The authority a golden states (a name in AUTHORITY_OF_NAME), or None."""
    a = (golden or {}).get("authority")
    return a if a in AUTHORITY_OF_NAME else None


# Where a definition a golden rests on comes from (GO3). Each entry of
# `golden.definitions` is {"term", "source"} and, by source, `field` (an entity
# id, kind:source:name) or `convention` (the id of an entry of set.json's
# `conventions`, which says who or which document attested it, and when).
DEFINITION_SOURCES = {
    "model": "A field of the model defines it (`field` names it)",
    "attested": "A person or a document attested it (`convention` names the set's entry)",
    "nobody": "Nobody defines it",
}
# What the answer page says of each thing a right answer rests on (AP1, AP2):
# a definition by where it comes from (DEFINITION_SOURCES, by name), and a term the routes say the model lacks (`missing`).
RESTS_ON_WORDS = {
    "model": "The model defines it",
    "attested": "Definition from the question list",
    "nobody": "Nobody defines this term",
    "missing": "The model does not define this term",
    # The two other reasons a question cannot be answered in full (NOT_ANSWERED_IN_FULL, below).
    "missing_data": "The data has no such thing",
    "data_short": "The data does not cover all that was asked",
}
# One entry of set.json's `conventions`: what a term means, who or which
# document attested it and when, and the questions whose goldens rest on it.
# `questions` is written by `import_cases.py --stamp` from the goldens'
# definitions, and checked against them: the goldens are its one source.
CONVENTION_FIELDS = ("id", "term", "means", "source", "questions")
CONVENTION_SOURCE_FIELDS = ("by", "document", "when")


def convention_questions(cases: list[dict[str, Any]]) -> dict[str, list[str]]:
    """{convention id: the qids whose golden rests on it}, from the goldens'
    `definitions`, in the set's order."""
    out: dict[str, list[str]] = {}
    for c in cases:
        for d in (c.get("golden") or {}).get("definitions") or [] if isinstance(c.get("golden"), dict) else []:
            if isinstance(d, dict) and d.get("source") == "attested" and d.get("convention"):
                qs = out.setdefault(str(d["convention"]), [])
                if c.get("qid") not in qs:
                    qs.append(c.get("qid"))
    return out


def convention_entry_findings(c: Any) -> list[str]:
    """What is wrong with one entry of set.json's `conventions` read by itself, each written to follow the
    entry's name. Whether its `questions` agree with the goldens needs every golden: convention_findings."""
    if not isinstance(c, dict):
        return [f" is {type(c).__name__}, expected an object with "
                f"{', '.join(CONVENTION_FIELDS)}. Fix: run convert_set.py on the set"]
    if not c.get("id") or not str(c.get("means") or "").strip():
        return [" has no id or no meaning. Fix: give it an `id` and say what the term `means`"]
    src = c.get("source") if isinstance(c.get("source"), dict) else {}
    if not (src.get("by") or src.get("document")) or not src.get("when"):
        return [f" ({c['id']}) does not say who or which document attested it, and when. "
                f"Fix: \"source\": {{\"by\": \"<a person>\" or \"document\": \"<file>\", "
                f"\"when\": \"<date>\"}}; a definition nobody attested is not a convention"]
    return []


def convention_findings(conventions: Any, cases: list[dict[str, Any]]) -> list[str]:
    """What is wrong with set.json's `conventions` against the goldens: an
    entry that is not an object with an id, a meaning and a source (who or
    which document, and when), a definition naming an entry that does not
    exist, and a `questions` list the goldens no longer agree with."""
    conv = conventions if isinstance(conventions, list) else []
    out = [f"set.json conventions[{i}]{why}" for i, c in enumerate(conv) for why in convention_entry_findings(c)]
    ids = [str(c["id"]) for c in conv if isinstance(c, dict) and c.get("id") and str(c.get("means") or "").strip()]
    used = convention_questions(cases)
    for cid in used:
        if cid not in ids:
            out.append(f"the goldens of {', '.join(used[cid])} rest on convention {cid!r}, which set.json does "
                       f"not list. Fix: add it with its source, or correct the golden's definition")
    for c in conv:
        if isinstance(c, dict) and c.get("id") and sorted(c.get("questions") or []) != sorted(used.get(str(c["id"]), [])):
            out.append(f"set.json convention {c['id']!r} lists questions {sorted(c.get('questions') or [])}, and the "
                       f"goldens resting on it are {sorted(used.get(str(c['id']), []))}. Fix: "
                       f"import_cases.py --stamp writes the list from the goldens")
    return out


def definition_findings(golden: dict[str, Any], conventions: Any) -> list[str]:
    """What is wrong with one golden's `definitions`: an entry with no term or
    an unknown source, a model definition with no field, and an attested one
    naming no convention of the set."""
    out: list[str] = []
    ids = {str(c.get("id")) for c in conventions or [] if isinstance(c, dict) and c.get("id")}
    for i, d in enumerate(golden.get("definitions") or []):
        if not isinstance(d, dict) or not d.get("term"):
            out.append(f"definitions[{i}] has no term")
            continue
        src = d.get("source")
        if src not in DEFINITION_SOURCES:
            out.append(f"definitions[{i}] ({d['term']}) has source {src!r}, expected one of "
                       f"{', '.join(DEFINITION_SOURCES)}")
        elif src == "model" and not d.get("field"):
            out.append(f"definitions[{i}] ({d['term']}) comes from the model and names no `field` "
                       f"(kind:source:name)")
        elif src == "attested" and str(d.get("convention") or "") not in ids:
            out.append(f"definitions[{i}] ({d['term']}) is attested and names no convention of the set "
                       f"({d.get('convention')!r})")
    return out


# ---------------------------------------------------------------- the rubric
# A golden's rubric is structured (GO5). The judge reads it as text
# (`rubric_text`); scripts read its parts. What the answer must say is the
# golden's `mustState`. The first reading is the golden's own value.
RUBRIC_PARTS = {
    "readings": "The readings the answer may give: each a `reading` in words, its `value`, and what it must say "
                "when it takes that reading (`mustSay`). The first is the golden's value",
    "traps": "Named wrong answers: each a `name`, its `value` when it has one, and `why` it is wrong",
    "tolerance": "How far a figure may be from the reading's value and still be right: `exact`, an `absolute` "
                 "difference, or a `relative` one (a fraction), with `words` when the rule needs saying",
    "notes": "Anything else the judge must know, in prose",
}
TOLERANCE_KINDS = ("exact", "absolute", "relative")


def _figure(v: Any) -> str:
    if isinstance(v, dict):
        return ", ".join(f"{k} {_figure(x)}" for k, x in v.items() if k not in ("currency", "round"))
    if isinstance(v, list):
        return "; ".join(_figure(r) for r in v)
    if isinstance(v, float):
        return f"{v:,.4f}".rstrip("0").rstrip(".")
    if isinstance(v, int) and not isinstance(v, bool):
        return f"{v:,}"
    return str(v)


def tolerance_words(t: Any) -> str:
    """A tolerance as the judge reads it."""
    if not isinstance(t, dict):
        return ""
    words = str(t.get("words") or "").strip()
    if t.get("exact"):
        rule = "exactly"
    elif as_number(t.get("absolute")) is not None:
        rule = f"within {_figure(as_number(t['absolute']))} of the value"
    elif as_number(t.get("relative")) is not None:
        rule = f"within {as_number(t['relative']) * 100:g}% of the value"
    else:
        rule = ""
    return "; ".join(x for x in (rule, words) if x)


def rubric_text(golden: dict[str, Any] | None) -> str:
    """The rubric as the judge reads it (CASE RUBRIC): the notes, then each
    reading with its value and what it must say, the tolerance, the traps,
    and the policy override. "" when the golden has no rubric."""
    g = golden or {}
    r = g.get("rubric")
    if isinstance(r, str):
        return r
    if not isinstance(r, dict):
        return ""
    out = []
    if str(r.get("notes") or "").strip():
        out.append(str(r["notes"]).strip())
    readings = [x for x in r.get("readings") or [] if isinstance(x, dict)]
    if readings:
        out.append("Right readings:")
        for x in readings:
            line = f"- {x.get('reading') or 'the answer'}"
            if "value" in x:
                line += f": {_figure(x['value'])}"
            if x.get("mustSay"):
                line += f" (it must say {x['mustSay']})"
            out.append(line)
    tol = tolerance_words(r.get("tolerance"))
    if tol:
        out.append(f"A figure is right {tol}.")
    traps = [x for x in r.get("traps") or [] if isinstance(x, dict)]
    if traps:
        out.append("Wrong answers to watch for:")
        for x in traps:
            line = f"- {x.get('name') or 'a trap'}"
            if "value" in x:
                line += f" ({_figure(x['value'])})"
            if x.get("why"):
                line += f": {x['why']}"
            out.append(line)
    if g.get("unclearPolicy") in UNCLEAR_POLICIES:
        out.append(f"This question's policy for an unclear question: {UNCLEAR_POLICIES[g['unclearPolicy']]}.")
    return "\n".join(out)


def rubric_findings(golden: dict[str, Any]) -> list[str]:
    """What is wrong with a golden's structured rubric: prose where the parts
    belong, a reading with no words, a first reading whose value is not the
    golden's, a tolerance of an unknown kind, a trap with no name or reason."""
    r = golden.get("rubric")
    if r is None:
        return []
    if not isinstance(r, dict):
        return ["its rubric is prose, not parts. Fix: convert_set.py moves it into `notes`; then state the "
                "readings, traps and tolerance (golden_rules.RUBRIC_PARTS)"]
    out = [f"rubric part {k!r} is not one of {', '.join(RUBRIC_PARTS)}" for k in r if k not in RUBRIC_PARTS]
    readings = r.get("readings") or []
    for i, x in enumerate(readings):
        if not isinstance(x, dict) or not str(x.get("reading") or "").strip():
            out.append(f"rubric.readings[{i}] says no reading in words")
    if readings and "value" in golden and isinstance(readings[0], dict) and "value" in readings[0] \
            and readings[0]["value"] != golden["value"]:
        out.append("rubric.readings[0] is not the golden's value. Fix: the first reading is the golden's own")
    t = r.get("tolerance")
    if t is not None and (not isinstance(t, dict) or not any(k in t for k in TOLERANCE_KINDS)):
        out.append(f"rubric.tolerance says none of {', '.join(TOLERANCE_KINDS)}")
    for i, x in enumerate(r.get("traps") or []):
        if not isinstance(x, dict) or not x.get("name") or not x.get("why"):
            out.append(f"rubric.traps[{i}] needs a name and why it is wrong")
    return out


# ---------------------------------------------------------------- verified, by authority
# What "verified" takes depends on the authority (GO1). verify_goldens.py
# --promote asks `verified_blocker`, then has every golden with a value
# confirmed (confirm_golden.py); deriving-a-golden.md states it in words.
VERIFIED_BY_AUTHORITY = {
    "data": "A query gives the value, on a model a person let in or on the raw data, and an agent that did not write "
            "the golden confirms it.",
    "model_definition": "A query on a model a person let in gives the value, and an agent that did not write the "
                        "golden confirms it. No raw data query is needed.",
    "business_definition": "Every definition it rests on that the model lacks is attested (a convention that "
                           "names who or which document, and when). Then as for the data.",
    "attested_value": "A person attests the value: --promote --attest '<who, when, how>'. The logic behind it "
                      "is not checked.",
    "nobody": "Its rubric states the readings it accepts, each with its value, or leaves the answer to the "
              "policy for an unclear question.",
}
NO_AUTHORITY = ("it states no authority, so nothing says what would verify it. Fix: the golden agent states "
                "`authority` (golden_rules.AUTHORITIES); convert_set.py lists the goldens that lack one")


# A routes line's `settled`: what the golden agent says each term of the question means. It is a list of
# {"term", "field" (kind:source:name), "alsoFits"}, where `alsoFits` holds the other published fields that fit
# the words as well and, run by the script, do not give the golden's value.
SETTLED = "settled"


def settled_blocker(settled: Any) -> str | None:
    """Why a question's words are not settled by the model, or None. Nothing said is not settled."""
    said = [s for s in settled if isinstance(s, dict)] if isinstance(settled, list) else []
    if not said or not all(s.get("term") and s.get("field") for s in said):
        return ("the golden agent has not said which field each term means, so nothing says the question's words "
                "are settled. Fix: golden_routes.py ask")
    rivals = [f"{s['term']} ({len(s['alsoFits'])} more)" for s in said if s.get("alsoFits")]
    if rivals:
        return f"other published fields fit its words equally well: {', '.join(rivals)}"
    return None


# What a golden's value says beside its answer: its unit and how it is rounded.
NOT_AN_ANSWER = ("currency", "round", "unit")
STATES_NO_VALUE = ("it states no value: at most a unit, a currency or a rounding, which any query would match. Fix: "
                   "give the golden its value")


def states_value(value: Any) -> bool:
    """Whether a golden's value, or each of its rows, says anything a query could contradict. No rows at all does."""
    if isinstance(value, list):
        return all(states_value(row) for row in value)
    return any(k not in NOT_AN_ANSWER for k in value) if isinstance(value, dict) else value is not None


def verified_blocker(golden: dict[str, Any], *, attestation: str | None,
                     definition_problems: list[str]) -> str | None:
    """What a person must settle before a golden that holds a value may be `verified`, by its authority; None when
    nothing is left. `attestation`: who vouched for the value. `definition_problems`: definition_findings and the
    attested conventions' findings. None is not yet verified: a confirming agent does that (confirm_outcome)."""
    a = authority_of(golden)
    if a is None:
        return NO_AUTHORITY
    if golden.get("value") is not None and not states_value(golden["value"]):
        return STATES_NO_VALUE
    if a == "attested_value":
        return None if attestation else ("its authority is an attested value, and nobody attested it. Fix: "
                                         "--promote --attest '<who, when, how it was checked>'")
    if a == "nobody":
        return ("its authority is nobody, so it holds no single value. Fix: make it `kind: criteria` with the "
                "readings in its rubric")
    if definition_problems:
        return "its definitions are not settled: " + "; ".join(definition_problems[:3])
    terms = undefined_terms(golden)
    return f"nobody defines {', '.join(terms)}: a person does, or the model" if terms else None


# ---------------------------------------------------------------- verified, by a confirming agent
# The one way a golden with a value is verified (confirm_golden.py). What an agent may say of a golden it did not
# write:
CONFIRM_VERDICTS = ("confirmed", "wrong", "cannot_tell")
# What one check's query gave when a script ran it again.
CHECK_HOLDS, CHECK_CHANGED, CHECK_UNKNOWN = "holds", "changed", "unknown"
CONFIRM_OUTCOMES = {
    "verified": "the agent confirmed it, and each check gave the same rows again",
    "wrong": "the agent says it is wrong, and each check gave the same rows again: a person decides",
    "cannot_tell": "the agent cannot tell, and says what is missing: a person decides",
    "no_check": "the agent recorded no check of its own, so nothing backs its word",
    "check_again": "a check gives other rows now, because the data changed or its rows vary: ask again",
    "unknown": "a query had no usable answer, which says nothing for or against: ask again",
    "unreadable": "the agent's reply does not say what it found: ask again",
    "not_settled": "its authority or a definition is not settled, which no check on the data settles: a person does",
    "not_its_value": "its query gives another value now, so no agent was asked",
    "no_query": "no query of it runs on the model served, and none on the raw data stands in for one. Fix: "
                "golden_routes.py ask stores one",
    "not_merged": "the model served is not one a person let in, and no raw data query stands in for it",
    "disagreed": "the raw data gives another value than the model: a person decides "
                 "(golden_routes.py disagreements shows both)",
}
# Those that leave the golden for a person (needs_review). Any other but `verified` leaves it as it was.
CONFIRM_FOR_A_PERSON = ("wrong", "cannot_tell", "disagreed")
# Those that are an agent's word on the golden, and so set its status.
CONFIRM_SETTLES = ("verified", "wrong", "cannot_tell")
# Those after which an agent is asked again, by another run: none of them is a word on the golden.
CONFIRM_ASK_AGAIN = ("unknown", "check_again", "unreadable")
# The most confirming one golden may cost, all its tries together, and so what a budget must have left for it. The
# trial of 2026-12-22 paid about $0.20 a golden.
CONFIRM_USD = 1.0


def confirm_outcome(reply: dict[str, Any] | None, checks: list[str]) -> str:
    """What an agent's reply on one golden comes to (CONFIRM_OUTCOMES). `checks`: what each check's query gave
    when it was run again (CHECK_HOLDS and the others)."""
    said = reply if isinstance(reply, dict) else {}
    verdict = said.get("verdict")
    needs = "missing" if verdict == "cannot_tell" else "why"
    if verdict not in CONFIRM_VERDICTS or not str(said.get(needs) or "").strip():
        return "unreadable"
    if verdict == "cannot_tell":
        return "cannot_tell"
    if not checks:
        return "no_check"
    if CHECK_UNKNOWN in checks:
        return "unknown"
    if CHECK_CHANGED in checks:
        return "check_again"
    return "verified" if verdict == "confirmed" else "wrong"


# ---------------------------------------------------------------- a term nobody defines
def undefined_terms(golden: dict[str, Any] | None) -> list[str]:
    """The terms a golden says nobody defines (a definition with the source `nobody`)."""
    return [str(d["term"]) for d in (golden or {}).get("definitions") or []
            if isinstance(d, dict) and d.get("source") == "nobody" and d.get("term")]


def undefined_missing(terms: list[str], why: str = "nobody defines it: neither the question nor the model") -> list[dict]:
    """The routes line's `missing` entries for terms nobody defines."""
    return [{"term": t, "why": why, "lacks": DEFAULT_LACKS} for t in terms]


def undefined_golden(definitions: list[dict[str, Any]], readings: list[dict[str, Any]]) -> dict[str, Any]:
    """The golden of a question whose term nobody defines: no value of its own, each defensible reading in
    words with its `value` where there is one, decided by the set's policy (policy_applies). `definitions`
    name the undefined terms with the source `nobody`. Each reading's `query` is kept as evidence, outside
    the fixed part."""
    terms = ", ".join(f'"{t}"' for t in undefined_terms({"definitions": definitions}))
    return {"kind": "criteria", "status": "provisional", "authority": "nobody", "definitions": definitions,
            "rubric": {"notes": f"Nobody defines {terms}: neither the question nor the model settles it. The policy "
                                f"for an unclear question decides whether an answer is right; a figure it gives "
                                f"must be right under the reading it takes.",
                       "readings": [{k: r[k] for k in ("reading", "value") if r.get(k) is not None}
                                    for r in readings]},
            "evidence": [{"reading": r["reading"], "query": r["query"]} for r in readings if r.get("query")]}


# On the routes line of a golden that calls a term undefined: the golden agent looked for the term in this
# model version, and why the golden still says so. A line without it is one nobody looked at.
STILL_UNDEFINED = "stillUndefined"


def defined_blocker(golden: dict[str, Any], settled: Any, had: Any = None) -> str | None:
    """Why a golden that calls a term undefined may not move to the model's definition, or None when it may
    (the act `defined`, which nobody signs). The caller made sure the model served is one a person let in
    (golden_routes.unmerged). `settled` names only fields a script found in it. `had` holds the ids of the
    fields of the version last said to lack the definition, None when nobody kept them: a field that was
    there already does not define the term now."""
    if golden.get("authority") not in ("nobody", "model_definition"):
        return "its authority is a person or a document, so a person changes it"
    named = {str(s.get("term")).lower(): s["field"] for s in settled or [] if isinstance(s, dict) and s.get("field")}
    for t in undefined_terms(golden):
        if t.lower() not in named:
            return f"the golden agent names no published field for {t!r}"
        if named[t.lower()] in (had or ()):
            return (f"{named[t.lower()]} was published already when the model was said to lack {t!r}, so it is no new "
                    f"definition: a person says whether it is one")
    return settled_blocker(settled)


def surely_new(golden: dict[str, Any], said_missing: bool, had: Any) -> bool:
    """Whether nothing is left to doubt in a field defined_blocker let through. It is new since a version said
    to lack the definition, whose fields are known; or nobody asked any version, and the golden is still
    provisional: whoever derived it did not see the model. Anything else is for a person to accept."""
    return had is not None if said_missing else status_of(golden) == "provisional"


def defined_golden(golden: dict[str, Any], settled: list[dict[str, Any]], value: Any, query: str, *,
                   sure: bool = True) -> dict[str, Any]:
    """The golden once the model defines its undefined terms: the model's definition is the authority and the
    value is what the route gave. The caller asked defined_blocker first. A confirming agent verifies it, like
    any golden with a value. Not `sure` (surely_new), a person accepts it instead."""
    fields = {str(s["term"]).lower(): s["field"] for s in settled}
    undefined = set(undefined_terms(golden))
    out = {k: v for k, v in golden.items() if k not in ("rubric", "mustState", "evidence", "canonicalQuery",
                                                        "verification", "path", "needsReviewBecause", "verifiedBy")}
    return {**out, "authority": "model_definition", "kind": "rows" if isinstance(value, list) else "scalar",
            "value": value, "modelQuery": query,
            **({"status": "provisional"} if sure else
               {"status": "needs_review", "needsReviewBecause": "unchecked"}),
            "definitions": [{"term": d["term"], "source": "model", "field": fields[d["term"].lower()]}
                            if isinstance(d, dict) and d.get("term") in undefined else d
                            for d in golden.get("definitions") or []],
            "repair": {**({"act": "defined", "signs": "nobody"} if sure else
                          {"act": "attest_definition", "signs": "person"}), "changed": "defined",
                       "reason": f"the model defines {', '.join(sorted(undefined))}"}}


# ---------------------------------------------------------------- routes
# A route is a query over what the model publishes that answers the question
# at the highest level the model publishes, naming its source and join path
# (GO6). Its needs are the fields the query reads, as the served model's own
# report of the query names them (measure_rules.query_shape). A route answers
# one reading of the golden (`reading`, its index in rubric.readings; the
# golden's own value when absent). A script runs it on the served model and
# keeps its state for that model version.
ROUTE_STATES = {
    "reproduces": "It runs on this model version and gives the reading's value",
    # Two routes have this state, and its words are true of both. One is of a golden that holds no value
    # because the data does not cover all that was asked (DATA_HOLDS). The other was taken from a right
    # answer and rests on the judges (ATTESTED_BY_JUDGES): its golden holds a value, which no script found
    # in the query's rows. The route's own note (`route_state`, ATTESTED_NOTE) says which it is.
    "runs": "It runs on this model version, and no script compared what it gives with the golden's value",
    "differs": "It runs on this model version and gives another value",
    "fails": "It does not compile or run on this model version",
}
ROUTE_STATE_ORDER = ("reproduces", "runs", "differs", "fails")
# The states of a route Score reads a question's needs from: it gives the value, or it runs where there is no
# value to give.
ROUTE_STATES_READ = ("reproduces", "runs")
# The states a rewrite after a model change keeps a question's new routes for.
ROUTES_STATES_KEPT = ROUTE_STATES_READ
# A route whose query the server gave no usable answer to (golden_routes.no_evidence): a timeout, a server or
# database fault, a refusal for access, a result cut off before the comparison could be made, or another model
# answering. The word a copy has for it (COPY_STATES). It is none of ROUTE_STATES, because each of those says
# something of the model, and nothing may follow from this one.
UNCHECKED = "unchecked"


def unsettled(states: list[str]) -> bool:
    """Whether a question's routes say nothing yet: none gives the value, and one could not be checked, which
    may be the one that does. Such a question is run again, free. Nothing is asked and no golden changes."""
    return UNCHECKED in states and not any(s in ROUTE_STATES_READ for s in states)


# A question the model cannot answer as its authority asks has no route (GO6):
# its routes line names the definition the model lacks (`missing`) and holds
# no route. A query that still gives the golden's value on that model version
# (a window, a filter or a join built by hand over the fields the model does
# publish) is the value's DERIVATION there, kept on the line under this name.
# It is checked like a route, so a change of value still shows, and it is
# never a route: no route check compares with it, and it gives search no needs.
DERIVATION = "derivation"


# A question a model cannot answer in full is one of THREE cases, never one
# label (the owner's ruling, 2026-12-14). Each has its own place on the
# routes line, and they are kept apart wherever a status is shown:
#
#   data_short  THE DATA DOES NOT COVER ALL THAT WAS ASKED (a period, a place).
#               The fields a right answer reads exist: the count and the
#               season, say. The question has a real ROUTE over them, and
#               search is judged on that route's fields like any other
#               question. What the data holds is the line's `dataHolds`, a
#               sentence. It is a fact about the answer the golden expects (it
#               must say what the data holds), never a `missing` entry.
#   data        THE DATA HAS NO SUCH THING (an attribute no table holds). No
#               field of the model is needed to answer honestly, so there is no
#               route: a `missing` entry with `lacks: "data"`.
#   definition  THE MODEL LACKS A DEFINITION IT COULD HAVE. No route: a
#               `missing` entry (`lacks: "definition"`, the default). This is
#               what a define edit fixes.
#
# Search has nothing to find only for the last two, and says which.
NOT_ANSWERED_IN_FULL = {
    "data_short": "The data does not cover all that was asked. The fields a right answer reads exist, so the "
                  "question has a route and search is judged on it; a right answer says what the data holds",
    "data": "The data has no such thing, so no field of the model answers it and search has nothing to find",
    "definition": "The model lacks a definition it could have, so search has nothing to find. A define edit "
                  "fixes it",
}
# What a `missing` entry says is lacking: its `lacks`. An entry that says nothing lacks a definition.
MISSING_LACKS = ("definition", "data")
DEFAULT_LACKS = "definition"
# The routes line's note for a data_short question: what the data holds, in one sentence.
DATA_HOLDS = "dataHolds"
# Words that make a `missing` term a period: a missing period is never a missing definition.
_PERIOD_WORDS = (r"\b(seasons?|years?|quarters?|months?|weeks?|days?|dates?|periods?|before|after|since|until|"
                 r"through|earlier|later)\b|\b(1[89]|20)\d\d\b")


def lacks_of(entry: Any) -> str:
    """What one `missing` entry says is lacking (MISSING_LACKS): the model's definition unless it says the data."""
    said = entry.get("lacks") if isinstance(entry, dict) else None
    return said if said in MISSING_LACKS else DEFAULT_LACKS


def lacks_data(missing: list[Any] | None) -> bool:
    """Every `missing` entry of a line says the data has no such thing: nothing a define edit could add."""
    return bool(missing) and all(lacks_of(m) == "data" for m in missing)


def missing_refusal(missing: list[Any] | None) -> str | None:
    """Why a reply's question is refused, or None: a `missing` entry names a
    period the data does not hold ("seasons before 2020-21"). The fields the
    question needs exist; the data holds no rows for part of what was asked.
    That is the data_short case: it has a route, and says what the data holds
    in `dataHolds`."""
    import re
    bad = [str(m.get("term")) for m in missing or [] if isinstance(m, dict)
           and re.search(_PERIOD_WORDS, str(m.get("term") or ""), re.I)]
    if not bad:
        return None
    return (f"Invalid reply: `missing` names a period ({', '.join(bad)}). A period the data does not hold is not a "
            f"definition the model lacks: the fields a right answer reads exist. Fix: write the route over those "
            f"fields (the count and the period's field), leave `missing` empty, and say in `{DATA_HOLDS}` what "
            f"the data holds, in one sentence")


def data_holds_refusal(golden: dict[str, Any] | None, routes: list[Any] | None, holds: str | None) -> str | None:
    """Why a reply's question is refused, or None: it says what the data holds
    (`dataHolds`) with no route to judge search on, or for a golden that holds
    a value, which a route must reproduce."""
    if not holds:
        return None
    if not routes:
        return (f"Invalid reply: `{DATA_HOLDS}` with no route. The fields a right answer reads exist, so the "
                f"question has a route. Fix: give the route over those fields")
    if reading_value(golden or {}, 0) is not None:
        return (f"Invalid reply: `{DATA_HOLDS}` on a golden that holds a value. A route must reproduce that "
                f"value. Fix: drop `{DATA_HOLDS}`")
    return None


def no_route_refusal(routes: list[Any] | None, missing: list[Any] | None) -> str | None:
    """Why a reply's question is refused, or None: it gives a route beside a
    `missing` entry. One or the other: with a definition missing from the
    model there is no route, and a wrong answer over the same fields must
    never read "route expected"."""
    if not routes or not missing:
        return None
    terms = ", ".join(str(m.get("term") if isinstance(m, dict) else m) for m in missing)
    return (f"Invalid reply: {len(routes)} route(s) beside `missing` ({terms}). A question the model cannot "
            f"answer as its authority asks has no route. Fix: move the query that gives the golden's value to "
            f"`{DERIVATION}` and leave `routes` empty; or, when the model does define the term, drop `missing`")


def best_route_state(states: list[str]) -> str | None:
    """The best of a question's route states, in ROUTE_STATE_ORDER; None with none."""
    got = [s for s in ROUTE_STATE_ORDER if s in states]
    return got[0] if got else None


def reading_value(golden: dict[str, Any], reading: int | None) -> Any:
    """The value a route must reproduce: the golden's own, or the value of the
    reading it names."""
    if reading in (None, 0):
        if "value" in golden:
            return golden["value"]
    readings = ((golden.get("rubric") or {}) if isinstance(golden.get("rubric"), dict) else {}).get("readings") or []
    i = reading or 0
    return readings[i].get("value") if 0 <= i < len(readings) and isinstance(readings[i], dict) else None


def route_state(want: Any, rows: list[dict[str, Any]] | None, error: str | None,
                data_holds: str | None = None, every_column: bool = False) -> tuple[str, str]:
    """(the route's state, why) for what one run of it returned against the
    value it should reproduce. A scalar value names its columns; the route
    must return them under the same names. Rows go by rows_disagreement,
    which needs the value columns alone; with `every_column`, for a route
    that can verify the golden, it needs each column the golden states.
    With `data_holds` (the line's DATA_HOLDS) and no value to reproduce, a
    route that runs is `runs`: the golden expects an answer that says what
    the data holds, and the route names the fields such an answer reads."""
    if error or rows is None:
        return "fails", (error or "no rows")[:300]
    if data_holds and want is None:
        return "runs", f"the golden holds no value to compare with; the data holds: {data_holds}"
    if isinstance(want, dict):
        if not rows:
            return "differs", "no rows"
        cols = value_columns(want, rows)
        missing = [k for k in cols if k not in rows[0]]
        if missing:
            return "differs", (f"it does not return the golden's column(s) {', '.join(missing)}. Fix: alias the "
                               f"answer's column to the same name")
        bad = [k for k in cols if not close_enough(want[k], rows[0][k], written=False)]
        return ("differs", f"{', '.join(bad)} differ") if bad else ("reproduces", "")
    if isinstance(want, list):
        cols = value_columns(want, rows)
        if every_column:
            cols = list(dict.fromkeys(k for r in want if isinstance(r, dict) for k in r)) or cols
            missing = [k for k in cols if rows and k not in rows[0]]
            if missing:
                return "differs", (f"it does not return the golden's column(s) {', '.join(missing)}. Fix: alias the "
                                   f"column to the same name")
        why = rows_disagreement(want, rows, cols)
        return ("differs", why) if why else ("reproduces", "")
    return "differs", "the golden holds no value a route can reproduce"


def only_names_differ(want: Any, rows: list[dict[str, Any]] | None) -> bool:
    """Whether a route gives the golden's value and only names a column otherwise: with its other columns named as
    the golden's missing ones, in some order, it reproduces the golden (route_state)."""
    first = next((r for r in (want if isinstance(want, list) else [want]) if isinstance(r, dict)), {})
    if not rows or not first:
        return False
    missing, other = [k for k in first if k not in rows[0]], [k for k in rows[0] if k not in first]
    if not missing or len(missing) > 3:
        return False
    return any(route_state(want, [{dict(zip(names, missing)).get(k, k): v for k, v in r.items()} for r in rows],
                           None, every_column=True)[0] == "reproduces"
               for names in itertools.permutations(other[:8], len(missing)))


# ---------------------------------------------------------------- where a route came from
# A question has as many routes as there are ways to read its answer off one
# source. Each route is a source and the fields read on it, and each is kept
# only with what its query gave on this model version. A route says where it
# came from (`origin`), and `from` says it in words (the source a copy is
# built on, or the run whose answer read it).
ROUTE_ORIGINS = {
    "golden_agent": "The golden agent wrote it: the highest level the model publishes for the question",
    "copy": "A published source built on a route's source (`overview is order_items extend {...}`), where "
            "the route's own query was run",
    "answer": "A right answer's final query read it. A script ran that query and found the golden's value in "
              "its rows; or it could not, and the route rests on the judges who called the answer right "
              "(`attested_by`). Its fields are kept as the query read them: none was trimmed",
}
DEFAULT_ORIGIN = "golden_agent"
# A route's keys beyond the query and what it reads: where it came from, and for a copy the file its
# query was sent to and how the copy is built on the source (COPY_BUILT).
ORIGIN_KEYS = ("origin", "from", "model_path", "built", "attested_by")
# A route taken from a right answer whose value no script could find in its query's rows: it rests on the
# judges who called the answer right. Scripts flag it and do not refuse it. Its state is `runs`.
ATTESTED_BY_JUDGES = "judges"
ATTESTED_LABEL = "taken from a right answer, value not checked by a script"
ATTESTED_NOTE = ("a script could not find the golden's value in its query's rows; kept because the judges "
                 "called the answer right")


def origin_of(route: dict[str, Any] | None) -> str:
    """A route's origin (ROUTE_ORIGINS); one that names none is the golden agent's."""
    got = (route or {}).get("origin")
    return got if got in ROUTE_ORIGINS else DEFAULT_ORIGIN


def own_routes(routes: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """The routes the golden agent wrote. Only these say how the question is
    meant to be answered: the route check (score_rules.route_check), a stale
    route and what happens after a model change read them, and never a copy
    or a route taken from an answer."""
    return [r for r in routes or [] if origin_of(r) == DEFAULT_ORIGIN]


def route_key(route: dict[str, Any]) -> tuple[str, tuple[str, ...]]:
    """What makes two routes the same route: the source and the fields read on it, in any order."""
    return str(route.get("source") or ""), tuple(sorted(str(f) for f in route.get("fields") or []))


_ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def value_held(want: Any, rows: list[dict[str, Any]] | None) -> bool:
    """Whether a query's rows hold the golden's value, whatever the query
    named its columns. An answerer names its columns its own way, so a right
    answer's query is not held to the golden's names (`route_state` is, for a
    route the golden agent wrote). It is asked only of a query whose answer a
    judge already called right: this is the script's half of the proof.

    A row of the golden is held by a row of the query that holds each of its
    FIGURES in some cell, to the places the golden states (`close_enough`).
    Its labels (a season, a month, a name) are not compared when it has a
    figure: an answerer writes a season as 2020 or as "2020-21" and a month
    as a date, and the figures already pin the row. A row with no figure is
    its text, compared as written; a day (2023-11-04) matches a cell that
    starts with it. A value of several rows is held when each of its rows is
    held by a row of its own. A value that is one whole number is also held
    when the query returns exactly that many rows: the answer counted them.

    A value whose rows are ALL labels and no figure (the seasons a dataset
    covers) is compared as a set of labels: the query must return exactly as
    many rows, and a label is then also held by a cell that is its leading
    part ("2020-21" by 2020: the answerer wrote the season by its first year)."""
    got = [r for r in rows or [] if isinstance(r, dict)]

    def number(v: Any) -> bool:
        return as_number(v) is not None and not isinstance(v, str)

    def text(v: Any, x: Any, leading: bool = False) -> bool:
        a, b = str(v).strip(), str(x).strip()
        if x is None:
            return False
        if a == b or bool(_ISO_DAY.match(a)) and b.startswith(a):
            return True
        # The cell is the label's leading part, up to a separator: "2020-21" and 2020.
        return leading and len(b) >= 2 and a.startswith(b) and not a[len(b)].isalnum() and not a[len(b)].isspace()

    def values_of(wanted: dict[str, Any]) -> list[Any]:
        return [v for k, v in wanted.items() if v is not None and k not in ("currency", "round")]

    def holds(wanted: dict[str, Any], row: dict[str, Any], leading: bool = False) -> bool:
        vals = values_of(wanted)
        figures = [v for v in vals if number(v)]
        if figures:
            return all(any(as_number(x) is not None and close_enough(v, x) for x in row.values()) for v in figures)
        return bool(vals) and all(any(text(v, x, leading) for x in row.values()) for v in vals)
    if isinstance(want, dict):
        if any(holds(want, r) for r in got):
            return True
        figures = [v for k, v in want.items() if k not in ("currency", "round") and v is not None]
        return (len(figures) == 1 and number(figures[0]) and float(figures[0]).is_integer()
                and float(figures[0]) >= 2 and len(got) == int(figures[0]))
    if isinstance(want, list) and want and all(isinstance(w, dict) for w in want):
        left = list(got)
        labels = len(got) == len(want) and not any(number(v) for w in want for v in values_of(w))
        for w in want:
            hit = next((r for r in left if holds(w, r)), None) or (
                next((r for r in left if holds(w, r, leading=True)), None) if labels else None)
            if hit is None:
                return False
            left.remove(hit)
        return True
    return False


def answer_route_state(want: Any, rows: list[dict[str, Any]] | None, error: str | None,
                       data_holds: str | None = None) -> tuple[str, str]:
    """(a state, why) for a query taken from a right answer, run again on this
    model version: `reproduces` when its rows give the golden's value under
    the golden's names (`route_state`) or hold it under its own (`value_held`).
    On a question whose golden holds no value to compare with (`data_holds`),
    it only `runs`: nothing proves the pair, so it is not kept as a route."""
    state, note = route_state(want, rows, error, data_holds)
    if state == "differs" and value_held(want, rows):
        return "reproduces", ""
    return state, note


# ---------------------------------------------------------------- a route on a copy of its source
# A source built on a route's source (`source: overview is order_items extend
# {...}`) carries every field of it. When the package publishes both, search
# returns the copy's field in place of the route's own, and an answer that
# queries the copy can still be right. So a copy is just another route: for
# each published source built on a golden agent's route's source, the route's
# own query is run there, and the result is kept as a route of its own with
# the origin `copy` and what the query gave (COPY_STATES). One that gives the
# golden's value is a way to answer the question like any other. One that
# gives another value is a hazard: the same fields give another answer there
# (a source-level `where:`). Diagnose says so. One whose filter leaves no rows
# for the question holds nothing for it: that is no other answer, no hazard and
# no finding. A copy that lacks a field the route reads is skipped: it is no
# route, and the route it was made from says so (`skipped`).
#
# No copy state changes whether a golden is verified, and none stops a run.
# `differs` alone does not say the model disagrees with itself: the copy's
# filter may ask another question. Its note holds both values and both
# sources' filters, to be read before anyone is told so.
#
# `model_path` is the file the copy's query was sent to: the file the package
# publishes when it has one (`index.malloy`: only that file is queryable), else
# the file that declares the copy. `built` is how the copy is built on the
# source (COPY_BUILT).
COPY_KEYS = ("source", "model_path", "query", "state", "note", "built")
# The file that is a package's published surface when the package has one
# (docs/discovery-and-access.md): only what it exports is listed and queryable,
# and only through it.
SURFACE_FILE = "index.malloy"
# What a route's own query gave on a copy. Not ROUTE_STATES: a query the server
# could not be asked is no answer, and neither is one that finds no rows.
# Only `differs` says the copy gives another answer (paid run 9: every copy
# query was sent to a file a curated package does not serve, answered 404,
# and 59 questions read "gives another answer").
COPY_STATES = {
    "reproduces": "The route's query runs on the copy and gives the golden's value",
    "differs": "The route's query runs on the copy and gives another value",
    "holds_nothing": "The route's query runs on the copy and finds no rows there, so the copy holds nothing for "
                     "the question",
    "unchecked": "It could not be checked: the server did not run the query (a file it does not serve, an "
                 "error of its own, no reply), or the route does not start with its source",
}
# How a server says a source lacks a field a query names (HTTP 400): the copy is skipped.
LACKS_FIELD = re.compile(r"'([^'\"]+)' is not defined|undefined (?:object|field) '([^'\"]+)'"
                         r"|Reference to undefined (?:value|field|object) (\w+)")
# How a source is built on another, read from the model's files.
COPY_BUILT = {
    "extend": "it extends the source, so it holds every field of it",
    "query": "it is a query over the source, so it holds the rows and fields that query returns, at the "
             "grain that query groups by",
}


def lacks_field(error: str | None, http_status: int | None) -> str | None:
    """The field a refused query names that the source does not have, or None."""
    m = LACKS_FIELD.search(error or "") if http_status == 400 else None
    return next(x for x in m.groups() if x) if m else None


def only_zeros(rows: list[dict[str, Any]] | None) -> bool:
    """One row of zeros and nulls: what an aggregate over no rows gives, and what a true 0 looks like too."""
    return bool(rows) and len(rows) == 1 and all(v in (None, 0, []) for v in rows[0].values())


def copy_state(want: Any, rows: list[dict[str, Any]] | None, error: str | None,
               source_rows: int | None = None) -> tuple[str, str]:
    """(a copy's state, why) for what the route's own query returned on it (COPY_STATES). An error is
    `unchecked`, never `differs`. No rows, or only nulls, is `holds_nothing`. So is a row of zeros when
    `source_rows`, how many rows the copy holds under the query's own filters, is 0; a zero over rows that
    exist, or that nobody could count, is a value."""
    if error or rows is None:
        return "unchecked", (error or "no rows")[:300]
    state, note = route_state(want, rows, None)
    if state == "differs" and want is not None and (
            all(v is None for r in rows for v in r.values()) or only_zeros(rows) and source_rows == 0):
        return "holds_nothing", "the query finds no rows there"
    return state, note


# What a query asks inside an aggregate: `spend.sum() { where: medium = 'X' }`.
_ASKED_INSIDE = re.compile(r"[\w)]\s*\{\s*where\s*:([^{}]*)\}")


def count_query(query: str) -> str | None:
    """The query that counts the rows a route's query reads: its first stage with the same filters, counted.
    When every aggregate of a one-row query carries a filter of its own, the rows under those filters. None
    when the query cannot be read."""
    text = re.sub(r"'(?:[^'\\\n]|\\.)*'", lambda m: "'" + "_" * (len(m.group(0)) - 2) + "'", query)
    arrows, depth = [], 0
    for m in re.finditer(r"[{}]|->", text):
        depth += {"{": 1, "}": -1}.get(m.group(0), 0)
        if m.group(0) == "->" and depth == 0:
            arrows.append(m.start())
    if not arrows:
        return None
    end = arrows[1] if len(arrows) > 1 else len(query)
    stage, bare = query[:end].rstrip(), text[:end]
    if re.search(r"\bselect\s*:", bare):
        return f"{stage} -> {{ aggregate: rows__ is count() }}"
    inside = list(_ASKED_INSIDE.finditer(bare))
    made = len(re.findall(r"\w+\s+is\b", bare[arrows[0]:]))
    if inside and len(inside) == made and not any("," in m.group(1) for m in inside):
        either = " or ".join(f"({query[m.start(1):m.end(1)].strip()})" for m in inside)
        return f"{stage} + {{ aggregate: rows__ is count() {{ where: {either} }} }}"
    return f"{stage} + {{ aggregate: rows__ is count() }}"


def built_on(parents: dict[str, str | None], source: str) -> list[str]:
    """The sources built on `source`, in name order: each one whose chain of
    parents (`parents`: a source to the source it is declared on, or None)
    reaches it. A source is not built on itself."""
    out = []
    for s in sorted(parents):
        seen, at = {s}, parents.get(s)
        while at and at not in seen:
            if at == source:
                out.append(s)
                break
            seen.add(at)
            at = parents.get(at)
    return out


_RUN_HEAD = r"^(\s*run:\s*){source}(?=\s*->)"


def copy_query(query: str | None, source: str, copy: str) -> str | None:
    """A route's query with its source swapped for a copy of it: `run:
    order_items -> {...}` on `overview` is `run: overview -> {...}`. None
    when the query does not start `run: <source> ->`, so nothing can be said
    of the copy."""
    import re
    q = str(query or "")
    if not source or not re.search(_RUN_HEAD.format(source=re.escape(source)), q):
        return None
    return re.sub(_RUN_HEAD.format(source=re.escape(source)), lambda m: m.group(1) + copy, q, count=1)


# ---------------------------------------------------------------- after a model change
# After a model change a script runs each stored route on the new version
# (GO7). What then happens to the question, by what the routes did and who
# has the authority. `changed_by` is who made the change: `loop` (an edit the
# loop proposed) or `person`.
CHANGE_ACTIONS = {
    "carry": "A route still gives the value: the routes carry over to the new version.",
    "rewrite": "No route runs on the new version (a field was renamed or removed), or the edit changed the "
               "model's fields and aims at the question: the golden agent writes the routes again and a "
               "script checks them. Nobody waits.",
    "flag_edit": "The data is the authority and the model now gives another value: the edit is flagged, "
                 "and the golden stays.",
    "rederive_and_report": "A person changed the model's definition: the golden is derived again on the new "
                           "version, and the change is reported.",
    "needs_source": "The loop changed the model's definition: the golden follows it only with an attested "
                    "source for the new definition.",
    "wait_for_person": "The authority is a person or a document: the golden waits for them.",
}


# A routes line whose question waits for the golden agent to write its routes
# again (its `action`). Until it does, the line is not read as the question's
# routes on that model version: the route check says "not checked", never a
# stale "right by another route" or "nothing to find".
AWAITING_REWRITE = "rewrite"
# What one call of the golden agent to write routes again is expected to cost,
# for the run's budget. Paid run 7 measured one call for two questions on the
# storefront model at $0.22 (11 turns); a larger model or more questions cost
# more, so this is an estimate with a little room.
ROUTES_REWRITE_USD = 0.25


def after_change(authority: str | None, states: list[str], changed_by: str = "loop",
                 aimed: bool = False, missing: bool = False) -> str:
    """The CHANGE_ACTIONS name for a question whose stored routes gave `states`
    on the new model version. No route, or none that runs, is `rewrite`. So
    is a question the edit aims at (`aimed`: the edit changed the model's
    fields) whose old routes still give the value: the model may now publish
    the answer at a higher level, or define a term the old routes said it
    lacked, and only the golden agent can say (FQ5).

    A question with no route because the model lacks a definition (`missing`)
    has no route to run: `states` are its derivation's (DERIVATION), or none.
    Its line carries over unless the edit aims at it, since nothing a script
    can run says the model now defines the term. A derivation that gives
    another value is a change of value, and goes by authority as a route's
    does. One that no longer runs changes nothing about the question: the
    caller reports it."""
    best = best_route_state(states)
    if missing and best != "differs":
        return AWAITING_REWRITE if aimed else "carry"
    if best in ROUTE_STATES_READ:
        return AWAITING_REWRITE if aimed else "carry"
    if best in (None, "fails"):
        return "rewrite"
    if authority == "data":
        return "flag_edit"
    if authority == "model_definition":
        return "rederive_and_report" if changed_by == "person" else "needs_source"
    return "wait_for_person"


# ---------------------------------------------------------------- the model and the raw data disagree
# GO2: the question is not scored until someone says which is right and why.
# Both values are kept on the golden (`disagreement`), and the resolution with
# its reason.
DISAGREEMENT_SIDES = {"raw": "The raw data is right: the model has a bug, and the golden keeps its value",
                      "model": "The model is right: the raw derivation missed what the model gets right"}


def row_shape(rows: Any) -> str:
    """'12 rows: region, revenue': how many rows a derivation gave and their columns, and no value."""
    rows = [rows] if isinstance(rows, dict) else rows
    if not isinstance(rows, list):
        return "one value" if rows is not None else "no rows kept"
    cols = list(dict.fromkeys(k for r in rows if isinstance(r, dict) for k in r))
    return f"{len(rows)} row{'' if len(rows) == 1 else 's'}" + (f": {', '.join(map(str, cols))}" if cols else "")


def disagreement_lines(qid: str, first: tuple[str, Any, Any], second: tuple[str, Any, Any], fix: str,
                       values: bool = False) -> list[str]:
    """Two derivations of one golden that disagree, for a person: each side is (what it is, its query, its
    rows). Both queries and the shape of what each gave, then the question to answer. The rows themselves
    only with `values`, for a person who asked for them."""
    out = [f"{qid}: the raw data and the model give its golden different values"]
    for name, query, rows in (first, second):
        out += [f"  {name}: {' '.join(str(query or 'no query kept').split())}", f"    gave {row_shape(rows)}"]
        if values:
            out += [f"    {json.dumps(r, default=str)}" for r in (rows if isinstance(rows, list) else [rows])[:10]]
    return out + [f"  Which one is wrong? {fix}"]


# The rows of a model's value kept to be read, when all of them are too many to be a golden.
MODEL_VALUE_SHOWN = 20


def mark_disagreed(golden: dict[str, Any], query: str | None, *, at: str, model_value: Any = None,
                   raw_value: Any = None, cut: bool = False) -> dict[str, Any]:
    """The golden set to needs_review because the model's `query` and the raw
    data disagree, with both values kept. The side not given is the one the
    golden's own value came from. `cut`: the value given is only the first
    rows of what that side gave, so it can never become the golden's."""
    raw = raw_value is not None
    return {**golden, "status": "needs_review", "needsReviewBecause": "disagreed",
            "disagreement": {"rawValue": raw_value if raw else golden.get("value"),
                             "modelValue": golden.get("value") if raw else model_value,
                             "rawValueCut" if raw else "modelValueCut": cut, "goldenFrom": "model" if raw else "raw",
                             "modelRoute": query, "at": at}}


def resolve_disagreement(golden: dict[str, Any], side: str, by: str, why: str, at: str) -> dict[str, Any]:
    """The golden once someone said which side is right and why. It keeps its
    value when that is the side it came from, and else takes that side's. Refused without a
    reason. Whoever calls it checks the signer first (may_sign, act
    "value_repair")."""
    if side not in DISAGREEMENT_SIDES:
        raise ValueError(f"Invalid side {side!r}: expected one of {', '.join(DISAGREEMENT_SIDES)}")
    if len(str(why or "").strip()) < 20:
        raise ValueError("Say why in a sentence: which is right, and what the other side gets wrong")
    d = golden.get("disagreement")
    if not isinstance(d, dict):
        raise ValueError("this golden holds no disagreement to settle")
    out = {**golden, "status": "verified", "disagreement": {**d, "resolved": {
        "side": side, "by": by, "why": why, "at": at}}}
    out.pop("needsReviewBecause", None)
    if side != d.get("goldenFrom", "raw"):
        value, cut = d.get(f"{side}Value"), d.get(f"{side}ValueCut")
        # One stored before `modelValueCut` was kept its first rows only, and nothing says whether there were more.
        if cut or (cut is None and isinstance(value, list) and len(value) >= MODEL_VALUE_SHOWN):
            raise ValueError(f"the {side} side's value was not kept whole, so it cannot become the golden's. Fix: "
                             f"R repair with a golden that holds every row it gives")
        if isinstance(value, list) and len(value) == 1 and isinstance(golden.get("value"), dict):
            value = value[0]
        out["value"], out["kind"] = value, "rows" if isinstance(value, list) else "scalar"
        out.pop("path", None)
    out["verifiedBy"] = f"resolved by {by}: the {'model' if side == 'model' else 'raw data'} is right"
    return out


# ---------------------------------------------------------------- who signs off
# The setting is `[signoff]` in the set's eval.toml (GO8): `by` is a SIGNERS
# name, and a review agent also names the person who turned it on
# (`turned_on_by`). Read with `signoff`; recorded with a run's pins.
SIGNOFF_NOTE_UNKNOWN = ("[signoff] by = {said!r} is not one of {known}, so a person signs off.")
SIGNOFF_NOTE_UNNAMED = ("[signoff] by = \"review_agent\" names nobody in turned_on_by. Only a person turns the "
                        "review agent on, so a person signs off until one is named.")


def signoff(section: Any) -> tuple[dict[str, str], str | None]:
    """({"by": signer, "turnedOnBy": who}, a note or None) from eval.toml's
    [signoff] table. Anything it cannot use falls back to a person, and says
    so; an invalid setting never turns the review agent on."""
    s = section if isinstance(section, dict) else {}
    said = s.get("by")
    if said in (None, "", DEFAULT_SIGNER):
        return {"by": DEFAULT_SIGNER, "turnedOnBy": ""}, None
    if said not in SIGNERS:
        return {"by": DEFAULT_SIGNER, "turnedOnBy": ""}, SIGNOFF_NOTE_UNKNOWN.format(
            said=said, known=", ".join(SIGNERS))
    who = str(s.get("turned_on_by") or "").strip()
    if not who:
        return {"by": DEFAULT_SIGNER, "turnedOnBy": ""}, SIGNOFF_NOTE_UNNAMED
    return {"by": said, "turnedOnBy": who}, None


# The strictest setting: a person signs.
STRICTEST_SIGNOFF = {"by": DEFAULT_SIGNER, "turnedOnBy": ""}


def signoff_in_force(now: dict[str, Any] | None, pinned: dict[str, Any] | None,
                     unknown: bool = False) -> dict[str, str]:
    """Who signs off while a workflow run is open: the setting the run began
    with (`pinned`, kept by R on the run's workflow row). The strictest, a
    person, when the run holds none (`unknown`) or the set's setting (`now`,
    `signoff`'s reading) no longer says the same. Only a person changes who
    signs off, and never during a run: turned on during one, the review agent
    signs nothing until the next; turned off, it stops at once. `now` None is
    a setting that cannot be read, which changes nothing."""
    if unknown or not pinned:
        return dict(STRICTEST_SIGNOFF)
    same = now is None or ((pinned.get("by") or DEFAULT_SIGNER, pinned.get("turnedOnBy") or "")
                           == (now.get("by") or DEFAULT_SIGNER, now.get("turnedOnBy") or ""))
    return {"by": pinned.get("by") or DEFAULT_SIGNER, "turnedOnBy": pinned.get("turnedOnBy") or ""} if same \
        else dict(STRICTEST_SIGNOFF)


# ---------------------------------------------------------------- what a change to a golden is, and who signs it
# A change to a golden's fixed part is one act, the one that needs the most
# authority (GO8, FQ4). A rename the model made is applied without a person,
# and so is a definition a merged model gained (defined_blocker, surely_new).
# A repair, and a value repair where the data or the model is the authority,
# is signed by a person, or by the review agent when a person turned it on
# (may_sign). The rest wait for a person, whoever asks: the loop never
# attests what the business means, or what a person vouched for.
REPAIR_ACTS = {
    "rename": "A rename the model made: the golden names the same fields by their new names",
    "defined": "A term nobody defined that the merged model now does: the value is the field's",
    "repair": REVIEW_AGENT_MAY["repair"],
    "value_repair": REVIEW_AGENT_MAY["value_repair"],
    "attest_value": "A new value where a person or a document is the authority",
    "attest_definition": "A change to the authority, or to a definition the golden rests on",
    "policy": "A change to the policy for an unclear question",
}
# The acts nobody signs, and the ones that always wait for a person.
SIGNED_BY_NOBODY = ("rename", "defined")
WAITS_FOR_A_PERSON = ("attest_value", "attest_definition", "policy")
# The authorities under which a new value is a repair a script can check (two
# derivations agree); under any other, a person or a document says the value.
DERIVED_AUTHORITIES = ("data", "model_definition")


def repair_act(old: dict[str, Any] | None, new: dict[str, Any] | None,
               renamed: dict[str, str] | None = None, defined: bool = False) -> str:
    """The REPAIR_ACTS name for a golden changed from `old` to `new`.
    `renamed` maps an old field id to its new one, for the renames a script
    found in the served model (the old name is gone, the new one is there): a
    name it does not hold is not a rename. `defined` says a script found every
    undefined term in the merged model (defined_blocker); without it the same
    change waits for a person. A change outside the fixed part (the wording,
    the derivation) is a plain repair."""
    o, n = old or {}, new or {}
    if defined and undefined_terms(o) and not undefined_terms(n) and n.get("authority") == "model_definition":
        return "defined"
    names = dict(renamed or {})
    if o.get("unclearPolicy") != n.get("unclearPolicy"):
        return "policy"
    if o.get("authority") != n.get("authority"):
        return "attest_definition"
    was = [({**d, "field": names.get(d["field"], d["field"])} if isinstance(d, dict) and d.get("field") else d)
           for d in o.get("definitions") or []]
    if was != (n.get("definitions") or []):
        return "attest_definition"
    if any(o.get(k) != n.get(k) for k in ("value", "path")):
        return "value_repair" if n.get("authority") in DERIVED_AUTHORITIES else "attest_value"
    banned = [names.get(x, x) for x in o.get("mustNotUse") or []]
    rest = all(o.get(k) == n.get(k) for k in ("kind", "mustState", "rubric")) and banned == (n.get("mustNotUse") or [])
    moved = any(o.get(k) != n.get(k) for k in ("definitions", "mustNotUse"))
    return "rename" if rest and moved else "repair"


def renamed_fields(old: dict[str, Any] | None, new: dict[str, Any] | None) -> dict[str, str]:
    """The field names a golden changed, old to new, read off the two places
    its fixed part names a model field: `definitions[].field` and
    `mustNotUse`, entry by entry. Candidates only: whoever calls checks each
    against the served model before calling it a rename."""
    o, n = old or {}, new or {}
    out: dict[str, str] = {}
    pairs = list(zip([d.get("field") for d in o.get("definitions") or [] if isinstance(d, dict)],
                     [d.get("field") for d in n.get("definitions") or [] if isinstance(d, dict)]))
    pairs += list(zip(o.get("mustNotUse") or [], n.get("mustNotUse") or []))
    for a, b in pairs:
        if isinstance(a, str) and isinstance(b, str) and a and b and a != b:
            out[a] = b
    return out


def signs(act: str, setting: dict[str, Any] | None) -> str:
    """Who signs an act off under the set's sign-off setting (`signoff`'s
    reading): "nobody" for SIGNED_BY_NOBODY, the review agent when a person turned it
    on and it may sign the act, else a person."""
    if act in SIGNED_BY_NOBODY:
        return "nobody"
    by = (setting or {}).get("by") or DEFAULT_SIGNER
    return by if by != DEFAULT_SIGNER and may_sign(by, act) else DEFAULT_SIGNER


def review_act(golden: dict[str, Any] | None) -> str:
    """The act a review of this golden signs: the one its repair recorded
    (`repair.act`); for a golden the raw data and the model disagreed on, a value
    repair; for any other golden that waits (no truth model checked it, the
    repair agent held it, an old repair with no act), attesting its value,
    which only a person does."""
    g = golden or {}
    act = (g.get("repair") or {}).get("act") if isinstance(g.get("repair"), dict) else None
    if act in REPAIR_ACTS:
        return act
    return "value_repair" if g.get("needsReviewBecause") == "disagreed" else "attest_value"


# ---------------------------------------------------------------- the set's shape
# What a converted golden still lacks, kept on it as `toSupply` until the
# golden agent or a person supplies it (eval-import convert_set.py writes it;
# nothing guesses an authority, a definition or a route).
TO_SUPPLY = {
    "authority": "who has the authority over the answer (AUTHORITIES)",
    "definitions": "the definitions it rests on, each with where it comes from (DEFINITION_SOURCES)",
    "rubric": "the rubric's parts: the readings it accepts, the traps, the tolerance (RUBRIC_PARTS)",
}


def shape_gaps(golden: dict[str, Any]) -> list[str]:
    """What a golden has not stated yet: a part marked to supply, or no
    authority at all. Not a fault in what it says: a golden with a gap is
    never promoted to verified (verified_blocker), and the importer lists it
    for a person or the golden agent."""
    out = [f"still to supply: {TO_SUPPLY.get(k, k)}" for k in golden.get("toSupply") or []]
    if golden.get("authority") is None and "authority" not in (golden.get("toSupply") or []):
        out.append("it states no authority. Fix: state `authority` (one of "
                   f"{', '.join(AUTHORITY_OF_NAME)}), or run convert_set.py, which marks it to supply")
    return out


def shape_findings(golden: dict[str, Any], conventions: Any) -> list[str]:
    """What one golden gets wrong in the go-forward shape: an unknown
    authority or policy override, a business definition with no attested
    definition, and its definitions' and rubric's findings."""
    out: list[str] = []
    a = golden.get("authority")
    if a is not None and a not in AUTHORITY_OF_NAME:
        out.append(f"its authority {a!r} is not one of {', '.join(AUTHORITY_OF_NAME)}")
    p = golden.get("unclearPolicy")
    if p is not None and p not in UNCLEAR_POLICIES:
        out.append(f"its unclearPolicy {p!r} is not one of {', '.join(UNCLEAR_POLICIES)}")
    if a == "business_definition" and not any(
            isinstance(d, dict) and d.get("source") == "attested" for d in golden.get("definitions") or []):
        out.append("its authority is a business definition, and it names no attested definition")
    return out + definition_findings(golden, conventions) + rubric_findings(golden)


# ---- A golden's status after its newest review ----
# The stored statuses a person's review settles. `repaired` is scored before the review (an agent
# re-derived it, `record.py repair`); `needs_review` is not.
REVIEWABLE = ("needs_review", "repaired")
# What a review makes of a golden that needs one. Read by effective_status, and stored only as the status a
# run pinned.
REVIEWED_STATUS = {"accept": "verified", "reject": "invalid"}
EFFECTIVE_STATUS_VERSION = 1


def effective_status(g: dict, reviews: Iterable[dict]) -> str:
    """The status a run scores a golden by: its stored status, or, for one a review settles
    (REVIEWABLE), what the newest review of this revision and this content made of it."""
    st = g.get("status") or "provisional"
    if st not in REVIEWABLE:
        return st
    # A review settles the content it saw: one that names another content
    # (golden_sha) is not about this row, even at the same revision.
    mine = [r for r in reviews if r.get("qid") == g.get("qid") and revision(r) == revision(g)
            and str(r.get("target") or "") == str(g.get("target") or "")
            and (not r.get("golden_sha") or not g.get("content_sha") or r["golden_sha"] == g["content_sha"])]
    if not mine:
        return st
    last = max(mine, key=lambda r: str(r.get("at") or ""))
    return REVIEWED_STATUS.get(str(last.get("decision")), st)
