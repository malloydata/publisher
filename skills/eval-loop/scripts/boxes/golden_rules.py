"""Golden's rules: the list of key statuses, what "verified" takes, whether a
golden can be scored, when two derivations agree, repair limits. Stdlib only.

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
from typing import Any

# ---------------------------------------------------------------- statuses

# Every status a golden may carry, in a set's files and in storage alike, with
# what it means. The importer, storage and the scorer read this one list.
STATUS_MEANING = {
    "provisional": "derived or imported, and not yet checked by a second derivation",
    "verified": "two derivations agreed (or a person attested it, or its rubric is the golden)",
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
    "disagreed": "the two derivations disagreed on the truth model",
    "unchecked": "no truth model checked it",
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
VERIFIED_BY_PROMOTE = "verify_goldens.py --promote"
VERIFIED_BY_CRITERIA = "authored_criteria"   # its rubric is the golden: nothing to re-derive
VERIFIED_BY_ATTESTED = "attested: "          # followed by who vouched, when and how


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
# states its answers to both. These are the names it may state. Round F2 adds
# the fields that hold them; until then nothing stores them.

# Who has the authority to say what is true (T1 to T5).
AUTHORITIES = {
    "T1": {"name": "data", "words": "The data",
           "example": "How many orders were placed in 2025?",
           "raw_data": "Yes. Two independent derivations that agree are real verification."},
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
