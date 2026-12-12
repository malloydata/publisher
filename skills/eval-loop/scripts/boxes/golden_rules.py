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
