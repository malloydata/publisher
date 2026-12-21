"""Collect's rules: what counts as a question, which questions are one
question, the sample, and which group a question goes in. Stdlib only.

Each rule is defined here once. sample_logs.py, derive_keys.py, build_set.py,
set_audit.py, set_store.py, workload_from_logs.py and record.py ask these
functions; none keeps a copy. Collect never looks at a golden.

The groups are stored as `dev`, `holdout` and `test`; a person reads them as
working, holdout and test (GROUP_NAME).
"""
from __future__ import annotations

import hashlib
import re
from typing import Iterable

# ---------------------------------------------------------------- the groups

GROUPS = ("dev", "holdout", "test")
# What a person reads for each stored group name.
GROUP_NAME = {"dev": "working", "holdout": "holdout", "test": "test"}
# The groups whose goldens the conductor never reads (ledger.HELD_OUT_SPLITS is
# the same list; ledger seals them).
HELD_OUT = ("holdout", "test")

# Tiers, by questions measured (ours, from the research's split table and the
# owner's rule of two groups at this size; reference/sizing-a-set.md).
TWO_GROUPS_FROM = 100
RELIABILITY_FROM = 300
# Group shares, (low, high) fraction of the set (ours, chosen by judgement,
# not measured). A new question is placed at the middle of each band.
TWO_GROUP_SHARES = {"dev": (0.6, 0.8), "holdout": (0.2, 0.4)}
THREE_GROUP_SHARES = {"dev": (0.25, 0.35), "holdout": (0.15, 0.25), "test": (0.45, 0.55)}
# A holdout smaller than this says too little about whether an edit carries
# over (sizing-a-set.md; chosen by judgement, not measured).
MIN_HOLDOUT = 20


def tier(n: int) -> str:
    """The set's tier by questions measured: `regression` (under 100),
    `growing` (100 to 299) or `reliability` (300 and more)."""
    if n < TWO_GROUPS_FROM:
        return "regression"
    return "reliability" if n >= RELIABILITY_FROM else "growing"


def split_fraction(qid: str) -> float:
    """Where a question falls in [0, 1), by a hash of its id: the same id
    always falls in the same place."""
    return int(hashlib.sha256(str(qid).encode()).hexdigest()[:8], 16) / 2 ** 32


def shares_for(set_size: int, groups: Iterable[str] = ()) -> dict[str, tuple[float, float]]:
    """The group bands a set of `set_size` questions is held to, given the
    groups it already uses. One group under 100 unless it already has a
    holdout; two groups from 100, or three when it already has a test group;
    three from 300. A test group under 100 is folded away (the audit says
    so), so it does not pick three bands there."""
    have = set(groups)
    t = tier(set_size)
    if t == "reliability" or (t == "growing" and "test" in have):
        return THREE_GROUP_SHARES
    if t == "growing" or "holdout" in have or "test" in have:
        return TWO_GROUP_SHARES
    return {"dev": (1.0, 1.0)}


def split_for(qid: str, set_size: int, groups: Iterable[str] = ()) -> str:
    """The group a NEW question goes in, by the hash of its id against the
    middle of each band `shares_for` gives. `set_size` is the set's size with
    the new questions counted; `groups` the groups it already uses. A question
    keeps the group it was given (`settled_split`); this is only for one that
    has none yet."""
    bands = shares_for(set_size, groups)
    x, edge = split_fraction(qid), 0.0
    for g in GROUPS:
        if g in bands:
            edge += sum(bands[g]) / 2
            if x < edge:
                return g
    return "dev"


def may_move(old: str | None, new: str | None) -> bool:
    """A question may move only one way: from a held-out group to working,
    as a new revision of the set. Never back, and never between holdout and
    test: a golden the loop has read cannot be held out again."""
    return not old or old == new or (old in HELD_OUT and new == "dev")


def settled_split(splits: Iterable[str | None]) -> str | None:
    """A question's group from its revisions' splits, oldest first: the first
    one, then each later move `may_move` allows. A move it does not allow is
    ignored."""
    out: str | None = None
    for s in splits:
        if not s:
            continue
        if out is None or may_move(out, s):
            out = s
    return out


# Set-audit checks whose gaps more questions close. A run whose task is to
# grow the set (sample-logs) is not refused for these.
GAPS_GROWING_FIXES = ("groups", "coverage", "pairs", "traffic")
# Why eval.py check can say "ready" while R begin refuses: only a recorded run
# is audited. Both print it, so neither reads as the other's mistake.
RECORDED_ONLY = ("a direct `eval.py run` does not run the set audit; R begin does, and refuses a recorded "
                 "quality run on a gap")


def stopping_gaps(gaps: list[dict], growing: bool = False) -> list[dict]:
    """The set audit's gaps (set_audit.audit) that stop a recorded quality run:
    every one, except the ones more questions close when the run grows the set.
    R begin refuses on them, and eval.py check names the same ones."""
    return [g for g in gaps if not (growing and g["check"] in GAPS_GROWING_FIXES)]


def gap_line(g: dict) -> str:
    """One gap and its fix, the words R begin and eval.py check both print."""
    return f"{g['what']}. Fix: {g['fix']}"

# ---------------------------------------------------------------- the tags

LOG_TAG = "from_logs"


def from_logs(case: dict) -> bool:
    """A case drawn from the logs: a person asked it, nobody wrote it from a
    template, so it has no patterns to tag."""
    return LOG_TAG in (case.get("tags") or [])


def family_of(case: dict) -> str | None:
    """The case's family: its own, else, for a case from the logs, its id
    (near-duplicates were merged before it entered, so it has no paraphrase
    in the set)."""
    f = case.get("family")
    if isinstance(f, str) and f.strip():
        return f
    return case.get("qid") if from_logs(case) else None


def needs_patterns(case: dict) -> bool:
    """Whether the audit asks this case for `patterns`. Not one from the logs:
    patterns name the template a question was written from, and a logged
    question has none."""
    return not from_logs(case)


# ---------------------------------------------------------------- one question

def normal(text: str) -> str:
    """A question's text as its id reads it: lower case, spaces collapsed."""
    return " ".join(str(text or "").lower().split())


def question_id(text: str, prior: Iterable[str] = ()) -> str:
    """The one id of a question, with the earlier questions a follow-up needs.
    Every way a question enters a set takes its id from here, so the same
    question cannot enter twice under two ids."""
    key = "\n".join([normal(x) for x in prior] + [normal(text)])
    return "q-" + hashlib.sha256(key.encode()).hexdigest()[:10]


NUMBERS = re.compile(r"\d[\d,.\-/]*")
WORD = re.compile(r"[a-z0-9]+")
# Dropped before comparing wordings: they change how a question is phrased,
# not what it asks.
STOP = frozenset("a an the of in on at for by to and or what which who whose how many much is are was were "
                 "do does did each every per with from me show tell give list there our we my i".split())
# Two wordings that share this share of their words are one question
# (chosen by judgement, not measured).
NEAR_DUPLICATE = 0.8


def words(text: str) -> list[str]:
    """The words that say what a question asks: lower case, stop words out,
    a plural `s` off a word longer than three letters."""
    out = []
    for w in WORD.findall(str(text or "").lower()):
        if w in STOP:
            continue
        if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        out.append(w)
    return out


def numbers(text: str) -> frozenset[str]:
    """The numbers and years a question names."""
    return frozenset(v.strip(".,-/") for v in NUMBERS.findall(str(text or "")))


def near_duplicate(a: str, b: str) -> bool:
    """Whether two wordings ask one question: they name the same numbers,
    and their `words` are the same with spaces removed ("northwind" and
    "north wind") or share at least NEAR_DUPLICATE of the words either has.
    Different numbers are always two questions: "top 5 in 2023" and "top 5
    in 2024" are a new instance, not a duplicate."""
    if numbers(a) != numbers(b):
        return False
    wa, wb = words(a), words(b)
    if "".join(wa) == "".join(wb):
        return True
    sa, sb = set(wa), set(wb)
    return bool(sa and sb) and len(sa & sb) / len(sa | sb) >= NEAR_DUPLICATE


# ---------------------------------------------------------------- what is a question

# Text that is a label, not a question: "demo-007 legacy-replay: ...".
LABEL = re.compile(r"^[a-z]+-\d+\b[^?]*:", re.I)
# Asks the agent to build or change something, not the data a question. A
# verb that reads data asks a question, so "find", "check", "query", "use" and
# "test" are not here: "find the top 5 species" and "test scores by school"
# are kept. A polite opening counts only before one of these verbs.
INSTRUCTION = re.compile(
    r"^(?:(?:can|could|would) you |please )?"
    r"(create|build|make|lets|let's|expand|convert|migrate|turn|run|verify|"
    r"investigate|explore|add|fix|update|write|change|rename|delete|remove|deploy|publish)\b", re.I)
# Asks what exists, not what the data says.
DISCOVERY = re.compile(
    r"^(what|whats|what's|where|which)\b(?!.*\d)[^?]{0,40}\b(packages?|data|datasets?|sources?|models?|this|here)\b"
    r"|^what can (i|we)\b|\bdo (any|i|we)\b.*\b(have|access)\b|^(hi|hey|hello|help)\b", re.I)
FOLLOW_UP = re.compile(
    r"^(and|also|now|then|what about|how about|same|ok|okay|but)\b|^(it|that|those|these|this|them)\b"
    r"|\b(the same|as before|previous|above|that one|instead)\b", re.I)


def kind_of(text: str) -> str:
    """What a logged text is, in this order: `no_text`, `label`,
    `instruction`, `discovery`, `follow_up`, `too_short` (fewer than 2 words
    that say what it asks), else `question`. Only a `question` is sampled."""
    q = str(text or "").strip()
    if not q:
        return "no_text"
    if LABEL.search(q):
        return "label"
    if INSTRUCTION.search(q):
        return "instruction"
    if DISCOVERY.search(q):
        return "discovery"
    if FOLLOW_UP.search(q):
        return "follow_up"
    if len(words(q)) < 2:
        return "too_short"
    return "question"


# ---------------------------------------------------------------- the sample

# Questions sampled from one window (sample_logs.py --n; chosen by judgement).
SAMPLE_SIZE = 20
# The window R sample-logs pick reads when no --since is given, in days.
WINDOW_DAYS = 7


# ---- The newest row of a revisioned table ----
# A case, a golden, a review and the set's settings are stored again with a higher revision when they
# change, and every revision is kept. The row that counts is the highest revision; on a tie the row written
# later. One rule for every reader: a pulled set (set_store.py), the resume, and the stored `latest` mark.
LATEST_VERSION = 1


def revision(r: dict) -> int:
    """A stored row's revision as a number; 0 when it holds none, or one that is not a number."""
    try:
        return int(r.get("revision") or 0)
    except (TypeError, ValueError):
        return 0


def latest(rows: Iterable[dict], keys: tuple[str, ...] = ("target", "qid")) -> dict[tuple, dict]:
    """The highest revision per key. On a tie the row written later (`at`,
    when both rows carry one) wins, else the row read later, so the order
    rows were loaded in does not decide between two contents
    (history_model.raw_sql reads the same way)."""
    out: dict[tuple, dict] = {}
    for r in rows:
        k = tuple(str(r.get(c) or "") for c in keys)
        prev = out.get(k)
        if prev is None or revision(r) > revision(prev):
            out[k] = r
        elif revision(r) == revision(prev):
            a, b = str(r.get("at") or ""), str(prev.get("at") or "")
            if not (a and b) or a >= b:
                out[k] = r
    return out


def newest_of_revision(rows: Iterable[dict]) -> list[dict]:
    """One row a question and revision: the one written last (`at`), else the one read last."""
    out: dict[tuple[str, str, str], dict] = {}
    for r in rows:
        k = (str(r.get("target") or ""), str(r.get("qid") or ""), str(r.get("revision") or ""))
        if k not in out or str(r.get("at") or "") >= str(out[k].get("at") or ""):
            out[k] = r
    return list(out.values())


# ---- The set over time ----
SET_EVENTS_VERSION = 1
SET_EVENTS = ("added", "retired", "selected_again", "golden_revised", "golden_accepted", "golden_rejected")


def set_events(cases: Iterable[dict], goldens: Iterable[dict], reviews: Iterable[dict]) -> list[dict]:
    """What happened to one target's set, counted by day (UTC), workflow run
    and kind (SET_EVENTS), oldest first: questions `added` (their first
    revision, by `source`), `retired` and `selected_again` (a later revision
    whose state differs from the one before it), goldens stored again with a
    higher revision (`golden_revised`), and a person's reviews (the newest
    review of each golden revision: `golden_accepted`, or `golden_rejected`).
    `cases`, `goldens` and `reviews` are the stored rows of each revision. A
    revision stored with two contents (the key holds the content's hash) is
    counted once: the content written last at it."""
    n: dict[tuple[str, str, str, str], int] = {}
    cases = newest_of_revision(cases)
    goldens = newest_of_revision(goldens)

    def count(at: object, run: object, what: str, source: object = "") -> None:
        key = (str(at or "")[:10], str(run or ""), what, str(source or ""))
        n[key] = n.get(key, 0) + 1
    by_q: dict[str, list[dict]] = {}
    for c in cases:
        by_q.setdefault(str(c["qid"]), []).append(c)
    for rows in by_q.values():
        before = None
        for c in sorted(rows, key=revision):
            state = c.get("state") or None
            if c.get("revision") in (None, "") or revision(c) == 1:
                count(c.get("at"), c.get("workflow_run_id"), "added", c.get("source"))
            elif state != before:
                count(c.get("at"), c.get("workflow_run_id"), "retired" if state == "retired" else "selected_again")
            before = state
    for g in goldens:
        if g.get("revision") not in (None, "") and revision(g) > 1:
            count(g.get("at"), g.get("workflow_run_id"), "golden_revised")
    newest: dict[tuple[str, str], dict] = {}
    for r in reviews:
        k = (str(r["qid"]), str(r.get("revision") or ""))
        if k not in newest or str(r.get("at") or "") > str(newest[k].get("at") or ""):
            newest[k] = r
    for r in newest.values():
        count(r.get("at"), r.get("workflow_run_id"), "golden_accepted" if r.get("decision") == "accept" else "golden_rejected")
    return [{"on_day": day, "workflow_run_id": run or None, "what": what, "source": source or None, "n": k}
            for (day, run, what, source), k in sorted(n.items())]
