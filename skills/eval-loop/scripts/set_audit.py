#!/usr/bin/env python3
"""Is this set's split fit to measure on? Stdlib only.

  python3 set_audit.py --set <set> [--baseline <run folder>]... [--traffic <jsonl>] [--json]

`reference/sizing-a-set.md` is the guide; this is its check. It reads each
case's `qid`, `split`, `state`, `patterns`, `family`, question text and its
golden's query text, from the working copy only (a sealed golden is not there). It
prints question ids and pattern names, never a golden.

The checks, each `ok`, `gap` or `not_run`:

- tagged: every measured case has a `patterns` list, and a `family` when the
  set has more than one group. A case from the logs (tag `from_logs`) is not
  asked for patterns, and its id is its family (collect_rules).
- groups: the group sizes fit the set's tier (collect_rules.tier and its
  shares): under 100 questions, one group (every question working, the
  default) or working and holdout about 70/30 (to show that an edit carries
  over, as in a demo); from 100, two groups or three; from 300, working,
  holdout and test, about 30/20/50. A holdout under collect_rules.MIN_HOLDOUT
  questions is a gap.
- coverage: with one group, every pattern has at least 2 questions. With
  more, every pattern a holdout or test question has also has at least 2
  working questions: a held-out failure on a pattern with no working
  question is one the loop cannot learn from.
- pairs: with more than one group, every two patterns that appear together
  in a holdout or test question also appear together in at least one
  working question. A held-out failure on a combination the loop never saw
  is one it could not learn from, even when each pattern alone is covered.
- duplicates: no two questions share a golden query, and no two ask one
  question (collect_rules.near_duplicate, the rule sample_logs.py merges
  wordings by: a question that changes a number, such as the season, is a
  new instance, not a duplicate). A duplicate counts one question twice.
- families: no family has questions in two groups. A paraphrase in working
  and its original in holdout makes the holdout a copy of working.
- parity: the baseline's first-try pass rate does not differ between working
  and each held-out group (Fisher's exact test). Needs `--baseline`, or the
  stored baseline `R begin` passes in.
- traffic: with `--traffic` (one JSON object a line, each with `patterns`
  and an optional `weight`, for real questions tagged the same way), every
  pattern of 1% or more of traffic is in the set, and the set's mix is near
  traffic's.
- needs: every question with a value golden lists the fields its answer
  needs (`expectedEntities`, `kind:source:field`), or its search is never
  scored. With `--publisher`, `--environment` and `--package`, each need
  must also name a field the compiled model has (check_findable's rule).
  This check only notes: a note is printed, never a gap, so it does not
  stop a run. R stores the check's status (`note`), not the note's text.

Every threshold here and in collect_rules is ours, not a source's
(sizing-a-set.md says where each comes from). A fix never moves a working
question out of working: a question moves only from a held-out group to
working (collect_rules.may_move). Exit 0 when nothing is a gap, 1 when
something is, 2 when the set cannot be read (a line that is not a case
included). A note does not change the exit code.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import math
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

GUIDE = "skills/eval-loop/reference/sizing-a-set.md"
# The groups, their tiers and shares, and which questions are one question,
# are Collect's rules (boxes/collect_rules.py); this file asks them.
from boxes.collect_rules import (GROUP_NAME, GROUPS, MIN_HOLDOUT, RELIABILITY_FROM,  # noqa: E402
                                 THREE_GROUP_SHARES, TWO_GROUP_SHARES, family_of, near_duplicate,
                                 needs_patterns, tier)

MIN_WORKING_PER_PATTERN = 2
PARITY_P = 0.10          # below this, the groups differ (ours)
TRAFFIC_SHARE_FLOOR = 0.01   # a pattern this share of traffic must be in the set (ours)
TRAFFIC_TVD = 0.2        # above this, the set's mix is far from traffic's (ours)
CLAIM_RATE, CLAIM_CONFIDENCE = 0.99, 0.95


# ---------------------------------------------------------------- statistics

def _log_choose(n: int, k: int) -> float:
    return math.lgamma(n + 1) - math.lgamma(k + 1) - math.lgamma(n - k + 1)


def fisher_exact(a: int, b: int, c: int, d: int) -> float:
    """Two-sided p-value of Fisher's exact test on the table [[a, b], [c, d]]:
    the summed probability of every table with the same margins that is no
    more likely than this one."""
    r1, c1, n = a + b, a + c, a + b + c + d
    if n == 0:
        return 1.0
    lo, hi = max(0, r1 + c1 - n), min(r1, c1)

    def p(x: int) -> float:
        return math.exp(_log_choose(c1, x) + _log_choose(n - c1, r1 - x) - _log_choose(n, r1))
    seen = p(a)
    return min(1.0, sum(q for q in (p(x) for x in range(lo, hi + 1)) if q <= seen * (1 + 1e-7)))


def _binom_tail_at_least(n: int, s: int, p: float) -> float:
    """P(X >= s) for X ~ Binomial(n, p)."""
    if s <= 0:
        return 1.0
    if p <= 0:
        return 0.0
    if p >= 1:
        return 1.0
    return sum(math.exp(_log_choose(n, k) + k * math.log(p) + (n - k) * math.log1p(-p))
               for k in range(s, n + 1))


def lower_bound(passed: int, n: int, confidence: float = CLAIM_CONFIDENCE) -> float:
    """The exact (Clopper-Pearson) one-sided lower bound on the pass rate:
    the lowest rate under which `passed` of `n` or better still has at least
    1 - confidence chance."""
    if n <= 0 or passed <= 0:
        return 0.0
    if passed == n:
        return (1 - confidence) ** (1 / n)
    lo, hi = 0.0, passed / n
    for _ in range(100):
        mid = (lo + hi) / 2
        if _binom_tail_at_least(n, passed, mid) < 1 - confidence:
            lo = mid
        else:
            hi = mid
    return lo


def questions_needed(failures: int, rate: float = CLAIM_RATE, confidence: float = CLAIM_CONFIDENCE) -> int:
    """The fewest questions with `failures` wrong whose lower bound reaches `rate`."""
    n = failures + 1
    while lower_bound(n - failures, n, confidence) < rate:
        n += 1
    return n


# ---------------------------------------------------------------- the set

def measured(cases: list[dict]) -> list[dict]:
    return [c for c in cases if c.get("qid") and (c.get("state") or "selected") == "selected"]


def read_cases(set_dir: pathlib.Path) -> list[dict]:
    """The cases' tags and splits. Reads the working copy only, so a sealed
    golden is never opened; the fields read are not keys. A line that does not
    parse, or is not an object, raises ValueError: the audit is refused, never
    run on part of the set."""
    f = set_dir / "cases.jsonl"
    out = []
    for n, line in enumerate(f.read_text().splitlines(), 1):
        if line.strip():
            c = json.loads(line)
            if not isinstance(c, dict):
                # The audit's verdict would not cover it: refuse, never skip.
                raise ValueError(f"{f} line {n} is not a case (a JSON {type(c).__name__}). Fix: make it "
                                 f"an object, or remove it (check_set.py names it too)")
            g = c.get("golden") if isinstance(c.get("golden"), dict) else {}
            out.append({**{k: c.get(k) for k in ("qid", "split", "state", "patterns", "family", "question",
                                                 "expectedEntities", "searchTargets", "tags")},
                        "key_query": g.get("canonicalQuery"), "value_key": value_key(c)})
    return out


def value_key(c: dict) -> bool:
    """Whether the case's key holds a value an answer is scored against: a
    golden that is not `criteria` or `unanswerable` (verify_goldens'
    rule). Its kind, not its value, so a sealed golden is never read."""
    import verify_goldens
    return isinstance(c.get("golden"), dict) and verify_goldens.needs_value_check(c)


def skipped(f: pathlib.Path, n: int, c) -> None:
    """Say a line that is not a case was left out, so the audit's verdict is
    not read as covering it."""
    print(f"set_audit: {f} line {n} is not a case (a JSON {type(c).__name__}), so it is "
          f"not audited. Fix: make it an object, or remove it (check_set.py names it too)",
          file=sys.stderr)


def read_tags(set_dir: pathlib.Path) -> list[dict]:
    """Each case's id, group, state, family and patterns, and nothing else:
    no question text, no golden, no answer. What the after-run report reads."""
    out = []
    f = set_dir / "cases.jsonl"
    for n, line in enumerate(f.read_text().splitlines(), 1):
        if line.strip():
            c = json.loads(line)
            if not isinstance(c, dict):
                skipped(f, n, c)
                continue
            out.append({k: c.get(k) for k in ("qid", "split", "state", "family", "patterns", "tags")})
    return out


def working_neighbours(tags: list[dict], qid: str) -> dict:
    """For one held-out question, from tags only: the working questions that
    share a pattern with it, most shared first, and its pattern pairs no
    working question has. A held-out failure is never diagnosed; this says
    where the loop can learn the same thing."""
    me = next((t for t in tags if t.get("qid") == qid), None)
    if not me:
        return {"qid": qid, "patterns": [], "working": [], "missing_pairs": []}
    mine = set(me.get("patterns") or [])
    work = [t for t in measured(tags) if t.get("split") == "dev"]
    shared = sorted(((len(mine & set(t.get("patterns") or [])), t["qid"],
                      sorted(mine & set(t.get("patterns") or []))) for t in work), key=lambda x: (-x[0], x[1]))
    pairs_seen = set().union(*(pattern_pairs(t.get("patterns")) for t in work)) if work else set()
    return {"qid": qid, "patterns": sorted(mine),
            "working": [{"qid": q, "shared": ps} for n, q, ps in shared if n],
            "missing_pairs": [list(x) for x in sorted(pattern_pairs(me.get("patterns")) - pairs_seen)]}


def neighbour_lines(ns: list[dict], limit: int = 5) -> list[str]:
    """`working_neighbours` of every held-out question that failed, in one account for the conductor: how many
    failed, the working questions on their patterns, and each pattern and pair of patterns no working question
    has. No failed question is named, and no pattern is said to be one question's."""
    from boxes.decide import names_of
    if not ns:
        return []
    failed = [n["qid"] for n in ns]
    shared: dict[str, set[str]] = {}
    for n in ns:
        for w in n["working"]:
            shared.setdefault(w["qid"], set()).update(w["shared"])
    ws = sorted(shared.items(), key=lambda x: (-len(x[1]), x[0]))
    out = [f"# {names_of(failed, set(failed))} failed. "
           + ("Working questions on their patterns: " + "; ".join(f"{q} ({' + '.join(sorted(ps))})" for q, ps in ws[:limit])
              + (f"; and {len(ws) - limit} more" if len(ws) > limit else "") if ws else
              "No working question shares a pattern with them")]
    lacking = sorted({p for n in ns for p in n["patterns"]} - {p for ps in shared.values() for p in ps})
    pairs = sorted({tuple(x) for n in ns for x in n["missing_pairs"]})
    return out + [f"#   no working question has {p}. Fix: add a working question on {p}"
                  for p in [*lacking, *(f"{a} + {b}" for a, b in pairs)]]


def one_group(counts: dict[str, int]) -> bool:
    return not counts.get("holdout") and not counts.get("test")


def label(counts: dict[str, int]) -> str:
    """What the set can support, in one sentence a person reads."""
    n = sum(counts.values())
    parts = [f"{counts[g]} {GROUP_NAME[g]}" for g in GROUPS if counts.get(g)]
    head = f"{n} questions: {', '.join(parts)}."
    t = tier(n)
    if t == "regression" and one_group(counts):
        return (f"{n} questions, one group. This checks for regressions; it can't support a reliability "
                f"claim (that needs about {RELIABILITY_FROM}). Even {n} of {n} right shows only at least "
                f"{lower_bound(n, n):.1%} at 95% confidence.")
    if t == "regression":
        return (f"{head} This checks for regressions, and the holdout shows whether a kept edit carries "
                f"over to questions the loop never read; it can't support a reliability claim "
                f"(that needs about {RELIABILITY_FROM}).")
    if t == "growing" or not counts.get("test"):
        return (f"{head} This checks for regressions and can show large changes; a 99% claim "
                f"needs a test group of at least {questions_needed(0)} questions.")
    tn = counts["test"]
    return (f"{head} If every test question passes, the test group supports a claim of "
            f"{lower_bound(tn, tn):.1%} at 95% confidence; 99% needs {questions_needed(0)} test "
            f"questions with none wrong.")


def _gap(check: str, what: str, fix: str, **extra: Any) -> dict:
    return {"check": check, "what": what, "fix": fix, **extra}


def check_tagged(cases: list[dict], need_family: bool = True) -> list[dict]:
    """A case from the logs is not asked for patterns, and its family is its
    id (collect_rules.needs_patterns, family_of)."""
    no_patterns = [c["qid"] for c in cases if needs_patterns(c)
                   and not (isinstance(c.get("patterns"), list) and c["patterns"])]
    no_family = [c["qid"] for c in cases if need_family and not family_of(c)]
    # Every question names its group: one with none is never a working
    # question by default, and growing the set does not fix it.
    no_split = [c["qid"] for c in cases if not c.get("split")]
    out = []
    if no_split:
        out.append(_gap("tagged", f"{len(no_split)} question(s) have no `split`: {', '.join(no_split[:5])}"
                        + (" and more" if len(no_split) > 5 else ""), "give each dev, holdout or test"))
    if no_patterns:
        out.append(_gap("tagged", f"{len(no_patterns)} question(s) have no `patterns`: {', '.join(no_patterns[:5])}"
                        + (" and more" if len(no_patterns) > 5 else ""),
                        f"tag each with the patterns it exercises ({GUIDE}, Tagging a case)"))
    if no_family:
        out.append(_gap("tagged", f"{len(no_family)} question(s) have no `family`: {', '.join(no_family[:5])}"
                        + (" and more" if len(no_family) > 5 else ""),
                        "give each a family: the template it was written from, shared with its paraphrases"))
    return out


def check_groups(counts: dict[str, int]) -> list[dict]:
    n = sum(counts.values())
    if not n:
        return [_gap("groups", "no question is measured", "import questions (skill:eval-import)")]
    t = tier(n)
    other = [s for s in counts if s not in GROUPS and s != "none"]  # no split: check_tagged
    out = [_gap("groups", f"{counts[s]} question(s) have split `{s}`", "give each dev, holdout or test")
           for s in other]
    three = bool(counts.get("test"))
    # A question moves only from a held-out group to working (collect_rules.
    # may_move), so a fix never moves a working question out: it adds new
    # questions, which split_for places by their hash.
    if one_group(counts):
        if t != "regression":
            out.append(_gap("groups", f"{n} questions in one group", "grow the set: from about 100 questions "
                            "new questions are split into working and holdout by their hash, and from about "
                            "300 into test too. A working question stays working"))
        return out
    if t == "regression" and three:
        out.append(_gap("groups", f"{n} questions in three groups: a test group of {counts['test']} is too small "
                        f"to measure anything", f"move the test questions into working, whole families, as a new "
                        f"revision of the set; grow the set to about {RELIABILITY_FROM} questions before a test "
                        f"group"))
        return out
    if t == "reliability" and not three:
        out.append(_gap("groups", f"{n} questions and no test group",
                        "grow the set: from about 300 questions new questions also go to test, by their hash"))
        return out
    if counts.get("holdout") and counts["holdout"] < MIN_HOLDOUT:
        out.append(_gap("groups", f"the holdout holds {counts['holdout']} questions, under {MIN_HOLDOUT}, too few "
                        f"to show whether an edit carries over",
                        f"grow the set until the holdout has {MIN_HOLDOUT}, or move the holdout into working, "
                        f"whole families, as a new revision of the set"))
    shares = THREE_GROUP_SHARES if three else TWO_GROUP_SHARES
    for g, (lo, hi) in shares.items():
        share = counts.get(g, 0) / n
        if not lo <= share <= hi:
            want = round((lo + hi) / 2 * n)
            have = counts.get(g, 0)
            if want > have:
                fix = (f"move about {want - have} held-out questions into working, whole families, as a new "
                       f"revision of the set" if g == "dev" else
                       f"add about {want - have} new questions; they are split by their hash")
            else:
                fix = (f"move about {have - want} {GROUP_NAME[g]} questions into working, whole families, as a "
                       f"new revision of the set" if g != "dev" else
                       f"add about {math.ceil((have - hi * n) / (hi - (lo + hi) / 2))} new questions; they "
                       f"are split by their hash, and a working question stays working")
            out.append(_gap("groups", f"{GROUP_NAME[g]} holds {have} of {n} ({share:.0%}); this tier wants "
                            f"{lo:.0%} to {hi:.0%}", fix))
    return out


def pattern_counts(cases: list[dict]) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for c in cases:
        for p in sorted(set(c.get("patterns") or [])):  # a name listed twice is one pattern
            t = out.setdefault(p, {g: 0 for g in GROUPS})
            if c.get("split") in GROUPS:
                t[c["split"]] += 1
    return dict(sorted(out.items()))


def check_coverage(pc: dict[str, dict[str, int]]) -> list[dict]:
    out = []
    for p, t in pc.items():
        held = t["holdout"] + t["test"]
        if held and t["dev"] < MIN_WORKING_PER_PATTERN:
            k = MIN_WORKING_PER_PATTERN - t["dev"]
            out.append(_gap("coverage", f"pattern {p}: {held} held-out question(s), {t['dev']} working",
                            f"add {k} working question{'s' if k > 1 else ''} on pattern {p}", pattern=p))
    return out


def pattern_pairs(patterns: list[str] | None) -> set[tuple[str, str]]:
    """Every two of a case's patterns, each pair in name order."""
    ps = sorted({p for p in patterns or [] if p})
    return {(a, b) for i, a in enumerate(ps) for b in ps[i + 1:]}


def missing_pairs(cases: list[dict]) -> dict[tuple[str, str], list[str]]:
    """Each pair of patterns some holdout or test question has and no working
    question has, with those held-out questions' ids. Reads tags only."""
    working: set[tuple[str, str]] = set()
    for c in cases:
        if c.get("split") == "dev":
            working |= pattern_pairs(c.get("patterns"))
    out: dict[tuple[str, str], list[str]] = {}
    for c in cases:
        if c.get("split") in ("holdout", "test"):
            for pair in sorted(pattern_pairs(c.get("patterns")) - working):
                out.setdefault(pair, []).append(c["qid"])
    return dict(sorted(out.items()))


def check_pairs(cases: list[dict]) -> list[dict]:
    return [_gap("pairs", f"patterns {a} + {b} appear together in {len(qids)} held-out question(s) "
                 f"({', '.join(qids)}) and in no working question",
                 f"add a working question on {a} + {b}", pattern=a, pair=[a, b])
            for (a, b), qids in missing_pairs(cases).items()]


def check_one_group_coverage(pc: dict[str, dict[str, int]]) -> list[dict]:
    out = []
    for p, t in pc.items():
        n = sum(t.values())
        if n < MIN_WORKING_PER_PATTERN:
            k = MIN_WORKING_PER_PATTERN - n
            out.append(_gap("coverage", f"pattern {p}: {n} question", f"add {k} question{'s' if k > 1 else ''} "
                            f"on pattern {p}", pattern=p))
    return out


# A quoted literal in a query, in either quote: its spaces are part of the value.
QUOTED = r"""('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")"""


def same_query_text(q: str) -> str:
    """A golden query with its layout ignored: whitespace runs collapse, except
    inside a quoted literal, where 'A  B' and 'A B' are different values."""
    import re
    parts = re.split(QUOTED, q)
    return "".join(x if i % 2 else re.sub(r"\s+", " ", x) for i, x in enumerate(parts)).strip()


def check_duplicates(cases: list[dict]) -> list[dict]:
    out = []
    by_query: dict[str, list[str]] = {}
    for c in cases:
        q = same_query_text(str(c.get("key_query") or ""))
        if q:
            by_query.setdefault(q, []).append(c["qid"])
    for qids in by_query.values():
        if len(qids) > 1:
            out.append(_gap("duplicates", f"{' and '.join(qids)} have the same golden query",
                            "keep one, or change the others so each asks something the rest do not"))
    texts = [(c["qid"], str(c.get("question") or "")) for c in cases]
    for i, (qa, ta) in enumerate(texts):
        for qb, tb in texts[i + 1:]:
            if ta.strip() and tb.strip() and near_duplicate(ta, tb):
                out.append(_gap("duplicates", f"{qa} and {qb} ask nearly the same question",
                                f"keep one, or list the other as a paraphrase of it"))
    return out


def check_families(cases: list[dict]) -> list[dict]:
    where: dict[str, set[str]] = {}
    for c in cases:
        if family_of(c):
            where.setdefault(family_of(c), set()).add(c.get("split") or "")
    return [_gap("families", f"family {f} is in {' and '.join(GROUP_NAME.get(s, s) for s in sorted(s))}",
                 f"move every question of family {f} into working, as a new revision of the set", family=f)
            for f, s in sorted(where.items()) if len(s) > 1]


def check_needs(cases: list[dict], declared: dict[str, set[str]] | None) -> list[dict]:
    """The fields each answer needs (`expectedEntities`). A question with a
    value golden and none has a search nobody scores. With the compiled model's
    entities (check_findable.compiled_entities), each need that names
    nothing it has is listed, by check_findable's own rule, so the audit and
    the run's lint never disagree."""
    import check_findable
    out = []
    bare = [c["qid"] for c in cases if c.get("value_key") and not check_findable.required_ids([c])]
    if bare:
        out.append(_gap("needs", f"{len(bare)} question(s) with a value golden list no fields the answer "
                        f"needs (`expectedEntities`), so their search is never scored: {', '.join(bare[:5])}"
                        + (" and more" if len(bare) > 5 else ""),
                        "list the fields each golden's query reads, as kind:source:field, in "
                        "`expectedEntities.required`"))
    for f in check_findable.declared_findings(cases, declared) if declared else []:
        out.append(_gap("needs", f"a need names something the model does not have: {f}",
                        "name the field the model has now, or drop the need"))
    return out


def first_tries(runs: list[dict[str, dict]]) -> dict[str, bool]:
    """Each question's first scored try, in the order the runs are given."""
    out: dict[str, bool] = {}
    for v in runs:
        for q, x in v.items():
            if q not in out and x.get("verdict") is not None:
                out[q] = x.get("passed") is True
    return out


def check_parity(cases: list[dict], first: dict[str, bool]) -> tuple[list[dict], dict]:
    split = {c["qid"]: c.get("split") for c in cases}
    tally = {g: [0, 0] for g in GROUPS}
    for q, ok in first.items():
        g = split.get(q)
        if g in tally:
            tally[g][0] += ok
            tally[g][1] += 1
    detail = {g: {"passed": p, "scored": n} for g, (p, n) in tally.items() if n}
    out = []
    dp, dn = tally["dev"]
    for g in ("holdout", "test"):
        gp, gn = tally[g]
        if not (dn and gn):
            continue
        p = fisher_exact(dp, dn - dp, gp, gn - gp)
        detail[g]["p"] = round(p, 4)
        if p < PARITY_P:
            out.append(_gap("parity", f"on the baseline's first try working passed {dp} of {dn} and {GROUP_NAME[g]} "
                            f"{gp} of {gn} (Fisher p = {p:.3f})",
                            f"move whole families from {GROUP_NAME[g]} into working, or grow the set, until "
                            f"both groups hold the same mix of patterns; then measure a baseline again"))
    return out, detail


def check_traffic(cases: list[dict], traffic: list[dict]) -> tuple[list[dict], dict]:
    def mix(rows: list[dict], weight) -> dict[str, float]:
        m: dict[str, float] = {}
        for r in rows:
            ps = [p for p in r.get("patterns") or [] if p]
            for p in ps:
                m[p] = m.get(p, 0.0) + weight(r) / len(ps)
        total = sum(m.values()) or 1.0
        return {p: v / total for p, v in m.items()}
    have = mix(cases, lambda r: 1.0)
    want = mix(traffic, lambda r: float(r.get("weight") or 1))
    tvd = 0.5 * sum(abs(have.get(p, 0.0) - want.get(p, 0.0)) for p in set(have) | set(want))
    out = [_gap("traffic", f"pattern {p} is {s:.0%} of traffic and has no question",
                f"add questions on pattern {p}, working and held-out", pattern=p)
           for p, s in sorted(want.items(), key=lambda kv: -kv[1]) if s >= TRAFFIC_SHARE_FLOOR and p not in have]
    if tvd > TRAFFIC_TVD:
        short = sorted(want, key=lambda p: have.get(p, 0.0) - want[p])[:3]
        out.append(_gap("traffic", f"the set's pattern mix is {tvd:.2f} from traffic's (total variation distance)",
                        f"add questions on the patterns traffic asks more than the set does: {', '.join(short)}; "
                        f"or weight the headline number by traffic share"))
    return out, {"tvd": round(tvd, 4), "patterns_in_traffic": len(want)}


def audit(cases: list[dict], baseline: list[dict[str, dict]] | None = None,
          traffic: list[dict] | None = None, declared: dict[str, set[str]] | None = None) -> dict:
    """The whole audit. `baseline` is one verdict map per baseline run
    (flip_table.verdicts), first run first; `traffic` real questions tagged
    with patterns; `declared` the compiled model's entities by source
    (check_findable.compiled_entities), to check each need names one."""
    cs = measured(cases)
    counts: dict[str, int] = {}
    for c in cs:
        s = c.get("split") or "none"
        counts[s] = counts.get(s, 0) + 1
    pc = pattern_counts(cs)
    checks: dict[str, dict] = {}

    def put(name: str, gaps: list[dict], detail: Any = None, not_run: str | None = None) -> None:
        checks[name] = {"status": "not_run" if not_run else ("gap" if gaps else "ok"),
                        **({"why": not_run} if not_run else {}), **({"detail": detail} if detail else {})}
        for g in gaps:
            g.setdefault("check", name)
        checks[name]["gaps"] = gaps
    single = one_group({g: counts.get(g, 0) for g in GROUPS})
    put("tagged", check_tagged(cs, need_family=not single))
    put("groups", check_groups(counts))
    put("coverage", check_one_group_coverage(pc) if single else check_coverage(pc))
    if single:
        put("pairs", [], not_run="one group: every pair is in the group the loop reads")
    else:
        put("pairs", check_pairs(cs))
    put("families", check_families(cs))
    put("duplicates", check_duplicates(cs))
    if single:
        put("parity", [], not_run="one group: there is no holdout to compare with")
    elif baseline:
        g, d = check_parity(cs, first_tries(baseline))
        put("parity", g, d)
    else:
        put("parity", [], not_run="no baseline yet: it runs once a baseline is measured")
    if traffic:
        g, d = check_traffic(cs, traffic)
        put("traffic", g, d)
    else:
        put("traffic", [], not_run="no traffic tagged with patterns")
    # Noted, never a gap: a stale or missing need costs a score, not the
    # run, so it does not stop one.
    notes = check_needs(cs, declared)
    checks["needs"] = {"status": "note" if notes else "ok", "gaps": [], "notes": notes,
                       "detail": {"names_checked": bool(declared)}}
    gaps = [g for c in checks.values() for g in c["gaps"]]
    uncovered = {c["qid"]: [p for p in c.get("patterns") or [] if pc.get(p, {}).get("dev", 0) == 0]
                 for c in cs if c.get("split") in ("holdout", "test")}
    shown = {g: counts.get(g, 0) for g in GROUPS}
    return {"ok": not gaps, "tier": tier(len(cs)), "questions": len(cs), "counts": shown,
            "label": label(shown), "checks": checks, "gaps": gaps, "notes": notes, "patterns": pc,
            "no_working_pattern": {q: ps for q, ps in uncovered.items() if ps}}


def read_jsonl(p: pathlib.Path) -> list[dict]:
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]


def baseline_runs(dirs: list[pathlib.Path]) -> list[dict[str, dict]]:
    import flip_table
    return [flip_table.verdicts(d) for d in dirs]


def lines(result: dict) -> list[str]:
    """The audit for a person: the label, then each gap with its fix."""
    out = [result["label"]]
    for name, c in result["checks"].items():
        if c["status"] == "not_run":
            out.append(f"  {name}: not run ({c['why']})")
        elif c["status"] == "ok":
            out.append(f"  {name}: ok")
    for g in result["gaps"]:
        out.append(f"! {g['check']}: {g['what']}. Fix: {g['fix']}")
    for g in result.get("notes") or []:
        out.append(f"~ {g['check']} (a note, it does not stop a run): {g['what']}. Fix: {g['fix']}")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--baseline", action="append", type=pathlib.Path, default=[],
                    help="a baseline run folder; repeat for run a then run b")
    ap.add_argument("--traffic", type=pathlib.Path,
                    help="JSONL of real questions, each with `patterns` and an optional `weight`")
    ap.add_argument("--publisher", help="the Publisher REST URL serving the model, to check each need "
                    "names a field it has (with --environment and --package)")
    ap.add_argument("--environment")
    ap.add_argument("--package")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if a.publisher and not (a.environment and a.package):
        print("set_audit: --publisher needs --environment and --package, to know which model to read. "
              "Fix: add both, as run_baseline.py takes them", file=sys.stderr)
        return 2
    try:
        cases = read_cases(a.set_dir)
        traffic = read_jsonl(a.traffic) if a.traffic else None
        base = baseline_runs(a.baseline) if a.baseline else None
    except (OSError, ValueError) as e:
        print(f"set_audit: cannot read: {e}", file=sys.stderr)
        return 2
    declared = None
    if a.publisher:
        import check_findable
        declared, warning = check_findable.current_entities(a.publisher, a.environment, a.package)
        if warning:
            print(f"set_audit: needs: {warning}", file=sys.stderr)
    r = audit(cases, base, traffic, declared)
    print(json.dumps(r, indent=1) if a.json else "\n".join(lines(r)))
    return 0 if r["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
