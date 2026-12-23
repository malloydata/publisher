#!/usr/bin/env python3
"""Does an edit to the model carry a case's answer? Stdlib only.

An improve edit is checked by re-asking the cases it aimed at. If the edit
wrote a case's expected value, or its golden query, into a doc or a package
skill, the answerer reads the answer off the model and the case passes without
the model having got any better. The score goes up and means nothing, and the
next reader of that doc is told a number that will be stale by next month.

This looks at the lines an edit ADDS, and reports:

  value   a figure in an added line that states a number some case accepts:
          a number in its golden (or a column sum of a rows key), a figure in
          its rubric's accepting clause or its mustState, or a value inside a
          range the rubric accepts ("accept $487,500-$490,500"). A figure
          matches at the precision it is written, so for a golden of 488970.54
          "$489,000", "489K", "$0.49M" and "0.49 million" all match. A
          figure is compared by its magnitude, so a golden of -1830000 is
          stated by "1,830,000". What counts as a figure is
          `verify_goldens.quoted_figures`, the rubric-figure check's own
          definition, plus a figure scaled by a word ("1.23 million") and a
          small decimal of three or more significant digits ("$48.23", and
          "12.34%" for a golden of 0.1234): years, small counts and short
          rates are not figures, because they appear in honest docs. A
          trailing zero after the point is not significant ("$25.00" is a
          round 25), and a small decimal is matched only against key values
          with a fractional part, so "$25.00" never states a count of 25.
  query   a case's golden query, or its verifying query, pasted whole.

Every case of the set is checked, not only the cluster's: an edit for one
cluster that states another case's answer leaks just the same. A text value
is not checked. "Outerwear" in a doc is a fact about the data, and telling a
category name from an answer needs a reader.

A report is a reason to look, not proof. The number may be a real constant
of the business. That is the conductor's call: `improve.py` stops the
acceptance check until the edit drops the figure, or `--leak-ok <qid> --why
"..."` records why it is not the answer.

`redact` is the same question asked of prose an agent wrote for a reader who
must not see goldens (the conductor of an improve loop reading a diagnosis): every
figure that states a case's answer, by the rules above, and every exact value
of its golden, numbers of two or more digits and texts of three or more
characters, becomes `[golden]`. A word the caller names in `keep` (diagnose
names Publisher's tool names and its component values) is left whole.
"""
from __future__ import annotations

import pathlib
import re
import sys
from typing import Any, Iterable

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
from verify_goldens import (  # noqa: E402
    Figure, _walk_strings, accepting_clause, figure_matches, key_figures,
    quoted_figures)  # noqa: F401  (quoted_figures is part of this module's surface)
from boxes import golden_rules  # noqa: E402  (verify_goldens put eval-loop's scripts on the path)

MIN_QUERY = 60
# Two figures joined like this in an accepting clause are a range it accepts.
_RANGE_JOIN = re.compile(r"\s*(?:-|\u2013|\u2014|to)\s*\$?\s*")


def accepted_text(golden: dict[str, Any] | None) -> str:
    """The prose of a golden that states accepted answers: the rubric's
    accepting clause and the mustState, each cut at its first rejecting
    marker so a trap figure is not read as an answer."""
    g = golden or {}
    return "\n".join(accepting_clause(t) for t in (golden_rules.rubric_text(g), g.get("mustState"))
                     if isinstance(t, str) and t)


# A figure written with its magnitude as a word: "1.23 million", "4.5 bn".
_WORD_SCALED = re.compile(r"(?<![\w.])(\d+(?:\.\d+)?)\s?(thousand|million|billion|trillion|mn|bn)\b",
                          re.I)
_WORD_SCALE = {"thousand": 1e3, "million": 1e6, "mn": 1e6, "billion": 1e9, "bn": 1e9,
               "trillion": 1e12}
# A small decimal written to two or more places, such as "$48.23" or
# "12.34%". `quoted_figures` leaves these out of the rubric check on purpose;
# as an answer an edit states, they are as specific as a large figure.
_SMALL_DECIMAL = re.compile(r"(?<![\w.,])(\d{1,2}\.\d{2,})(\s?%)?(?![\w])")


def _sig(tok: str) -> int:
    """Significant digits as written, trailing zeros included: "4.80" is
    three. "$25.00" still does not match a count of 25, because a small
    decimal is matched only against a value with a fractional part."""
    return len(re.sub(r"\D", "", tok).lstrip("0"))


def _small_decimal(f: Figure) -> bool:
    """Is `f` one of leak_figures' small decimals ("48.23", "12.34%")?"""
    return bool(_SMALL_DECIMAL.fullmatch(f.text))


def leak_figures(text: str) -> list[Figure]:
    """Every figure in `text` that may state an answer: `quoted_figures`, plus
    a figure scaled by a word ("1.23 million") and a small decimal of three
    or more significant digits ("$48.23"; "12.34%" also as 0.1234)."""
    figs = quoted_figures(text)
    taken = [(f.start, f.end) for f in figs]
    for m in _WORD_SCALED.finditer(text):
        mant = m.group(1)
        if _sig(mant) < 2:
            continue  # "2 million" is a round number
        scale = _WORD_SCALE[m.group(2).lower()]
        decimals = len(mant.split(".")[1]) if "." in mant else 0
        figs.append(Figure(m.group(), float(mant) * scale, 0.5 * 10 ** -decimals * scale,
                           m.start(), m.end()))
        taken.append(m.span())
    for m in _SMALL_DECIMAL.finditer(text):
        tok = m.group(1)
        if _sig(tok) < 3:
            continue
        n, tol = float(tok), 0.5 * 10 ** -len(tok.split(".")[1])
        if not any(a <= m.start() < b for a, b in taken):
            figs.append(Figure(tok, n, tol, m.start(), m.start() + len(tok)))
        if m.group(2):
            figs.append(Figure(m.group(), n / 100, tol / 100, m.start(), m.end()))
    return sorted(figs, key=lambda f: f.start)


def targets(key: Any, text: str = "") -> tuple[list[float], list[tuple[float, float]]]:
    """(values, ranges) one case accepts as its answer, as magnitudes: a golden
    of -1830000 is stated by "1,830,000" or "down 1.83 million" just the same."""
    values = key_figures(key)
    values += [f.value for s in _walk_strings(key) if isinstance(s, str)
               for f in leak_figures(s)]
    figs = leak_figures(text)
    values += [f.value for f in figs]
    ranges = [(min(abs(a.value), abs(b.value)), max(abs(a.value), abs(b.value)))
              for a, b in zip(figs, figs[1:])
              if _RANGE_JOIN.fullmatch(text[a.end:b.start])]
    return [abs(v) for v in values], ranges


def leaks(f: Figure, values: list[float], ranges: list[tuple[float, float]]) -> bool:
    v = abs(f.value)
    if _small_decimal(f):
        # A price or a rate written to the cent states a value with a
        # fractional part; a whole count of 25 is not "$25.00".
        values = [x for x in values if not float(x).is_integer()]
    return (figure_matches(f._replace(value=v), values)
            or any(lo - f.tol <= v <= hi + f.tol for lo, hi in ranges))


def added_lines(diff: str) -> list[str]:
    return [l[1:] for l in diff.splitlines() if l.startswith("+") and not l.startswith("+++")]


def squash(text: str) -> str:
    """Text as one line of words. A semicolon and a line break both separate
    Malloy statements, so a query pasted one statement per line is the same
    query."""
    return " ".join(text.replace(";", " ").split())


def check(diff: str, keys: dict[str, Any], queries: dict[str, list[str]] | None = None,
          accepted: dict[str, str] | None = None) -> list[dict[str, Any]]:
    """The leaks in `diff`. `keys` is qid -> the case's key (a value or rows);
    `queries` is qid -> its golden and verifying queries; `accepted` is qid ->
    `accepted_text(golden)`, the answers its rubric and mustState accept."""
    added = added_lines(diff or "")
    if not added:
        return []
    found: list[dict[str, Any]] = []
    accepted = accepted or {}
    wanted = {q: targets(keys.get(q), accepted.get(q, ""))
              for q in {*keys, *accepted}}
    for line in added:
        for f in leak_figures(line):
            for qid, (values, ranges) in wanted.items():
                if leaks(f, values, ranges):
                    hit = {"qid": qid, "kind": "value", "found": f.text,
                           "line": line.strip()[:200]}
                    if hit not in found:
                        found.append(hit)
    text = squash("\n".join(added))
    for qid, qs in (queries or {}).items():
        for q in qs:
            q = squash(q or "")
            if len(q) >= MIN_QUERY and q in text:
                found.append({"qid": qid, "kind": "query", "found": q[:120], "line": None})
    return found


MARK = "[golden]"


def _leaves(v: Any):
    """Every value in a golden, never a column name."""
    if isinstance(v, dict):
        for x in v.values():
            yield from _leaves(x)
    elif isinstance(v, list):
        for x in v:
            yield from _leaves(x)
    elif v is not None and not isinstance(v, bool):
        yield v


def _exact_forms(v: Any) -> list[str]:
    """How an exact key value can be written: a text as itself, a number as
    written plainly and with thousands separators."""
    if isinstance(v, str):
        t = v.strip()
        try:
            float(t.replace(",", ""))
        except ValueError:
            return [t] if len(t) >= 3 else []
        return [t] if len(re.sub(r"\D", "", t)) >= 2 else []
    if isinstance(v, (int, float)):
        v = abs(v)  # "-1830000" is stated by "1830000" too
        forms = {repr(v) if isinstance(v, float) else str(v)}
        if isinstance(v, float) and v.is_integer():
            forms.add(str(int(v)))
        if abs(v) >= 1000:
            forms.add(f"{v:,}" if isinstance(v, int) or not v.is_integer() else f"{int(v):,}")
        return [f for f in forms if len(re.sub(r"\D", "", f)) >= 2]
    return []


# Any number a blind reader might be shown, with an optional percent sign.
_ANY_NUMBER = re.compile(r"(?<![\w.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(\s?%)?(?![\w])")


def _short_figures(text: str, values: list[float]) -> list[tuple[int, int]]:
    """Spans of the numbers `quoted_figures` leaves out on purpose (short
    rates, small counts) that still state a golden value: "a 4.2% failure rate"
    for a golden of 0.0423. A doc may say such numbers honestly; a reader who must
    not see goldens must not see them either. A rate is matched as written and
    as a percent of a golden value of 1 or less. A one-digit whole number is left
    alone: it is too common in prose to say anything."""
    have = [h for h in values if h] + [h * 100 for h in values if h and abs(h) <= 1]
    out = []
    for m in _ANY_NUMBER.finditer(text):
        tok, pct = m.group(1), bool(m.group(2))
        n = float(tok.replace(",", ""))
        decimals = len(tok.split(".")[1]) if "." in tok else 0
        if not pct and not decimals and n < 10:
            continue
        tol = 0.5 * 10 ** -decimals
        if any(abs(n - h) <= tol or abs(n - h) / abs(h) < 5e-4 for h in have):
            out.append(m.span())
    return out


def _hold(text: str, keep: Iterable[str]) -> tuple[str, list[str]]:
    """`text` with each word of `keep` swapped for a placeholder that no
    figure or key value can match, and the words in order, for `_restore`."""
    held: list[str] = []
    for w in sorted({w for w in keep if w}, key=len, reverse=True):
        def swap(m: re.Match) -> str:
            held.append(m.group(0))
            return "\ue000" + chr(0xE100 + len(held) - 1) + "\ue000"
        text = re.sub(rf"(?<![\w]){re.escape(w)}(?![\w])", swap, text)
    return text, held


def _restore(text: str, held: list[str]) -> str:
    return re.sub("\ue000(.)\ue000", lambda m: held[ord(m.group(1)) - 0xE100], text)


def redact(text: str, cases: list[tuple[Any, str]], mark: str = MARK,
           keep: Iterable[str] = ()) -> str:
    """`text` with every golden value of `cases` replaced by `mark`. Each case
    is (its golden, `accepted_text(golden)`). Stricter than `check`: a short rate
    or a small count that states a golden value is replaced too. A word of
    `keep` (a tool name, a diagnosis component) is never rewritten, nor any
    part of it, even when a golden holds the same text."""
    if not text or not cases:
        return text
    text, held = _hold(text, keep)
    wanted = [targets(key, acc) for key, acc in cases]
    spans: list[tuple[int, int]] = []
    for f in leak_figures(text):
        sp = (f.start, f.end)
        if (any(leaks(f, v, r) for v, r in wanted)
                and not any(a < sp[1] and sp[0] < b for a, b in spans)):
            spans.append(sp)
    every = [h for v, r in wanted for h in v + [x for lo_hi in r for x in lo_hi]]
    spans += [sp for sp in _short_figures(text, every)
              if not any(a < sp[1] and sp[0] < b for a, b in spans)]
    for a, b in sorted(spans, reverse=True):
        text = text[:a] + mark + text[b:]
    forms = sorted({f for key, _ in cases for v in _leaves(key) for f in _exact_forms(v)},
                   key=len, reverse=True)
    for f in forms:
        # Not inside a longer word or number: 2023 in PFW_2023 or 12023 stays.
        text = re.sub(rf"(?<![\w.,]){re.escape(f)}(?![\w]|[.,]\d)", mark, text, flags=re.I)
    return _restore(text, held)


def stated(text: str, cases: list[tuple[Any, str]], known: str = "") -> bool:
    """Whether `text` states a golden value of `cases` by `redact`'s rules, in a
    figure or a word that `known` does not hold as it is written. `known` is what
    the writer and the reader have already: a number or a word from there says
    nothing of an answer."""
    gap = "\ue001"
    parts = redact(text, cases, gap).split(gap)
    if len(parts) < 2:
        return False
    found = re.fullmatch("(.+?)".join(map(re.escape, parts)), text, re.S)
    return not found or not all(re.search(rf"(?<![\w.,]){re.escape(x)}(?![\w%]|[.,]\d)", known, re.I)
                                for x in found.groups())


def redact_obj(obj: Any, cases: list[tuple[Any, str]], mark: str = MARK,
               keep: Iterable[str] = ()) -> Any:
    """`redact` over every string in a JSON value, keys left alone."""
    keep = tuple(keep)
    if isinstance(obj, str):
        return redact(obj, cases, mark, keep)
    if isinstance(obj, dict):
        return {k: redact_obj(v, cases, mark, keep) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact_obj(v, cases, mark, keep) for v in obj]
    return obj
