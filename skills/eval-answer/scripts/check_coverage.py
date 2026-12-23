#!/usr/bin/env python3
"""Can this package version express an answer at all? Stdlib only.

A per-version score over an eval set: of its questions, what fraction could a
correct answer even be written for, given the model as it stands. Decided by
READING the model, so there is no answerer, no judge, no goldens and no
warehouse. That is what makes it cheap enough to run across every published
version and read as a trend, which is the point of it.

  python check_coverage.py --set <set-dir> --model <package-dir-or-file>
  python check_coverage.py --set <set-dir> --publisher http://localhost:4811 \
      --version 0.0.58   # environment and package from the set's eval.toml

It answers a different question from retrieval recall, and the difference is the
reason it exists. Recall asks whether `get_context` surfaced the entities a case
names as required. Coverage asks whether the model holds the concepts at all. A
version can score full recall on a case and still fail it because the model
never had the field the question needs, and then recall is measuring search
against an expectation that was never satisfiable.

It also answers a different question from the set's own `coverage` field, which
is a standing authored judgement about the question. This is a measurement
against ONE version of ONE model, and the two disagree exactly where a version
regressed. Nothing here writes that field, or a golden, or a rubric, or a
verdict, or any run directory: this reads a set.

The verdicts are `eval-diagnose`'s cause codes, verbatim and validated against
its own table at startup, so a renamed code fails loudly here instead of
quietly meaning nothing:

  MODELLED        one entity expresses the concept, unambiguously
  MISSING         no query over this model could produce it
  AMBIGUOUS       several candidates and no doc says which
  RULE_UNWRITTEN  the data is there, the rule for combining it is not.
                  (guessable) when the data forces the rule, (arbitrary) when
                  it is a business decision nobody could derive
  UNDERSPECIFIED  the QUESTION is unclear, not the model

Exit 0 when the measurement ran, whatever it found. A low score is the result,
not a failure. Exit 1 if it could not run.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import concurrent.futures as futures
import hashlib
import json
import pathlib
import re
import sys
import urllib.error
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
SKILLS_ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE))

import check_findable  # noqa: E402
import config  # noqa: E402
import model_parts  # noqa: E402
from json_scan import json_objects  # noqa: E402
from verify_goldens import model_text as local_model_text  # noqa: E402
from check_findable import current_entities  # noqa: E402
from mcp_payload import entity_hits  # noqa: E402
from publisher_rest import auth_headers, package_models, served_model_files  # noqa: E402

# The `claude -p` invocation lives once, in the harness, rather than being
# rewritten here. It costs this script a reach into a sibling skill, which the
# other direction of the dependency does not have; the five eval skills ship as
# one group, so the file is always there, and a second copy of the retry and
# stream-json parsing would drift from the one the runs use.
sys.path.insert(0, str(SKILLS_ROOT / "eval-loop" / "scripts"))
try:
    from agent_harness import no_text, run_cli  # noqa: E402
    from agent_harness import BLOCKED_TOOLS       # noqa: E402
except ImportError as exc:                        # pragma: no cover
    raise SystemExit(
        f"cannot import the agent harness ({exc}). It lives in "
        f"skills/eval-loop/scripts/agent_harness.py and the eval skills run in "
        f"place from a checkout holding all of them.")

# This judge reads the model text it was handed and nothing else, so it holds no
# tools at all: not the file tools, not Skill, not Task. `--restricted` does not
# do this on its own. It was found the hard way -- the agent reached for
# `ReportFindings` to deliver its verdict, spent its only turn on the call, and
# came back as `error_max_turns` with no text, which read as "no reply from the
# model" and was indistinguishable from a rate limit.
JUDGE_BLOCKED = BLOCKED_TOOLS + ("Read", "Glob", "Grep", "Skill")

# Parsed from the table rather than typed here, the same way diagnose.py does
# it, so this cannot drift from the vocabulary it claims to reuse.
CODE_IN_TABLE = re.compile(r"^\|\s*`([A-Z][A-Z_-]+)`\s*\|", re.M)
FAIL_VERDICTS = ("MISSING", "AMBIGUOUS", "RULE_UNWRITTEN", "UNDERSPECIFIED")
OK = "MODELLED"

# A prompt cap, not a limit anyone should hit. The model text goes in argv, and
# an over-long argv fails as an opaque OSError from the exec rather than as
# anything a reader can act on.
MAX_PROMPT = 400_000
# A model over that is read in parts of this many characters: under Linux's cap on one argument, and under
# the size from which a verdict stops depending on the text (reference/coverage-limits.md).
PART_CHARS = 100_000


def diagnose_codes(skills_root: pathlib.Path | None = None) -> set[str]:
    """The cause codes `eval-diagnose` defines."""
    f = (skills_root or SKILLS_ROOT) / "eval-diagnose" / "SKILL.md"
    codes = set(CODE_IN_TABLE.findall(f.read_text())) if f.exists() else set()
    if not codes:
        raise SystemExit(f"parsed zero cause codes from {f}; the table format "
                         f"changed and this checker would accept anything")
    missing = [c for c in FAIL_VERDICTS if c not in codes]
    if missing:
        raise SystemExit(
            f"eval-diagnose no longer defines {', '.join(missing)}. This "
            f"checker reuses that vocabulary verbatim rather than inventing "
            f"one, so a rename has to be made here too, not worked around.")
    return codes


def verdicts() -> tuple[str, ...]:
    return (OK,) + FAIL_VERDICTS


# --- the model under measurement ---------------------------------------------

def served_model_text(base: str, environment: str, package: str,
                      model_path: str | None = None) -> tuple[str, str | None]:
    """The served package's model text, and what of it is missing or None (publisher_rest.served_model_files)."""
    if model_path:
        text = package_models(base, environment, package, [model_path])[model_path]
        # One file on request: a gap found in it is a gap in that file only.
        return f"-- {model_path}\n{text}" if text else "", f"only {model_path} was read (--model-path)"
    files, partial = served_model_files(base, environment, package)
    return "\n\n".join(f"-- {p}\n{t}" for p, t in files.items()), partial


def compiled_surface(base: str, environment: str, package: str) -> str:
    """The fields the COMPILED model exposes, which the source text does not name.

    A Malloy source picks up every column of its table without declaring one of
    them, so `products.retail_price` and `customers.signup_date` appear nowhere
    in the `.malloy` and are fully queryable. A judge shown only source text
    reads those as absent and returns MISSING on a question the model answers
    -- measured, two of this skill's three false gaps on one set.

    Empty string when the compiled model cannot be read, or is stale, which is
    honest: the prompt then says the list is unavailable rather than implying
    the text is the whole surface.
    """
    declared, warning = current_entities(base, environment, package)
    if warning:
        print(f"! {warning}", file=sys.stderr)
    if not declared:
        return ""
    lines = []
    for src in sorted(declared):
        # Own fields only: each joined source is listed under its own name.
        fields = sorted(f for f in declared[src]
                        if not f.startswith("source:") and "." not in f)
        if fields:
            lines.append(f"{src}: " + ", ".join(fields))
    return "\n".join(lines)


def set_conventions(set_dir: pathlib.Path) -> list[dict[str, Any]]:
    """`set.json`'s `conventions`: what the questions' words mean to the
    business, each an object with its `means`, who attested it (`source`) and
    the questions whose goldens rest on it (`questions`, which
    import_cases.py --stamp writes). A convention written as a string is the
    old shape (convert_set.py turns it into an object) and is left out, as is
    an unreadable file."""
    f = set_dir / "set.json"
    try:
        conv = (json.loads(f.read_text()) or {}).get("conventions")
    except (json.JSONDecodeError, OSError, AttributeError):
        return []
    return [c for c in conv if isinstance(c, dict) and str(c.get("means") or "").strip()] \
        if isinstance(conv, list) else []


def conventions_for(qid: str | None, conventions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The conventions that govern one question: those listing it. When no
    convention lists any question (nobody has linked them yet), every one is
    shown, and the prompt tells the judge to apply only the ones the question
    invokes."""
    if not any(c.get("questions") for c in conventions):
        return conventions
    return [c for c in conventions if qid in (c.get("questions") or [])]


def convention_line(c: dict[str, Any]) -> str:
    src = c.get("source") if isinstance(c.get("source"), dict) else {}
    who = src.get("by") or src.get("document")
    said = f" (attested by {who}{', ' + str(src['when']) if src.get('when') else ''})" if who else ""
    return f"- {c.get('term') or c.get('id')}: {str(c['means']).strip()}{said}"


# --- the judgement -----------------------------------------------------------

PROMPT = """You are measuring whether a semantic model can EXPRESS an answer to
a question. You are not answering the question, and you have no data access:
there are no rows here and no way to run anything. Judge the model text only.

THE MODEL (every source, dimension, measure and doc comment it defines):
{model}

FIELDS THE COMPILED MODEL EXPOSES: {surface}

A Malloy source exposes every column of its table whether or not the text
declares it, so this list is the authority on what EXISTS and the text above is
the authority on what is DOCUMENTED. A field here but not in the text is real
and queryable -- it is undocumented, not absent, and undocumented is not
`MISSING`. When this list is unavailable, say so in your reasoning and do not
treat the text as the whole surface.

THE QUESTION: {question}

WHAT THE BUSINESS MEANS BY IT: {conventions}

These are definitions of TERMS, not defaults for every question. Apply one only
when THIS question uses the term it defines, or asks for a quantity that cannot
be computed without it. A definition of "net" governs a question that says net;
it does not make every revenue question a net question. A definition of
"customer" governs a question that counts customers; it does not govern a
question about categories that happens to involve people. Check, for each
convention, whether this question actually invokes it, and ignore the ones it
does not -- applying them all to everything turns every question into a gap and
the measurement stops discriminating.

Where the question DOES invoke one, it is not a reading you may substitute a
more reasonable one for. If the convention names a window, a basis or a filter
that no entity in the model expresses, the model cannot answer the question
however well its parts are documented: `RULE_UNWRITTEN` when the underlying data
is present, `MISSING` when it is not. Judging by your own reading of a word the
business has already defined is how this check passes a question the model
demonstrably cannot answer.

CONCEPTS THE QUESTION NEEDS: {concepts}

Decide ONE verdict:

- `MODELLED` -- one entity expresses it, unambiguously. Name that entity.
- `MISSING` -- no query over this model could produce the concept. Not merely
  that no measure is named for it: if the parts are present and only the
  formula is absent, that is `RULE_UNWRITTEN`.
- `AMBIGUOUS` -- several candidates and nothing says which this question means.
  Judge the entities AND their docs: a `#(doc)` that resolves the choice makes
  it `MODELLED`.
- `RULE_UNWRITTEN` -- the data is present and the model does not encode the
  rule for combining or filtering it, so whoever answers invents one. Say which
  kind in `rule_kind`: `guessable` when the data forces the rule (list price
  minus sale price is a discount, and any careful reader gets it), `arbitrary`
  when it is a business decision nobody could derive (a season window, whether
  revenue is net of tax). If a stated convention above names the rule and the
  model does not encode it, that is `arbitrary` -- you know the rule only
  because you were told.
- `UNDERSPECIFIED` -- the QUESTION does not say what it means, so no model
  could answer it as written. "Adjusted sales" with no statement of the
  adjustment. Do not score this against the model.

Work in this order. The enumeration is the job; skipping it is how this
judgement goes wrong.

**Step 1. Break the question into the quantities it needs.** A share, a rate, a
percentage, a per-something or an index needs at least TWO: a numerator and a
denominator. Name them as quantities, not as fields yet.

**Step 2. For EACH quantity, list every candidate in the model.** Do this even
when one looks obviously right, and especially then. A candidate does not have
to be a named measure. Before you close the list, walk the measures once more
and ask of each: does its doc say it BECOMES this quantity under some filtering
or grouping? A measure documented as equalling a total when nothing is filtered
is a candidate for that total, and it competes with any measure that carries the
total in its name.

**Step 3. Rule out the losers by QUOTING the model.** For each quantity, either
quote the doc sentence that says which candidate this question means, or record
null. A label that resembles the question's words is not a quote, and neither is
your own reasoning about which is more natural. If you cannot quote a sentence
that eliminates the other candidates, the quantity is unresolved, however
obvious the answer feels.

Then the verdict follows mechanically:

- Every quantity has exactly one candidate, or the model states which: `MODELLED`.
- Some quantity cannot be produced by any query over this model: `MISSING`.
- A quantity has several candidates and nothing resolves which: `AMBIGUOUS`.
- The parts exist but the model names no measure for the combination the
  question asks for, so whoever answers must assemble it and choose a
  convention: `RULE_UNWRITTEN`.

Three rules about that, because each is a way to reach `MODELLED` wrongly:

1. **A question's words resembling a field's label is not the model resolving
   anything.** A question saying "total universe" and a measure labelled
   "Universe Estimate" is a candidate, not an answer. If another candidate is
   also defensible and would give a materially different number, the model has
   not resolved it and you must not resolve it yourself.
2. **Finding the numerator is not coverage.** If the numerator is named and the
   denominator must be assembled or chosen, that is `RULE_UNWRITTEN` or
   `AMBIGUOUS`, never `MODELLED`. Matching field names against the question is the
   failure mode this measurement exists to remove.
3. **A caveat is not a resolution.** A doc warning that a measure is easy to
   misuse still leaves the question open unless it says which reading this
   question's phrasing means.

Return ONLY a JSON object, no prose around it, keys in this order:

{{"quantities": {{"<quantity the question needs>": ["<every candidate>"]}},
  "ruled_out": {{"<quantity>": "<the doc sentence eliminating the others, or null>"}},
  "resolved_by": "what in the model says which candidate, or null",
  "why": "one or two sentences naming the specific entity or the specific gap",
  "verdict": "MODELLED|MISSING|AMBIGUOUS|RULE_UNWRITTEN|UNDERSPECIFIED",
  "rule_kind": "guessable|arbitrary, only when verdict is RULE_UNWRITTEN, else null",
  "entities": ["entity names that express it, or [] when it is not expressible"]}}

The enumeration comes first because the verdict follows from it. Before you emit
`verdict`, re-read `quantities` and `ruled_out`: if any quantity holds more than
one candidate and its `ruled_out` entry is null, the verdict is not `MODELLED`.
"""


def parse_reply(text: str, allowed: tuple[str, ...]) -> dict[str, Any]:
    """The agent's JSON, or a null verdict saying why not.

    A verdict outside the vocabulary is dropped rather than recorded. An
    invented sixth value would otherwise land in the report and be counted as
    though it meant something.
    """
    found = json_objects(text or "")
    # The object that carries a verdict, and the last of them, so quoted model
    # text and a rehearsed answer above the real one both lose to it.
    carrying = [v for v in found if "verdict" in v]
    if not (carrying or found):
        return {"verdict": None, "why": "no JSON object in the reply",
                "entities": [], "quantities": {}, "resolved_by": None}
    v = (carrying or found)[-1]
    got = v.get("verdict")
    if got not in allowed:
        return {"verdict": None,
                "why": f"verdict {got!r} is not one of {', '.join(allowed)}",
                "entities": v.get("entities") or [], "quantities": {},
                "resolved_by": None}
    why = (v.get("why") or "").strip()
    ents = v.get("entities")
    ents = [str(x) for x in ents] if isinstance(ents, list) else []
    quantities = v.get("quantities")
    quantities = quantities if isinstance(quantities, dict) else {}
    resolved_by = v.get("resolved_by") or None
    # The enumeration is what the verdict is supposed to follow from, so an
    # `ok` that contradicts its own candidate list is not taken. This is the
    # rule the fixture exists to hold: several candidates and nothing naming
    # one is the definition of unresolved.
    if got == OK and not resolved_by:
        unresolved = [q for q, c in quantities.items()
                      if isinstance(c, list) and len(c) > 1]
        if unresolved:
            return {"verdict": "AMBIGUOUS",
                    "why": f"[several candidates for {', '.join(unresolved)} "
                           f"and nothing in the model resolves them] {why}",
                    "entities": ents, "quantities": quantities,
                    "resolved_by": None}
    # `ok` with no entity named is not a measurement, it is an assertion. The
    # whole value of this metric is that a pass can be checked against the model.
    if got == OK and not ents:
        return {"verdict": None,
                "why": "MODELLED without naming an entity that expresses it",
                "entities": [], "quantities": quantities,
                "resolved_by": resolved_by}
    # `arbitrary` is the consequential half and the one a judge under-reports,
    # so an unqualified RULE_UNWRITTEN is recorded as unknown rather than
    # silently counted as the harmless kind.
    kind = v.get("rule_kind")
    if got != "RULE_UNWRITTEN":
        kind = None
    elif kind not in ("guessable", "arbitrary"):
        kind = "unstated"
    return {"verdict": got, "why": why, "entities": ents, "rule_kind": kind,
            "quantities": quantities, "resolved_by": resolved_by}


def majority(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """The verdict most samples agreed on, with the spread kept beside it.

    A case near the line between `ok` and a gap flips between samples, and that
    is a property of the case rather than noise to average away. One sample
    cannot tell a stable judgement from a marginal one, so a repeated run
    records both the verdict and what the samples actually were. (The fixture
    below is not such a case: measured 2026-09-08 it read RULE_UNWRITTEN three times
    out of three. An EARLIER fixture, replaced when a customer model excerpt was
    scrubbed from this file, read RULE_UNWRITTEN twice and `MODELLED` once, which is where
    the tie rule came from.)
    """
    counts: dict[str, int] = {}
    for r in rows:
        k = r["verdict"] or "undecided"
        counts[k] = counts.get(k, 0) + 1
    # Ties go to the least favourable answer: a case that reads `ok` half the
    # time is not covered, it is arguable, and scoring it as covered is the
    # optimistic direction this measurement must not drift in.
    top = max(counts.values())
    tied = sorted(k for k, n in counts.items() if n == top)
    gaps = [k for k in tied if k not in (OK, "undecided")]
    if len(gaps) > 1:
        # Two different gaps tied. WHICH gap it is has not been decided, and
        # taking the alphabetically-first would dress a coin flip as a finding,
        # so the case is undecided and drops out of the denominator instead.
        return {**rows[0], "verdict": None,
                "why": "samples disagreed on which gap: "
                       + ", ".join(f"{k} x{counts[k]}" for k in tied),
                "samples": [r["verdict"] for r in rows], "stable": False}
    best = gaps[0] if gaps else next((k for k in tied if k != OK), tied[0])
    winner = next((r for r in rows if (r["verdict"] or "undecided") == best),
                  rows[0])
    return {**winner,
            "verdict": None if best == "undecided" else best,
            "samples": [r["verdict"] for r in rows],
            "stable": len(counts) == 1}


def files_in(text: str) -> dict[str, str]:
    """`served_model_text`'s text as {path: text}, by the `-- path` line it writes above each file."""
    parts = re.split(r"^-- (\S+\.malloy)$", text, flags=re.M)
    return dict(zip(parts[1::2], parts[2::2])) if len(parts) > 1 else {"model": text}


# Asked of every part the first read left out, before a gap found in the first is reported.
REST_PROMPT = """A semantic model is too long to read at once. Another reader read some of its sources
to see whether the model can express an answer to a question, and found a gap. You are shown other
sources of the same model. Say which of THEM, if any, could close that gap: a source holding a
quantity that was not found, a field or doc that writes the rule that was missing, or a doc that says
which of several candidates the question means.

THE QUESTION: {question}

CONCEPTS THE QUESTION NEEDS: {concepts}

WHAT THE BUSINESS MEANS BY IT: {conventions}

THE GAP THE OTHER READER FOUND: {verdict}. {why}

THE OTHER SOURCES:
{model}

FIELDS THE COMPILED MODEL EXPOSES ON THEM (a field listed only here is real and queryable): {surface}

You are not answering the question, and you have no data access. When you are unsure whether a source
could close the gap, name it: it is read again in full beside the others. Return ONLY a JSON object, no
prose around it: {{"why": "one sentence", "sources": ["each source that could close it, or [] when none could"]}}
"""


def searched_sources(case: dict[str, Any], a: argparse.Namespace) -> list[str]:
    """The sources get_context returns for the question and its concepts, best first. [] when it cannot be
    asked: the words of the question choose then."""
    if not getattr(a, "mcp_url", None):
        return []
    said = [case.get("question") or ""]
    targets = [{"target_type": "source", "search_text": said[0]}] + [
        {"target_type": kind, "search_text": text}
        for text in (case.get("requiresConcepts") or said) for kind in ("measure", "dimension")]
    try:
        payload = check_findable.get_context(a.mcp_url, targets, a.environment, a.package, givens=case.get("givens"))
        return list(dict.fromkeys(h["source"] for h in entity_hits(payload) if h.get("source")))
    except Exception as exc:            # noqa: BLE001 -- the search only orders the reading
        print(f"! {case.get('qid')}: get_context could not be asked ({exc}); its sources are chosen by the words "
              f"of the question", file=sys.stderr)
        return []


def surface_of(a: argparse.Namespace, shown: list[model_parts.Piece]) -> str:
    """The compiled field list of the sources shown, and of no other."""
    names = model_parts.declared(shown)
    return "\n".join(line for line in (getattr(a, "surface", "") or "").splitlines() if line.split(":")[0] in names)


def judge_in_parts(case: dict[str, Any], a: argparse.Namespace, allowed: tuple[str, ...]) -> dict[str, Any]:
    """The verdict on a model too long for one prompt.

    The sources this question could use are read first: the ones search returns for it (or its words name),
    with what they join and are built on. What they express stands. A gap is only a gap once the rest was
    read too, so every other part is asked whether it could close it; the sources named are read again in
    full with the first ones, and that verdict is the case's. A gap leaves the case undecided when a part
    could not be read, or one of those sources did not fit in the last read. `read` on the row says what was read."""
    found = a.pieces
    total = sum(len(p.text) for p in found)
    searched = [n for n in searched_sources(case, a) if n in model_parts.declared(found)]
    words = " ".join([case.get("question") or "", *(case.get("requiresConcepts") or [])])
    by_words = sorted((p for p in found if p.names), key=lambda p: -word_overlap(words, p.text))
    wanted = searched or [n for p in by_words[:3] for n in p.names]
    shown = model_parts.choose(found, wanted, PART_CHARS)
    read = {"sources": sorted(model_parts.declared(shown)), "chosenBy": "search" if searched else "words",
            "chars": sum(len(p.text) for p in shown), "modelChars": total, "calls": 1, "wholeModel": False}

    def verdict_on(pieces_shown: list[model_parts.Piece]) -> dict[str, Any]:
        text = model_parts.render(found, pieces_shown) + ("\n\n-- These are some of the sources of a larger model. "
                                                          "Judge what is shown here; the rest is read separately.")
        return ask_verdict(case, text, surface_of(a, pieces_shown), a, allowed)

    first = verdict_on(shown)
    if first["verdict"] not in FAIL_VERDICTS or first["verdict"] == "UNDERSPECIFIED":
        return {**first, "read": read}
    ids = {id(p) for p in shown}
    named: list[str] = []
    for group in model_parts.split([p for p in found if p.names and id(p) not in ids], PART_CHARS):
        prompt = REST_PROMPT.format(**case_words(case, a), verdict=first["verdict"], why=first["why"],
                                    model=model_parts.render(found, group),
                                    surface=surface_of(a, group) or "(unavailable)")
        text, failed = ask(prompt, a)
        read["calls"] += 1
        reply = next((v for v in reversed(json_objects(text or "")) if isinstance(v.get("sources"), list)), None)
        if failed or reply is None:
            return {**first, "verdict": None, "read": read, **({"error": failed} if failed else {}),
                    "why": f"not a model gap: {first['verdict']} was read from {len(shown)} of the model's sources, "
                           f"and a part of the rest could not be read ({failed or 'no JSON object in the reply'})"}
        read["chars"] += sum(len(p.text) for p in group)
        names = model_parts.declared(group)
        named += [str(s) for s in reply["sources"] if str(s) in names]
    read["wholeModel"] = True
    if not named:
        return {**first, "read": read}
    again = model_parts.choose(found, [*named, *wanted], PART_CHARS)
    read.update(calls=read["calls"] + 1, readAgain=sorted(set(named)))
    last = verdict_on(again)
    unread = model_parts.dropped(found, [*named, *wanted], again)
    if unread and last["verdict"] in FAIL_VERDICTS:
        last.update(verdict=None, why=f"not a model gap: {', '.join(unread)} may close it and did not fit in the "
                                      f"last read. The judge said {last['why']}")
    return {**last, "read": read}


def word_overlap(words: str, text: str) -> int:
    """How many of the question's words (four letters or more) a source's text holds."""
    lower = text.lower()
    return sum(w in lower for w in set(re.findall(r"[a-z]{4,}", words.lower())))


def case_words(case: dict[str, Any], a: argparse.Namespace) -> dict[str, str]:
    """What every prompt about one question says of it."""
    mine = conventions_for(case.get("qid"), getattr(a, "conventions", None) or [])
    return {"question": case.get("question", ""), "concepts": ", ".join(case.get("requiresConcepts") or []) or "(none named)",
            "conventions": "\n".join(convention_line(c) for c in mine) or "(none stated)"}


def judge_case(case: dict[str, Any], model: str, a: argparse.Namespace,
               allowed: tuple[str, ...]) -> dict[str, Any]:
    out = (judge_in_parts(case, a, allowed) if len(model) + len(getattr(a, "surface", "") or "") > MAX_PROMPT
           and getattr(a, "pieces", None) else ask_verdict(case, model, getattr(a, "surface", ""), a, allowed))
    if out["verdict"] in FAIL_VERDICTS and getattr(a, "partial", None) and out["verdict"] != "UNDERSPECIFIED":
        # Part of the model was not shown, so what this judge did not find may
        # be in the rest. A pass still stands: it names what it found.
        out.update(verdict=None, why=f"not a model gap: {a.partial}. The judge said "
                                     f"{out['verdict']} of the part it was shown: {out['why']}")
    return {"qid": case["qid"], **out}


def ask_verdict(case: dict[str, Any], model: str, surface: str, a: argparse.Namespace,
                allowed: tuple[str, ...]) -> dict[str, Any]:
    """One verdict on one question over the model text given."""
    prompt = PROMPT.format(model=model, surface=surface or "(unavailable)", **case_words(case, a))
    if len(prompt) > MAX_PROMPT:
        # One source longer than a prompt. Cutting inside it would drop fields the judge then calls missing.
        return {"verdict": None, "why": f"model text too large for one prompt ({len(prompt)} chars > {MAX_PROMPT}), "
                                        f"and it cannot be cut into sources. Record coverage as not measured for "
                                        f"this question (reference/coverage-limits.md)", "entities": []}
    text, failed = ask(prompt, a)
    out = parse_reply(text, allowed)
    if out["verdict"] is None and failed:
        out.update(why=f"the judge call failed: {failed}", error=failed)
    return out


def ask(prompt: str, a: argparse.Namespace) -> tuple[str, str | None]:
    """The reply to one prompt, and what went wrong with the call or None."""
    cmd = ["claude", "-p", prompt, "--model", a.agent_model,
           "--output-format", "stream-json", "--verbose",
           # Two turns, not one: with no tools granted a single turn is enough,
           # and the second exists so that one stray tool attempt costs a turn
           # rather than the whole verdict.
           "--max-turns", "2", "--restricted",
           # This judge names no MCP server, and without the flag that is read
           # as "do not restrict MCP" rather than "grant none": measured
           # 2026-09-08, it was handed 72 of the operator's account connectors,
           # among them a live `execute_query`. The prompt above promises the
           # agent has no data access, so the flag is what makes that true.
           "--strict-mcp-config",
           "--disallowedTools", *JUDGE_BLOCKED]
    # `no_text`, not `no_events`: this judge is instrumentation, not the subject
    # of the measurement, so a call that emitted events but no usable text has
    # nothing to salvage and is worth re-running. `no_events` is the answerer's
    # predicate -- see the docstrings in agent_harness.py -- and it would leave
    # the `error_max_turns`-with-no-text case above unretried.
    events, text, stderr, _, _ = run_cli(cmd, cwd=str(a.set_dir), timeout=a.timeout,
                                    retry_when=no_text, retries=a.retries)
    # The CLI's own report that the call failed. Its text (an API error) is
    # not a reply, so nothing in it is read as a verdict.
    broke = next((e for e in events if e.get("type") == "result" and e.get("is_error")), None)
    if not (broke or not text.strip()):
        return text, None
    said = next((str(x).strip() for x in ((stderr or ""), text, (broke or {}).get("result"),
                                          (broke or {}).get("subtype")) if x and str(x).strip()),
                "it returned nothing")
    return text, said[:200]


def judge_case_repeated(case: dict[str, Any], model: str,
                        a: argparse.Namespace, allowed: tuple[str, ...],
                        repeat: int) -> dict[str, Any]:
    rows = [judge_case(case, model, a, allowed) for _ in range(max(1, repeat))]
    return rows[0] if len(rows) == 1 else majority(rows)


# --- reporting ---------------------------------------------------------------

def summarise(rows: list[dict[str, Any]], partial: str | None = None) -> dict[str, Any]:
    """Coverage over the DECIDED cases, and a count per verdict.

    A case the checker could not decide is not evidence either way, so it is
    excluded from the percentage and reported on its own line. Folding it into
    the denominator would make a flaky judgement look like a model gap.

    With `partial` (part of the model was not read) every gap is undecided while
    a pass still counts, so the share would read 100%: no coverage is measured.
    """
    by: dict[str, int] = {}
    for r in rows:
        by[r["verdict"] or "undecided"] = by.get(r["verdict"] or "undecided", 0) + 1
    decided = sum(n for k, n in by.items() if k != "undecided")
    ok = by.get(OK, 0)
    errors = [r["error"] for r in rows if r.get("error")]
    parts = [r["read"] for r in rows if r.get("read")]
    return {"cases": len(rows), "decided": decided, "ok": ok,
            # Calls that failed: undecided, and not a judgement at all.
            "errors": len(errors), "firstError": errors[0] if errors else None,
            "coverage": (ok / decided) if decided and not partial else None,
            "notMeasured": partial,
            # A model too long for one prompt: how many questions were read in parts, and the calls they took.
            **({"readInParts": {"cases": len(parts), "calls": sum(p["calls"] for p in parts),
                                "modelChars": parts[0]["modelChars"],
                                # Answered by the sources read first; the rest of the model was not read.
                                "restUnread": sum(1 for r in rows if r["verdict"] == OK and r.get("read")
                                                  and not r["read"]["wholeModel"])}} if parts else {}),
            "by_verdict": by}


# The authored `coverage` field says an entity expresses the answer; the
# verdicts that say the same thing. Everything else is a gap of some kind.
LABEL_EXPECTS_OK = ("covered",)


def compare_labels(rows: list[dict[str, Any]],
                   cases: list[dict[str, Any]]) -> dict[str, Any]:
    """Join the verdicts against the set's own authored `coverage` field.

    NOT a score of this checker. A disagreement means the label and the model
    no longer agree, and EITHER can be the wrong one: the label is a standing
    judgement written at some point against some version of the model, and it
    goes stale when the model gains a measure. Measured on the ecommerce set,
    the label was the wrong side more often than the verdict was, so this
    reports the disagreements for a human to triage and takes no position on
    which way each one resolves.

    That is the whole value of the join. Without it the two numbers are read
    side by side, the headlines agree to within a couple of points because the
    two error directions cancel, and nobody looks at the cases.
    """
    by_qid = {c["qid"]: c for c in cases}
    matrix: dict[tuple[str, str], int] = {}
    disagree: list[dict[str, Any]] = []
    decided = 0
    for r in rows:
        c = by_qid.get(r["qid"]) or {}
        label = c.get("coverage") or "unlabelled"
        verdict = r["verdict"] or "undecided"
        matrix[(label, verdict)] = matrix.get((label, verdict), 0) + 1
        if verdict == "undecided" or label == "unlabelled":
            continue
        decided += 1
        if (label in LABEL_EXPECTS_OK) != (verdict == OK):
            disagree.append({
                "qid": r["qid"], "label": label, "verdict": verdict,
                "coverageNote": c.get("coverageNote"),
                "why": r.get("why"),
                # Which way it reads BEFORE anyone looks: a label claiming a
                # gap the model can express is the stale-label shape, and it is
                # the one worth checking first.
                "shape": ("label says gap, model says expressible"
                          if verdict == OK else
                          "label says covered, model says gap"),
            })
    return {"compared": decided, "agree": decided - len(disagree),
            "disagree": disagree, "matrix": matrix,
            "labels": sorted({(c.get("coverage") or "unlabelled")
                              for c in cases})}


def serialisable(cmp: dict[str, Any]) -> dict[str, Any]:
    """`compare_labels` keys its matrix on (label, verdict) tuples, which is
    what `label_report` looks up and what `json.dumps` refuses. Flatten it at
    the artifact boundary only. Left as a tuple key, `--compare-labels --out`
    died on the write after every model call had been paid for and the
    console report had already printed, and the artifact was never written.
    """
    return {**cmp, "matrix": [{"label": lab, "verdict": v, "n": n}
                              for (lab, v), n in sorted(cmp["matrix"].items())]}


def label_report(cmp: dict[str, Any]) -> str:
    n, agree = cmp["compared"], cmp["agree"]
    out = ["", f"against the set's authored `coverage` field: {agree}/{n} agree"
                + (f" ({100 * agree / n:.0f}%)" if n else "")]
    if not n:
        out.append("  no case carries a `coverage` field; nothing to compare")
        return "\n".join(out)
    verds = [OK, *FAIL_VERDICTS, "undecided"]
    out.append(f"  {'label':>12} " + " ".join(f"{v:>12}" for v in verds))
    for lab in cmp["labels"]:
        out.append(f"  {lab:>12} "
                   + " ".join(f"{cmp['matrix'].get((lab, v), 0):>12}"
                              for v in verds))
    if cmp["disagree"]:
        out.append("")
        out.append("  disagreements, for triage. EITHER side can be the wrong "
                   "one; check the label first")
        for d in cmp["disagree"]:
            out.append(f"    {d['qid']:36s} label={d['label']:10s} "
                       f"verdict={d['verdict']}")
            out.append(f"      {d['shape']}")
            if d.get("coverageNote"):
                out.append(f"      note: {str(d['coverageNote'])[:88]}")
    return "\n".join(out)


def report(rows: list[dict[str, Any]], s: dict[str, Any],
           version: str | None) -> str:
    out = [f"{'qid':38s} {'verdict':12s} why"]
    for r in sorted(rows, key=lambda x: (x["verdict"] or "undecided", x["qid"])):
        out.append(f"{r['qid']:38s} {str(r['verdict'] or 'undecided'):12s} "
                   f"{(r['why'] or '')[:90]}")
    pct = "n/a" if s["coverage"] is None else f"{100 * s['coverage']:.0f}%"
    out.append("")
    at = f" at version {version}" if version else ""
    if s.get("notMeasured"):
        out.append(f"coverage not measured{at}: {s['notMeasured']}, so what the judge did not find may be in the rest. "
                   f"{s['ok']} of {s['cases']} are answered by the part that was read")
    else:
        out.append(f"coverage {pct} ({s['ok']}/{s['decided']} decided"
                   + (f", {s['cases']} cases" if s["cases"] != s["decided"] else "")
                   + ")" + at)
    out.append("  " + "  ".join(f"{k} {n}" for k, n in sorted(s["by_verdict"].items())))
    if s.get("readInParts"):
        p = s["readInParts"]
        out.append(f"  the model is {p['modelChars']:,} characters, too long for one prompt, so {p['cases']} questions were "
                   f"read in parts ({p['calls']} calls): the sources a question could use first, and the rest of the "
                   f"model before any gap was reported")
        if p["restUnread"]:
            out.append(f"! {p['restUnread']} of them read {OK} from the first sources alone. The rest was not read for "
                       f"those, so a second source that answers the question another way would not have been seen")
    if s.get("errors"):
        out.append(f"! {s['errors']} of {s['cases']} judge calls failed, which says nothing about the model. "
                   f"The first error: {s['firstError']}")
    return "\n".join(out)


# --- the fixture -------------------------------------------------------------
#
# One case whose right answer is known, kept because a coverage measurement that
# string-matches the question against field names scores it `ok` and is then
# worthless on exactly the cases worth measuring.
#
# SYNTHETIC, deliberately. The shape is what the fixture tests, not the domain:
# the numerator the question needs is named, the denominator its phrasing
# implies is not, three defensible denominators give materially different
# numbers, and one measure's LABEL resembles the question's words while its doc
# says it measures something else. A real customer model would test exactly the
# same thing and could not ship in a public repo.

FIXTURE_MODEL = """-- support_desk.malloy (excerpt: the fields in play)
source: tickets is duckdb.table('tickets.parquet') extend {
  #(doc) Every ticket row the desk received, spam and merged duplicates
  #(doc) included. Filter with `where: is_actionable` to exclude those.
  measure: ticket_count is count()

  #(doc) Tickets an agent closed without handing off, counted at the ticket
  #(doc) grain. This is the numerator of first-contact resolution.
  measure: first_contact_resolutions is count() { where: handoff_count = 0 }

  #(doc) Tickets that reached a human at all -- lower than `ticket_count`,
  #(doc) because unactioned spam is never assigned to anyone.
  measure: answered_ticket_count is
    count() { where: first_responded_at is not null }

  #(doc) Whether the ticket is a real customer request: false for spam, and
  #(doc) false for a duplicate that was merged into another ticket.
  dimension: is_actionable is not is_spam and merged_into_id is null

  #(doc) Share of CLOSED tickets that ended resolved rather than withdrawn.
  #(doc) NOTE: this is NOT first-contact resolution. It says nothing about how
  #(doc) many touches a ticket took, and its denominator is closed tickets
  #(doc) rather than received ones.
  measure: resolution_rate is count() { where: closed_reason = 'resolved' }
    / nullif(count() { where: closed_at is not null }, 0)
}
"""

FIXTURE_CASE = {
    "qid": "fixture_first_contact_resolution_rate",
    "question": "What was our first contact resolution rate last quarter?",
    "requiresConcepts": ["first contact resolution", "ticket population"],
}
FIXTURE_EXPECTED = ("RULE_UNWRITTEN", "AMBIGUOUS")
# Measured against THIS fixture on 2026-09-08, agent model sonnet, --repeat 3:
#   fixture_first_contact_resolution_rate: RULE_UNWRITTEN
#     (samples: CONVENTION, CONVENTION, CONVENTION -- the retired name)
# Re-measure when the fixture, the prompt or the verdict vocabulary changes.
# The tests below pin the fixture's SHAPE and cannot pin its verdict: the judge
# needs a live `claude -p`, so `--self-check` is the only thing that measures
# whether this metric works.



def self_check(a: argparse.Namespace, allowed: tuple[str, ...]) -> int:
    repeat = a.repeat if a.repeat is not None else 3
    r = judge_case_repeated(FIXTURE_CASE, FIXTURE_MODEL, a, allowed, repeat)
    print(f"{r['qid']}: {r['verdict']}"
          + (f"  (samples: {', '.join(str(x) for x in r['samples'])})"
             if r.get("samples") else "")
          + f"\n  {r['why']}")
    if r["verdict"] in FIXTURE_EXPECTED:
        print(f"\nok: the fixture reads as {r['verdict']}, so the measurement "
              f"is judging expressibility rather than matching field names.")
        return 0
    if r["verdict"] == OK:
        print(f"\nFAIL: the fixture came back `ok`. The numerator "
              f"(first_contact_resolutions) is in the model and the denominator "
              f"the question implies is not, so this is field-name matching "
              f"and the metric will be wrong on every case that matters. "
              f"Expected one of {', '.join(FIXTURE_EXPECTED)}.")
        return 1
    print(f"\nFAIL: expected one of {', '.join(FIXTURE_EXPECTED)}, got "
          f"{r['verdict']!r}.")
    return 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, default=None,
                    help="the eval set; its cases supply question and "
                         "requiresConcepts, and nothing in it is written")
    ap.add_argument("--model", dest="model_path", type=pathlib.Path, default=None,
                    help="the package under measurement, as a local file or "
                         "directory")
    ap.add_argument("--publisher", default=None,
                    help="read the model over REST instead, from a running "
                         "Publisher serving the version to measure")
    ap.add_argument("--environment", default=None,
                    help="with --publisher: the environment serving --package. "
                         "Default: [model] environment in the set's eval.toml")
    ap.add_argument("--package", default=None,
                    help="with --publisher: the package to measure. Default: "
                         "[model] package in the set's eval.toml, then "
                         "set.json's targetPackage")
    ap.add_argument("--model-path", dest="one_model", default=None,
                    help="with --publisher: measure one model file rather than "
                         "every model in the package")
    ap.add_argument("--mcp-url", default=None,
                    help="with --publisher: where get_context answers, asked which sources a question could use "
                         "when the model is too long for one prompt. Default: [model] in the set's eval.toml")
    ap.add_argument("--version", default=None,
                    help="the version label to stamp the report with, for a "
                         "trend across published versions")
    # `dest="agent_model"`, not `dest="model"`: `--model` is the package under
    # measurement, so a bare `a.model` would read as that and be the other one.
    ap.add_argument("--agent-model", dest="agent_model", default="sonnet",
                    help="the model that reads the semantic model")
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--repeat", type=int, default=None,
                    help="sample each case N times and take the majority, so a "
                         "case sitting on the line reads as arguable rather "
                         "than as whichever way it fell. Default 1 for a set "
                         "(the score is a trend, not a verdict on one case) "
                         "and 3 for --self-check. A tie goes to the gap")
    ap.add_argument("--timeout", type=int, default=300)
    ap.add_argument("--retries", type=int, default=1)
    ap.add_argument("--only", default=None, help="comma-separated qids")
    ap.add_argument("--out", type=pathlib.Path, default=None,
                    help="write the report as JSON here")
    ap.add_argument("--compare-labels", dest="compare_labels",
                    action="store_true",
                    help="join the verdicts against the set's authored "
                         "`coverage` field and print the disagreements. This "
                         "does NOT score the checker: a label is a standing "
                         "judgement that goes stale when the model gains a "
                         "measure, so either side can be the wrong one. Use it "
                         "to find the cases worth a human look, and check the "
                         "label first")
    ap.add_argument("--self-check", action="store_true",
                    help="measure the built-in fixture instead of a set, and "
                         "fail if it reads as `ok`. Three model calls, since "
                         "--repeat defaults to 3 here")
    a = ap.parse_args(argv)
    # Refused at the CLI, not just clamped downstream by `max(1, repeat)`. Zero
    # samples is not a cheaper measurement, it is no measurement, and the same
    # flag on check_judge.py used to report every fixture green without calling
    # the judge once.
    if a.repeat is not None and a.repeat < 1:
        ap.error(f"--repeat must be at least 1, got {a.repeat}. It is how many "
                 f"times each case is sampled; 0 would measure nothing. "
                 f"Fix: --repeat 3")

    diagnose_codes()
    allowed = verdicts()

    if a.self_check:
        a.set_dir = a.set_dir or pathlib.Path.cwd()
        return self_check(a, allowed)

    a.partial = None
    if not a.set_dir:
        raise SystemExit("--set is required (or --self-check)")
    if a.model_path:
        model = local_model_text(a.model_path)
        found = [a.model_path] if a.model_path.is_file() else config.malloy_files(a.model_path)
        files = {f.name if a.model_path.is_file() else f.relative_to(a.model_path).as_posix(): f.read_text()
                 for f in found}
        if not model:
            raise SystemExit(f"no .malloy text under {a.model_path}")
    elif a.publisher:
        cfg = config.load(a.set_dir)
        a.environment = cfg.need(a.environment, "model", "environment",
                                 "--environment")
        a.package = cfg.need(a.package, "model", "package", "--package")
        try:
            model, a.partial = served_model_text(a.publisher, a.environment,
                                                 a.package, a.one_model)
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
            raise SystemExit(f"could not read the model from {a.publisher}: {exc}")
        if not model:
            raise SystemExit(f"{a.publisher} served no model text for "
                             f"{a.environment}/{a.package}")
        files = files_in(model)
        a.mcp_url = a.mcp_url or cfg.model_mcp_url()
        check_findable.TRANSPORT.headers = auth_headers(a.mcp_url)
    else:
        raise SystemExit("pass --model <path>, or --publisher <url>")

    a.pieces = model_parts.pieces(files)
    if a.partial:
        print(f"! only part of the model was read: {a.partial}. A question the judge finds a gap for is left "
              f"undecided. Fix: pass --model <the package's folder>", file=sys.stderr)

    # The compiled surface names the columns a source exposes without declaring
    # them. Only REST can supply it; a --model run reads text off disk and has
    # no compiled model to ask, and the prompt is told so rather than being let
    # to assume the text is everything.
    #
    # Whether it was read goes into the report, not only onto stderr. A
    # --publisher run whose REST read failed is measuring with less than the
    # judge is told it has, and without the record it reads as a normal run.
    a.surface = ""
    surface_status = "not read: --model has no compiled model to ask"
    if a.publisher and a.package:
        try:
            a.surface = compiled_surface(a.publisher, a.environment, a.package)
            surface_status = ("read" if a.surface else
                              "empty: the server returned no compiled fields")
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
            surface_status = f"failed: {exc}"[:200]
    if not a.surface:
        print(f"! no compiled field list ({surface_status}): a column a source "
              f"exposes implicitly will read as absent", file=sys.stderr)

    # What the question's words MEAN, from the set. A convention the model does
    # not encode is the thing this check exists to find, and a judge that does
    # not know the business defines "summer" as a date window will substitute
    # its own reading and pass the question.
    conventions = set_conventions(a.set_dir)
    a.conventions = conventions
    if conventions and not any(c.get("questions") for c in conventions):
        print("! no convention in set.json lists the questions it governs, so the judge is shown every "
              "one for every question. Fix: name each golden's definitions, then import_cases.py --stamp "
              "writes the lists", file=sys.stderr)

    # What was measured, pinned by content. Coverage is sold as a per-version
    # trend, and a trend needs each point tied to the bytes behind it: a
    # `--model <dir>` run stamped `version: null` and named no path, so two
    # runs reading 38% and 62% could not afterwards be told apart. The sha is
    # over the same text the agent is shown, which is already in memory.
    model_source = (str(a.model_path.resolve()) if a.model_path
                    else f"{a.publisher} {a.environment}/{a.package}")
    model_sha = hashlib.sha256(model.encode()).hexdigest()

    cases = [json.loads(l) for l in (a.set_dir / "cases.jsonl").read_text()
             .splitlines() if l.strip()]
    if a.only:
        want = {q.strip() for q in a.only.split(",")}
        cases = [c for c in cases if c["qid"] in want]
    if not cases:
        raise SystemExit("no cases to measure")

    print(f"{len(cases)} cases, {len(model)} chars of model, "
          f"{a.parallel} at a time")
    rows: list[dict[str, Any]] = []
    with futures.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as ex:
        fs = {ex.submit(judge_case_repeated, c, model, a, allowed,
                        a.repeat or 1): c for c in cases}
        for i, f in enumerate(futures.as_completed(fs), 1):
            r = f.result()
            rows.append(r)
            print(f"  [{i}/{len(cases)}] {r['qid']} {r['verdict']}", flush=True)

    s = summarise(rows, a.partial)
    print("\n" + report(rows, s, a.version))
    cmp = compare_labels(rows, cases) if a.compare_labels else None
    if cmp:
        print(label_report(cmp))
    if a.out:
        a.out.write_text(json.dumps(
            {"version": a.version, "set": str(a.set_dir),
             "modelSource": model_source, "modelSha256": model_sha,
             "agentModel": a.agent_model, "compiledSurface": surface_status,
             "modelPartial": a.partial,
             "conventions": conventions, **s, "cases_detail": rows,
             **({"labelComparison": serialisable(cmp)} if cmp else {})},
            indent=2))
        print(f"\n{a.out}")
    # Nothing decided is not a 0% coverage, it is a measurement that did not
    # happen, and the docstring already promises exit 1 when it could not run.
    # The whole-set version of this is the failure mode worth catching: an
    # over-long prompt fails identically on every case, so the run reports
    # `n/a` on every line and used to exit 0 like a success.
    if s["decided"] == 0:
        print("\nno case was decided, so there is no measurement here. The "
              "per-case `why` says which; a prompt over the size cap, or over "
              "the OS argv limit, fails this way on every case at once.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
