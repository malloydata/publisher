#!/usr/bin/env python3
"""Validate a freshly imported eval set, and seal each question. Stdlib only.

  python3 import_cases.py --set evals/<set>            # check
  python3 import_cases.py --set evals/<set> --stamp    # check, and seal questions
  python3 import_cases.py --set evals/<set> --amend q7  # take the author's new wording

WHY

Conversion is judgment: only a reader can tell a customer's number from a
customer's criterion, or find the question boundaries in an email thread. So
this does not convert anything. It checks the result of a conversion for the
mistakes that are mechanical, and it writes the one field that must not be
written by hand.

THE SEAL

`questionSha` is SHA-256 of the question text, stamped once at conversion. It
is not derived from the arriving file, which is why it works for a thread as
well as a CSV: it records the decision made at conversion about what the
question is. After that, a mismatch means somebody edited a question, which is
the one edit an eval set must never absorb silently -- narrowing a question to
match what an answerer keeps doing deletes the case's whole purpose and reads
as a pass. `--stamp` refuses to overwrite an existing stamp for the same
reason. A question changes only when it is wrong (it names something the data
does not hold, or says something false): `R repair --question` rewords it,
keeps its `qid`, re-stamps the seal and records the old one. A question is
never reworded to settle an ambiguity.

AN AMENDMENT

When the question's author sends new wording, that is a revision of the same
question, not a new one. Change the case's `question` to their text, keep
their amended request under `as-received/` as a new file, and run `--amend
<qid>`. It refuses wording that is not a whole line of an as-received file
other than the one holding the old wording, bumps `caseRevision`, records
`amendment: {fromQuestionSha, fromRevision, source}`, re-seals, and puts a
verified golden of any kind, and one that holds a value, back to
`provisional`.

WHAT IT REFUSES

A golden holding a VALUE that claims `verified` without saying what verified
it. `verified` means two differently shaped derivations agreed through the
truth package, and an import has performed neither, so an imported value is
`provisional` however confident its author was. A `criteria` golden holds no
value and is exempt: the author's clauses are the golden, and there is nothing to
re-derive.

EXIT CODES

  0  clean
  1  at least one finding
  2  usage error (argparse), or the set is unreadable
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import hashlib
import json
import pathlib
import sys
from typing import Any, Iterable

# The golden statuses and the groups are Golden's and Collect's rules (eval-loop's
# boxes/golden_rules.py and boxes/collect_rules.py). This file once kept its own
# list of statuses, which lacked the two storage writes (`needs_review`,
# `repaired`), so `R sample-logs keys` stopped on any set pulled from storage
# that held a reviewed or repaired golden.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-loop" / "scripts"))
from boxes import golden_rules  # noqa: E402
from boxes.collect_rules import GROUPS as SPLITS  # noqa: E402

STATUSES = golden_rules.STATUSES


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


# The shortest seal worth trusting. `--stamp` writes 16 hex characters and the
# ecommerce set's author script writes `sha256(question)[:16]`, so nothing in
# practice is shorter; a prefix comparison against a TRUNCATED stamp weakens the
# seal in proportion to what is left -- roughly one in sixteen at a single
# character -- and reported clean the whole way down.
STAMP_MIN = 16


def stamp_problem(stamp: Any) -> str | None:
    """Why a stamp cannot be compared, or None if it can.

    Malformed is its own finding with its own message, the rule this branch
    already applied to entity ids in `verify_goldens.py`. Without it a stamp
    that arrived as a number raised `AttributeError` on `.startswith`, which
    `verify_goldens.py`'s top-level handler turns into exit 3, "could not run"
    -- a malformed seal reported as a harness failure rather than as a finding
    about the set.
    """
    if not isinstance(stamp, str):
        return (f"`questionSha` is {type(stamp).__name__}, expected a hex "
                f"string. Fix: re-stamp with `import_cases.py --stamp`")
    if len(stamp) < STAMP_MIN:
        return (f"`questionSha` is {len(stamp)} characters, expected at least "
                f"{STAMP_MIN}. A shorter prefix is a weaker seal and still "
                f"reports clean. Fix: re-stamp with `import_cases.py --stamp`")
    return None


def stamp_matches(stamp: str, question: str) -> bool:
    """Whether a stored seal still matches the question, by PREFIX.

    A stamp is not always the whole digest. The ecommerce set's author script
    writes `sha256(question)[:16]`, and comparing the full 64 read all 49 of
    its cases as edited questions. 64 bits is ample to catch an edit, and a
    false finding is worse than a missed one here: `verify_goldens.py` runs
    this before every arm.
    """
    return sha256_text(question).startswith(stamp)


def holds_value(golden: dict[str, Any]) -> bool:
    """A golden asserting a value, as opposed to prose criteria or a refusal.

    `value` of 0 and an empty row artifact are both real keys, so truthiness is
    the wrong test. An explicit `"value": null` is NOT a golden, though: that is
    how the ecommerce set's four refusal cases say there is no number, and
    reading the golden's mere presence counted them as holding one.
    """
    if golden.get("kind") in ("criteria", "unanswerable"):
        return False
    return golden.get("value") is not None or "path" in golden


# The entity kinds each get_context `target_type` can return. One definition,
# pinned against the server by score_retrieval_test; its goldens are the types
# the server accepts.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]
                       / "eval-answer" / "scripts"))
from score_retrieval import KINDS_BY_TARGET  # noqa: E402
import ledger  # noqa: E402

TARGET_TYPES = tuple(KINDS_BY_TARGET)


def search_target_findings(case: dict[str, Any], where: str,
                           qid: Any) -> list[str]:
    """The shape of an optional `searchTargets` list. Never its ids' existence.

    Whether an id names a real entity is a question about the model, which
    this script does not read; `check_findable.py` answers it. This catches
    what would otherwise score silently wrong: a target type the server
    rejects, a golden that is not a `kind:source:name` id, a group written as a
    bare string, which a scorer would read one letter at a time, and
    a golden the target's own type can never return. `target_type` is a hard
    filter on the server, so a `dimension` target keyed to a measure scores a
    miss on every run however the agent words it.
    """
    targets = case.get("searchTargets")
    if targets is None:
        return []
    if not isinstance(targets, list):
        return [f"{where} {qid}: `searchTargets` is not a list"]
    out = []
    for i, t in enumerate(targets, 1):
        at = f"{where} {qid}: searchTargets[{i}]"
        if not isinstance(t, dict):
            out.append(f"{at} is not an object")
            continue
        if t.get("target_type") not in TARGET_TYPES:
            out.append(f"{at}: `target_type` is {t.get('target_type')!r}, "
                       f"expected one of {TARGET_TYPES}")
        text = t.get("search_text")
        if text is not None and not (isinstance(text, str) and text.strip()):
            out.append(f"{at}: `search_text` must be a non-empty string, or "
                       f"absent for a target that enumerates its type")
        values = t.get("example_values")
        if values is not None and not isinstance(values, list):
            out.append(f"{at}: `example_values` must be a list")
        exp = t.get("expectedEntities")
        if exp is None:
            continue
        if not isinstance(exp, dict):
            out.append(f"{at}: `expectedEntities` is not an object")
            continue
        tags = t.get("tags")
        if tags is not None and not (isinstance(tags, list)
                                     and all(isinstance(x, str) for x in tags)):
            out.append(f"{at}: `tags` must be a list of strings")
        req = [[r] for r in exp.get("required") or []]
        if exp.get("absent") not in (None, True, False):
            out.append(f"{at}: `absent` must be true or false")
        if exp.get("absent") and (req or exp.get("requiredAnyOf")):
            out.append(f"{at}: `absent` says nothing in the model answers this "
                       f"target, so it cannot also name a required id. Fix: "
                       f"drop one, or move a near miss to `closest`")
        if exp.get("closest") and not exp.get("absent"):
            out.append(f"{at}: `closest` is the near miss an `absent` target "
                       f"may return. Fix: set `absent: true`, or use `acceptable`")
        for g in exp.get("requiredAnyOf") or []:
            if not isinstance(g, list):
                out.append(f"{at}: a `requiredAnyOf` group is "
                           f"{type(g).__name__}, expected a list of ids. Fix: "
                           f'[["measure:s:a", "measure:s:b"]]')
                continue
            req.append(g)
        bad = False
        for eid in ([e for g in req for e in g] + list(exp.get("acceptable") or [])
                    + list(exp.get("closest") or [])):
            parts = eid.split(":", 2) if isinstance(eid, str) else []
            if len(parts) < 3 or not all(parts):
                bad = True
                out.append(f"{at}: {eid!r} is not a kind:source:name id. Fix: "
                           f'"measure:order_items:total_sales"')
        kinds = KINDS_BY_TARGET.get(t.get("target_type"))
        # An empty set is a target type Publisher answers with nothing, so
        # there is no kind to check a golden against.
        if bad or not kinds:
            continue
        for g in req:
            if not any(e.split(":", 1)[0] in kinds for e in g):
                out.append(f"{at}: a `{t['target_type']}` target can never "
                           f"return {' | '.join(g)}, because `target_type` is "
                           f"a hard filter. Fix: move it to a target of its "
                           f"own kind")
    return out


def read_cases(path: pathlib.Path) -> tuple[list[dict[str, Any]], list[str]]:
    """Parsed cases, plus one finding per line that did not parse.

    Counted rather than aborted: an import that silently dropped 3 of 50 lines
    is a measurement on 47 cases claiming to be one on 50, and the count is
    the only thing that says so.
    """
    cases: list[dict[str, Any]] = []
    findings: list[str] = []
    # A set's own file keeps its holdout and test goldens sealed (ledger.seal_set):
    # they are read back in, so a sealed case is checked with its golden.
    sealed = ledger.sealed_keys(path.parent) if path.name == "cases.jsonl" else {}
    for n, line in enumerate(path.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError as e:
            findings.append(f"{path.name}:{n}: does not parse as JSON ({e.msg})")
            continue
        if not isinstance(parsed, dict):
            findings.append(f"{path.name}:{n}: not a JSON object")
            continue
        cases.append(ledger.unseal(parsed, sealed))
    return cases, findings


def check_case(case: dict[str, Any], where: str,
               conventions: Any = None) -> tuple[list[str], list[str]]:
    """(findings, review items) for one case. `conventions` are set.json's,
    which a golden's attested definitions name."""
    findings: list[str] = []
    review: list[str] = []
    qid = case.get("qid") or "<no qid>"

    if not case.get("qid"):
        findings.append(f"{where}: no `qid`")
    question = case.get("question")
    if not isinstance(question, str) or not question.strip():
        findings.append(f"{where} {qid}: no `question`. "
                        "Fix: a case needs the text a human asked; do not "
                        "reconstruct one from a criterion")
        question = None
    if case.get("split") not in SPLITS:
        findings.append(f"{where} {qid}: `split` is {case.get('split')!r}, "
                        f"expected one of {SPLITS}. Fix: freeze it at import, "
                        "because a split chosen after the first failures is "
                        "not a holdout")

    patterns, family = case.get("patterns"), case.get("family")
    if patterns is not None and not (isinstance(patterns, list) and patterns
                                     and all(isinstance(x, str) and x.strip() for x in patterns)):
        findings.append(f"{where} {qid}: `patterns` must be a non-empty list of "
                        "pattern names, such as [\"rank\", \"season\"]. Fix: see "
                        "skill:eval-loop reference/sizing-a-set.md")
    if family is not None and not (isinstance(family, str) and family.strip()):
        findings.append(f"{where} {qid}: `family` must be a name, such as "
                        "\"top-species\": the template the question was written from")
    stamp = case.get("questionSha")
    problem = stamp_problem(stamp) if stamp is not None else None
    if problem:
        findings.append(f"{where} {qid}: {problem}")
    elif stamp and question is not None and not stamp_matches(stamp, question):
        findings.append(
            f"{where} {qid}: the question does not match its `questionSha`. "
            "Either the question was edited after import, which is never "
            "allowed, or the stamp is wrong. Fix: restore the question; a "
            "question that is wrong is reworded only by R repair --question, "
            "and an author's own amended wording is taken by --amend <qid>; "
            "both keep the qid and re-stamp the seal")

    findings += search_target_findings(case, where, qid)
    if "givens" in case and not (isinstance(case["givens"], dict) and case["givens"]):
        findings.append(f"{where} {qid}: Invalid `givens`: expected an object of given names and values, got "
                        f"{case['givens']!r}. Fix: {{\"REGION\": \"West\"}}, or leave the field out")

    golden = case.get("golden")
    if golden is None:
        review.append(f"{qid}: no golden. A run does not answer it until it has a verified one; "
                      "derive one (eval-import reference/deriving-a-golden.md), or leave it to count what was asked")
        return findings, review
    if not isinstance(golden, dict):
        findings.append(f"{where} {qid}: `golden` is not an object")
        return findings, review

    status = golden.get("status")
    if status not in STATUSES:
        findings.append(f"{where} {qid}: `golden.status` is {status!r}, "
                        f"expected one of {STATUSES}")
    kind = golden.get("kind")

    if kind == "criteria":
        if "value" in golden or "path" in golden:
            findings.append(
                f"{where} {qid}: `kind: criteria` also holds a value. "
                "Fix: split it. The number is a provisional value; the shape "
                "clauses are the criteria")
        if not golden.get("rubric"):
            findings.append(f"{where} {qid}: `kind: criteria` with no "
                            "`golden.rubric`. The clauses ARE the golden, so "
                            "there is nothing to judge against")
    elif status == "verified" and holds_value(golden):
        by = golden.get("verifiedBy")
        # This skill's rule is flat: "No golden holding a VALUE imports as
        # `verified`." Gating the finding on a MISSING `verifiedBy` let through
        # the one shape step 3 names explicitly -- their query, their number,
        # agreeing -- which step 3 then says to keep `provisional`, because the
        # query ran against the model under test and a model bug certifies its
        # own golden. So the validator accepted exactly what the skill forbids,
        # and that was the only route out of the provisional deadlock.
        #
        # `authored_query` and an absent value are both import-time claims. A
        # re-derivation through the truth package is not, which is why
        # verify_goldens' own markers pass: a mature set whose goldens were
        # promoted must keep validating.
        if by in (None, "", "authored_query", "authored_number"):
            claim = (f"`verifiedBy: {by}`" if by else "no `verifiedBy`")
            findings.append(
                f"{where} {qid}: a golden holding a value claims `verified` "
                f"with {claim}. Nothing an import can do makes a value "
                "verified -- their own query agreeing proves the number came "
                "from that query, not that the query is right. Fix: "
                "`provisional`, then re-derive through the truth package and "
                "promote (verify_goldens.py --promote)")

    # The go-forward shape: who has the authority, the definitions and where
    # each comes from, the rubric in parts (golden_rules.shape_findings).
    findings += [f"{where} {qid}: {x}" for x in golden_rules.shape_findings(golden, conventions)]
    review += [f"{qid}: {x}" for x in golden_rules.shape_gaps(golden)]

    value = golden.get("value")
    if kind == "scalar" and value is not None and not isinstance(value, dict):
        # One row of one named column is already the shape, minus the list.
        row = value[0] if isinstance(value, list) and len(value) == 1 else None
        fix = (json.dumps(row) if isinstance(row, dict) and len(row) == 1
               else f'{{"<column>": {json.dumps(value)}}}')
        findings.append(
            f"{where} {qid}: `kind: scalar` holds a bare {type(value).__name__}. "
            "It must name the query's column, or the value check cannot pair "
            f'it with a result. Fix: `"value": {fix}`, '
            "with the column name the canonical query returns")

    if golden.get("verifiedBy") == "authored_query" and not golden.get("canonicalQuery"):
        findings.append(f"{where} {qid}: `verifiedBy: authored_query` with no "
                        "`canonicalQuery`. Fix: store the query they sent, or "
                        "drop the claim")

    # No review item for `expectedEntities`. Whether a required id exists is a
    # question about the MODEL, which this script never reads, so a warning
    # here could only be unfalsifiable -- and it fired on 45 of 49 cases of a
    # mature set whose ids were derived from executing queries. The real audit
    # is check 5 of `verify_goldens.py`, which takes `--model` and can answer.
    return findings, review


def stamp_cases(path: pathlib.Path, cases: list[dict[str, Any]]) -> int:
    """Write `questionSha` where absent. Never overwrites. Returns how many.

    The file is rewritten from its own lines, not from the parsed list. A line
    that does not parse is written back verbatim, so a stamp can never delete
    the case it could not read. It did once: `read_cases` drops an unparseable
    line with a finding, and rewriting the file from the parsed list turned
    that finding into a deletion on the one file an eval set cannot
    regenerate. `cases` is stamped in place as well, so the caller's later
    checks see the same stamp the file does.
    """
    stamped = 0
    out: list[str] = []
    parsed = iter(cases)
    for line in path.read_text().splitlines():
        if not line.strip():
            out.append(line)
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            out.append(line)
            continue
        if not isinstance(obj, dict):
            out.append(line)
            continue
        case = next(parsed, None)
        if case is None:
            # More object lines on disk than cases handed in: keep the line as
            # it stands rather than guess which case it was.
            out.append(line)
            continue
        question = case.get("question")
        if (not case.get("questionSha") and isinstance(question, str)
                and question.strip()):
            case["questionSha"] = sha256_text(question)
            stamped += 1
        out.append(json.dumps(case))
    if stamped:
        path.write_text("".join(l + "\n" for l in out))
    return stamped


AS_RECEIVED = "as-received"


def amendment_source(set_dir: pathlib.Path, question: str, old_stamp: str,
                     others: Iterable[str] = ()) -> str | None:
    """The file under `<set>/as-received/` that holds `question` as a whole line (spaces at either end aside),
    as a path relative to the set, or None. The author's own file is the only proof that the new wording is
    theirs. A file that also holds the old wording as a line (it matches the old seal) is the one the case was
    imported from, and never proves an amendment: an amended request is a file of its own. So is a file that holds
    another case's current question (`others`): it is that case's source, and a case could otherwise take
    another's question as its own amendment. Another case's question is looked for anywhere in the file, not only
    as a line, since its source may be a table or JSON. A question that is only part of a line (a cut-down question, or a
    short one inside a longer text) proves nothing."""
    root = set_dir / AS_RECEIVED
    if not root.is_dir():
        return None
    want = question.strip()
    theirs = {o.strip() for o in others if isinstance(o, str) and o.strip()}
    for f in sorted(p for p in root.rglob("*") if p.is_file()):
        try:
            text = f.read_text(errors="replace")
        except OSError:
            continue
        lines = [l.strip() for l in text.splitlines()]
        if want in lines and not any(l and stamp_matches(old_stamp, l) for l in lines) \
                and not any(o in text for o in theirs):
            return f.relative_to(set_dir).as_posix()
    return None


def amend_case(set_dir: pathlib.Path, path: pathlib.Path, qid: str) -> str:
    """Take an author's amended question for `qid`: the question in the cases
    file has been changed to the new wording, and that wording is in a file
    as a whole line of a file under as-received/ other than the one the case
    came from (amendment_source). Same qid, `caseRevision` + 1, `amendment`
    records the old seal and the file, the seal follows the new wording, and a
    verified golden of any kind, or one that holds a value, goes back to
    provisional (it answered the old wording).
    Returns what it did; raises ValueError with the fix when it cannot.

    This is not `R repair --question`: a repair rewords a question that is
    wrong, inside a workflow run. An amendment is the author's own new text,
    and the as-received file is what lets it through."""
    lines = path.read_text().splitlines()
    sealed = ledger.sealed_keys(set_dir) if path.name == "cases.jsonl" else {}
    at = None
    for i, line in enumerate(lines):
        try:
            obj = json.loads(line) if line.strip() else None
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and obj.get("qid") == qid:
            if at is not None:
                raise ValueError(f"--amend {qid}: the qid is on two lines. Fix the duplicate first")
            at = i
    if at is None:
        raise ValueError(f"--amend {qid}: no case has that qid in {path.name}")
    case = ledger.unseal(json.loads(lines[at]), sealed)
    question = case.get("question")
    stamp = case.get("questionSha")
    if not isinstance(question, str) or not question.strip():
        raise ValueError(f"--amend {qid}: the case has no question")
    if not stamp:
        raise ValueError(f"--amend {qid}: the question was never sealed, so there is nothing to "
                         "amend. Fix: run --stamp")
    problem = stamp_problem(stamp)
    if problem:
        raise ValueError(f"--amend {qid}: {problem}")
    if stamp_matches(stamp, question):
        raise ValueError(f"--amend {qid}: the question still matches its seal. Fix: write the "
                         "author's new wording into the case's `question` first, byte for byte")
    others = []
    for i, line in enumerate(lines):
        try:
            obj = json.loads(line) if line.strip() and i != at else None
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and isinstance(obj.get("question"), str):
            others.append(obj["question"])
    source = amendment_source(set_dir, question, stamp, others)
    if source is None:
        raise ValueError(f"--amend {qid}: the new wording is not a whole line of any file under {AS_RECEIVED}/ "
                         f"other than the one the case was imported from or another case's source. Fix: copy the author's amended request "
                         f"into {AS_RECEIVED}/ as a new file, as it arrived, with the new wording on a line of its "
                         "own; an edit nobody sent is never an amendment")
    was = int(case.get("caseRevision") or 1)
    case["caseRevision"] = was + 1
    case["amendment"] = {"fromQuestionSha": stamp, "fromRevision": was, "source": source}
    case["questionSha"] = sha256_text(question)[:max(STAMP_MIN, len(stamp))]
    golden = case.get("golden")
    demoted = False
    # Every verified golden answered the old wording: a criteria or unanswerable one's rubric too.
    if isinstance(golden, dict) and (golden.get("status") == "verified"
                                     or holds_value(golden) and golden.get("status") != "provisional"):
        case["golden"] = {**golden, "status": "provisional"}
        demoted = True
    lines[at] = json.dumps(case)
    path.write_text("".join(l + "\n" for l in lines))
    if path.name == "cases.jsonl":
        ledger.seal_set(set_dir)
    return (f"amended {qid}: revision {was + 1}, from {source}"
            + ("; its golden answered the old wording, so it is provisional again" if demoted else ""))


def summarize(cases: list[dict[str, Any]], lines: int) -> list[str]:
    """The tally to report, scorable count first.

    "47 cases" reads like a 47-case measurement. The number a first run can
    actually score is usually much smaller, so it goes on the first line.
    """
    scorable = with_query = value_only = to_derive = no_golden = 0
    verified_values = invalid = ambiguous = wrong = unrecognised = review = 0
    for case in cases:
        golden = case.get("golden")
        if not isinstance(golden, dict):
            no_golden += 1
            continue
        status = golden.get("status")
        if status in STATUSES and golden_rules.scorable(status):
            scorable += 1
            if status == "verified" and holds_value(golden):
                verified_values += 1
        elif status == "needs_review":
            review += 1
        elif status == "invalid":
            invalid += 1
        elif status == "ambiguous":
            ambiguous += 1
        elif status == "verified_wrong":
            wrong += 1
        elif status not in ("provisional", None):
            # check_case reports the status as a finding; the tally still has
            # to account for the case, or the lines below stop summing to the
            # headline and a reader cannot tell a miscount from a bad status.
            unrecognised += 1
        else:
            # Three different amounts of work, and the first summary called
            # them all "numbers only" -- including cases that arrived with no
            # number at all, where the criteria describe a golden nobody has
            # derived. That reads as "we have a number we distrust" when the
            # truth is "we have nothing yet".
            if golden.get("canonicalQuery"):
                with_query += 1
            elif holds_value(golden):
                value_only += 1
            else:
                to_derive += 1
    provisional = with_query + value_only + to_derive
    settled = invalid + ambiguous + wrong
    # Every case lands on exactly one of the lines below, so they sum to the
    # headline and a reader can check them against it. A golden marked
    # `invalid`, `ambiguous` or `verified_wrong` used to land on none of them,
    # so the breakdown quietly fell short of the case count.
    out = [f"{len(cases)} cases from {lines} lines",
           f"  {scorable} scorable now",
           f"  {provisional} provisional ({with_query} with their query, "
           f"{value_only} a number alone, {to_derive} nothing to compare yet)",
           f"  {no_golden} no golden (question only)"]
    if review:
        out.append(f"  {review} waiting for a person's review (needs_review)")
    if settled:
        out.append(f"  {settled} settled unscorable ({invalid} invalid, "
                   f"{ambiguous} ambiguous, {wrong} verified wrong)")
    if unrecognised:
        out.append(f"  {unrecognised} with a status this script does not know "
                   f"(see FINDINGS)")
    if verified_values:
        # Not phrased as an accusation. This script is also the set validator,
        # so it runs on established sets whose values were verified long after
        # import -- the ecommerce set has 45 -- and telling those they "cannot"
        # be verified reads as a defect where there is none.
        out.append(f"  {verified_values} of those hold a verified VALUE. An "
                   "import cannot produce one, so on a fresh conversion this "
                   "is a finding; on an established set it is the record of a "
                   "re-derivation")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--cases", default="cases.jsonl",
                    help="cases file within the set directory")
    ap.add_argument("--stamp", action="store_true",
                    help="write questionSha where absent; never overwrites an "
                         "existing stamp. Rewrites the cases file as one "
                         "compact JSON object per line")
    ap.add_argument("--show-values", action="store_true",
                    help="for a person: print each review item and finding in full. "
                         "Without it only where each is (file and line) is printed: "
                         "an item can quote a golden's value or a rubric's figure, and "
                         "an agent that edits the model reads this output")
    ap.add_argument("--amend", metavar="QID", action="append", default=[],
                    help="take the author's amended wording for this qid: change the "
                         "case's question first, and keep their amended request under "
                         "as-received/. Same qid, caseRevision + 1, a new seal, the old "
                         "one recorded. Repeatable")
    a = ap.parse_args()

    def shown(item: str) -> str:
        # "cases.jsonl:3: qid ...": keep the place, drop what it says.
        return item if a.show_values else ": ".join(item.split(": ", 2)[:1]) + ": (details with --show-values)"

    cases_path = a.set_dir / a.cases
    if not cases_path.exists():
        print(f"{cases_path}: no such file", file=sys.stderr)
        return 2

    for qid in a.amend:
        try:
            print(amend_case(a.set_dir, cases_path, qid))
        except ValueError as e:
            print(str(e), file=sys.stderr)
            return 1

    cases, findings = read_cases(cases_path)
    lines = len([ln for ln in cases_path.read_text().splitlines() if ln.strip()])

    set_json = a.set_dir / "set.json"
    meta: dict[str, Any] = {}
    if not set_json.exists():
        findings.append("set.json: missing. It names the set and carries "
                        "`datasetVersion`, which every run records")
    else:
        try:
            meta = json.loads(set_json.read_text())
        except json.JSONDecodeError as e:
            meta = {}
            findings.append(f"set.json: does not parse ({e.msg})")
        for field in ("name", "datasetVersion"):
            if field not in meta:
                findings.append(f"set.json: no `{field}`")

    if a.stamp:
        stamped = stamp_cases(cases_path, cases)
        if a.cases == "cases.jsonl":
            # The holdout and test goldens go to the sealed folder, from the
            # first write of the set (a stamp writes a sealed case whole).
            ledger.seal_set(a.set_dir)
        print(f"stamped {stamped} question(s)"
              + (" (existing stamps left alone)" if stamped < len(cases) else ""))

    # Every golden, the sealed ones too: the conventions' question lists are
    # written from them (`--stamp`) and checked against them.
    every = ledger.read_cases(a.set_dir) if a.cases == "cases.jsonl" else cases
    conventions = meta.get("conventions")
    if a.stamp and isinstance(conventions, list) and set_json.exists():
        used = golden_rules.convention_questions(every)
        listed = [dict(c, questions=used.get(str(c.get("id")), [])) if isinstance(c, dict) else c
                  for c in conventions]
        if listed != conventions:
            meta["conventions"] = conventions = listed
            set_json.write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n")
            print("wrote each convention's questions from the goldens that rest on it")
    if conventions is not None:
        findings += golden_rules.convention_findings(conventions, every)

    seen: dict[str, int] = {}
    review: list[str] = []
    for n, case in enumerate(cases, start=1):
        where = f"{a.cases}:{n}"
        f, r = check_case(case, where, conventions)
        findings += f
        review += r
        qid = case.get("qid")
        if isinstance(qid, str) and qid:
            if qid in seen:
                findings.append(f"{where}: duplicate qid {qid!r}, first seen "
                                f"on line {seen[qid]}. Scores are keyed on it")
            else:
                seen[qid] = n

    for line in summarize(cases, lines):
        print(line)
    if review:
        print("\nREVIEW (not failures):")
        for item in review[:20]:
            print(f"  {shown(item)}")
        if len(review) > 20:
            print(f"  ... and {len(review) - 20} more")
    if findings:
        print("\nFINDINGS:", file=sys.stderr)
        for item in findings:
            print(f"  {shown(item)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
