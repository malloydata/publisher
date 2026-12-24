#!/usr/bin/env python3
"""Re-derive every golden from the truth package and report what no longer holds.

  python3 verify_goldens.py --set <set-dir>   # truth server from the set's eval.toml
  python3 verify_goldens.py --set ... --qid ecom_profit          # one case
  python3 verify_goldens.py --set ... --refresh                  # rewrite drifted values (provisional again)
  python3 verify_goldens.py --set ... --promote                  # provisional -> verified (PAID: one agent call
                                                                 # for each golden that holds a value)

A golden that cannot be re-derived is not a golden, it is a number somebody
typed once. This runs whenever the data changes, a golden is repaired, or the
truth model is edited -- and `run_baseline.py` runs it before every arm and
refuses to start on a drifted set, because 8 of 16 ecommerce goldens drifted in
four hours once and every verdict on them was noise.

Promoted from the ecommerce set's own copy on 2026-09-02, because every set was
about to get one. The set supplies what differs: `set.json` names the
`truthPackage`, and an optional `truthTableRewrite` (see below).

WHAT IT CHECKS, AND WHAT EACH CATCHES

1. value      -- the golden equals what its `canonicalQuery` returns from the
                 TRUTH package (semantics-free sources over the raw data, never
                 the model under test). Catches drift: data moved, truth model
                 edited, golden typed wrong.

2. rubric numbers -- every figure the rubric's ACCEPTING clause quotes appears
                 in the golden rows or their column sums. Would have caught the
                 authoring defect that cost an arm on a warehouse-backed set: a rubric
                 that said "122,935,709.72 (group 31681)" while its own executed
                 rows held a different number, so the judge -- correctly --
                 reported the golden as suspect. Reported as REVIEW items, not
                 failures: rubrics legitimately quote intermediates (a numerator,
                 a row count) that no golden row holds, so a hit here is a
                 prompt to read the rubric against its rows, not proof of error.

3. stale rubric claims -- a rubric that asserts `X is count(...)` about the model
                 is compared with the model's own definition of X. Catches the
                 rubric that goes stale when the model is fixed.

3b. rubric alternatives -- a rubric that accepts an alternative reading
                 ("either the full name or the nickname is fine") whose
                 `expectedEntities.required` names one id per concept and no
                 `requiredAnyOf` group. The two halves of a golden are read by
                 different things -- prose by the judge, ids by retrieval
                 scoring -- so they can disagree silently, and an answer taking
                 the other reading then scores CORRECT and loses recall in the
                 same run. Review items: the phrasing is a heuristic over
                 prose. Measured over the sets available locally: 3 findings
                 over 64 rubrics, all three genuine.

4. set names  -- every `required` / `requiredAnyOf` entity id, and every
                 `mustNotUse` name, exists in the model under test (`--model`).
                 An id naming a field this package does not have can never be
                 delivered, so it scores as a retrieval miss on every run and
                 reads as a model failure; five such ids, copied from a sibling
                 package, cost a real set two days. Hard for `required`; review
                 for `acceptable` and for a veto on a field the model lacks.

5. question drift -- every `questionSha` stamped at import still matches the
                 case's question, compared as a prefix so a truncated stamp
                 (the ecommerce set writes 16 hex chars) is not read as 49
                 edited questions. The question is the stimulus and is never
                 editable; a narrowed question deletes what its case tested and
                 reads as a pass. Four questions on one 69-case set were
                 narrowed to match what the answerer kept doing, three with the
                 golden untouched, and no run said anything. Hard. A case with no
                 stamp is skipped, not failed: `import_cases.py --stamp` in
                 `skill:eval-import` is what writes one.

PROMOTION

`--promote` is the one command that takes a golden from `provisional` to
`verified`. Without it a set that was imported or derived is never scored.

A golden with a value is confirmed by an agent that did not write it
(eval-loop's confirm_golden.py). First its query must give its value now, in
every column it states: on the served model a person let in or, where that
model has no query for it, on the raw data. Then the agent checks it with
queries of its own, and a script runs each again. No raw data is needed. Where
there is some and it gives another value than the model, the golden goes to a
person with both values. `verifiedBy` says what it rests on: the model only,
raw data only, or both. This is PAID: one agent call for each golden. What
came of each is kept in gold/<qid>.json, and stored as it comes, so a run
stopped halfway goes on from there: a kept verdict is used, free, for as long
as the agent would be given the same question, query, value, givens,
definitions and model (`confirm_golden.told_sha`). Name a question with
`--qid` to have it asked about again. `--minutes` stops starting calls.

The rest cost nothing. A `criteria` golden is settled by its rubric. So is an
`unanswerable` one, once the queries it carries ran on the truth server, or on
the served model when there is none or it has no such source, and gave usable
answers over sources that hold rows (`refusal_check`). When one returns rows that
its evidence does not hold as JSON, the confirming agent decides, a paid call, or
a person where no agent can. An attested value takes `--attest`, which a person
gives and the golden records as `verifiedBy: attested: ...`. `invalid` and
`ambiguous` never promote: they go through the golden side door. Every golden
left alone is reported with the reason.

Only check 1 needs the truth server. 2 to 5 read the cases, the golden artifacts
and the model text, so they run whether or not the set names a truthPackage --
and a set that names none is exactly the one whose names nobody has verified.

What it deliberately does NOT do: score an answer. The oracle for an answer is
the judge (`skill:eval-judge`); scripted row comparison fails correct answers
over an extra column and passes wrong ones whose numbers coincide.

TABLE REWRITE

A canonical query may be written as `duckdb.table('data/x.parquet')` so it
reads as raw-data provenance; Publisher's query endpoint rejects that form. If
`set.json` has `"truthTableRewrite": true`, such references are rewritten to the
bare table stem, which the truth model is expected to bind to the same file.

EXIT CODES

  0  every golden re-derived, no findings
  1  a golden drifted, or a hard finding -- evidence ABOUT the goldens
  2  usage error (argparse)
  3  the value check did not happen -- says nothing about whether the goldens
     still hold. Either this crashed, or set.json names no truthPackage.
     With --definitions, a set whose every value-bearing case rests on
     validated definitions exits 0 instead: the values were not re-derived,
     but the definitions they rest on were checked, which is the other half
     of the same rule. So does --promote when it promoted every golden
     it tried, or none was waiting. With one held back it exits 3, with a
     truth server too, and says which kind.

3 is load-bearing and it is why the codes are enumerated here. A caller that
gates an edit on this check has to tell "your edit may have invalidated a golden" from "the
check never happened", and Python exits 1 on an uncaught traceback -- which
landed a missing `cases.jsonl` on the golden-finding code and sent someone to
settle a golden that was fine. A caller must treat anything outside {0, 1} as
"did not run", and must not read it as a pass.

A set with no truthPackage exits 3, not 0. Checks 2 to 5 still run and still
report -- on such a set they are the whole of what there is to say -- but no
golden was re-derived, and 0 told a caller it had been. When one of those checks DOES
find something, 1 wins over 3: a finding is evidence, and 3 says there is none
to read, so a caller obeying that would discard it.

The composition rule: a golden is trustworthy if it was derived independently,
OR if every definition it tests has itself been validated. A truth server is the
first half. `--definitions <ledger>` (from verify_definitions.py) is the second,
and the only thing it settles is the exit code -- never a golden's value or
status, which it does not touch.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import hashlib
import datetime
import json
import pathlib
import re
import sys
import tempfile
import traceback
import urllib.parse
from typing import Any, Callable, Iterable, NamedTuple

import config
from check_must_not_use import candidate as must_not_use_candidate
from json_scan import json_objects  # noqa: E402
import golden_rows
import ledger
from publisher_rest import (NOT_FOUND, REFUSED, access_refusal, capped_said, get_json,  # the direct paths to a
                            givens_taken, outcome)                                   # Publisher
# Under the name the tests replace. The strict reader: no rows is evidence here (refusal_check).
from publisher_rest import rows_or_error as try_query

# Golden's rules (eval-loop's boxes/golden_rules.py) own the number and row
# comparisons, the value columns and the statuses: this file asks them.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-loop" / "scripts"))
from boxes import golden_rules  # noqa: E402
from boxes.golden_rules import as_number, close_enough, value_columns  # noqa: E402,F401  (re-exported)

_TABLE_REF = re.compile(r"""duckdb\.table\(\s*['"](?:\.\./)?data/(\w+)\.\w+['"]\s*\)""")


def rewrite_table_refs(malloy: str) -> str:
    return _TABLE_REF.sub(lambda m: m.group(1), malloy)


# ---------------------------------------------------------------- 1. value

def needs_value_check(case: dict[str, Any]) -> bool:
    """Whether a truth server would have anything to re-derive for this case.

    The value-free kinds are settled by their own text: `unanswerable` by the
    refusal it demands, `criteria` by its clauses. `check_value` returns
    `skipped` for both before it reaches a server, so a set made only of them
    asks nothing of one.
    """
    g = case.get("golden") or {}
    if not g.get("canonicalQuery") and (golden_rules.rests_on_model_alone(g) or (
            g.get("modelQuery") and golden_rules.status_of(g) in golden_rules.SCORED)):
        return False  # verified from the model, and no raw query exists to run
    return g.get("kind") not in ("unanswerable", "criteria")


def value_from(g: dict[str, Any]) -> str | None:
    """The side a golden with a known difference holds the value of, `model` or `raw`; None when it has none."""
    d = g.get("disagreement")
    return ((d.get("resolved") or {}).get("side") or d.get("goldenFrom")) if isinstance(d, dict) else None


def raw_known_to_differ(case: dict[str, Any], a: argparse.Namespace) -> tuple[str, str] | None:
    """(status, why) of a golden whose raw data and model are known to differ, or None when it is held to the raw data
    as any other. It is `skipped` only while both values are what the person saw, who was asked which is right or
    said the model is. Else it is `changed`, or `changed_waiting` while it waits: that one is not scored, so it stops
    no run. A raw query with no usable answer shows no change."""
    g = case["golden"]
    side, d = value_from(g), g.get("disagreement") or {}
    settled = bool(d.get("resolved"))
    if side is None or (side != "model" if settled else golden_rules.scorable(golden_rules.status_of(g))):
        return None
    changed, saw = [], d.get(f"{side}Value")
    if saw not in (g.get("value"), [g.get("value")]):   # one row may be held without its list
        changed.append("the golden's value")
    raw, q = d.get("rawValue"), g.get("canonicalQuery")
    rows, err = truth_rows(a, q, case.get("givens")) if q and raw is not None else ([], "nothing to compare")
    if not err and (
            golden_rules.rows_disagreement(raw, rows[:len(raw)] if d.get("rawValueCut") else rows)
            if d.get("goldenFrom") == "model" else value_against({"golden": {
                "kind": "rows" if isinstance(raw, list) else "scalar", "value": raw}}, rows, None)[0] != "ok"):
        changed.append("what the raw data gives")
    if changed:
        return ("changed" if settled else "changed_waiting",
                f"{' and '.join(changed)} changed since a person "
                f"{'said the model is right' if settled else 'was asked which is right'}: a person decides again")
    return "skipped", ("a person said the model is right, not the raw data" if settled else
                       "the raw data gives another value: a person decides which is right")


def g_in_file(case: dict[str, Any]) -> bool:
    """True for a rows golden whose rows live in `golden.path`, not `value`."""
    g = case.get("golden") or {}
    return (g.get("kind") == "rows" and g.get("value") is None
            and bool(g.get("path")))


def truth_rows(a: argparse.Namespace, q: str, givens: Any = None) -> tuple[list[dict[str, Any]], str | None]:
    """One query on the truth package, with those of the question's `givens` the truth model declares:
    (rows, error). Never raises, so one bad golden reports and the sweep continues. A hosted truth package
    is sent none (hosted_query has no such argument)."""
    return ask_truth(a, rewrite_table_refs(q) if a.rewrite else q, givens)


def ask_truth(a: argparse.Namespace, q: str, givens: Any = None) -> tuple[list[dict[str, Any]], str | None]:
    """truth_rows, with the query sent exactly as it is written."""
    if getattr(a, "hosted", None):
        return hosted_truth_query(a.hosted, a.truth_package, a.truth_model, q)
    where = (a.publisher, a.environment, a.truth_package, a.truth_model)
    version = getattr(a, "truth_version", None)
    sent = givens_taken(*where, givens, version)
    rows, err = try_query(*where, q, version=version, **({"givens": sent} if sent else {}))
    return rows, access_refusal(err, sent, *where, version) or err


# What a compiler says of a source or a field the model it reads does not have.
NO_SUCH_NAME = re.compile(r"undefined object|is not defined", re.I)


def found_nothing(value: Any) -> bool:
    """No rows, or rows whose every value is null, zero or blank."""
    if isinstance(value, dict):
        return all(found_nothing(v) for v in value.values())
    if isinstance(value, list):
        return all(found_nothing(v) for v in value)
    return value is None or value == "" or (golden_rules.as_number(value) == 0)


MIDNIGHT = re.compile(r"T00:00:00(?:\.0+)?Z?$")


def same_rows(recorded: Any, rows: list[dict[str, Any]]) -> bool:
    """Whether an evidence query's recorded result begins with its rows as JSON, and they are `rows`: the same columns
    and values, in any order. A number is compared as everywhere (golden_rules.close_enough), and a day is the same
    with or without its midnight."""
    text = str(recorded if recorded is not None else "").strip()
    try:
        said = json.JSONDecoder().raw_decode(text)[0]
    except ValueError:
        return False
    said = said if isinstance(said, list) else [said]
    if len(said) != len(rows) or not all(isinstance(r, dict) for r in said):
        return False

    def cell(v: Any) -> Any:
        return MIDNIGHT.sub("", v) if isinstance(v, str) else v
    left = list(rows)
    for r in said:
        hit = next((n for n in left if n.keys() == r.keys()
                    and all(close_enough(cell(r[k]), cell(n[k]), written=False) for k in r)), None)
        if hit is None:
            return False
        left.remove(hit)
    return True


Ask = Callable[[str], tuple[list[dict[str, Any]], str | None]]
RUN_FROM = re.compile(r"\brun:\s*(`[^`]+`|\w+)\s*(?=->|\+|extend\b)")


def no_data_behind(q: str, ask: Ask) -> str | None:
    """Why a query that found nothing shows no gap, or None: the source it reads must hold rows. A package that
    loaded no data finds nothing for any question."""
    q = rewrite_table_refs(q)
    runs = list(RUN_FROM.finditer(q))
    if not runs:
        return "found nothing and names no source whose rows could be counted, so the data may not be loaded"
    source = runs[-1].group(1)
    rows, err = ask(f"{q[:runs[-1].start()]}run: {source} -> {{ aggregate: rows__ is count() }}")
    if err:
        return f"found nothing, and the rows of {source.strip('`')} could not be counted: {err[:160]}"
    return (f"found nothing because {source.strip('`')} holds no rows at all. Fix: load the data"
            if found_nothing(rows) else None)


def model_asker(set_dir: pathlib.Path, givens: Any = None) -> tuple[Ask | None, str]:
    """How a set with no truth package runs a refusal's queries: on the model served, where its deriver ran them.
    (None, why) when it is not a model a person let in, or cannot be asked."""
    import golden_routes  # noqa: E402  (eval-loop's scripts are on the path)
    try:
        server = golden_routes.Server(set_dir)
        why = golden_routes.unmerged(set_dir, server)
    except (SystemExit, OSError, ValueError) as exc:
        return None, (str(exc).splitlines() or [type(exc).__name__])[0]
    if why:
        return None, why
    golden_routes.pin_server(server)

    return asker(lambda q: golden_routes.send(server, golden_routes.route_path(server), q, givens)), ""


def asker(send: Callable[[str], dict[str, Any]]) -> Ask:
    """`send`, whose answer is timed_query's, as refusal_check takes it. A cut result is an error."""
    def ask(q: str) -> tuple[list[dict[str, Any]], str | None]:
        got = send(q)
        return got.get("rows") or [], got.get("error") or (capped_said(got["rowsCapped"]) if got.get("rowsCapped") else None)
    return ask


def raw_or_model(a: argparse.Namespace, set_dir: pathlib.Path, givens: Any = None, model: Ask | None = None) -> Ask:
    """How a set with a truth package runs a refusal's queries: there, and one that names a source or a field the
    truth package does not have on the model, where its deriver ran it. Any other failure there stands. `model`: how
    the model is asked, when the caller knows (default: model_asker)."""
    def ask(q: str) -> tuple[list[dict[str, Any]], str | None]:
        rows, err = truth_rows(a, q, givens)
        if err and outcome({"error": err}) == REFUSED and NO_SUCH_NAME.search(err) \
                and (on_model := model or model_asker(set_dir, givens)[0]):
            rows, failed = on_model(q)
            err = err if failed else None
        return rows, err
    return ask


class Refusal(NamedTuple):
    """What came of running a refusal's queries. `why` it is not verified, or None; `ran`, in words; `evidence`: each
    query that ran, what was recorded of it and its rows now; `unclear`: only that rows came back, which a confirming
    agent or a person must read."""
    why: str | None
    ran: str = ""
    evidence: list[dict[str, Any]] = []
    unclear: bool = False


def refusal_check(g: dict[str, Any], ask: Ask | None, unasked: str = "") -> Refusal:
    """Run the queries an `unanswerable` golden carries. `ask` runs one query; None when no server can, with why in
    `unasked`.

    Each query must give a usable answer. One that finds nothing shows the gap when the source it reads holds rows
    (no_data_behind). One that finds rows may be the range the data covers, or the answer the golden says is missing.
    A script settles it only by comparing data: the evidence's `result` holds those rows (same_rows). It judges no
    words: any other result leaves the golden `unclear`.
    """
    queries = [("canonicalQuery", str(g["canonicalQuery"]), None)] if str(g.get("canonicalQuery") or "").strip() else []
    queries += [(f"evidence query {i}", str(e["query"]), e.get("result"))
                for i, e in enumerate(g.get("evidence") or [], 1)
                if isinstance(e, dict) and str(e.get("query") or "").strip()]
    if not queries:
        return Refusal("it carries no query that shows the gap, so nothing confirms it. Fix: give it `evidence`, two "
                       "queries with what each returned (eval-import's deriving-a-golden.md)")
    if ask is None:
        return Refusal(f"its {len(queries)} query(s) could not be run, so the gap is not confirmed: {unasked}")
    evidence, unclear = [], None
    for name, q, said in queries:
        rows, err = ask(q)
        if err:
            return Refusal(f"its {name} failed, so the gap is not confirmed: {err[:160]}")
        evidence.append({"query": q, "said": said, "rowsNow": rows})
        if not found_nothing(rows):
            if not same_rows(said, rows):
                unclear = unclear or (f"its {name} returned {len(rows)} row(s) with a value, which are not the rows its "
                                      f"`result` holds as JSON, so a confirming agent or a person decides whether they "
                                      f"answer the question")
        elif why := no_data_behind(q, ask):
            return Refusal(f"its {name} {why}")
    return Refusal(unclear, "" if unclear else f"its {len(queries)} query(s) ran and none contradicts it", evidence,
                   bool(unclear))


def check_value(case: dict[str, Any], a: argparse.Namespace
                ) -> tuple[str, str, list[dict[str, Any]] | None]:
    """(status, detail, fresh rows). Status: ok / diff / error / skipped / unrederivable, or changed /
    changed_waiting (raw_known_to_differ)."""
    g = case.get("golden") or {}
    q = g.get("canonicalQuery")
    if g.get("kind") == "unanswerable":
        return "skipped", "unanswerable by design: the pass is a refusal", None
    if g.get("kind") == "criteria":
        # The clauses ARE the golden. This used to fall through to "no
        # canonicalQuery" and count as an error, so a set with one criteria
        # golden failed its own audit with exit 1.
        return "skipped", "criteria: the clauses are the golden, nothing to re-derive", None
    if g.get("status") in ("ambiguous", "invalid"):
        # A held golden is settled by a person through the golden side door
        # and never re-derived (`confirm_golden.awaiting` leaves it out). Running the
        # value check on it printed HTTP 404 on every audit for a golden whose
        # canonicalQuery read the model under test, `verify()` counted that
        # error as drift, and `run_baseline` refused to start the arm -- with
        # `--refresh` as the suggested remedy, which cannot fix an error.
        return ("skipped",
                f"{g['status']}: settled by a person through the golden side "
                f"door, not re-derived", None)
    if known := raw_known_to_differ(case, a):
        return *known, None
    if not needs_value_check(case):
        return "skipped", "no raw query to compare: it was verified on the model", None
    if not q:
        # A PROVISIONAL golden with no query is young, not wrong, and it is
        # exactly what `eval-import` produces from a set that arrived as
        # values: "100 provisional (0 with their query, 100 a number alone)".
        # Calling that a hard finding made the import skill's own output
        # refuse the audit that runs before every arm, and the only way past
        # was --skip-golden-check, which throws away the receipt for whatever
        # DID verify. It cannot be scored either way: a provisional golden
        # takes `verdict: null` and stays out of the pass rate, so the arm it
        # was blocking would have measured coverage and nothing else.
        #
        # A VERIFIED golden with no query is still an error. `verified` is a
        # claim that it re-derived, and that claim needs the query.
        if (g.get("status") or "provisional") == "provisional":
            return ("unrederivable",
                    "provisional, holds a value, no canonicalQuery yet: not "
                    "re-derivable, so not verifiable. `--promote` after you "
                    "add one", None)
        return "error", "no canonicalQuery: this golden cannot be re-derived", None
    rows, err = truth_rows(a, q, case.get("givens"))
    if err:
        if (golden_rules.rests_on_model_alone(g) or golden_rules.status_of(g) == "provisional") \
                and outcome({"error": err}) in (REFUSED, NOT_FOUND):
            # Its query is written on the model, so raw data says nothing of it: no raw data is needed.
            return "unrederivable", "its canonicalQuery does not run on the raw data", None
        if "not queryable" in err:
            # The single most likely state of a set authored before its truth
            # package existed: every golden replays a packaged view (`run:
            # orders -> ...`), and the truth server answers 404 "Query
            # target is not queryable" 23 times with no hint that the query's
            # root source is not a raw table. The message sent a reader to the
            # server; the defect is in the golden.
            m = re.match(r"\s*run:\s*([A-Za-z_]\w*)", q)
            root = f"`{m.group(1)}`" if m else "its root source"
            return ("error",
                    f"canonicalQuery reads {root}, which the truth package does "
                    f"not serve as queryable: either the truth model does not "
                    f"declare it (a golden derived through the model under test, "
                    f"not the raw tables) or the query did not compile. "
                    f"Re-derive the golden through the truth package", None)
        return "error", err[:160], None

    return value_against(case, rows, getattr(a, "set_dir", None))


def value_against(case: dict[str, Any], rows: list[dict[str, Any]], set_dir: pathlib.Path | None,
                  every_column: bool = False) -> tuple[str, str, list[dict[str, Any]]]:
    """(ok | diff | error, detail, rows): whether rows its canonicalQuery returned, now or when a derivation
    was stored, give the value the golden holds now. A column of a rows golden that the rows lack is passed over,
    as a rank or a label written by hand is, unless they lack them all. With `every_column` it is a difference:
    rows that say nothing of a column are no evidence of it."""
    g = case.get("golden") or {}
    want = g.get("value")
    if g.get("kind") == "rows" and want is None and g.get("path"):
        # Rows kept in a file beside the set, as the judge reads them.
        try:
            want = golden_rows.load_rows(g, set_dir,
                                         case.get("qid", "?"))
        except golden_rows.GoldenRowsError as exc:
            return "error", str(exc)[:240], rows
    places = want.get("round") if isinstance(want, dict) else None

    if g.get("kind") == "rows":
        if not isinstance(want, list):
            return "error", "kind=rows but value is not a list", rows
        if len(rows) < len(want):
            return "diff", f"golden has {len(want)} rows, query returned {len(rows)}", rows
        if not want and rows:
            # The loop below compares the golden's rows, so an empty golden
            # compared nothing and passed whatever the query returned: a golden
            # with no value verified, and `--refresh` never filled it.
            return "diff", f"golden has 0 rows, query returned {len(rows)}", rows
        for i, wrow in enumerate(want):
            for k, v in wrow.items():
                if k not in rows[i]:
                    if every_column or not wrow.keys() & rows[i].keys():
                        return "diff", f"golden names {k!r}, row {i} of the query has no such column", rows
                    continue  # presentation-only key (rank, label)
                if not close_enough(v, rows[i][k], places):
                    return "diff", f"row {i} {k}: golden {v!r}, query {rows[i][k]!r}", rows
        return "ok", f"{len(want)} rows", rows

    if not rows:
        return "diff", "query returned no rows", rows
    got = rows[0]
    # Type-check before dereferencing, the way the `kind: rows` branch above
    # already does. A bare string here -- `"value": "Ecommerce"` instead of
    # `{"answer": "Ecommerce"}` -- is the obvious authoring mistake for a
    # benchmark whose answers ARE strings, and it used to raise
    # AttributeError out of `verify()`, killing the whole sweep. One bad case
    # is one finding; the other thirty-nine still get audited.
    if not isinstance(want, dict):
        return ("error",
                f"kind=scalar but value is {type(want).__name__}, not an "
                f"object mapping the query's column name to its expected "
                f'value (e.g. {{"answer": {json.dumps(want)}}})', rows)
    scalars = {k: v for k, v in want.items() if k not in ("currency", "round")}
    for k, v in scalars.items():
        if k not in got:
            return "diff", f"golden names {k!r}, query returned {sorted(got)}", rows
        if not close_enough(v, got[k], places):
            return "diff", f"{k}: golden {v!r}, query {got[k]!r}", rows
    return "ok", ", ".join(f"{k}={v}" for k, v in scalars.items()), rows


def hosted_truth_query(hosted: dict[str, Any], package: str, model_path: str,
                       malloy: str) -> tuple[list[dict[str, Any]], str | None]:
    """One canonical query against a truth package published on a host.

    The rule does not change: a value is verified when it re-derives through a
    package of raw tables with no modelling. Only where that package is served
    changes. A hosted platform publishes packages behind OAuth, which no plain
    request in this tree can reach, so the query goes through `hosted_query`,
    the eval-loop's single `claude -p` transport.

    A page the host cut short is an error, not rows: a golden compared against
    the first N rows of a longer result would pass or fail on the cut.
    """
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                           / "eval-loop" / "scripts"))
    import hosted_query                                  # noqa: PLC0415
    rows, cut, err = hosted_query.query(hosted_query.Target(**hosted),
                                        package, model_path, malloy)
    if err:
        return [], err
    if cut:
        return [], ("the host cut the truth query's result at its row limit, "
                    "so it cannot be compared whole")
    return rows, None


def hosted_isolation_findings(truth_package: str | None,
                              target_package: str | None) -> list[str]:
    """The hosted half of the isolation guard.

    A local truth server is checked by listing what it serves. A host serves
    every package in an organization, so the check that can be made is the
    one that matters most: the truth package is not the package under test.
    Keeping it out of the answerer's workspace is the operator's to do and is
    stated in the replay guide, because nothing here can list a workspace's
    attachments.
    """
    if truth_package and target_package and truth_package == target_package:
        return [f"the truth package and the package under test are both "
                f"{truth_package!r}, so a golden would be re-derived through "
                f"the model it is meant to check. Fix: publish the raw tables "
                f"as their own package and name it in set.json's truthPackage"]
    return []


# ---------------------------------------------------------------- 2. rubric numbers

_NUM = re.compile(r"(?<![\w.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d{1,}|\d{4,})(?![\w])")
# A figure written with a magnitude suffix: 489K, $0.49M, 1.2B. `_NUM` alone
# read none of these, so a rubric or a doc could state an answer that way
# unseen.
_SUFFIXED = re.compile(r"(?<![\w.])(\d+(?:\.\d+)?)\s?([KkMmBb])(?![\w])")
_SCALE = {"k": 1e3, "m": 1e6, "b": 1e9}


class Figure(NamedTuple):
    text: str     # as written
    value: float
    tol: float    # half a unit of the last digit written
    start: int
    end: int


def quoted_figures(text: str) -> list[Figure]:
    """Every figure in `text` specific enough to be a quoted result.

    One definition for every check that asks "does this text state that
    number": the rubric-figure check here and `golden_leak.py`. Years, small
    counts and short rates are left out (see `rubric_number_findings` for the
    floor and how it was measured), so an honest doc saying "12 regions since
    2025" is not a figure. A suffixed figure needs two significant digits:
    "$0.49M" is a stated value, "$1M" is a round number.
    """
    out: list[Figure] = []
    taken: list[tuple[int, int]] = []
    for m in _SUFFIXED.finditer(text):
        mant, scale = m.group(1), _SCALE[m.group(2).lower()]
        if len(re.sub(r"\D", "", mant).lstrip("0")) < 2:
            continue
        decimals = len(mant.split(".")[1]) if "." in mant else 0
        out.append(Figure(m.group(), float(mant) * scale,
                          0.5 * 10 ** -decimals * scale, m.start(), m.end()))
        taken.append(m.span())
    for m in _NUM.finditer(text):
        if any(a <= m.start() < b for a, b in taken):
            continue
        tok = m.group(1)
        digits = tok.replace(",", "").replace(".", "").lstrip("0")
        decimals = len(tok.split(".")[1]) if "." in tok else 0
        n = float(tok.replace(",", ""))
        # Three significant digits and at least 100, not five. The old floor
        # let through the exact defect this check exists to catch: a rubric
        # saying "615 and 502" over goldens holding 747 and 370, after the
        # goldens were re-derived and the prose was not. The agent computed the
        # golden's own figures and was failed for it. Three-digit quantities
        # are ordinary results, so a floor above them is a floor above the
        # answers.
        if decimals == 0 and (len(digits) < 3 or n < 100
                              or 1900 <= n <= 2100):
            continue
        if decimals and n < 100 and len(digits) < 5:
            continue
        out.append(Figure(tok, n, 0.5 * 10 ** -decimals, m.start(), m.end()))
    return sorted(out, key=lambda f: f.start)


def figure_matches(f: Figure, have: list[float]) -> bool:
    """Does the written figure state one of `have`, at the precision written
    or to within 5e-4 of it (a rounded 489,000 for 488,970.54)?"""
    return any(abs(f.value - h) <= f.tol
               or (h and abs(f.value - h) / abs(h) < 5e-4) for h in have)


def key_figures(val: Any) -> list[float]:
    """Every number a golden holds, plus each column's sum for a rows key:
    rubrics legitimately quote "177,340,447.81 across the three groups"."""
    have = golden_numbers(val)
    if isinstance(val, list):
        cols: dict[str, float] = {}
        for row in val:
            for k, x in (row or {}).items() if isinstance(row, dict) else ():
                if isinstance(x, (int, float)) and not isinstance(x, bool):
                    cols[k] = cols.get(k, 0.0) + float(x)
        have += list(cols.values())
    return have


def golden_numbers(value: Any) -> list[float]:
    out: list[float] = []

    def walk(v: Any) -> None:
        if isinstance(v, bool):
            return
        if isinstance(v, (int, float)):
            out.append(float(v))
        elif isinstance(v, dict):
            for k, x in v.items():
                if k not in ("round",):
                    walk(x)
        elif isinstance(v, list):
            for x in v:
                walk(x)

    walk(value)
    return out


# What ends the rubric's ACCEPTING clause. A rejecting marker was always here;
# `divergent` / `near_match` / `also acceptable` were not, and a rubric that
# labels its alternative readings that way instead of "WRONG" had its whole
# text read as accepting. Every figure of every alternative reading was then
# required to appear in the golden, which it cannot: a divergent reading is by
# definition not the golden's value. That was 14 of the 79 figures this check
# reported on the ecommerce set.
_WRONG_MARK = re.compile(
    r"(?i)\b(close but wrong|wrong|incorrect|trap|reject"
    r"|divergent|near_match|also acceptable|partial|structural)\b"
    r"|\bwrong[ _-]?(pick|answer)|accept:\s*false")
# Rubrics also reject by naming a diagnose code rather than saying "wrong":
# "using it is FILTER-LITERAL / SCOPE", "is WRONG_PICK". The underscore in
# WRONG_PICK defeats `\bwrong\b` above (underscore is a word character), and
# the codes are written in upper case on purpose, so this one is
# case-sensitive: a rubric that says "the scope of the question" in prose is
# not rejecting anything. CONVENTION and COVERAGE are retired names, kept
# because rubrics written before the rename still use them; RULE_UNWRITTEN
# and MISSING are what replaced them.
_CODE_MARK = re.compile(
    r"\b(WRONG[_-]PICK|FILTER-LITERAL|SCOPE|GRAIN|CONVENTION|SYNTAX|COVERAGE"
    r"|RULE_UNWRITTEN|MISSING|NOT-RETURNED|LOW-RANK)\b")


def accepting_clause(rubric: str) -> str:
    """The text before the first rejecting marker, from either list.

    Measured on the ecommerce set: the `(?i)wrong` marker alone read 168
    figures as asserted-right, most of them the trap value the rubric names
    after "is WRONG_PICK" or "is FILTER-LITERAL", because neither spelling
    matched. Every such figure is supposed to be absent from the golden, so
    every one was reported as a review item.
    """
    starts = [m.start() for m in (_WRONG_MARK.search(rubric),
                                  _CODE_MARK.search(rubric)) if m]
    if not starts:
        return rubric
    # Back up to the start of the SENTENCE holding the marker. Rubrics name
    # the trap before its verdict ("Using total_sales (12566292.88) is
    # WRONG_PICK"), so cutting at the marker itself kept the very figure the
    # sentence rejects. A sentence ends at . ; ! ? followed by whitespace, so
    # the dot inside 6564004.49 is not a boundary.
    prior = rubric[:min(starts)]
    end = 0
    for m in re.finditer(r"[.;!?]\s+", prior):
        end = m.end()
    return prior[:end]


def rubric_number_findings(case: dict[str, Any],
                           set_dir: pathlib.Path | None = None) -> list[str]:
    """Figures the rubric asserts as RIGHT that appear nowhere in the golden.

    Only the rubric's accepting clause is read -- the text before its first
    "wrong" / "close but wrong" / "trap" marker -- because the rejecting half
    quotes numbers that are supposed to be absent. Only figures specific
    enough to be a quoted result are checked (a comma-grouped
    number, an integer of four digits or more, or any decimal, each then held
    to three significant digits at 100 or more); years and small counts are
    excluded by construction. The TOKENISER gates before the floor does, so
    what the floor admits is only what the pattern found -- a bare three-digit
    integer reaches neither, which is the limit described below.

    The floor was five significant digits and is now three at or above 100.
    Measured over the local sets: 14 findings to 17 over 54 rubrics. The three
    added are one numerator ("2672/271019", the legitimate-intermediate case
    below) and, twice, the last id in a long comma-separated list. No lexical
    guard was added to suppress either -- see the paragraph below, where one
    was tried and dropped for hiding a real finding.

    WHAT THIS CHECK CANNOT CATCH, AND WHERE THAT IS HANDLED. A BARE
    three-digit integer is not tokenised at all (`_NUM` starts at four digits
    ungrouped), so the defect that motivated the change -- a rubric saying
    "615 and 502" over goldens holding 747 and 370, one re-derivation out of
    date, against which an agent that computed the golden's own figures was
    marked wrong -- is NOT reported here. Tokenising three-digit integers was
    measured on the same sets and takes the findings from 17 to 552, because a
    rubric that quotes a list of ids contributes one finding per id; a report
    of 552 items is not read. The general rule lives in eval-judge SKILL.md
    instead: where the rubric and the golden disagree about a figure, the
    golden is the golden. That holds at any precision and needs no regex. Lower
    the floor again only with a fresh measurement beside it. A figure matches if it is a
    golden value, or the sum of a golden column -- rubrics legitimately quote
    "177,340,447.81 across the three groups".

    READ THE OUTPUT KNOWING ITS PRECISION. Measured over the 49-case ecommerce
    set: 65 figures reported, and most are legitimate -- a denominator ("over
    264,071 distinct order_id"), or a cross-case reconciliation ("12566292.88
    of sales minus this cost is the 6564004.49 gross margin"). A lexical guard
    on denominator phrasing was tried and dropped: it removed 12 of the 65 and
    would have suppressed a real one. So this is a prompt to read a rubric
    against its rows, never a defect count. It does earn its keep: on that set
    it reports `216,917` for `ecom_unsold_inventory`, which the set's own
    notes record as an open discrepancy between the rubric and golden.value.
    """
    g = case.get("golden") or {}
    # A rubric in parts states each reading's value and its tolerance as
    # data: a reading is checked by its route (golden_routes.py), and a
    # tolerance is not a figure. Only its prose notes can assert a figure
    # nothing checks.
    rubric = (str(g["rubric"].get("notes") or "") if isinstance(g.get("rubric"), dict)
              else golden_rules.rubric_text(g))
    if not rubric or g.get("kind") == "unanswerable":
        return []
    accepting = accepting_clause(rubric)
    # Rows kept in `golden.path` are the golden too. Read as `value` alone, a
    # file-held golden had no figures, and every figure its rubric quoted was
    # reported as missing from it.
    try:
        val = golden_rows.key_value(g, set_dir, case.get("qid", "?"))
    except golden_rows.GoldenRowsError as exc:
        return [f"review {case['qid']}: rubric figures not checked: {exc}"]
    have = key_figures(val)
    text_values = {str(v) for v in _walk_strings(val)}
    bad = [f.text for f in quoted_figures(accepting)
           if f.text not in text_values and not figure_matches(f, have)]
    return [f"review {case['qid']}: rubric asserts {t} as right; not in the golden "
            f"rows or their column sums" for t in bad]


def _walk_strings(v: Any):
    if isinstance(v, dict):
        for x in v.values():
            yield from _walk_strings(x)
    elif isinstance(v, list):
        for x in v:
            yield from _walk_strings(x)
    elif isinstance(v, (str, int)) and not isinstance(v, bool):
        yield v


def definition_problems(golden: dict[str, Any], conventions: Any) -> list[str]:
    """What keeps a golden's definitions from being settled: its own
    definition findings, and a convention it rests on that names nobody who
    attested it. Whether a convention's `questions` agree with the goldens is
    not one golden's to settle: import_cases.py checks it over the set."""
    out = golden_rules.definition_findings(golden, conventions)
    named = {str(d.get("convention")) for d in golden.get("definitions") or []
             if isinstance(d, dict) and d.get("source") == "attested"}
    for i, c in enumerate(conventions if isinstance(conventions, list) else []):
        if isinstance(c, dict) and str(c.get("id")) in named:
            out += [f"set.json conventions[{i}]{why}" for why in golden_rules.convention_entry_findings(c)]
    return out


# A figure is a number a reader would check. Two digits is the floor, not three:
# the incident this exists for turned on "80 orders", and a rule that skipped it
# would have skipped the only number that mattered. Single digits stay out, so
# "top 3" and "one of two" do not fire. Years still match, which over-reports --
# the cost is one cheap verdict of `unverifiable`, against the cost of missing a
# wrong figure, which is a judge blessing an answer the set forbids.
FIGURE = re.compile(r"(?<![\w.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d+|\d{2,})")


def criteria_figure_findings(case: dict[str, Any]) -> list[str]:
    """Numbers quoted inside a `criteria` golden, which nothing can verify.

    A criteria golden is exempt from both numeric checks and legitimately so:
    it holds no value to re-derive, and the rubric-figure check compares
    figures against the golden's ROWS, which it does not have. The clauses are
    prose and prose cannot drift.

    Its prose can still assert numbers, and then the exemption is a hole rather
    than a simplification. This set shipped one: a criteria golden's note said
    "by order count it is Amelia Cohen (80 orders)". Both halves were wrong --
    at the grain the same rubric requires, the top by order count is the same
    customer who tops spend, and 80 is three customers sharing a name, summed
    by exactly the grouping the neighbouring case exists to forbid. Every check
    passed it, because every check skips this kind of golden.

    Reported as review, not failure: quoting a figure is often right, and the
    point is that a human has to be the one who checked it.
    """
    g = case.get("golden") or {}
    if g.get("kind") != "criteria":
        return []
    out = []
    # A reading's value in a rubric in parts is checked by its route
    # (golden_routes.py), so only the prose can quote a figure nothing checks.
    prose = (g["rubric"].get("notes") if isinstance(g.get("rubric"), dict) else golden_rules.rubric_text(g))
    for field, text in (("rubric", prose),
                        ("verification.note", (g.get("verification") or {}).get("note"))):
        if not isinstance(text, str):
            continue
        figs = sorted(set(FIGURE.findall(text)))
        if figs:
            out.append(f"review {case['qid']}: the criteria golden's {field} quotes "
                       f"{', '.join(figs[:6])}"
                       f"{' and more' if len(figs) > 6 else ''}, and NOTHING in this "
                       f"toolchain can check a figure in a criteria golden -- it has no "
                       f"rows for the rubric-figure check and no value to re-derive. "
                       f"Query each one at the grain this rubric requires, or drop it")
    return out


# The prompt is here rather than in a template file because it is short and
# because the thing it must not do -- accept a figure it did not query -- is
# stated in it, where a reader of this function will see it.
FIGURE_JUDGE = """A sentence from an evaluation golden quotes a number. Your job
is to find out whether that number is true, by querying the data yourself.

THE SENTENCE: {sentence}

THE FIGURE TO CHECK: {figure}

You have a Malloy package of RAW TABLES -- no measures, no joins, no modelling --
served at {publisher}, environment {environment}, package {package}, model
{model}. Query it with:

  curl -s -X POST {publisher}/api/v0/environments/{environment}/packages/{package}/models/{model}/query \\
    -H 'content-type: application/json' -d '{{"query":"run: ...","compactJson":true}}'

Read the sentence for what the figure MEANS -- which rows, which grain, which
filter -- and write the query that computes it. The grain is the trap: a count
"per customer" is not a count per customer NAME if two customers share one, and
a golden has already shipped a figure that was three people summed by name.

Return ONLY a JSON object:

{{"query": "the Malloy you ran",
  "rows": "what it returned, verbatim",
  "computed": "the number your query produced, in the unit the sentence uses (12.5 for 12.5%)",
  "verdict": "confirmed | contradicted | unverifiable",
  "why": "one sentence"}}

`unverifiable` when the sentence does not pin down what to compute; do not
guess a reading. Otherwise `confirmed` or `contradicted`, and say both numbers
in `why`. A script compares `computed` with the figure by the set's one number
comparison and sets the verdict from that."""


def verify_figures(case: dict[str, Any], a: argparse.Namespace,
                   run=None) -> list[dict[str, Any]]:
    """Query each figure a criteria golden quotes, and record the receipt.

    `criteria_figure_findings` says nobody can check these. This checks them:
    it hands an agent the sentence, the figure and the truth package, and asks
    it to compute the number and show its working. The receipt is the point --
    a verdict with no query behind it replaces an unchecked figure with an
    asserted one, and the error this exists to catch (a per-customer count
    summed by customer NAME) is obvious in the query and invisible in the
    verdict.

    Returns one record per figure. Never raises: a figure that could not be
    checked is reported as such, because refusing the audit over a prose
    sentence would block the arm this audit exists to protect.

    `run` has `run_cli`'s signature and return shape, `(events, text, stderr,
    attempts, wall)`, and tests inject that same shape. A stub returning a bare
    string once hid that the real call returned no text at all.
    """
    # `agent_harness` lives in the eval-loop skill, so importing it at module
    # scope would make this file unimportable wherever that skill is not
    # beside it.
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                           / "eval-loop" / "scripts"))
    from agent_harness import no_text, run_cli
    run = run or run_cli
    out = []
    g = case.get("golden") or {}
    if g.get("kind") != "criteria":
        return out
    for field, text in (("rubric", golden_rules.rubric_text(g)),
                        ("verification.note", (g.get("verification") or {}).get("note"))):
        if not isinstance(text, str):
            continue
        for sentence in re.split(r"(?<=[.!?])\s+", text):
            for fig in sorted(set(FIGURE.findall(sentence))):
                prompt = FIGURE_JUDGE.format(
                    sentence=sentence.strip(), figure=fig,
                    publisher=a.publisher, environment=a.environment,
                    package=a.truth_package,
                    model=(a.truth_model or "truth.malloy"))
                rec = {"qid": case["qid"], "field": field, "figure": fig,
                       "sentence": sentence.strip()}
                cmd = ["claude", "-p", prompt, "--model", a.figure_model,
                       # `run_cli` reads only stream-json events; without these
                       # two flags every reply parses as empty.
                       "--output-format", "stream-json", "--verbose",
                       # The prompt says to query with curl, and a headless
                       # call is denied any Bash it was not granted.
                       "--allowedTools", "Bash(curl:*)",
                       # No account connectors: a live `execute_query` on some
                       # other server would answer from the wrong data.
                       "--strict-mcp-config",
                       "--max-turns", "10"]
                try:
                    # `no_text`: this checker is instrumentation, so a reply
                    # with no text has nothing to salvage and one retry is the
                    # whole budget.
                    _, text, stderr, _, _ = run(cmd, cwd=None, timeout=300,
                                                retry_when=no_text, retries=1)
                    found = [o for o in json_objects(text or "") if "verdict" in o]
                    body = found[-1] if found else None
                    if body is None and stderr:
                        rec["error"] = stderr.strip()[:200]
                except Exception as exc:                      # noqa: BLE001
                    body = None
                    rec["error"] = str(exc)[:200]
                if not isinstance(body, dict):
                    rec.update(verdict="unverifiable",
                               why="the checker returned no readable JSON")
                    out.append(rec)
                    continue
                rec.update({k: body.get(k) for k in
                            ("query", "rows", "computed", "verdict", "why")})
                if rec["verdict"] not in FIGURE_VERDICTS:
                    rec.update(verdict="unverifiable",
                               why=f"the checker answered {body.get('verdict')!r}, "
                                   f"which is not a verdict")
                elif rec["verdict"] == "confirmed" and not rec.get("query"):
                    # A confirmation with no query is the asserted figure this
                    # check exists to replace.
                    rec.update(verdict="unverifiable",
                               why="confirmed without the query that computed it")
                elif rec["verdict"] != "unverifiable":
                    figure_verdict(rec)
                out.append(rec)
    return out


FIGURE_VERDICTS = ("confirmed", "contradicted", "unverifiable")


def figure_verdict(rec: dict[str, Any]) -> None:
    """Set a checked figure's verdict from its number, not the checker's word:
    `confirmed` when `computed` is the figure by golden_rules.close_enough
    (the figure as written sets its precision), else `contradicted`."""
    got = as_number(rec.get("computed"))
    if got is None:
        if rec["verdict"] == "confirmed":
            rec.update(verdict="unverifiable", why="confirmed without a number the script can compare")
        return
    said = rec["verdict"]
    rec["verdict"] = "confirmed" if close_enough(rec["figure"], rec["computed"]) else "contradicted"
    if rec["verdict"] != said:
        rec["why"] = (f"the checker said {said}; the script compared computed {rec['computed']} with "
                      f"{rec['figure']} (golden_rules.close_enough). " + str(rec.get("why") or ""))[:400]


# ---------------------------------------------------------------- 3. stale rubric claims

DEFINES = re.compile(r"^\s*(\w+)\s+is\s+(.+?)\s*$", re.M)
ASSERTS = re.compile(r"(\w+)\s+is\s+(?:defined\s+as\s+)?(count\([^)]*\)|sum\([^)]*\))")


# `source: NAME is`, and the block labels that say what KIND of thing follows.
# Line-oriented like DEFINES above, for the same reason: this reads text, not a
# compiled model, because no Publisher API returns a definition's expression.
SOURCE_DECL = re.compile(r"^\s*source:\s*(\w+)\s+is\b")
KIND_LABEL = re.compile(r"^\s*(measure|dimension|view|join_one|join_many|join_cross):\s*(.*)$")
# `public: runtimeMinutes` inside an `include { }` block: a raw column passed
# through, with no expression. It has no definition that could be wrong, but it
# DOES get an entity id from get_context and so can be named in a case's
# `expectedEntities`. Parsed so the ledger knows it exists: without a row, a
# case naming one is indistinguishable from a case naming a definition nobody
# checked, and stays unvalidated forever.
PASSTHROUGH = re.compile(r"^\s*public:\s*(\w+)\s*$")
KIND_OF_LABEL = {"measure": "measure", "dimension": "dimension", "view": "view",
                 "join_one": "join", "join_many": "join", "join_cross": "join"}


def parse_definitions(model_path: pathlib.Path | None,
                      recursive: bool = False) -> list[dict[str, Any]]:
    """Every `name is expr` in the model, with the source and kind it belongs to.

    `model_definitions()` below is the flat view of this and keeps its old
    contract. This one exists because a ledger keyed on `kind:source:name`
    cannot use a flat `dict[name]`: the flat form resolves a same-named field
    in two sources to whichever was read first, silently, and a model with
    `total_sales` on two sources would have one of them validated under the
    other's definition.

    A line scanner, not a parser. It tracks the enclosing `source:` and the most
    recent `measure:`/`dimension:`/`view:` block label, which is how Malloy
    declares them. It does not track braces, so a definition inside a nested
    block is attributed to the enclosing source rather than to the nesting --
    good enough to key a ledger, and wrong in the same direction as the flat
    dict it replaces rather than in a new one.
    """
    if not model_path or not model_path.exists():
        return []
    # `glob`, not `rglob`, by default: `model_definitions()` has always read
    # only the top level and `stale_rubric_claims()` is calibrated to that.
    # `model_text()` next door DOES recurse, which reads like an oversight
    # rather than a decision -- but changing it here would quietly move an
    # existing check, so the ledger opts in and the inconsistency stays visible.
    files = ([model_path] if model_path.is_file()
             else config.malloy_files(model_path, recursive))
    out: list[dict[str, Any]] = []
    for f in files:
        source, kind = None, None
        for n, raw in enumerate(f.read_text(errors="replace").splitlines(), 1):
            line = raw.split("//")[0]
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            m = SOURCE_DECL.match(line)
            if m:
                source, kind = m.group(1), None
                # `source: x is y extend { ... }` declares x itself; fall
                # through so the `is` on this line is not read as a field.
                continue
            m = KIND_LABEL.match(line)
            if m:
                kind = KIND_OF_LABEL[m.group(1)]
                line = m.group(2)          # `measure: x is ...` on one line
                if not line.strip():
                    continue
            pt = PASSTHROUGH.match(line)
            if pt:
                out.append({"source": source, "kind": "dimension",
                            "name": pt.group(1), "expr": None,
                            "passthrough": True, "file": str(f), "line": n})
                continue
            d = DEFINES.match(line if line.startswith(" ") else "  " + line)
            if not d:
                continue
            out.append({"source": source, "kind": kind or "dimension",
                        "name": d.group(1), "expr": d.group(2).split("#")[0].strip(),
                        "passthrough": False,
                        "file": str(f), "line": n})
    return out


def model_definitions(model_path: pathlib.Path | None) -> dict[str, str]:
    """Flat `name -> expr`, first declaration wins. The old contract, unchanged.

    `stale_rubric_claims()` compares a rubric's claim against a name it has no
    source for, so the flat view is what it needs; `parse_definitions()` is for
    anything that must tell two same-named fields apart.
    """
    out: dict[str, str] = {}
    for r in parse_definitions(model_path):
        if r["expr"] is not None:
            out.setdefault(r["name"], r["expr"])
    return out


def stale_rubric_claims(cases: list[dict[str, Any]], defs: dict[str, str]) -> list[str]:
    bad = []
    for case in cases:
        rubric = golden_rules.rubric_text(case.get("golden"))
        for name, claimed in ASSERTS.findall(rubric):
            actual = defs.get(name)
            if actual is None:
                continue
            if claimed.replace(" ", "") not in actual.replace(" ", ""):
                bad.append(f"{case['qid']}: rubric says {name} is {claimed}, "
                           f"model says {name} is {actual}")
    return bad


# ------------------------------------------------- 5. names the model does not have

def model_text(model_path: pathlib.Path | None) -> str:
    """Every .malloy byte under `--model`, for a name-presence check.

    More text means fewer false alarms, so a directory is walked recursively:
    a package keeps models in subdirectories and an id may name a field defined
    in one of them.
    """
    if not model_path or not model_path.exists():
        return ""
    files = [model_path] if model_path.is_file() else config.malloy_files(model_path)
    return "\n".join(f.read_text() for f in files)


def _named(name: str, text: str) -> bool:
    return bool(name) and re.search(r"(?<![A-Za-z0-9_])" + re.escape(name)
                                    + r"(?![A-Za-z0-9_])", text) is not None


def _id_malformed(entity_id: str) -> bool:
    """An id carrying no `kind:` prefix at all.

    Scoring compares whole ids against the ones `get_context` returned, so an id
    without its prefix can never match however real the field is. It has to be a
    finding on its own: `all(parts[1:])` is vacuously True on a one-part id, so
    `ecommerce.no_such_field`, `no_such_field` and `""` all used to pass the
    check that exists to catch exactly this, while the well-formed
    `measure:x:no_such_field` was correctly caught."""
    return len((entity_id or "").split(":")) < 2


def _id_named(entity_id: str, text: str) -> bool:
    """Both halves of `kind:source:name` must be in the model, or it is not this
    model's entity. The source half is what catches an id copied from a sibling
    package: a field name often survives a rename that the source name does
    not.

    A malformed id is never `named`: there is nothing after the prefix to check,
    and an empty `all()` is True."""
    parts = (entity_id or "").split(":")
    return len(parts) > 1 and all(_named(p, text) for p in parts[1:])


def _maybe_implicit(entity_id: str, text: str) -> bool:
    """A dimension whose source this model names and whose own name is a plain
    column name: possibly a column of the source's table that no line names."""
    parts = (entity_id or "").split(":")
    return (len(parts) == 3 and parts[0] == "dimension" and _named(parts[1], text)
            and "." not in parts[2])


def truth_isolation_findings(base: str, environment: str,
                             target_package: str | None) -> list[str]:
    """Refuse a "truth" server that also serves the package under test.

    Not because the numbers would be wrong. The value check names the truth
    package explicitly, so it reads the right sources even on a combined
    server. The problem is that the ANSWERER can then reach the raw truth
    sources beside the model it is being tested on: `get_context` retrieves
    them, and what is under test quietly changes. The ecommerce set's README
    records this happening, which is why its truth package was moved out of
    the served tree and onto a second server the answerer has no route to.

    So this reports a server that is not isolated, whether or not this run's
    values came back clean. It also catches the operator error that motivated
    it: `--publisher` used to default to 4811, the port that set's README
    assigns to the ANSWERER, so the default and the documented layout named
    different servers and nothing said so.

    Silent when the listing cannot be read: the value check reports its own
    connection error, and a guard that turns an unreachable server into a
    golden finding is the confusion this file's exit codes exist to prevent.
    """
    if not target_package:
        return []
    try:
        listed = get_json(
            base, f"api/v0/environments/{urllib.parse.quote(environment)}/packages")
    except Exception:                                   # noqa: BLE001
        return []
    if not isinstance(listed, list):
        return []
    names = {p.get("name") for p in listed if isinstance(p, dict)}
    if target_package not in names:
        return []
    return [f"the server at {base} serves the package under test "
            f"({target_package!r}) alongside the truth package, so it is not "
            "an isolated truth server. These values are still re-derived from "
            "the truth package, but an answerer on this server can retrieve "
            "the raw truth sources beside the model and change what is under "
            "test. Fix: serve the truth package on its own Publisher, which "
            "the answerer has no route to, and point --publisher there"]


# Kept in step with `skill:eval-import`'s `import_cases.STAMP_MIN`, which is
# what writes the stamps this reads.
STAMP_MIN = 16


def question_drift_findings(cases: list[dict[str, Any]]) -> list[str]:
    """Cases whose question no longer matches the seal stamped at import.

    The one edit an eval set must never absorb silently. Narrowing a question
    to match what an answerer keeps doing deletes what the case tested and
    reads as a pass: it happened to four questions on one 69-case set, three
    of them with the golden untouched, and nothing in the run said so.

    Compared as a PREFIX, because a stamp is not always the whole digest: the
    ecommerce set's author script writes `sha256(question)[:16]`, and a full
    64-char comparison read all 49 of its cases as edited. 64 bits is ample to
    catch an edit, and this check runs before every arm, so a false finding
    here blocks an arm over nothing.

    A case with no `questionSha` is not a finding. Some sets predate the seal;
    an unsealed set is unguarded, which is different from broken. New stamps
    come from `skill:eval-import`'s `import_cases.py --stamp`.
    """
    out = []
    for c in cases:
        stamp, question = c.get("questionSha"), c.get("question")
        if not stamp or not isinstance(question, str):
            continue
        # Malformed is its own finding, the rule this file already applies to
        # entity ids. A stamp that arrived as a number used to raise TypeError
        # on `len(stamp)`, which the top-level handler turns into exit 3 --
        # reporting a malformed seal as a harness that could not run. A stamp
        # shorter than 16 is the quieter half: the prefix comparison still
        # succeeds, on fewer bits than the seal is worth.
        if not isinstance(stamp, str) or len(stamp) < STAMP_MIN:
            out.append(
                f"{c['qid']}: questionSha is malformed "
                f"({type(stamp).__name__}, "
                f"{len(stamp) if isinstance(stamp, str) else 'n/a'} chars); "
                f"expected a hex string of at least {STAMP_MIN}. The question "
                f"is unguarded until it is re-stamped. Fix: "
                f"`import_cases.py --stamp`")
            continue
        full = hashlib.sha256(question.encode()).hexdigest()
        if full[:len(stamp)] != stamp:
            out.append(
                f"{c['qid']}: question does not match its questionSha. It was "
                "edited after import, or the stamp is wrong. Fix: restore the "
                "question. A question that is wrong is reworded only by R "
                "repair --question, which keeps its qid, re-stamps the seal "
                "and sets it aside in every comparison with a run scored on "
                "the old wording")
    return out


# A rubric that sanctions an alternative reading, in the words sets actually
# use. Deliberately narrow: these are phrases that grant the ANSWER a choice,
# not any use of the word "or".
_ALLOWS_ALT = re.compile(
    r"\b(either\b[^.]{0,80}\bor\b"
    r"|or the \w+ is (?:fine|correct|acceptable|also correct)"
    r"|is (?:also )?(?:fine|correct|acceptable)\b[^.]{0,40}\beither"
    r"|any of (?:these|the following)"
    r"|(?:is|are) (?:also )?acceptable)", re.I)


def rubric_alternative_findings(cases: list[dict[str, Any]]) -> list[str]:
    """Rubrics that accept an alternative while `required` demands one id.

    The two halves of a golden are read by different things and can
    disagree without anything noticing: the rubric is prose for the judge, and
    `expectedEntities.required` is ids for retrieval scoring. When the rubric
    says "either the full carrier name or the nickname is fine" and the
    required list names only `dimension:carriers:name`, an answer that uses the
    nickname is scored CORRECT by the judge and loses recall in the same run.

    That is not a retrieval finding, it is the golden contradicting itself, and it
    was mistaken for a retrieval failure on a real run. `requiredAnyOf` is the
    repair: a group is satisfied when any member is delivered.

    REVIEW, not a hard finding. The phrasing is a heuristic over prose, a set
    may legitimately allow an alternative that is not an entity choice ("either
    rounding is fine"), and a false alarm here costs a glance while a missed
    one costs a wrong attribution.
    """
    out = []
    for case in cases:
        g = case.get("golden") or {}
        rubric = golden_rules.rubric_text(g)
        if not rubric or not _ALLOWS_ALT.search(rubric):
            continue
        exp = case.get("expectedEntities") or {}
        if exp.get("requiredAnyOf"):
            continue
        if not exp.get("required"):
            continue
        m = _ALLOWS_ALT.search(rubric)
        out.append(
            f"review {case['qid']}: the rubric accepts an alternative "
            f"({m.group(0)[:60].strip()!r}) but expectedEntities.required "
            f"names one id per concept and no requiredAnyOf group. An answer "
            f"taking the other reading scores correct and loses recall in the "
            f"same run")
    return out


def unknown_name_findings(cases: list[dict[str, Any]], text: str) -> list[str]:
    """Set names that do not exist in the model under test.

    A `required` id naming a field this package does not have cannot be
    delivered, so it scores as a retrieval miss on every run and reads as a
    model failure. Five such ids, copied from a sibling package, quietly cost a
    real set two days and five false misses. It is a SET error, and the only
    moment it is cheap to see is before the arm starts.

    `requiredAnyOf` is the exception and the repair for exactly this: a group
    naming one id per package version is satisfied when ANY of them resolves,
    so only a group where none does is a finding.

    `acceptable` and `mustNotUse` are reported for review rather than failed.
    Neither moves a number: an unknown `acceptable` id simply never matches, and
    an unknown `mustNotUse` name is a veto that can never fire. A model that
    passes a raw column straight through without naming it in its text would
    also fail this, and blocking a run on that would be wrong.
    """
    if not text:
        return []
    out: list[str] = []
    dup_cases: dict[str, list[str]] = {}
    for case in cases:
        qid = case["qid"]
        exp = case.get("expectedEntities") or {}
        for e in exp.get("required") or []:
            if _id_malformed(e):
                out.append(f"{qid}: required entity {e!r} has no `kind:` "
                           f"prefix, so it can never match a returned id "
                           f"whatever the model holds. Fix: "
                           f"measure:<source>:<name>, or dimension:/view:")
            elif not _id_named(e, text) and _maybe_implicit(e, text):
                # A source over a table exposes every column of it without
                # naming one, so a grep cannot tell such a column from a typo.
                # Blocking on it stopped every improve edit on a set whose goldens
                # name one. The source is this model's, so it is a prompt.
                out.append(f"review {qid}: required entity {e} is not in the "
                           f"model text, and its source is: it may be a column "
                           f"the source exposes without declaring it. "
                           f"check_findable.py settles it")
            elif not _id_named(e, text):
                out.append(f"{qid}: required entity {e} does not appear in "
                           f"the model TEXT. Confirm with check_findable.py "
                           f"before deleting it: this is a grep and cannot see "
                           f"a column a source exposes implicitly. Measured, "
                           f"dimension:airports:own_type appears zero times in "
                           f"the .malloy and retrieves at relevance 1.0. If it "
                           f"is not retrievable either, it can only ever score "
                           f"as a retrieval miss; fix the id, or make it a "
                           f"requiredAnyOf group naming both packages' ids")
        for g in exp.get("requiredAnyOf") or []:
            if not (isinstance(g, list) and g) or any(_id_named(e, text) for e in g):
                continue
            implicit = [e for e in g if _maybe_implicit(e, text)]
            if implicit:
                # The same case as a `required` column above: a source exposes
                # it without naming it, so the grep cannot see it. A finding
                # here blocked an improve edit that never touched it.
                out.append(f"review {qid}: no id in requiredAnyOf group "
                           f"[{', '.join(g)}] is in the model text, and "
                           f"{', '.join(implicit)} may be a column its source "
                           f"exposes without declaring it. check_findable.py "
                           f"settles it")
            else:
                out.append(f"{qid}: no id in requiredAnyOf group "
                           f"[{', '.join(g)}] names anything in the model under "
                           f"test")
        required_ids = set(exp.get("required") or [])
        for e in exp.get("acceptable") or []:
            if e in required_ids:
                # `acceptable` marks ids that are not noise if returned. A
                # required id is already not noise, so listing it twice says
                # nothing about the case and hides whether `acceptable` was
                # authored at all or copied from `required`. Collected and
                # reported ONCE per set below: on the ecommerce set this fired
                # 103 times, once per entry, and buried the rubric prompts.
                dup_cases.setdefault(qid, []).append(e)
                continue
            if _id_malformed(e):
                out.append(f"review {qid}: acceptable entity {e!r} has no "
                           f"`kind:` prefix, so it never matches. Fix: "
                           f"measure:<source>:<name>")
            elif not _id_named(e, text):
                out.append(f"review {qid}: acceptable entity {e} names nothing "
                           f"in the model under test, so it never matches")
        for m in (case.get("golden") or {}).get("mustNotUse") or []:
            name = must_not_use_candidate(m)
            if name and not _named(name.rsplit(".", 1)[-1], text):
                out.append(f"review {qid}: mustNotUse {name!r} names nothing in "
                           f"the model under test, so the veto can never fire")
    if dup_cases:
        n = sum(len(v) for v in dup_cases.values())
        sample = ", ".join(list(dup_cases)[:4])
        out.append(f"review set: {len(dup_cases)} case(s) list an id in both "
                   f"required and acceptable ({n} entries; e.g. {sample}). A "
                   f"required id is never noise, so those acceptable entries say "
                   f"nothing. Drop them, or where the model offers more than one "
                   f"route, make the id a requiredAnyOf group")
    return out


# ---------------------------------------------------------------- driver

def where_only(item: str) -> str:
    """The part of a finding that names where it is (a question id, or a file
    and line), without what it says. A finding's text can quote a golden's
    value, a rubric's figure or a derivation's rows. What this script prints
    is read by the agent that edits the model, which must never see one
    (eval-loop's concepts.md, the blind rule), so without --show-values only
    the place is printed."""
    return item.split(": ", 1)[0][:80]


def names(qids: Iterable[str], held: set[str]) -> str:
    """The questions a line may name, then how many held-out ones there are (golden_routes.named)."""
    import golden_routes  # noqa: E402  (eval-loop's scripts are on the path)
    return golden_routes.named(qids, held)


def print_places(items: list[str], show_values: bool, indent: str = "  ",
                 held: Iterable[str] = ()) -> None:
    """Each item in full for a person (`show_values`); else each place once, and
    the ones that name a held-out question (`held`) as a count."""
    if show_values:
        for item in items:
            print(f"{indent}{item}")
        return
    held = set(held)
    places = list(dict.fromkeys(where_only(i) for i in items))
    sealed = {p for p in places if held & set(re.findall(r"[^\s,;:()'\"]+", p))}
    may = [p for p in places if p not in sealed]
    print(f"{indent}{names([*may[:40], *sealed], sealed)}{' ...' if len(may) > 40 else ''}")
    print(f"{indent}(what each says can quote a golden, so it is not printed here: "
          f"a person reads it with --show-values)")


def verify(set_dir: pathlib.Path, publisher: str, environment: str,
           *, qids: set[str] | None = None, model: pathlib.Path | None = None,
           refresh: bool = False, promote: bool = False,
           target_package: str | None = None,
           cases_file: str = "cases.jsonl",
           quiet: bool = False, attest: str | None = None,
           verbose: bool = False,
           definitions: pathlib.Path | None = None,
           verify_figures_flag: bool = False,
           figure_model: str = "sonnet",
           hosted: dict[str, Any] | None = None,
           truth_version: str | None = None,
           show_values: bool = False, minutes: float | None = None,
           confirm_model: str = "opus", max_usd: float = golden_rules.CONFIRM_USD,
           for_run: str | None = None, calls: int | None = None) -> dict[str, Any]:
    """Run every check. Returns a summary; `drifted` is the count that should
    stop a run.

    `target_package` names the package under test, for the isolation guard. It
    falls back to `set.json`'s `targetPackage`, which for a long time was the
    only way to supply it -- and that field is written by nothing and appears
    in no schema, so the guard was dead on every set. Callers that know the
    package pass it. `minutes`, `confirm_model`, `max_usd`, `calls` and
    `for_run` are for the confirming agents (confirm_golden.confirm). With
    `qids` and no `for_run`, a person named them: each is asked about again.
    """
    meta = json.loads((set_dir / "set.json").read_text()) if (set_dir / "set.json").exists() else {}
    a = argparse.Namespace(
        publisher=publisher, environment=environment,
        truth_package=meta.get("truthPackage"),
        truth_model=meta.get("truthModel", "truth.malloy"),
        rewrite=bool(meta.get("truthTableRewrite", False)),
        verify_figures=verify_figures_flag, figure_model=figure_model,
        set_dir=set_dir, hosted=hosted, truth_version=truth_version)
    # Only the value check needs a truth server. Without one it does not happen,
    # and `skipped` carries that all the way out to the exit code -- but every
    # audit below still runs. Returning here skipped four checks that need no
    # server at all, including the set-name lint, on precisely the set whose
    # names and rubrics nobody has verified either.
    skipped = None
    if not a.truth_package:
        skipped = "set.json names no truthPackage; nothing to re-derive against"
    elif not publisher and not hosted:
        # Same class as the line above: the value check did not happen, and
        # exit 3 says so. What it must never be is a guess at a port.
        skipped = ("no --publisher given, so no truth server to re-derive "
                   "against")

    path = set_dir / cases_file
    lines = path.read_text().splitlines()
    # The set's own file holds the held-out goldens sealed (ledger.seal_set):
    # read them back in, and seal again after a rewrite.
    sealed = ledger.sealed_keys(set_dir) if cases_file == "cases.jsonl" else {}
    cases = [ledger.unseal(json.loads(l), sealed) for l in lines if l.strip()]
    chosen = [c for c in cases if not qids or c["qid"] in qids]
    # A case with no golden (a judging set has one per build request or
    # remark) is still audited, but has no value to check or promote.
    keyed = [c for c in chosen if c.get("golden")]

    # A set where no golden holds a value has nothing for a truth server to
    # re-derive, so a missing one is not a check that did not happen. Left as a
    # skip, a criteria-only set exited 3 and its caller blocked with no
    # opt-out, over a check that does not apply to it -- and the repair offered
    # elsewhere ("name a truthPackage") is not open to a set that has no value
    # to re-derive.
    #
    # `server_absent` keeps the audits that really do need a server gated on
    # the server rather than on the exit code. `chosen and` because "no case
    # needs a value check" is vacuously true of an empty selection, and an
    # empty set is not a set that asks nothing -- it is a set with nothing in
    # it, which must not read as a pass.
    server_absent = bool(skipped)
    if a.verify_figures and server_absent and not quiet:
        print("  --verify-figures needs a truth server and set.json's "
              "truthPackage; quoted figures are only reported this run")
    if skipped and chosen and not any(needs_value_check(c) for c in chosen):
        skipped = None

    # The composition rule's second half. A truth server re-derives VALUES; a
    # definition ledger validates the DEFINITIONS a value rests on. When every
    # value-bearing case's tested definitions read `agrees` in the ledger and
    # are not stale against --model, the absent server is not a check that
    # failed to happen, and main() may exit 0 instead of 3. The value loop
    # below still does not run -- there is nothing to run it against -- so this
    # settles the exit code and the promotion basis, never a golden's value.
    # Imported here rather than at the top: verify_definitions imports from
    # this file, and the cycle is harmless once this module is fully loaded.
    ledger_validated, unvalidated = False, []
    if skipped and definitions:
        from verify_definitions import (case_basis, load_ledger,  # noqa: E402
                                        stale_ids)
        led = load_ledger(definitions)
        stale = stale_ids(led, model)
        for c in chosen:
            if not needs_value_check(c):
                continue
            basis = case_basis(c, led, stale)
            if basis not in ("independent", "definitions"):
                unvalidated.append(f"{c['qid']} ({basis})")
        ledger_validated = bool(led) and not unvalidated
        if not quiet:
            print(f"  definition ledger {definitions}: "
                  + ("every value-bearing case rests on validated definitions"
                     if ledger_validated else
                     f"{len(unvalidated)} case(s) rest on unvalidated definitions"))

    tally: dict[str, int] = {}
    findings: list[str] = []
    figure_receipts: list[dict[str, Any]] = []
    refreshed: list[str] = []
    promoted: list[str] = []
    attested: list[str] = []
    unverified: list[str] = []  # refreshed, so no longer verified
    promotion_notes: list[str] = []
    # Everything down to the value loop reads the cases, the golden artifacts and
    # the model text. No server is involved, so none of it is gated.
    for c in chosen:
        findings += rubric_number_findings(c, set_dir)
        # Without --verify-figures this only REPORTS that a figure cannot be
        # checked. With it, each one is queried and the query printed, so a
        # confirmation can be read rather than taken on trust.
        if a.verify_figures and a.publisher and a.truth_package:
            for rec in verify_figures(c, a):
                figure_receipts.append(rec)
                if rec.get("verdict") != "confirmed":
                    findings.append(
                        f"review {c['qid']}: the figure {rec['figure']} in its "
                        f"{rec['field']} is {rec.get('verdict', 'unchecked')} -- "
                        f"{rec.get('why') or rec.get('error') or 'no reason given'}")
        else:
            findings += criteria_figure_findings(c)
    findings += rubric_alternative_findings(chosen)
    findings += stale_rubric_claims(chosen, model_definitions(model))
    findings += unknown_name_findings(chosen, model_text(model))
    findings += question_drift_findings(chosen)

    if not server_absent and hosted:
        findings += hosted_isolation_findings(
            a.truth_package, target_package or meta.get("targetPackage"))
    elif not server_absent:
        findings += truth_isolation_findings(
            publisher, environment,
            target_package or meta.get("targetPackage"))
    if skipped and not quiet:
        print(f"  ! {skipped}; running only the checks that need no server")
    # Promoting a golden that holds NO value needs no truth server, so it runs
    # above the value-check loop rather than inside it. It used to sit in the
    # loop, which `skipped` empties, so a criteria-only set could be promoted by
    # no path -- and, since a set with no truthPackage now exits 3,
    # had no route to `verified` at all. Giving it a
    # truthPackage is not the escape either: a criteria-only set has no value to
    # put in one.
    value_free_reasons: list[str] = []
    no_rubric: list[str] = []  # qids only, so they print with no golden text
    refusals: dict[str, Refusal] = {}  # those a script did not settle
    if promote:
        for c in keyed:
            g = c["golden"]
            # A golden with no status at all is one nobody has verified: it
            # promotes as a provisional one does.
            if (g.get("kind") in ("unanswerable", "criteria")
                    and g.get("status") in ("provisional", None)):
                # Settled by its own text: there is no value to re-derive, and
                # the refusal (or the clauses) is the whole key. Left
                # provisional, the answer judge refused a verdict on exactly
                # the cases that measure refusal. The text has to be there:
                # with no rubric the judge has nothing to hold an answer to.
                if not golden_rules.rubric_text(g).strip():
                    no_rubric.append(c["qid"])
                    continue
                ran = ""
                if g["kind"] == "unanswerable":
                    ask, unasked = model_asker(set_dir, c.get("givens")) if server_absent else \
                        (raw_or_model(a, set_dir, c.get("givens")), "")
                    came = refusal_check(g, ask, unasked)
                    ran = came.ran
                    if came.why:
                        refusals[c["qid"]] = came
                        if cases_file != "cases.jsonl":   # no agent is asked about another file's goldens
                            promotion_notes.append(f"{c['qid']}: not promoted, {came.why}")
                            if came.unclear:
                                g.update(status="needs_review", needsReviewBecause=golden_rules.UNCHECKED)
                        continue
                had_status = g.get("status") is not None
                g["status"] = "verified"
                g["verifiedBy"] = golden_rules.VERIFIED_BY_CRITERIA
                promoted.append(c["qid"])
                value_free_reasons.append(
                    f"{c['qid']}: {g['kind']}, settled by its rubric (no value to re-derive)"
                    + ("" if had_status else "; it had no status, read as provisional")
                    + (f"; {ran}" if ran else ""))

    # `[] if skipped else chosen` rather than an `if` block: the guard belongs
    # next to the one call that needs it, and wrapping would reindent the
    # --refresh write for nothing.
    # Named only to a person who asked for the values.
    held = set() if show_values else {c["qid"] for c in chosen if ledger.is_held_out(c)}
    held_tally: dict[str, int] = {}
    decide_again: list[str] = []
    for c in [] if skipped else chosen:
        status, detail, rows = check_value(c, a)
        tally[status] = tally.get(status, 0) + 1
        if c["qid"] in held:
            held_tally[status] = held_tally.get(status, 0) + 1
        elif not quiet:
            # The detail can hold the golden's value beside what the truth
            # model returned: for a person only.
            print(f"  {status.upper():7s} {c['qid']:34s} {detail}" if show_values
                  else f"  {status.upper():7s} {c['qid']}")
        # A person's word is for the value the raw data gives this run. Any other golden with a value is
        # confirmed below, once what is written here is on disk.
        if promote and c.get("golden") and golden_rules.authority_of(c["golden"]) == "attested_value" \
                and golden_rules.status_of(c["golden"]) == "provisional" and needs_value_check(c):
            g = c["golden"]
            why = f"value check says {status}" if status != "ok" else golden_rules.verified_blocker(
                g, attestation=attest, definition_problems=definition_problems(g, meta.get("conventions")))
            if why:
                promotion_notes.append(f"{c['qid']}: not promoted, {why}")
            else:
                g["status"] = "verified"
                g["verifiedBy"] = golden_rules.VERIFIED_BY_ATTESTED + attest
                g["verification"] = {"attestation": attest, "attestedAt": datetime.date.today().isoformat()}
                promoted.append(c["qid"])
                attested.append(c["qid"])
        if status in ("changed", "changed_waiting"):
            findings.append(f"{'' if status == 'changed' else 'review '}{c['qid']}: {detail}")
            decide_again.append(f"{'a held-out question' if c['qid'] in held else c['qid']}: {detail}")
        if status == "diff":
            findings.append(f"{c['qid']}: {detail}")
            # `rows is not None` was the whole guard, and an empty result is
            # not None. A truth server that loaded nothing answers every query
            # with zero rows, so a refresh against it emptied every rows-kind
            # golden and raised IndexError on every scalar one -- destroying the
            # most expensive artifacts in a set, which no re-run can rebuild,
            # in the one command whose job is to repair them. A zero-row answer
            # is a failed measurement, not a new value.
            if refresh and not rows:
                findings.append(
                    f"{c['qid']}: refused to refresh from zero rows. The truth "
                    f"query returned nothing, which is a failed measurement "
                    f"rather than a new value -- check that the truth package "
                    f"loaded (a package serving nothing answers every query "
                    f"this way) before refreshing")
            elif refresh and value_from(c["golden"]) == "model":
                findings.append(f"{c['qid']}: not refreshed: the model gave its value, and the raw data gives another. "
                                f"A person says which is right")
            elif refresh and g_in_file(c):
                findings.append(
                    f"{c['qid']}: not refreshed: its rows live in "
                    f"{c['golden']['path']}, which --refresh does not rewrite. "
                    f"Replace that file with the fresh rows")
            elif refresh and rows is not None:
                g = c["golden"]
                if g.get("kind") == "rows":
                    keep = list((g.get("value") or [{}])[0].keys()) or None
                    g["value"] = [{k: r.get(k) for k in keep} if keep else r
                                  for r in rows[:len(g.get("value") or rows)]]
                else:
                    want = g.get("value") or {}
                    g["value"] = {**want, **{k: rows[0].get(k) for k in want
                                             if k not in ("currency", "round")
                                             and k in rows[0]}}
                # One query gave the new value, and nothing has checked it: what verified the old value does
                # not verify this one. --promote does.
                if golden_rules.status_of(g) in golden_rules.SCORED:
                    g["status"] = "provisional"
                    g.pop("verifiedBy", None)
                    unverified.append(c["qid"])
                c["goldenRevision"] = int(c.get("goldenRevision") or 1) + 1
                refreshed.append(c["qid"])

    if held_tally and not quiet:
        print("  held out: " + ", ".join(f"{k} {v}" for k, v in sorted(held_tally.items())))
    rewritten = set(refreshed) | set(promoted) | {c["qid"] for c in keyed if c["qid"] in refusals
                                                  and golden_rules.status_of(c["golden"]) == "needs_review"}
    if rewritten:
        by_qid = {c["qid"]: c for c in cases}
        out = []
        for l in lines:
            if not l.strip():
                continue
            q = json.loads(l)["qid"]
            out.append(json.dumps(by_qid[q]) if q in rewritten else l)
        path.write_text("\n".join(out) + "\n")
    if cases_file == "cases.jsonl":
        ledger.seal_set(set_dir)  # a new record in gold/ for a held-out golden moves too
    confirmed: dict[str, dict[str, Any]] = {}
    confirm_said: list[str] = []
    if promote and skipped:
        promotion_notes += [f"{c['qid']}: not promoted, its authority is an attested value, which waits for a run with "
                            f"a truth server and --attest" for c in keyed if needs_value_check(c)
                            and golden_rules.status_of(c["golden"]) == "provisional"
                            and golden_rules.authority_of(c["golden"]) == "attested_value"]
    if promote and cases_file == "cases.jsonl":
        import confirm_golden  # noqa: E402  (eval-loop's scripts are on the path; it imports this file)
        import golden_routes  # noqa: E402
        again = bool(qids) and for_run is None
        waiting = confirm_golden.awaiting({c["qid"]: c for c in keyed}, again=again)
        if again and waiting and not quiet:
            print(f"\n  {len(waiting)} named golden(s) asked about again, even where a verdict is kept: a paid call each, "
                  f"up to ${max_usd:.2f}", flush=True)
        try:
            confirmed = confirm_golden.confirm(set_dir, qids=waiting, minutes=minutes,
                                               raw=None if server_absent else a, model=confirm_model,
                                               max_usd=max_usd, calls=calls, again=again, by=for_run) if waiting else {}
            left = "not asked yet: the time or the calls this pass may take were used up. Run --promote again"
        except SystemExit as exc:
            left = str(exc).removeprefix("Refused: ")
            golden_routes.rewrite_cases(set_dir, {   # no agent can look at these
                q: {**c["golden"], "status": "needs_review", "needsReviewBecause": golden_rules.UNCHECKED}
                for c in keyed if (q := c["qid"]) in refusals and refusals[q].unclear}, revised=False)
        for q in waiting:
            came = confirmed.get(q)
            if q in no_rubric:
                continue   # said below
            if came is None:
                promotion_notes.append(f"{q}: not promoted, "
                                       + (f"{refusals[q].why}: " if q in refusals and refusals[q].unclear else "")
                                       + (refusals[q].why if q in refusals and not refusals[q].unclear else left))
            elif came["outcome"] == "verified":
                promoted.append(q)
            else:
                what = came["outcome"]
                promotion_notes.append(f"{q}: not promoted, {what}: "
                                       + str(came.get("why") or came.get("missing") or came.get("error")
                                             or golden_rules.CONFIRM_OUTCOMES[what]))
        # It wrote each golden's status itself.
        on_disk = {c["qid"]: c for c in ledger.read_cases(set_dir)} if confirmed else {}
        for c in keyed:
            c["golden"] = (on_disk.get(c["qid"]) or c)["golden"]
        confirm_said = confirm_golden.outcome_lines(confirmed, held) if confirmed else []
    if refreshed and not quiet:
        print(f"\n  refreshed {len(refreshed)} golden(s): {names(refreshed, held)} "
              f"-- goldenRevision bumped; bump set.json datasetVersion and note "
              f"that runs before it are not comparable"
              + (f". {len(unverified)} of them now read provisional and are not scored: one query gave the new "
                 f"value. Run --promote to check each" if unverified else ""))
    on_model = [c["qid"] for c in chosen if c["qid"] in promoted and golden_rules.rests_on_model_alone(c["golden"])]
    if promoted and not quiet:
        # No goldenRevision bump: the VALUE did not move, so scores taken
        # against it are still comparable. Only its standing changed.
        print(f"\n  promoted {len(promoted)} golden(s) to verified: "
              f"{names(promoted, held)} -- value unchanged, so goldenRevision is "
              f"not bumped and earlier scores stay comparable"
              + (f"\n  {len(attested)} of those because a person attested the value; "
                 f"the record says so on each" if attested else "")
              + (f"\n  {len(on_model)} of those rest on the model alone: no raw data check was made, "
                 f"and the record says so on each" if on_model else "")
              + "".join(f"\n    {r}" for r in value_free_reasons if r.split(": ")[0] not in held))
    if no_rubric and not quiet:
        print(f"\n  {len(no_rubric)} unanswerable or criteria key(s) not promoted, because they have "
              f"no golden.rubric: {names(no_rubric, held)}. Fix: write each one's rubric (what a "
              f"passing answer says), then --promote again")
    if confirm_said and not quiet:
        print("\n  what the confirming agents found:")
        for line in confirm_said:
            print(f"    {line}")
    if promotion_notes and not quiet:
        print(f"\n  {len(promotion_notes)} golden(s) not promoted:")
        print_places(promotion_notes, show_values, indent="    ", held=held)
        # A person says whether the model or the raw data is wrong. A workflow reads this output, so the queries
        # themselves are printed only by the command it names, or with --show-values.
        import golden_routes  # noqa: E402  (eval-loop's scripts are on the path)
        apart = golden_routes.disagreements(set_dir, [where_only(n) for n in promotion_notes], show_values)
        for line in (apart if show_values else apart and [
                f"the raw data and the model disagree for some of these. To show a person both queries and what shape each "
                f"gave, and ask which is wrong: golden_routes.py disagreements --set {set_dir}"]):
            print(f"    {line}")

    # The receipt is the deliverable. A verdict with no query behind it swaps
    # an unchecked figure for an asserted one, and the mistake this exists to
    # catch -- counting per customer NAME rather than per customer -- is plain
    # in the query and invisible in the verdict.
    if figure_receipts and not quiet:
        print(f"\n  {len(figure_receipts)} quoted figure(s) checked against the "
              f"truth package:")
        for r in figure_receipts:
            mark = {"confirmed": "ok", "contradicted": "WRONG"}.get(
                r.get("verdict"), "?")
            if not show_values:
                print(f"    [{mark}] {'a held-out question' if r['qid'] in held else r['qid']} {r['field']}")
                continue
            print(f"    [{mark}] {r['qid']} {r['field']}: {r['figure']}"
                  f" -- computed {r.get('computed')!r}")
            if r.get("query"):
                print(f"           query: {' '.join(str(r['query']).split())[:160]}")
            if r.get("why"):
                print(f"           {r['why']}")

    drifted = sum(tally.get(k, 0) for k in ("diff", "error", "changed"))
    if decide_again and not quiet:
        print("\n  " + "\n  ".join(decide_again))
    if not quiet:
        print("\n" + ("  ".join(f"{k}={v}" for k, v in sorted(tally.items()))
                      or "no golden re-derived"))
        other = [f for f in findings if not any(f.startswith(x + ": ") and
                 (" golden " in f or "query returned" in f) for x in (c["qid"] for c in chosen))]
        hard = [f for f in other if not f.startswith("review ")]
        soft = [f for f in other if f.startswith("review ")]
        if hard:
            print(f"\n{len(hard)} finding(s) besides value drift:")
            print_places(hard, show_values, held=held)
        figs = [f for f in soft if "rubric asserts" in f]
        rest = [f for f in soft if "rubric asserts" not in f]
        for group, head in ((figs, "rubric figure(s) to review (not failures; a "
                                   "prompt to read each rubric against its rows)"),
                            (rest, "other review item(s) (not failures)")):
            if not group:
                continue
            shown = group if verbose else group[:5]
            print(f"\n{len(group)} {head}:")
            print_places([f[len('review '):] for f in shown], show_values, held=held)
            if len(group) > len(shown):
                print(f"  ... and {len(group) - len(shown)} more (--verbose prints all)")
    # ONE shape, both paths. Two shapes is what produced the bug: a caller had
    # to branch on `skipped` before it could safely read `tally`, and that
    # branch is where the findings were dropped. `skipped` stays a truthy
    # string so both existing predicates still read; `tally` is {} rather than
    # {"skipped": N}, because check_value already returns a per-case status
    # spelled "skipped" and one word may not mean two things in one dict.
    return {"skipped": skipped, "ledgerValidated": ledger_validated,
            "unvalidated": unvalidated, "tally": tally, "drifted": drifted,
            "findings": findings, "refreshed": refreshed,
            "promoted": promoted, "attested": attested, "onModelAlone": on_model,
            # Each golden a --promote tried and did not promote, and why in a word (CONFIRM_OUTCOMES), or its status.
            "heldBack": {q: (confirmed.get(q) or {}).get("outcome") or golden_rules.status_of(c["golden"])
                         for c in keyed if (q := c["qid"]) not in promoted and (
                             q in {where_only(n) for n in promotion_notes}
                             or golden_rules.status_of(c["golden"]) == "provisional")} if promote else {},
            "goldens": len(keyed), "heldOut": {c["qid"] for c in chosen if ledger.is_held_out(c)},
            "confirmed": confirmed, "promotionNotes": promotion_notes,
            "figureReceipts": figure_receipts}


# "The check you asked for did not happen." Two ways in: an unanticipated
# exception (bottom of this file), and a set with no truthPackage to re-derive
# against. Never 1 -- see EXIT CODES.
CANNOT_RUN = 3


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    # No built-in port. A fixed default once named the ANSWERER's server, so
    # the wrong one self-certified goldens. The only fallback is a [truth]
    # section in the set's eval.toml, which is the server `serve.py --role
    # truth` started. With neither, the value check is skipped the same way a
    # set with no truthPackage is -- exit 3, "did not happen" -- rather than
    # querying a port nobody chose.
    ap.add_argument("--publisher", default=None,
                    help="the Publisher serving the TRUTH package, and ONLY "
                         "that package. Default: the [truth] server in the "
                         "set's eval.toml. With neither, only the checks that "
                         "need no server run, and the value check reports as "
                         "not run")
    ap.add_argument("--environment", default=None,
                    help="the environment on the TRUTH server. Default: "
                         "[truth] environment in eval.toml")
    ap.add_argument("--truth-mcp-url", default=None,
                    help="re-derive against a truth package published on a "
                         "hosted platform, through this MCP URL, instead of a "
                         "local --publisher. Needs --truth-organization and "
                         "--environment, and an OAuth login under "
                         "--hosted-mcp-server")
    ap.add_argument("--hosted-mcp-server", default="hosted",
                    help="with --truth-mcp-url: the MCP server name you "
                         "authenticated under (also the OAuth cache key)")
    ap.add_argument("--truth-organization", default=None,
                    help="with --truth-mcp-url: the organization publishing "
                         "the truth package")
    ap.add_argument("--truth-version", default=None,
                    help="the published version of the truth package to read. "
                         "Default: [truth] version in eval.toml, else latest")
    ap.add_argument("--qid", action="append",
                    help="verify only these cases. With --promote it asks for a second opinion: an agent is asked about "
                         "each one again (a paid call), even when a verdict on it is kept or already set its status")
    ap.add_argument("--cases", default="cases.jsonl",
                    help="case file to verify, relative to the set dir")
    ap.add_argument("--model", type=pathlib.Path, default=None,
                    help="the model under test (file or package dir), for the "
                         "stale-rubric and entity-id audits. Not defaulted: the "
                         "entity audit greps the model text, and a column a "
                         "source exposes implicitly reads as missing")
    ap.add_argument("--refresh", action="store_true",
                    help="rewrite each drifted golden's value from the fresh rows "
                         "and bump its goldenRevision. For drift, not for a wrong "
                         "canonical query -- read the diff first")
    ap.add_argument("--promote", action="store_true",
                    help="mark `provisional` goldens `verified`. PAID: an agent that "
                         "did not write a golden confirms each one that holds a value "
                         "(about $0.20 each). Without it an imported set is never "
                         "scored. Prints why each unpromoted golden was left alone")
    ap.add_argument("--confirm-model", default="opus", help="with --promote: the confirming agent's model")
    ap.add_argument("--max-usd-each", type=float, default=golden_rules.CONFIRM_USD,
                    help="with --promote: the most confirming one golden may cost, all its tries together. The CLI "
                         "stops after the turn that passes it")
    ap.add_argument("--minutes", type=float, default=None,
                    help="with --promote: start no agent call after this many minutes (the first few always "
                         "start). Run it again for the rest")
    ap.add_argument("--max-calls", type=int, default=None, help="with --promote: start no more agent calls than this")
    ap.add_argument("--for-run", default=None, metavar="ID",
                    help="with --promote: the workflow run R makes this pass for. Each golden is then asked about once by "
                         "that run, and --qid only chooses which: a kept verdict is used where it still answers")
    ap.add_argument("--verify-figures", action="store_true",
                    help="query every figure a criteria golden quotes and print "
                         "the query behind each verdict. Needs --publisher and "
                         "a truthPackage. Costs one agent call per figure, and "
                         "one retry when a call returns nothing. Without it "
                         "those figures are only "
                         "REPORTED as uncheckable, which is what let a note "
                         "quoting three customers summed by name reach a judge")
    ap.add_argument("--figure-model", default="sonnet",
                    help="the model that checks a quoted figure")
    ap.add_argument("--attest", default=None, metavar="TEXT",
                    help="with --promote: vouch for the goldens whose authority is "
                         "an attested value. TEXT names who checked, when, and "
                         "how; it is written on the golden, so a reader sees a "
                         "person stood behind it")
    ap.add_argument("--verbose", action="store_true",
                    help="print every rubric-figure review item, not the first five")
    ap.add_argument("--show-values", action="store_true",
                    help="for a person: print each finding in full, with the golden "
                         "values, rows and rubric figures it quotes. Without it only "
                         "statuses, counts and question ids are printed, because an "
                         "agent that edits the model reads this output and must never "
                         "see a golden")
    ap.add_argument("--target-package",
                    help="the package under test, for the isolation guard. "
                         "Default: [model] package in eval.toml, then set.json's "
                         "`targetPackage`")
    ap.add_argument("--definitions", type=pathlib.Path, default=None,
                    help="a definition ledger (verify_definitions.py). With no "
                         "truth server, a set whose every value-bearing case "
                         "rests on validated definitions exits 0 instead of 3")
    args = ap.parse_args(argv)
    # Before the config fallback: a [truth] section fills args.publisher, and
    # checking after it refused --truth-mcp-url on every set that has one.
    if args.truth_mcp_url and args.publisher:
        ap.error("--truth-mcp-url and --publisher name two truth servers; "
                 "pass one")
    # A config that cannot be read means nothing was checked: 3, never 1,
    # which says a golden drifted.
    try:
        cfg = config.load(args.set_dir)
        if not args.truth_mcp_url:
            args.publisher = args.publisher or cfg.truth_publisher()
        args.target_package = args.target_package or cfg.get("model", "package")
        if args.publisher:
            args.environment = cfg.need(args.environment, "truth",
                                        "environment", "--environment")
            # The pinned version of the truth package, from [truth] version.
            args.truth_version = args.truth_version or cfg.get("truth", "version")
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return CANNOT_RUN
    hosted = None
    if args.truth_mcp_url:
        if not (args.truth_organization and args.environment):
            ap.error("--truth-mcp-url needs --truth-organization and "
                     "--environment (where the truth package is published)")
        hosted = {"mcp_url": args.truth_mcp_url,
                  "server": args.hosted_mcp_server,
                  "organization": args.truth_organization,
                  "environment": args.environment,
                  # Outside the set: the set directory is in git, and the
                  # transport writes its MCP config where it runs.
                  "workdir": pathlib.Path(tempfile.mkdtemp(prefix="truth-"))}
    if args.attest is not None and (not args.promote or not args.attest.strip()):
        ap.error("--attest needs --promote and non-empty text naming who "
                 "checked, when, and how")

    r = verify(args.set_dir, args.publisher, args.environment,
               qids=set(args.qid) if args.qid else None, model=args.model,
               refresh=args.refresh, promote=args.promote,
               target_package=args.target_package, cases_file=args.cases,
               attest=args.attest, verbose=args.verbose,
               definitions=args.definitions,
               verify_figures_flag=args.verify_figures,
               figure_model=args.figure_model, hosted=hosted,
               truth_version=args.truth_version, show_values=args.show_values,
               minutes=args.minutes, confirm_model=args.confirm_model, max_usd=args.max_usd_each,
               for_run=args.for_run, calls=args.max_calls)
    if r.get("skipped"):
        print(f"\n{r['skipped']}")
    # Drift and findings both fail: a golden that cannot be re-derived is a
    # broken set, and a rubric quoting a number its rows do not hold fails the
    # same way -- as wrong verdicts, silently.
    hard = [f for f in r["findings"] if not f.startswith("review ")]
    # A finding outranks a skip. 3 tells the caller there is nothing here to
    # read; once an audit HAS found something that is false, and a caller
    # obeying the contract would throw away the one fact this run produced.
    if r["drifted"] or hard:
        return 1
    if args.promote and r["heldBack"]:
        # One golden it tried and did not promote is enough: 0 read as "done", and nobody looked at that golden.
        kinds: dict[str, list[str]] = {}
        for q, kind in r["heldBack"].items():
            kinds.setdefault(kind, []).append(q)
        print(f"\n--promote promoted {len(r['promoted'])} golden(s) and held back {len(r['heldBack'])}: "
              + "; ".join(f"{kind}: {names(qs, r['heldOut'])}" for kind, qs in sorted(kinds.items()))
              + ("" if r["promoted"] else ". The set is still unscorable")
              + ". The lines above say what each one needs.", file=sys.stderr)
        return CANNOT_RUN
    if r.get("skipped") and args.promote and r["goldens"]:
        # What was asked is done: no golden here waits for a truth server.
        print(f"{len(r['promoted'])} golden(s) promoted with no truth server: "
              + ("none waited for it" if not r["promoted"] else
                 f"{len(r['onModelAlone'])} rest on the published model alone, with no raw data check" if r["onModelAlone"]
                 else "none of them holds a value to check on raw data")
              + ". Goldens verified before were not derived again.", file=sys.stderr)
        return 0
    if r.get("skipped"):
        if r.get("ledgerValidated"):
            print("No truth server, and none needed here: every value-bearing "
                  "golden rests on definitions the ledger validates. Values were "
                  "not re-derived; the definitions they rest on were.",
                  file=sys.stderr)
            return 0
        if args.definitions:
            print("The definition ledger does not validate every case: "
                  + "; ".join(r.get("unvalidated") or ["the ledger has no rows"])
                  + ". Author or re-run controls for those definitions, or name "
                    "a truthPackage in set.json.", file=sys.stderr)
            return CANNOT_RUN
        print("The audits above ran without a truth server. No golden was "
              "re-derived, so this says NOTHING about whether the goldens still "
              "hold; do not read it as a pass. Name a truthPackage in set.json "
              "(init_truth_package.py scaffolds one), or validate the "
              "definitions and pass --definitions.", file=sys.stderr)
        return CANNOT_RUN
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        print("\nverify_goldens could not run, so this says NOTHING about the "
              "goldens. Fix the error above and re-run; do not read it as a "
              "pass or as a drifted golden.", file=sys.stderr)
        sys.exit(CANNOT_RUN)
