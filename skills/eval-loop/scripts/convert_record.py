#!/usr/bin/env python3
"""Convert a record written by an older eval-loop into the go-forward shape. Stdlib only.

  python3 convert_record.py [ROWS] [--into STORE] [--set SET] [--runs DIR] [--workdir DIR] [--dry-run]

ROWS is a record folder: every `<table>/<order>__<batch>.csv` (the old local
store) and every `opt_<table>__<batch>.csv` (R's out folder) under it is read,
converted and written back with the columns record.SCHEMA names today. Then
the rows go into the Parquet store the history model reads (into_store): one
typed file per table, `<STORE>/<table>.parquet`, holding the rows the old
model read (store_sql says how it chose them). The old store becomes a
Parquet store in place, and its CSV folders are deleted; R's out folder is
left as it is (R reads its batches), and goes into a store only when --into
names one. This is the only code that understands the old shapes; nothing
else reads them. Run it once per folder. A folder already in the go-forward
shape is refused, and a second run finds nothing to change, so it is safe to
run twice.

A hosted record loaded as a table per batch (`opt_<table>__<batch>`) or as
keyed tables of text (`opt.<table>`) is converted the same way, from its
tables exported as CSV into one folder: each batch table as
`opt_<table>__<batch>.csv`, each keyed table as `opt_<table>__zz_keyed.csv`
(read last, as the old model read it). Convert that folder --into a store,
then load each `<table>.parquet` once into its keyed table with the
host's keyed loader, replacing what the table held.

`--set` also rewrites the set's stamps (each case's caseSha and goldenSha, in
cases.jsonl and held-out/cases.jsonl) when a stored row's content hash changed,
the set's set.json truth package name, and its attempts.jsonl outcome words.
`--runs` converts each run folder under it (findings out of events.jsonl, old
event shapes, Diagnose's run.json fields, the judge check report).
`--workdir` converts its routines/*.json outcome words.

FRESH SEARCH READINGS FOR AN OLD RECORD

A search check stored before the one search measure sent one merged request
a question, so a plain conversion can only read it as that: one try of one
call, marked `converted`, with no second search and no listing. To give an
old record what a check made today holds, serve each model version the
record measured, in turn, and for each:

  python3 golden_routes.py rerun --set SET --publisher URL      # today's routes for the served version
  python3 golden_routes.py answers --set SET --publisher URL --run RUN   # each run measured on it
  python3 convert_record.py --gather FRESH --set SET --run BASE_RUN_A --run BASE_RUN_B \
      --publisher URL --mcp URL --environment ENV --package PACKAGE

`--gather` sends every call the answerers of the base check's runs made, as
a search check does, and keeps the set's routes for that version. All of it
is free. Then convert an unconverted copy of the record once:

  python3 convert_record.py ROWS --into STORE --fresh FRESH

Each old search check of a model version FRESH holds is scored from the
fresh sends, and each stored Routes value of that version takes today's
routes, under the ids they had. A version FRESH does not hold is converted
as before. Decisions keep what the rule of their day decided. Add --runs
DIR, a COPY of the folder of the record's run folders (it is converted in
place), when they are at hand: an answer's transcript says which package
guide it fetched, and a field no search returned that the guide named is
then said as that.

WHAT IT CONVERTS, AND HOW IT READS WHAT AN OLD ROW CANNOT SAY

One writer for every decision. A decision row written before every decision
had one writer (boxes/store.Store.write_decision) gets that writer's shape
(one_writer_shape): the rule's own name, its version, the rule's words in
`detail`, the items lost, and an id on every row. A row R decide wrote is made
again from the keep rule's reading R kept beside its rows, when that file is
there and agrees with the row; otherwise it says its conditions are not known.

Decisions. decision.result rejected, inconclusive and more_runs become dropped,
undecided and undecided, with a new `reason`: the first failed rule in the
keep rule's order (decision.failed_rules held them sorted by name, so the
order is the rule table's, not the row's), `more_runs`, or "" for an old
undecided row, which never said why. Old rule names (no_regression,
targets_fixed) stay as written: they name rules the keep rule no longer has.

Candidate events. confirmed becomes kept; slower becomes dropped (reason
slower); answers_changed becomes dropped (reason rows_changed: the old event
covered a changed row, a failed query and, before 2026-12-11, an unchecked
answer, and cannot say which, so it is read the way the old app read it);
rejected becomes dropped with its first reason (the old row held several,
comma-joined; "other" when none); inconclusive becomes undecided with its
reason; key_read becomes undecided with reason golden_read, and the prose it held
(which agent read which file) is not kept: it is in the candidate's notes.

Candidates and overrides. An old candidate never stated its kind of edit:
`edit_kind` and `attested_source` stay empty, and the run's overfit note
reads it as a kind not stated. Its `overfit`, `overfit_siblings` and
`overfit_why` stay empty too: `R end` printed the note of an old run and
never stored it. So does `routes_written`: which routes the golden agent
wrote again for an old edit was kept only in R's state. An old override said pass or fail: its
`try_outcome` is right or wrong, with no tag (it never said by which route,
or how it was wrong).

Answers. A verdict `wrong` or `refused_wrongly` becomes no_match. A
`near_match` becomes no_match too, its try outcome wrong with the tag "just
outside the tolerance" unless its stored reason names another way it was
wrong (near_match_tag); a verdict row's status `near` becomes `fail`, or
`unsure` for a needs_human. outcome is read again from the verdict (a
needs_human row stored as `near` becomes unsure); not_counted stays. Every
converted answer gets its try outcome (score_rules.try_outcome, with no
route: an old row never held what its query read). `counts` is false only for not_counted.
`retrieval_recall_exact` cannot be recovered and stays empty. A row with no
retrieval state gets the one the old history model read from its two entity
lists: every listed entity needed, so two alternative routes read as short
when only one came back, as they always did.

Answers as values. The answer and retrieval_need tables are gone: an answer
run R recorded is its Measurement and Scorecard. Each run's answer rows,
read as above, become a Measurement (each answer's result as its item), a
Scorer and a Scorecard (a verdict per answer, with what search delivered and
each need from retrieval_need), written beside the run's batch, and the
run's measurement row names the Measurement. The old files are deleted. An
old row never held the question, the judge's own word on the golden (read
back from whether the answer counts and was doubted), or the judge's cost
apart from the answerer's (the row held their sum, kept on the item).

Replays as values. The timing and timing_call tables are gone: a replay R
recorded is its Measurement. Each replay's timing rows become its items (the
query's replay row, as Measure records it) with its timing_call rows as each
row's call log, written beside the run's batch, and the run's measurement row
names the Measurement. An old row never held the rows a query returned, the
rest of its path report, or the base replay it was compared with, so a
converted replay has no Scorecard of its own.

Replay facts as columns. A replay item's facts (its typical, slowest and
fastest time, what answered it, its rows' hash, its error on one line, ...)
are filled as columns of the item (measure_replay.item_summary), and its calls
as replay_call rows (measure_replay.call_rows), both from its event_json.

Decisions' questions as rows. An answer decision's reading of each question
(its questions_json) becomes a decision_item row (record.decision_items),
with how the question changed over the tries its Comparison item pooled.

Simulations. An option or domain_result row with no simulated_at takes the
start of the replay it was simulated against, else its workflow run's start:
an old row never recorded when the simulation ran, and the replay's start at
least tells two simulations of one run apart.

Latency confirms as values. Each confirm replay R recorded before its
Comparison was stored gets one (confirm_values): its rows and its base's
measured, scored and compared from the stored rows (chain.rows_comparison),
naming no Scorecard, each query's move by the default band and floor. Its
base is the one the history model chose then: the package replayed beside
it, else the newest replay of its workflow run no other candidate measured,
else the candidate's baseline. Its Decision is the outcome recorded then
(the candidate's first outcome event after the confirm started), not
decided again.

Checks as values. The check_run, check_split and flip tables are gone, and
a check row is the stored Check: each old check row, with its runs and its
splits, becomes one (check_values), its verdict in the Check's own words
(valid, invalid, unverified) and its failed tests as its reasons. An old check
never named the Scorecards it compared, so it names no Comparison. Each flip
row becomes the flip classifier's Finding about that pair (code `flip`, its
owner from its cause), naming no Scorecard.

Keys and cases. golden_json's needsReviewBecause and verifiedBy, and a case's
family, patterns and tags in extra_json, move to their columns. A golden with
no status is provisional. Each case and golden row's content hash is
computed again, and every row that names it (set_member, answer, review) is
pointed at the new hash. Question ids are not changed: a qid is named in run
folders, notes and commits this script does not own.

What the history model used to work out in SQL, now stored where it is
decided. A search verdict's `found` (score_rules.SEARCH_FOUND); a workload item's
`split` and `working` (search_loop.is_working); a search check's item summary
(measure_search.item_summary: the searches sent and the first fields that came
back); each item a Finding names as a `finding_item` row; an answer verdict's
search group (score_rules.answer_search_group), and a person's override's
group with their outcome; and each search decision's standing of the search
loop (search_loop.bar): for a change kept at search, its loop's base is the
newest base search check of its workflow run before it, read as R measure
--search reads it. A check's runs and splits per try, which it held only as
JSON, as check_try_run and check_try_split rows; a flip's item (its check,
runs, verdicts, split and dimension) on its finding_item row; and an answer's
facts, as columns of its verdict (score_answer.verdict_columns) and of its
item (measure_answer.item_summary).

Findings, simulations. issue codes renamed since (COVERAGE, NO-DISAMBIG,
CONVENTION, PERSIST-NOT-BUILT, PERSIST-REFUSED) take their new names; a code
no list knows is OTHER. An issue row gets its kind from its component, its
subject from its run's events when the run folder is under --runs (else
empty), status `open` (the old reader read every stored finding as open),
and its issue_key again. An owner outside Diagnose's list is empty. The
simulation's why_not
columns are renamed, and option_query.missed_code is read off the reason's
prefix; an old reason with no prefix has no code.

What a run pinned when it began. An old workflow row never said who signed
off (`signoff_by`, `signoff_turned_on_by` stay empty), and an old record holds
no `golden_pin` row: each golden's hash as the run began was kept only in R's
state. Neither is made here from the set as it is now, which would hide a
golden changed during the run. A resume of a converted run says its first
pin is unknown, and reads its sign-off setting as the strictest (record.py
restore_pins).

What a resume reads of a candidate. An old decision that asked for reruns
never stored the round it asked for (`rerun_plan_json` stays empty): a
resume of a round half done asks R decide for the round again. An old record
holds no `run_copy` row either: a resume reads the copies judged again from
their run folders, where they are on this machine.
An old workflow row has no `start_tree`, and an old candidate row no
`base_commit`, `base_tree` or `tree`: the git trees were kept in R's state
alone, so a resume of a converted latency run cannot tell which model it
keeps, and its kept-model guard says nothing.
An old record holds no `spend` row and no budget: what a judge check, the
golden agent's routes or an agent call cost was kept in R's state alone, so a
resume of a converted run counts only what its run folders hold.

Other columns. A measurement with no status is complete, as the old reader
read it; one box.py made, named by its id, gets that id as its measurement_id. A decision question or pooled Comparison item with no fail counts
gets every try that did not pass as a fail: old rows cannot tell a near
match from a fail, so they are read as the old app read them. retrieval_need.scorecard_id is dropped. A step with no
`command` gets the one the old reader guessed (the step before it has the
same task). A search hit with no `matched` is matched unless its
target_index is 0. A simulation Scorecard that named its Candidate in key_id
names it in candidate_id.

Golden, not key. Columns keys_version, key_sha and key_id are goldens_version,
golden_sha and golden_id, and a replay Scorecard's keys_from is goldens_from;
the reason codes key_read and doubted_key, the step
reasons key_audit_skipped and key_audit_failed and the gate leaked_key say
golden; the codes BAD-REFERENCE and AMBIGUOUS-REFERENCE are BAD-GOLDEN and
AMBIGUOUS-GOLDEN. In a run folder a score event's gold_status, gold_note and
gold_status_unknown are judge_doubt, judge_doubt_note and judge_doubt_unknown,
its key_status is golden_status, and run.json's doubtedGoldens say judge_doubt. A pooled Comparison whose scorecard ids were
comma-joined gets them as JSON lists, its first id kept in the single
column. A simulation Candidate whose tables were in its model_edit diff gets
them in tables_json. A set_meta set.json naming the old per-target history
package `<target>-opt` names `optimization`, and its truthModel
`truth/<file>` becomes `truth/<target>/<file>`.

Judge replies. An answer verdict stores the judge's replies it was read
from (`replies`, first vote first). An older verdict gets them from the run
folder its Measurement read (the item's artifacts, else `--runs`/<run>), and
none when the folder is gone; a verdict made here from old answer rows gets
them the same way.

Run folders. issue and issue_status events leave events.jsonl for
findings.jsonl (renamed codes as above); run.json's diagnoserModel,
diagnoserManifest and diagnoseCostUsd become one `diagnoser` event there. The
event kind `gate` becomes acceptance_check; contaminated "true"/"false" become
booleans. judge_check.json's `stable` becomes `mixed`.

Exit 0 converted, 1 refused (already converted, or nothing to convert).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import pathlib
import re
import shutil
import sys
import types
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import record  # noqa: E402
import set_store  # noqa: E402
from boxes import (decide_rules, diagnose_rules, golden_rules, loop_rules, measure_search, score_rules,  # noqa: E402
                   search_loop)

csv.field_size_limit(sys.maxsize)

# The keep rule's order (reference/keep-rule.md): the first failed rule is the reason.
RULE_ORDER = ("twice", "one_change", "both_splits", "rows_held", "targets_tried", "regressions",
              "score_rises", "no_held_out_question_broke", "no_regression", "targets_fixed")
DECISION_RESULT = {"rejected": "dropped", "inconclusive": "undecided", "more_runs": "undecided"}
EVENT = {"confirmed": ("kept", None), "slower": ("dropped", "slower"),
         "answers_changed": ("dropped", "rows_changed"), "key_read": ("undecided", "golden_read")}
# Reason codes, gates and step reasons that named the golden a golden.
OLD_REASONS = {"key_read": "golden_read", "doubted_key": "doubted_golden", "key_audit_skipped": "golden_audit_skipped",
               "key_audit_failed": "golden_audit_failed", "holdout_held": "no_held_out_question_broke",
               # The search keep rule before version 3 (boxes/decide.py): both said a question was worse off.
               "no_found_item_lost": "no_question_got_worse", "exact_recall_holds": "no_question_got_worse",
               # Until 2026-12-15 the search rule's conditions said a question moved up or down a "ladder".
               "no_question_moved_down": "no_question_got_worse", "a_question_moved_up": "a_question_got_better"}
OLD_GATES = {"leaked_key": "leaked_golden"}
# A search finding's cause before the causes were one list (diagnose_rules.SEARCH_CAUSES). An old check
# held no trace, so "not returned" is what the list calls no_trace.
OLD_SEARCH_CAUSES = {"not returned": "no_trace", "never asked": "never_asked",
                     "only under a sibling source": "sibling_won",
                     "only on a copy that gives another answer": "copy_gives_another_answer"}
OLD_VERDICTS = {"wrong": "no_match", "refused_wrongly": "no_match", "near_match": "no_match"}
# "Near match" is no outcome now (score_rules.TRY_OUTCOMES): close is wrong. An
# old near match becomes wrong with the tag "just outside the tolerance",
# unless its stored reason names another way it was wrong, by these words
# (the first that matches, in this order). Only an old row is read this way:
# a new judge names the tag itself.
NEAR_MATCH_TAG_WORDS = (
    ("another_population", ("population", "filter", "cancelled", "returned", "status", "only rows",
                            "excluded", "included")),
    ("another_definition", ("definition", "defined", "reading", "basis", "gross", "net ", "instead of",
                            "different measure", "another measure")),
    ("statement_left_out", ("did not state", "does not state", "not stated", "unstated", "without stating",
                            "caveat", "disclos", "did not say", "does not say", "label")),
)


def near_match_tag(reason: str | None) -> str:
    """The wrong-answer tag an old near match takes (score_rules.WRONG_TAGS)."""
    low = (reason or "").lower()
    return next((tag for tag, words in NEAR_MATCH_TAG_WORDS if any(w in low for w in words)), "outside_tolerance")


def from_near_match(d: dict) -> dict:
    """An old answer verdict (a detail_json, or a verdict a converter builds)
    whose verdict was near_match, as Score writes one now: no_match, a fail,
    the try outcome wrong and its tag. Any other verdict is returned as it was."""
    if d.get("verdict") != "near_match":
        return d
    tag = near_match_tag(d.get("reason"))
    out = {**d, "verdict": "no_match", "try_outcome": "wrong", "wrong_tag": tag}
    if d.get("status") == "near":
        out["status"] = "fail"
        out["score"] = 0.0
    if d.get("outcome") == "near":
        out["outcome"] = "fail"
    return out
OLD_CODES = {"COVERAGE": "MISSING", "NO-DISAMBIG": "AMBIGUOUS", "CONVENTION": "RULE_UNWRITTEN",
             "PERSIST-NOT-BUILT": "TABLE-NOT-BUILT", "PERSIST-REFUSED": "TABLE-REFUSED",
             "BAD-REFERENCE": "BAD-GOLDEN", "AMBIGUOUS-REFERENCE": "AMBIGUOUS-GOLDEN"}
# A score event's fields that named the golden gold or key (eval-answer's ledger).
OLD_SCORE_FIELDS = {"gold_status": "judge_doubt", "gold_note": "judge_doubt_note",
                    "gold_status_unknown": "judge_doubt_unknown", "key_status": "golden_status"}
OLD_OUTCOMES = {"accepted": "kept", "rejected": "dropped", "inconclusive": "undecided"}
RENAMED = {"option": {"why_not": "infeasible_because"}, "option_query": {"why_not": "missed_because"},
           "domain_result": {"why_not": "target_missed_because"},
           "workload": {"keys_version": "goldens_version"},
           "workload_item": {"keys_version": "goldens_version", "key_sha": "golden_sha"},
           # A try's search outcome was stored as its "ladder" until 2026-12-15 (OLD_SEARCH_KEYS).
           "scorecard": {"key_id": "golden_id", "keys_version": "goldens_version", "ladder": "search_outcome_score"},
           "verdict": {"key_sha": "golden_sha", "search_ladder": "search_outcome"},
           "search_try": {"ladder": "search_outcome"}}
# The same old name as a key inside a stored JSON column: a Scorecard's and a Comparison's totals held the mean
# score under it, and a verdict's detail held each try's search outcome under it.
OLD_SEARCH_KEYS = {"scorecard": {"totals_json": {"ladder": "search_outcome_score"}},
                   "comparison": {"base_totals_json": {"ladder": "search_outcome_score"},
                                  "candidate_totals_json": {"ladder": "search_outcome_score"}},
                   "verdict": {"detail_json": {"ladder": "search_outcome"}}}
OLD_SEARCH_CONDITIONS = {"no_question_moved_down": "no_question_got_worse", "a_question_moved_up": "a_question_got_better"}


def renamed_keys(x: Any, names: dict[str, str]) -> Any:
    """`x` with every key in `names` renamed, at any depth."""
    if isinstance(x, dict):
        return {names.get(k, k): renamed_keys(v, names) for k, v in x.items()}
    if isinstance(x, list):
        return [renamed_keys(v, names) for v in x]
    return x


def old_search_names_in(text: str | None) -> str | None:
    """A stored rule or its conditions (JSON text) with the search rule's two old condition names renamed."""
    for old, new in OLD_SEARCH_CONDITIONS.items():
        text = text.replace(f'"{old}"', f'"{new}"') if text else text
    return text


# The keep rule's name on a decision row before every decision stored its rule's own name.
OLD_RULE_NAMES = {"dev_pass_rate_rises": "answer_run_keep"}
CONVERTED_DETAIL = ("written before a decision stored its rule and each condition: what the row held then is "
                    "kept, and the rule's conditions are not known")


def one_writer_shape(r: dict, ctx: dict) -> dict:
    """A decision row written before every decision had one writer
    (boxes/store.Store.write_decision), in the shape that writer gives every
    row: `rule` is the rule's own name, `rule_version` its version, `detail`
    the rule's own words, `lost_json` the items the Decision counted lost, and
    every row has a `decision_id`, `rule_json`, `conditions_json` and
    `aims_json`.

    A row the boxes wrote (the search check, the latency confirm, box.py)
    held the rule's words in `explanation`: they move to `detail`, and its
    version and lost items are read from its own `rule_json` and
    `regressions`. A row R decide wrote held none of them. It is made again
    from the keep rule's reading R kept beside the record
    (`<out>/accept/<candidate>_<round>.json`: the Comparison and each rule),
    when that file is here and gives the result and reason the row stored.
    Otherwise it gets an id, so the lineage reaches it, and says in `detail`
    that its conditions are not known. Nothing is guessed."""
    if r.get("detail") or r.get("lost_json"):
        return r
    r["rule"] = OLD_RULE_NAMES.get(r.get("rule") or "", r.get("rule") or "")
    if r.get("rule_json"):
        try:
            rule = json.loads(r["rule_json"])
        except ValueError:
            rule = {}
        r["detail"], r["explanation"] = r.get("explanation") or "", ""
        r["rule_version"] = "" if rule.get("version") is None else rule["version"]
        r["lost_json"] = json.dumps([q for q in str(r.get("regressions") or "").split(",") if q])
        return r
    r["rule"] = r["rule"] or OLD_RULE_NAMES["dev_pass_rate_rises"]
    made = remade_decision(r, ctx)
    if made:
        r.update(made)
        return r
    key = json.dumps([r.get("workflow_run_id"), r.get("candidate_id"), str(r.get("round")), r.get("at")])
    r.update({"decision_id": "dc-" + hashlib.sha256(key.encode()).hexdigest()[:16],
              "rule_json": json.dumps({"name": r["rule"], "instrument": r.get("instrument") or "answer",
                                       "conditions": [], "converted": True}, sort_keys=True),
              "conditions_json": "[]", "aims_json": "[]", "lost_json": "[]", "rule_version": "",
              "detail": CONVERTED_DETAIL})
    return r


def remade_decision(r: dict, ctx: dict) -> dict | None:
    """An old R decide row made again as the Decision it was, from the keep
    rule's reading R kept for it (accept.py's result, with the Comparison it
    read): the columns the one writer adds. None when the reading is not
    here, or the Decision made from it does not give the result and reason
    the row stored (it had an earlier edit's flip, or edits kept at search
    beneath it, which the old row did not record)."""
    folder = ctx.get("accept_dir")
    f = folder / f"{r.get('candidate_id')}_{r.get('round')}.json" if folder else None
    if f is None or not f.is_file():
        return None
    try:
        got = json.loads(f.read_text())
        from boxes import decide, keep_answer, values
        c = values.Comparison(**got["comparison"])
        aims = [*(got.get("targets") or []), *(got.get("setAsideTargets") or []), *(got.get("heldTargets") or []),
                *(got.get("notDevTargets") or [])]
        for final in (False, True):
            rule = decide.answer_rule(final=final, explanation=r.get("explanation") or "",
                                      extra=keep_answer.extra_rules(got))
            rule = {**rule, "version": int(got.get("ruleVersion") or rule["version"])}
            d = decide.decide(c, rule, aims, r.get("candidate_id") or "", at=r.get("at") or "", keep=got)
            # An older kept row stored no reason code: it agrees on its result, and takes the Decision's.
            agrees = (d.result, decide.reason_code(d)) == (r.get("result"), r.get("reason")) or (
                not r.get("reason") and d.result == r.get("result") == "kept")
            if agrees and c.id == (r.get("comparison_id") or c.id):
                return {"reason": decide.reason_code(d),
                        "decision_id": d.id, "comparison_id": c.id, "rule_json": json.dumps(d.rule, sort_keys=True),
                        "conditions_json": json.dumps(d.conditions, sort_keys=True),
                        "aims_json": json.dumps(d.aims, sort_keys=True), "lost_json": json.dumps(d.lost),
                        "rule_version": rule["version"], "detail": d.reason}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return None


def first_rule(codes: str) -> str:
    got = [c for c in str(codes or "").split(",") if c]
    return min(got, key=lambda c: RULE_ORDER.index(c) if c in RULE_ORDER else len(RULE_ORDER)) if got else ""


def code(c: str) -> str:
    return diagnose_rules.stored_code(OLD_CODES.get(c, c))


def flat_retrieval(r: dict) -> dict:
    """The old history model's reading of an answer with no stored retrieval
    state and a list of needed entities: every one needed."""
    req = [x for x in str(r.get("entities_required") or "").split(",") if x]
    if r.get("retrieval") or not req:
        return {}
    got = set(str(r.get("entities_delivered") or "").split(","))
    found = sum(1 for x in req if x in got)
    return {"retrieval": "complete" if found == len(req) else "short", "retrieval_recall": str(found / len(req)),
            "retrieval_needed": str(len(req)), "retrieval_found": str(found)}


# ------------------------------------------------------------------ rows

def convert_case(r: dict) -> dict:
    extra = set_store.loads(r.get("extra_json")) or {}
    for field in ("family",):
        if field in extra and not r.get(field):
            r[field] = extra.pop(field) or ""
    for field in set_store.CASE_LISTS:
        if field in extra and not r.get(field):
            r[field] = set_store.joined(r.get("qid"), field, extra.pop(field))
    r["extra_json"] = set_store.dumps(extra) if extra else ""
    return r


def convert_golden(r: dict) -> dict:
    g = set_store.loads(r.get("golden_json")) or {}
    for field, col in set_store.GOLDEN_COLUMNS.items():
        if field in g and not r.get(col):
            r[col] = g.pop(field) or ""
    r["golden_json"] = set_store.dumps(g) if g else ""
    r["status"] = r.get("status") or "provisional"
    return r


def convert_answer(r: dict) -> dict:
    if r.get("verdict") == "near_match":
        r["wrong_tag"] = near_match_tag(r.get("judge_reason"))
    r["verdict"] = OLD_VERDICTS.get(r.get("verdict") or "", r.get("verdict") or "")
    if r.get("outcome") != "not_counted":
        r["outcome"] = record.answer_outcome(r["verdict"] or None)
    r["counts"] = "false" if r["outcome"] == "not_counted" else "true"
    r.update(flat_retrieval(r))
    return r


def no_replies(r: dict) -> bool:
    """An answer verdict stored before it kept the judge's replies."""
    return r.get("instrument") == "answer" and "replies" not in json.loads(r.get("detail_json") or "{}")


def old_replies(tables: list[tuple[str, list[dict]]], runs: pathlib.Path | None):
    """(measurement id, qid) -> the judge's saved replies, read from the run
    folder the Measurement read: its item's artifacts, else --runs/<run>.
    None found reads as no reply."""
    from boxes import score_answer
    run_of = {r["measurement_id"]: r["run_id"] for t, rows in tables if t == "measurement" for r in rows
              if r.get("measurement_id")}
    art = {(r.get("run_id"), r.get("qid")): (json.loads(r.get("event_json") or "null") or {}).get("artifacts")
           for t, rows in tables if t == "measurement_item" for r in rows}

    def replies(mid: str, qid: str) -> list[str]:
        run = run_of.get(mid) or ""
        for d in (art.get((run, qid)), runs / run / "artifacts" if runs and run else None):
            if d and (pathlib.Path(d) / qid).is_dir():
                return score_answer.reply_texts(pathlib.Path(d) / qid)
        return []
    return replies


def with_replies(r: dict, ctx: dict) -> dict:
    if no_replies(r) and ctx.get("replies"):
        d = json.loads(r.get("detail_json") or "{}")
        d["replies"] = ctx["replies"](r.get("measurement_id") or "", r.get("qid") or "")
        r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
    return r


def convert_row(table: str, r: dict, ctx: dict) -> dict:
    if table == "verdict":
        r = with_replies(r, ctx)
    for old, new in RENAMED.get(table, {}).items():
        if old in r:
            r[new] = r.pop(old)
    for column, names in OLD_SEARCH_KEYS.get(table, {}).items():
        if r.get(column) and any(f'"{old}"' in r[column] for old in names):
            try:
                r[column] = json.dumps(renamed_keys(json.loads(r[column]), names), sort_keys=True)
            except ValueError:
                pass   # not JSON: left as it was stored
    if table == "decision":
        for column in ("rule_json", "conditions_json"):
            if r.get(column):
                r[column] = old_search_names_in(r[column])
    if table in ("decision", "candidate_event", "step") and r.get("reason") in OLD_REASONS:
        r["reason"] = OLD_REASONS[r["reason"]]
    # An older run's normal end stored as a stop (record.NORMAL_END_REASONS): R end now stores it done.
    if table == "step" and r.get("event") == "ended" and r.get("status") == "stopped" \
            and r.get("reason") in record.NORMAL_END_REASONS:
        r["status"] = "done"
    if table == "finding" and r.get("instrument") == "search" and r.get("cause") in OLD_SEARCH_CAUSES:
        r["cause"] = OLD_SEARCH_CAUSES[r["cause"]]
    if table == "decision" and r.get("failed_rules"):
        r["failed_rules"] = ",".join(OLD_REASONS.get(c, c) for c in str(r["failed_rules"]).split(","))
    if table == "candidate" and r.get("gates"):
        r["gates"] = ",".join(OLD_GATES.get(g, g) for g in r["gates"].split(","))
    if table == "decision":
        res = r.get("result") or ""
        if res in DECISION_RESULT:
            r["reason"] = ("more_runs" if res == "more_runs"
                           else first_rule(r.get("failed_rules")) or "other" if res == "rejected" else "")
            r["result"] = DECISION_RESULT[res]
        elif res == "kept":
            r.setdefault("reason", "")
        # Before the latency confirm stored its decisions here, every row
        # without an instrument was R decide's, the answer rule's.
        r["instrument"] = r.get("instrument") or "answer"
        # Its questions are a Comparison and its reading of each (decision_values).
        made = ctx.get("decided", {}).get((r.get("candidate_id"), str(r.get("round"))))
        if made and not r.get("questions_json"):
            r["comparison_id"], r["questions_json"] = made
        r = one_writer_shape(r, ctx)
    elif table == "candidate_event":
        ev = r.get("event") or ""
        if ev in EVENT:
            r["event"], why = EVENT[ev]
            r["reason"] = why or ""
        elif ev == "rejected":
            r["event"], r["reason"] = "dropped", first_rule(",".join(
                OLD_REASONS.get(c, c) for c in str(r.get("reason") or "").split(","))) or "other"
        elif ev == "inconclusive":
            r["event"] = "undecided"
            r["reason"] = OLD_REASONS.get(r.get("reason") or "", r.get("reason") or "")
    elif table == "answer_override":
        if r.get("outcome") == "near":
            r["outcome"] = "unsure" if ctx["unsure"].get((r.get("run_id"), r.get("qid"), r.get("attempt"))) else "fail"
        if not r.get("try_outcome") and r.get("outcome") in ("pass", "fail"):
            # An old override said pass or fail, never by which route or how it was wrong.
            r["try_outcome"], r["wrong_tag"] = score_rules.person_outcome(r["outcome"])[1], ""
    elif table == "case":
        r = convert_case(r)
    elif table == "golden":
        r = convert_golden(r)
    elif table == "issue":
        ev = ctx["issues"].get((r.get("run_id"), r.get("issue_id"))) or {}
        r["code"] = code(ev.get("primary_code") or r.get("code") or "")
        r["owner"] = r.get("owner") if r.get("owner") in diagnose_rules.OWNERS else ""
        r["kind"] = diagnose_rules.kind_of({"component": r.get("component")})
        r["subject"] = r.get("subject") or diagnose_rules.subject_of(ev)
        r["status"] = r.get("status") or "open"
        r["issue_key"] = diagnose_rules.finding_key(r.get("target") or "", r["code"], r.get("component"),
                                                    r["subject"])
    elif table == "option_query":
        r["missed_code"] = r.get("missed_code") or record.miss_code(r.get("missed_because")) or ""
    elif table == "decision_question":
        # An old row counted every try that did not pass as failed, and cannot
        # say which of those were neither: read as fails, as the old app did.
        for side in ("base", "candidate"):
            if r.get(f"{side}_fails") in (None, ""):
                r[f"{side}_fails"] = r.get(f"{side}_failed") or ""
    elif table == "comparison_item":
        for side in ("base", "candidate"):
            if r.get(f"{side}_fails") in (None, "") and r.get(f"{side}_tries") not in (None, ""):
                r[f"{side}_fails"] = str(int(r[f"{side}_tries"]) - int(r.get(f"{side}_passes") or 0))
        # A query the comparison left out of its time comparison has no move
        # (decide_rules.has_move); an older confirm stored one.
        if r.get("move") and not decide_rules.has_move(r.get("candidate_status")):
            r["move"] = ""
    elif table == "measurement":
        # The old reader read a measurement with no status as complete.
        r["status"] = r.get("status") or "complete"
        # A measurement box.py made was named by its id; an answer run R
        # recorded is the Measurement its answer rows became (answer_values).
        if r.get("instrument") and not r.get("measurement_id"):
            r["measurement_id"] = r.get("run_id") or ""
        elif r.get("run_id") in ctx.get("answer_runs", {}):
            r["measurement_id"], r["instrument"] = ctx["answer_runs"][r["run_id"]], "answer"
        elif r.get("run_id") in ctx.get("replay_runs", {}):
            r["measurement_id"], r["instrument"] = ctx["replay_runs"][r["run_id"]], "replay"
    elif table == "search_hit":
        if r.get("matched") in (None, ""):
            r["matched"] = "false" if str(r.get("target_index")) == "0" else "true"
    elif table == "scorecard":
        if '"keys_from"' in (r.get("totals_json") or ""):
            r["totals_json"] = r["totals_json"].replace('"keys_from"', '"goldens_from"')
        if r.get("instrument") == "simulation" and not r.get("candidate_id") and r.get("golden_id"):
            r["candidate_id"], r["golden_id"] = r["golden_id"], ""
    elif table == "comparison":
        for side in ("base", "candidate"):
            one = str(r.get(f"{side}_scorecard_id") or "")
            if "," in one and not r.get(f"{side}_scorecard_ids_json"):
                ids = [x for x in one.split(",") if x]
                r[f"{side}_scorecard_ids_json"], r[f"{side}_scorecard_id"] = json.dumps(ids), ids[0]
    elif table == "candidate":
        diff = ctx["diffs"].get(r.get("candidate_id"))
        if not r.get("tables_json") and diff:
            try:
                tables = json.loads(diff)["tables"]
                r["tables_json"] = json.dumps(tables, sort_keys=True)
            except (ValueError, KeyError, TypeError):
                pass
    elif table == "set_meta":
        r["set_json"] = convert_set_json(r.get("set_json"), r.get("target") or "")
    elif table == "verdict":
        fill_verdict(r)
    elif table == "workload_item":
        if r.get("working") in (None, ""):
            item = json.loads(r.get("item_json") or "{}") or {}
            r["split"], r["working"] = item.get("split"), search_loop.is_working(item)
    elif table in ("option", "domain_result"):
        if r.get("simulated_at") in (None, ""):
            r["simulated_at"] = (ctx.get("started", {}).get(r.get("run_id"))
                                 or ctx.get("wf_started", {}).get(r.get("workflow_run_id")) or None)
    elif table == "measurement_item":
        if ctx.get("instruments", {}).get(r.get("run_id")) == measure_search.INSTRUMENT and r.get("searches_sent") in (None, ""):
            r.update(measure_search.item_summary(json.loads(r.get("request_json") or "null"),
                                                 json.loads(r.get("event_json") or "null")))
    return r


def fill_verdict(r: dict) -> None:
    """What a verdict stores now that an older one left to the history model:
    whether search found a search item, and an answer's search group. An old
    answer verdict that was a near match, or whose status was `near`, is
    read again (from_near_match): no near outcome is stored."""
    if r.get("instrument") == measure_search.INSTRUMENT:
        # An old search verdict is read again by the one search measure (fill_search_outcome); until then
        # its `found` is what its status says today.
        r["found"] = r.get("status") in score_rules.SEARCH_FOUND
    if r.get("instrument") == "answer":
        d = json.loads(r.get("detail_json") or "{}") or {}
        if d.get("verdict") == "near_match" or r.get("judge_verdict") == "near_match" or r.get("status") == "near":
            d = from_near_match({**d, "verdict": d.get("verdict") or r.get("judge_verdict"),
                                 "status": r.get("status"), "outcome": d.get("outcome") or r.get("outcome")})
            if r.get("status") == "near" and d.get("verdict") == "needs_human":
                d["status"] = "unsure"
            r["status"], r["score"] = d.pop("status"), d.get("score", r.get("score"))
            d.pop("score", None)
            r.update({"judge_verdict": d.get("verdict"), "outcome": d.get("outcome"),
                      "try_outcome": d.get("try_outcome") or "", "wrong_tag": d.get("wrong_tag") or ""})
            r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
        if not r.get("try_outcome"):
            # A verdict stored before a try had an outcome: read it from the judge's verdict, with no
            # route (an old row never held what its query read).
            tried = score_rules.try_outcome(d.get("verdict") or r.get("judge_verdict") or None,
                                            counts=str(r.get("counts")).lower() != "false",
                                            tag=r.get("wrong_tag") or d.get("wrong_tag"))
            r["try_outcome"], r["wrong_tag"] = tried[0] or "", tried[1] or r.get("wrong_tag") or ""
        found = d.get("search") if isinstance(d.get("search"), dict) else None
        if found is not None and "group" not in found:
            found["group"] = score_rules.answer_search_group(found.get("retrieval"), d.get("outcome"))
            r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)


def fill_check_values(out: dict[pathlib.Path, tuple[str, list[dict]]],
                      new_files: dict[pathlib.Path, tuple[str, list[dict]]]) -> None:
    """What a Check and a flip held only as JSON, as the rows Store writes
    now: each check's runs and splits per try (store.try_runs, try_splits),
    beside the check's file, and a flip Finding's item on its finding_item
    row (store.FLIP_ITEM)."""
    from boxes import store
    placed = [*out.items(), *new_files.items()]
    tried = {(r.get("workflow_run_id"), str(r.get("check_n"))) for _, (t, rows) in placed
             if t == "check_try_run" for r in rows}
    for f, (t, rows) in placed:
        if t != "check":
            continue
        for r in rows:
            if (r.get("workflow_run_id"), str(r.get("check_n"))) in tried:
                continue
            k = types.SimpleNamespace(runs=json.loads(r.get("runs_json") or "{}") or {},
                                      splits=json.loads(r.get("splits_json") or "{}") or {})
            names = {"workflow_run_id": r.get("workflow_run_id"), "check_n": r.get("check_n")}
            for table, made in (("check_try_run", store.try_runs(k, names, r.get("target") or "")),
                                ("check_try_split", store.try_splits(k, names, r.get("target") or ""))):
                if made:
                    new_files.setdefault(sibling(f, table), (table, []))[1].extend(made)
    flips = {r["finding_id"]: {i.get("qid"): i for i in json.loads(r.get("items_json") or "[]") or []}
             for _, (t, rows) in placed if t == "finding" for r in rows if r.get("code") == "flip"}
    for _, (t, rows) in [*out.items(), *new_files.items()]:
        if t != "finding_item":
            continue
        for r in rows:
            item = flips.get(r.get("finding_id"), {}).get(r.get("qid"))
            if item and r.get("check_n") in (None, ""):
                r.update({c: item.get(c) for c in store.FLIP_ITEM})


def fill_answer_values(out: dict[pathlib.Path, tuple[str, list[dict]]],
                       new_files: dict[pathlib.Path, tuple[str, list[dict]]]) -> None:
    """What an answer held only as JSON, as the columns Store writes now: an
    answer verdict's (score_answer.verdict_columns, from its detail_json) and
    an answer item's (measure_answer.item_summary, from its event_json)."""
    from boxes import measure_answer, score_answer
    placed = [*out.items(), *new_files.items()]
    answer_runs = {r.get("run_id") for _, (t, rows) in placed if t == "measurement" for r in rows
                   if r.get("instrument") == "answer"}
    for _, (t, rows) in placed:
        for r in rows:
            if t == "verdict" and r.get("instrument") == "answer" and r.get("outcome") in (None, ""):
                r.update(score_answer.verdict_columns(json.loads(r.get("detail_json") or "{}") or {}))
            elif t == "measurement_item" and r.get("run_id") in answer_runs and r.get("turns") in (None, ""):
                r.update(measure_answer.item_summary(json.loads(r.get("event_json") or "null")))


def fill_replay_values(out: dict[pathlib.Path, tuple[str, list[dict]]],
                       new_files: dict[pathlib.Path, tuple[str, list[dict]]]) -> None:
    """What a replay held only as JSON, as the rows Store writes now: each
    replayed query's columns on its item (measure_replay.item_summary) and
    its calls as replay_call rows (measure_replay.call_rows), both from the
    item's event_json. A run that has replay_call rows keeps them."""
    from boxes import measure_replay
    placed = [*out.items(), *new_files.items()]
    replay_runs = {r.get("run_id"): r for _, (t, rows) in placed if t == "measurement" for r in rows
                   if r.get("instrument") == measure_replay.INSTRUMENT}
    called = {r.get("run_id") for _, (t, rows) in placed if t == "replay_call" for r in rows}
    for f, (t, rows) in placed:
        if t != "measurement_item":
            continue
        for r in rows:
            if r.get("run_id") not in replay_runs:
                continue
            event = json.loads(r.get("event_json") or "null")
            if r.get("rows_stable") in (None, ""):
                r.update(measure_replay.item_summary(event))
            if r.get("run_id") not in called:
                m = replay_runs[r["run_id"]]
                made = [{"run_id": r["run_id"], "workflow_run_id": r.get("workflow_run_id") or m.get("workflow_run_id") or "",
                         "target": r.get("target") or m.get("target") or "", "qid": r.get("qid"), **c}
                        for c in measure_replay.call_rows(event)]
                if made:
                    new_files.setdefault(sibling(f, "replay_call"), ("replay_call", []))[1].extend(made)


def fill_decision_items(out: dict[pathlib.Path, tuple[str, list[dict]]],
                        new_files: dict[pathlib.Path, tuple[str, list[dict]]]) -> None:
    """Each answer decision's reading of its questions, held only as JSON
    (questions_json), as the decision_item rows R decide writes now
    (record.decision_items), with each question's change over the tries its
    Comparison item pooled. A decision that has its rows keeps them."""
    placed = [*out.items(), *new_files.items()]
    have = {(r.get("candidate_id"), str(r.get("round"))) for _, (t, rows) in placed if t == "decision_item" for r in rows}
    items: dict[str, list[dict]] = {}
    for _, (t, rows) in placed:
        if t == "comparison_item":
            for r in rows:
                items.setdefault(r.get("comparison_id") or "", []).append(r)
    for f, (t, rows) in placed:
        if t != "decision":
            continue
        for d in rows:
            if d.get("instrument") != "answer" or not d.get("questions_json") \
                    or (d.get("candidate_id"), str(d.get("round"))) in have:
                continue
            made = record.decision_items(json.loads(d["questions_json"]), items.get(d.get("comparison_id") or "", []),
                                         {k: d.get(k) for k in ("candidate_id", "workflow_run_id", "target", "round",
                                                                "comparison_id")})
            if made:
                new_files.setdefault(sibling(f, "decision_item"), ("decision_item", []))[1].extend(made)


def fill_route_origins(out: dict[pathlib.Path, tuple[str, list[dict]]]) -> None:
    """A route row stored before a route said where it came from: it was the
    golden agent's (`origin`). The copies it kept as JSON (`copies_json`:
    each published source built on its source, with what its query gave
    there) become route rows of their own, after the question's other routes,
    as a copy is a route now (golden_rules, "a route on a copy of its
    source"). A copy that reads what another route of the question already
    reads is not kept twice."""
    for f, (t, rows) in out.items():
        if t != "route":
            continue
        last: dict[tuple, int] = {}
        keys: dict[tuple, set] = {}
        for r in rows:
            q = (r.get("routes_id"), r.get("qid"))
            last[q] = max(last.get(q, 0), int(r.get("seq") or 0))
            if r.get("query"):
                r["origin"] = r.get("origin") or golden_rules.DEFAULT_ORIGIN
                keys.setdefault(q, set()).add((r.get("source"), tuple(sorted(json.loads(r.get("fields_json") or "[]")))))
        made = []
        for r in list(rows):
            copies = json.loads(r.get("copies_json") or "[]") if r.get("copies_json") else []
            q = (r.get("routes_id"), r.get("qid"))
            for c in copies:
                fields = json.loads(r.get("fields_json") or "[]")
                key = (c.get("source"), tuple(sorted(fields)))
                if not r.get("query") or key in keys.setdefault(q, set()):
                    continue
                keys[q].add(key)
                last[q] += 1
                needs = [":".join([n.split(":")[0], c.get("source") or "", *n.split(":")[2:]])
                         for n in json.loads(r.get("needs_json") or "[]")]
                made.append({**{k: v for k, v in r.items() if k not in ("copies_json", "key")}, "seq": last[q],
                             "query": c.get("query") or "", "source": c.get("source") or "",
                             "needs_json": json.dumps(needs, sort_keys=True, ensure_ascii=False),
                             "state": c.get("state") or "unchecked", "why_state": c.get("note") or "",
                             "origin": "copy", "origin_from": r.get("source") or "",
                             "sent_to": c.get("model_path") or "", "built": c.get("built") or "extend"})
        rows.extend(made)


OLD_SEARCH_STATUSES = ("ready", "shaky", "copy", "nothing_to_find", "miss")


def fill_search_outcome(out: dict[pathlib.Path, tuple[str, list[dict]]],
                       new_files: dict[pathlib.Path, tuple[str, list[dict]]],
                       fresh: dict[str, dict[str, Any]] | None = None,
                       runs_dir: pathlib.Path | None = None) -> None:
    """A search check stored before the one search measure (score_rules, "the
    search outcome") is read again by it, from what the record holds. The old
    check sent ONE request per question: every target of the first try, under
    the first call's scope. So each old item becomes one try of one call (its
    `request_json` and `event_json` take the shape Measure writes now), and
    each old search Scorecard is scored again against its stored routes
    (score_search.verdict): the verdicts' status, score, detail and columns,
    the Scorecard's counts, its needs, and a `search_try` row per item. The
    ids stay as they were, so every row that names one still finds it. A
    Comparison of two such Scorecards takes their new statuses and how each
    item moved by them; its Decision keeps what the rule of its day decided.
    What the old check never sent (a later call under its own scope, a
    listing, a second try) cannot be recovered: a converted check reads as
    its one merged request did, and each of its tries is marked `converted`.

    `fresh` recovers it. It is {content hash: {"items": the items of a search
    Measurement made today on that model version (measure_search.measure),
    "routes": that version's Routes items today}} (`gather_fresh` writes one
    per served version). For a model version it holds, every stored Routes
    value of that version takes today's routes under its own id; each old
    search check of that version takes the fresh items in place of its one
    merged request (its measurement_item, tool_call, search_target and
    search_hit rows), and is scored from them. Its tries are then a check's
    of today, and are not marked. An answer run's verdicts of that version
    are read again from its own stored calls against today's routes.

    `runs_dir` is the folder of the record's run folders, when they are still
    at hand: an answer's transcript there says which guides it fetched, so a
    field no search returned that a guide named is said as that
    (measure_answer.guide_tokens). Without it only a description counts."""
    from boxes import compare, score_search, store as box_store
    fresh = fresh or {}
    if fresh:
        # Today's routes for a model version, under each stored Routes id of that version.
        for f, (t, rs) in out.items():
            if t != "route":
                continue
            first: dict[str, dict] = {}
            for r in rs:
                if r.get("content_hash") in fresh:
                    first.setdefault(r.get("routes_id"), r)
            made = [x for rid, r in first.items() for x in box_store.route_rows(
                fresh[r["content_hash"]]["routes"],
                {k: r.get(k) for k in ("routes_id", "target", "workload_id", "subject_id", "content_hash", "at",
                                       "workflow_run_id") if k in r})]
            rs[:] = [r for r in rs if r.get("routes_id") not in first] + made
    rows = lambda t: [r for _, (tt, rs) in [*out.items(), *new_files.items()] if tt == t for r in rs]  # noqa: E731
    file_of = lambda t: next((f for f, (tt, _) in out.items() if tt == t), None)  # noqa: E731
    cards = [c for c in rows("scorecard") if c.get("instrument") == "search"]
    old = {v.get("scorecard_id") for v in rows("verdict") if v.get("instrument") == "search"
           and v.get("status") in OLD_SEARCH_STATUSES}
    cards = [c for c in cards if c.get("scorecard_id") in old]
    runs = {m.get("measurement_id"): m.get("run_id") for m in rows("measurement") if m.get("instrument") == "search"}
    version = {x.get("subject_id"): x.get("content_hash") for x in rows("subject")}
    # The old checks of a model version with a fresh reading: run -> that version's fresh items, by question.
    renewed = {runs.get(c.get("measurement_id")): {i["qid"]: i for i in fresh[version[c.get("subject_id")]]["items"]}
               for c in cards if version.get(c.get("subject_id")) in fresh}
    renewed_ids = {mid: run for mid, run in runs.items() if run in renewed}
    items: dict[str, dict[str, dict]] = {}
    for r in rows("measurement_item"):
        if r.get("run_id") not in runs.values():
            continue
        req, ev = json.loads(r.get("request_json") or "null"), json.loads(r.get("event_json") or "null")
        new = (renewed.get(r["run_id"]) or {}).get(r["qid"])
        if new is not None:
            # What a check made today sent and got, in place of the one merged request.
            req, ev = new.get("request"), new.get("event")
            r["request_json"] = json.dumps(req, sort_keys=True, ensure_ascii=False)
            r["event_json"] = json.dumps(ev, sort_keys=True, ensure_ascii=False)
            r.update(measure_search.item_summary(req, ev), error=new.get("error") or "",
                     latency_s=new.get("latency_s"))
        elif isinstance(req, dict) and "tries" not in req:
            req, ev = {"tries": [{"run": "", "calls": [req]}]}, {"tries": [{"run": "", "calls": [ev] if ev else []}]}
            r["request_json"] = json.dumps(req, sort_keys=True, ensure_ascii=False)
            r["event_json"] = json.dumps(ev, sort_keys=True, ensure_ascii=False)
            r.update(measure_search.item_summary(req, ev))
        items.setdefault(r["run_id"], {})[r["qid"]] = {"qid": r["qid"], "request": req, "event": ev,
                                                         "error": r.get("error") or None}
    # The calls of a check read fresh, one row a call, in place of the merged request's rows.
    for f, (t, rs) in out.items():
        if t not in ("tool_call", "search_target", "search_hit") or not renewed_ids:
            continue
        kept = [r for r in rs if r.get("run_id") not in renewed_ids]
        gone = {r.get("run_id") for r in rs} & set(renewed_ids)
        target = next((r.get("target") for r in rs if r.get("target")), "")
        made = [x for mid in sorted(gone) for x in box_store.call_rows(
            mid, target, [e for it in renewed[renewed_ids[mid]].values() for e in measure_search.events_of(it)])[t]]
        rs[:] = kept + made
    routes: dict[str, dict[str, dict]] = {}
    for r in sorted(rows("route"), key=lambda r: int(r.get("seq") or 0)):
        it = routes.setdefault(r.get("routes_id"), {}).setdefault(r["qid"], {
            "qid": r["qid"], "routes": [], "missing": json.loads(r.get("missing_json") or "[]")})
        if r.get("query"):
            it["routes"].append({"source": r.get("source"), "fields": json.loads(r.get("fields_json") or "[]"),
                                 "needs": json.loads(r.get("needs_json") or "[]"), "state": r.get("state"),
                                 "origin": r.get("origin") or "", "from": r.get("origin_from") or "",
                                 "attested_by": r.get("attested_by") or ""})
    splits = {(w.get("workload_id"), w.get("qid")): w.get("split") for w in rows("workload_item")}
    status: dict[tuple, tuple] = {}
    made: dict[str, list[dict]] = {"search_try": [], "search_need": []}
    for c in cards:
        sid, run = c["scorecard_id"], runs.get(c.get("measurement_id"))
        mine = [v for v in rows("verdict") if v.get("scorecard_id") == sid]
        verdicts = []
        for v in mine:
            item = (items.get(run) or {}).get(v["qid"]) or {"qid": v["qid"], "error": "nothing was measured"}
            got = {**score_search.verdict(item, {"qid": v["qid"]}, (routes.get(c.get("routes_id")) or {}).get(v["qid"])),
                   "split": splits.get((c.get("workload_id"), v["qid"]))}
            for tr in got.get("tries") or []:
                # The old check sent one merged request a question: said wherever the try is shown.
                # One read fresh is a check of today.
                tr["converted"] = run not in renewed
            verdicts.append(got)
            status[(sid, v["qid"])] = (got["status"], got["score"])
            v.update(status=got["status"], score=got["score"], found=got["status"] in score_rules.SEARCH_FOUND,
                     detail_json=json.dumps({k: x for k, x in got.items() if k not in ("qid", "status", "score")},
                                            sort_keys=True, ensure_ascii=False),
                     **score_search.verdict_columns(got))
        t = score_search.totals(verdicts)
        c.update(statuses_json=json.dumps(score_search.STATUSES), totals_json=json.dumps(t, sort_keys=True),
                 undecided=t["undecided"], **{k: t.get(k) for k in (*score_rules.SEARCH_STATUSES, "search_outcome_score", "ranked_by", "picked_by",
                                                                            "model_calls", "model_tokens_in", "model_tokens_out")})
        own = {"scorecard_id": sid, "measurement_id": c.get("measurement_id"), "target": c.get("target") or "",
               "workflow_run_id": c.get("workflow_run_id") or ""}
        for got in verdicts:
            for n, tr in enumerate(got.get("tries") or [{"search_outcome": got["status"], "note": got.get("why"),
                                                         "converted": run not in renewed}], 1):
                made["search_try"].append({**own, "instrument": "search", "qid": got["qid"], "try_n": n,
                                           "split": got.get("split"), "working": search_loop.is_working(got),
                                           **score_search.try_row(tr)})
            made["search_need"] += [{**own, "qid": got["qid"], **n} for n in got.get("need_rows") or []]
    # An answer run's verdicts stored before the measure: each answer's own calls are in its Measurement's
    # item, so its search is read again the same way (score_answer.retrieval), with its needs, its try and
    # each field its final query read. Its outcome and everything else stay as stored.
    from boxes import measure_rules, score_answer
    ameas = {m.get("measurement_id"): m.get("run_id") for m in rows("measurement") if m.get("instrument") == "answer"}
    events: dict[str, dict[str, dict]] = {}
    acards = []
    for c in rows("scorecard"):
        if c.get("instrument") != "answer":
            continue
        mine = [v for v in rows("verdict") if v.get("scorecard_id") == c["scorecard_id"]]
        if not mine or any(v.get("search_outcome") not in (None, "") for v in mine):
            continue
        run = ameas.get(c.get("measurement_id"))
        if run not in events:
            events[run] = {r["qid"]: json.loads(r.get("event_json") or "null") or {}
                           for r in rows("measurement_item") if r.get("run_id") == run}
        own = {"scorecard_id": c["scorecard_id"], "measurement_id": c.get("measurement_id"),
               "target": c.get("target") or "", "workflow_run_id": c.get("workflow_run_id") or ""}
        for v in mine:
            att = events[run].get(v["qid"]) or {}
            if runs_dir is not None and run and "guide_tokens" not in att:
                from boxes import measure_answer
                att = {**att, "guide_tokens": measure_answer.guide_tokens(
                    runs_dir / run / "artifacts" / v["qid"] / "answerer.jsonl")}
            d = json.loads(v.get("detail_json") or "{}") or {}
            # A try the judges called right is also read by the fields its own final query read.
            final = measure_rules.final_record(att.get("query_records") or [])
            found, needs = score_answer.retrieval({"qid": v["qid"]}, att,
                                                  (routes.get(c.get("routes_id")) or {}).get(v["qid"]), final,
                                                  d.get("try_outcome") or v.get("try_outcome"))
            found["group"] = score_rules.answer_search_group(found.get("retrieval"), d.get("outcome") or v.get("outcome"))
            d.update(search=found, need_rows=needs, field_rows=score_answer.field_rows(v["qid"], att, final))
            v["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
            v.update({k: found.get(k) for k in score_answer.SEARCH_COLUMNS}, search_group=found["group"],
                     **{col: found.get(k) for k, col in score_answer.SEARCH_OUTCOME_COLUMNS.items()},
                     search_missing=",".join(found.get("missing") or found.get("first_missing") or []) or None)
            made["search_try"].append({**own, "instrument": "answer", "qid": v["qid"], "try_n": 1,
                                       "split": v.get("split"), "working": search_loop.is_working(v),
                                       **{**score_search.try_row(found), "run": run or ""}})
            made["search_need"] += [{**own, "qid": v["qid"], **n} for n in needs]
            made.setdefault("try_field", []).extend({**own, "qid": v["qid"], **f} for f in d["field_rows"])
        acards.append(c)
    done = {c["scorecard_id"] for c in [*cards, *acards]}
    for f, (t, rs) in out.items():
        if t == "search_need":   # the needs of a Scorecard read again are written again
            rs[:] = [r for r in rs if r.get("scorecard_id") not in done]
    anchor = file_of("scorecard")
    for t, new_rows in made.items():
        if new_rows and anchor is not None:
            new_files.setdefault(sibling(anchor, t).with_name(f"{sibling(anchor, t).stem}_search_outcome.csv"), (t, []))[1].extend(new_rows)
    comps = {c["comparison_id"]: c for c in rows("comparison") if c.get("instrument") == "search"}
    for i in rows("comparison_item"):
        c = comps.get(i.get("comparison_id"))
        if not c:
            continue
        a, b = status.get((c.get("base_scorecard_id"), i["qid"])), status.get((c.get("candidate_scorecard_id"), i["qid"]))
        if a is None or b is None:
            continue
        i.update(base_status=a[0], candidate_status=b[0], base_score=a[1], candidate_score=b[1])
        if i.get("moved") != "set_aside":
            i["moved"] = compare.moved({"status": a[0], "score": a[1]}, {"status": b[0], "score": b[1]},
                                       score_search.STATUSES, score_rules.SEARCH_GOT_FIELDS)
    for c in comps.values():
        mine = [i for i in rows("comparison_item") if i.get("comparison_id") == c["comparison_id"]]
        c.update({w: sum(1 for i in mine if i.get("moved") == w) for w in ("gained", "lost", "same", "undecided")})
    # Who picked the fields (measure_rules.PICKED) was not recorded before 2026-12-14, and every record
    # made before then was measured with no chat model configured: the server served each target's top
    # hits. So a ranked reading that says nothing of it reads `none`.
    for t, col, ranked in (("search_try", "picked_by", "ranked_by"), ("scorecard", "picked_by", "ranked_by"),
                           ("verdict", "search_picked_by", "search_ranked_by")):
        for r in rows(t):
            if r.get(ranked) and not r.get(col):
                r[col] = "none"
    # A change kept at the search check stored the loop's standing from its base (search_loop.bar). Its
    # base counts are said again in the new measure, so the page sets like beside like. Whether the gain
    # reached the bar stays as the rule of its day decided it.
    working = {(c["scorecard_id"], q) for c in cards for q in
               (v["qid"] for v in rows("verdict") if v.get("scorecard_id") == c["scorecard_id"])
               if search_loop.is_working({"split": splits.get((c.get("workload_id"), q))})}
    on = lambda sid, group: {q for (s, q), (st, _) in status.items() if s == sid and st in group  # noqa: E731
                             and (s, q) in working}
    kept = {comps[d["comparison_id"]]["candidate_scorecard_id"]: comps[d["comparison_id"]]["base_scorecard_id"]
            for d in rows("decision") if d.get("comparison_id") in comps and d.get("result") == "kept"}
    for d in rows("decision"):
        c = comps.get(d.get("comparison_id"))
        if not c or d.get("result") != "kept" or d.get("loop_base_found") in (None, ""):
            continue
        base, seen = c["base_scorecard_id"], set()
        while base in kept and base not in seen:
            seen.add(base)
            base = kept[base]
        if not any(s == base for s, _ in status):
            continue
        was, now = on(base, score_rules.SEARCH_FOUND), on(c["candidate_scorecard_id"], score_rules.SEARCH_FOUND)
        d.update(loop_base_found=len(was), loop_base_items=len(on(base, score_rules.SEARCH_OUTCOMES)),
                 loop_lost=len(was - now))


def gather_fresh(set_dir: pathlib.Path, run_dirs: list[pathlib.Path], publisher: str, mcp: str,
                 environment: str, package: str, model_path: str, into: pathlib.Path,
                 send: Any = None, content_hash: str | None = None) -> dict[str, Any]:
    """What `fill_search_outcome` needs to read an old record's search checks afresh on ONE model version:
    the version now served at `publisher`. Free: it sends searches and asks no agent.

    It sends every get_context call the answerers of `run_dirs` made (the runs of the old record's base
    check: chain.searched_workload), each as it was sent, exactly as a search check does
    (measure_search.measure), and reads the set's routes for the served version (pin.routes; run
    `golden_routes.py rerun` and `golden_routes.py answers` on that version first, so its line holds
    today's routes). It writes both to `<into>/<content hash>.json`. Serve each model version of the
    record in turn and run it once for each. It refuses to write when a call errored: an errored call
    cannot be read, and a check with one decides nothing. Returns what it wrote."""
    from boxes import chain, measure_rules, pin, values
    import publisher_rest
    import run_baseline as rb
    served = content_hash or publisher_rest.package_identity(publisher, environment, package).get("sourceContentSha")
    if not served:
        raise SystemExit(f"Refused: {publisher} does not say which content {environment}/{package} serves. "
                         f"Fix: serve the package and wait for it to load (GET {publisher}/api/v0/status).")
    subject = values.Subject(content_hash=served, environment=environment, package=package, model_path=model_path,
                             mcp_url=mcp, publisher=publisher, search_mode="")
    w, _, where = chain.searched_workload(set_dir, run_dirs)
    send = send or (lambda args: rb.mcp_call(mcp, "get_context", args, timeout=measure_rules.SEARCH_TIMEOUT_S))
    try:
        m = measure_search.measure(w.items, subject, w.id, send)
    except measure_search.NotReady as e:
        raise SystemExit(f"Refused: {e} Fix: {e.fix}.") from None
    errored = [i for i in m.items if i.get("error") and not measure_rules.skipped(i)]
    if errored:
        raise SystemExit(f"Refused: {len(errored)} question(s) had a call that errored on {served[:12]} (the "
                         f"first: {str(errored[0]['error'])[:200]}), so nothing was written. Fix: see the "
                         f"error, then run it again: no answer run is paid for it.")
    routes = pin.routes(set_dir, pin.workload(set_dir), subject)
    if not routes.items:
        raise SystemExit(f"Refused: the set has no routes for the served model version {served[:12]}. Fix: "
                         f"python3 golden_routes.py rerun --set {set_dir} on this version, then "
                         f"golden_routes.py answers --run <each run measured on it>, then this again.")
    into.mkdir(parents=True, exist_ok=True)
    out = {"content_hash": served, "runs": [r.name for r in run_dirs], "items": m.items, "routes": routes.items}
    (into / f"{served}.json").write_text(json.dumps(out, sort_keys=True, ensure_ascii=False))
    return {"content_hash": served, "file": into / f"{served}.json", "said": measure_search.said(m.items),
            "from": {x: sum(1 for v in where.values() if v == x) for x in sorted(set(where.values()))},
            "routes": sum(len(i.get("routes") or []) for i in routes.items)}


def read_fresh(folder: pathlib.Path | None) -> dict[str, dict[str, Any]]:
    """The fresh readings `gather_fresh` wrote, by content hash; {} with no folder."""
    if folder is None:
        return {}
    if not folder.is_dir():
        raise SystemExit(f"Refused: --fresh {folder} is not a folder. Fix: name the folder convert_record.py "
                         f"--gather wrote into.")
    out = {}
    for f in sorted(folder.glob("*.json")):
        d = json.loads(f.read_text())
        out[d["content_hash"]] = d
    return out


def first_answer_scorecards(meas: list[dict], cards: list[dict]) -> dict[str, str]:
    """Each run R named: the answer Scorecard the workflow made of it, its first (the history model's rule)."""
    named = {m.get("measurement_id"): m.get("run_id") for m in meas
             if m.get("measurement_id") and m.get("measurement_id") != m.get("run_id")}
    out: dict[str, str] = {}
    for c in sorted(cards, key=lambda c: (c.get("at") or "", c.get("scorecard_id") or "")):
        run = named.get(c.get("measurement_id"))
        if c.get("instrument") == "answer" and run and run not in out:
            out[run] = c["scorecard_id"]
    return out


def fill_search_values(tables: dict[str, list[dict]]) -> None:
    """What older rows left to the history model, decided now by the rules
    that decide it when it is made: each search decision's standing of the
    search loop (search_loop.bar, from the loop's base, as R measure --search
    stores it), and a person's override's search group."""
    rows = lambda t: tables.get(t, [])  # noqa: E731
    cards = {c["scorecard_id"]: c for c in rows("scorecard")}
    verdicts: dict[str, list[dict]] = {}
    for v in rows("verdict"):
        verdicts.setdefault(v.get("scorecard_id"), []).append(v)
    work = {(i.get("workload_id"), i.get("qid")): i for i in rows("workload_item")}
    comps = {c["comparison_id"]: c for c in rows("comparison")}
    meas = rows("measurement")
    first: dict[str, dict] = {}
    for c in sorted(cards.values(), key=lambda c: c.get("at") or ""):
        if c.get("instrument") == "search":
            first.setdefault(c.get("measurement_id"), c)

    def standing(sid: str) -> tuple[set[str], set[str]]:
        """The working items of a Scorecard, and those search found."""
        wid = (cards.get(sid) or {}).get("workload_id")
        mine = [v for v in verdicts.get(sid, []) if (work.get((wid, v.get("qid"))) or {}).get("working") not in (False, "false")
                and v.get("status") in score_rules.SEARCH_OUTCOMES]
        return {v["qid"] for v in mine}, {v["qid"] for v in mine if v.get("status") in score_rules.SEARCH_FOUND}

    for d in rows("decision"):
        if d.get("instrument") != "search" or d.get("bar_reached") not in (None, ""):
            continue
        acc = None
        c = comps.get(d.get("comparison_id")) or {}
        cand = cards.get(c.get("candidate_scorecard_id")) or {}
        m = next((x for x in meas if x.get("measurement_id") == cand.get("measurement_id")), None)
        if d.get("result") == "kept" and m:
            bases = [x for x in meas if x.get("instrument") == "search" and not x.get("candidate_id")
                     and x.get("workflow_run_id") == m.get("workflow_run_id")
                     and (x.get("started_at") or "") <= (m.get("started_at") or "")]
            base = max(bases, key=lambda x: x.get("started_at") or "", default=None)
            sc = first.get((base or {}).get("measurement_id"))
            if sc:
                items0, found0 = standing(sc["scorecard_id"])
                items1, found1 = standing(cand["scorecard_id"])
                lost = found0 - found1
                acc = {"before": {"found": len(found0), "items": len(items0)}, "lost": sorted(lost),
                       "gain_reached": loop_rules.search_gain_reached(len(found0), len(items0), len(found1),
                                                                      len(items1), len(lost))}
        d.update(search_loop.bar(acc, d.get("result") == "kept"))
    firsts = first_answer_scorecards(meas, list(cards.values()))
    by_answer = {(v.get("scorecard_id"), v.get("qid")): v for v in rows("verdict")}
    for o in rows("answer_override"):
        if o.get("search_group") not in (None, ""):
            continue
        v = by_answer.get((firsts.get(o.get("run_id")), o.get("qid"))) or {}
        found = (json.loads(v.get("detail_json") or "{}") or {}).get("search") or {}
        o["search_group"] = score_rules.answer_search_group(found.get("retrieval"), o.get("outcome"))


def convert_set_json(text: str | None, target: str) -> str:
    meta = set_store.loads(text) or {}
    if not isinstance(meta, dict) or not str(meta.get("truthPackage") or "").endswith("-opt"):
        return text or ""
    meta["truthPackage"] = record.HISTORY_PACKAGE
    model = str(meta.get("truthModel") or "")
    if model.startswith("truth/") and model.count("/") == 1 and target:
        meta["truthModel"] = f"truth/{target}/{model[len('truth/'):]}"
    return json.dumps(meta, ensure_ascii=False)


def fill_commands(rows: list[dict]) -> None:
    """A step with no `command`: a command when the step before it has the same task."""
    by_seq: dict[tuple, str] = {}
    for r in rows:
        by_seq.setdefault((r.get("workflow_run_id"), int(r.get("seq") or 0)), r.get("task") or "")
    for r in rows:
        if r.get("command") in (None, ""):
            before = by_seq.get((r.get("workflow_run_id"), int(r.get("seq") or 0) - 1))
            r["command"] = "true" if before is not None and before == r.get("task") else "false"


def row_key(table: str, r: dict) -> str:
    keys = record.SCHEMA[table][0]
    key = "|".join(str(r.get(k) or "") for k in keys)
    if table in record.CONTENT_TABLES:
        key += "|" + r["content_sha"][:16]
    return key


# ------------------------------------------------------------------ answers as values

# An answer row's outcome as a verdict's status (score_answer.verdict).
ANSWER_STATUS = {"pass": "pass", "fail": "fail", "unsure": "unsure"}


def _num(v: str | None, kind=float):
    return None if v in (None, "") else kind(float(v)) if kind is int else kind(v)


def _bool(v: str | None) -> bool | None:
    return None if v in (None, "") else str(v).lower() == "true"


def answer_values(run_id: str, answers: list[dict], needs: list[dict], m: dict) -> dict[str, list[dict]]:
    """One run's answer and retrieval_need rows as the values that hold them
    now: a Measurement (each answer's result as its item), a Scorer and a
    Scorecard (a verdict per answer, with what search delivered and each
    need). Read back, they give the answer and retrieval_need rows' facts.
    What an old row never held stays empty: the question, the judge's own
    word on the golden (read back from whether it counts and was doubted), and
    the judge's cost apart from the answerer's (the row held their sum)."""
    from boxes import measure_answer, score_answer, values
    by_q: dict[str, list[dict]] = {}
    for n in needs:
        by_q.setdefault(n.get("qid") or "", []).append(
            {"need": n.get("need"), "kind": n.get("kind"), "found": _bool(n.get("found")),
             "delivery": n.get("delivery") or "", "miss_reason": n.get("miss_reason") or "",
             "unmeasured": bool(_bool(n.get("unmeasured")))})
    items, verdicts = [], []
    for a in answers:
        q = a["qid"]
        items.append({"qid": q, "request": {"question": None, "settings": {}}, "latency_s": _num(a.get("seconds")),
                      "error": None, "event": {
                          "qid": q, "answer_text": a.get("answer_text") or "", "final_query": a.get("final_query") or None,
                          "wall_seconds": _num(a.get("seconds")), "num_turns": _num(a.get("turns"), int),
                          "host_tool_uses": _num(a.get("tool_calls"), int), "cost_usd": _num(a.get("cost_usd")),
                          "input_tokens": _num(a.get("input_tokens"), int),
                          "output_tokens": _num(a.get("output_tokens"), int)}})
        outcome, counts, doubted = a.get("outcome") or "none", _bool(a.get("counts")) is not False, bool(_bool(a.get("doubted")))
        tag = a.get("wrong_tag")
        if outcome == "near":
            # An old near match: wrong, with a tag (near_match_tag).
            outcome, tag = "fail", tag or near_match_tag(a.get("judge_reason"))
        status = ANSWER_STATUS.get(outcome, score_answer.UNDECIDED)
        tried = (("wrong", tag) if outcome == "fail" and not a.get("verdict") else
                 score_rules.try_outcome(a.get("verdict") or None, counts=counts, tag=tag))
        verdicts.append({
            "qid": q, "status": status,
            "score": None if status == score_answer.UNDECIDED else 1.0 if status == "pass" else 0.0,
            "verdict": a.get("verdict") or None, "reason": a.get("judge_reason") or None,
            "judge_doubt": "verified_wrong" if not counts else "suspect" if doubted else None,
            "doubted": doubted, "must_not_use": [], "split": a.get("split") or None, "tags": [],
            "judge": {"scorer": a.get("scorer") or "", "judge_votes": a.get("judge_votes") or None,
                      "judge_agree": _bool(a.get("judge_agree")),
                      "model_gap": [x for x in (a.get("model_gap") or "").split("; ") if x]},
            "outcome": outcome, "counts": counts, "golden_revision": a.get("golden_revision") or None,
            "no_golden": bool(_bool(a.get("no_golden"))), "try_outcome": tried[0], "wrong_tag": tried[1],
            "search": {"entities_required": a.get("entities_required") or None,
                       "entities_delivered": a.get("entities_delivered") or None,
                       "retrieval": a.get("retrieval") or None, "retrieval_recall": _num(a.get("retrieval_recall")),
                       "retrieval_recall_exact": _num(a.get("retrieval_recall_exact")),
                       "retrieval_needed": _num(a.get("retrieval_needed"), int),
                       "retrieval_found": _num(a.get("retrieval_found"), int),
                       "group": score_rules.answer_search_group(a.get("retrieval") or None, outcome)},
            "need_rows": by_q.get(q, [])})
    ms = values.Measurement(instrument="answer", workload_id="", subject_id="",
                            search_mode=m.get("retrieval_mode") or "", started_at=m.get("started_at") or "",
                            ended_at=m.get("ended_at") or "", finished=(m.get("status") or "complete") == "complete",
                            items=items, settings={"run": run_id, "converted": True})
    by = values.Scorer(instrument="answer", settings={"judgeModel": m.get("judge_model") or None, "converted": True})
    sc = values.Scorecard(instrument="answer", measurement_id=ms.id, golden_id="", workload_id="",
                          workload_version=m.get("set_sha") or "", subject_id="", search_mode=ms.search_mode,
                          statuses=list(score_answer.STATUSES), items=verdicts,
                          totals=score_answer.totals(verdicts, {}), at=m.get("ended_at") or "", scorer_id=by.id)
    base = {"workflow_run_id": m.get("workflow_run_id") or "", "target": m.get("target") or ""}
    j = json.dumps
    return {
        "measurement_item": [{**base, "run_id": run_id, "qid": it["qid"], "seq": n, "latency_s": it["latency_s"],
                              "error": None, "request_json": j(it["request"], sort_keys=True),
                              "event_json": j(it["event"], sort_keys=True, ensure_ascii=False),
                              **measure_answer.item_summary(it["event"])}
                             for n, it in enumerate(items, 1)],
        "scorer": [{**base, "scorer_id": by.id, "instrument": "answer", "judge_model": m.get("judge_model") or "",
                    "settings_json": j(by.settings, sort_keys=True), "at": m.get("ended_at") or ""}],
        "scorecard": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "instrument": "answer",
                       "workload_version": sc.workload_version, "search_mode": sc.search_mode,
                       "statuses_json": j(sc.statuses), "totals_json": j(sc.totals, sort_keys=True),
                       "items": len(verdicts), "at": sc.at, "scorer_id": by.id}],
        "verdict": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "instrument": "answer",
                     "qid": v["qid"], "seq": n, "status": v["status"], "score": v["score"],
                     "flags": "doubted" if v["doubted"] else "",
                     "detail_json": j({k: x for k, x in v.items() if k not in ("qid", "status", "score")},
                                      sort_keys=True, ensure_ascii=False), **score_answer.verdict_columns(v)}
                    for n, v in enumerate(verdicts, 1)],
        "search_need": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "qid": v["qid"], **n}
                        for v in verdicts for n in v["need_rows"]],
        "_measurement_id": [{"id": ms.id}]}


def replay_values(run_id: str, timings: list[dict], calls: list[dict], m: dict) -> dict[str, list[dict]]:
    """One replay's timing and timing_call rows as the Measurement that holds
    them now: each query's replay row as its item, its calls in order as the
    row's call log, and the Scorecard of its times. Read back (history_model's
    timing views), they give the old rows' facts. What an old row never held
    stays out: the rows it returned, the rest of the server's path report, and
    the base replay it was compared with. Its Scorecard holds the times alone
    (measure_rules.replay_numbers over its items, every query with a time
    counted as often as it runs) and no verdict: there was nothing to check
    rows against. It is the shape a replay has now, so a reader reads a
    replay's times from its Scorecard and nowhere else."""
    from boxes import values
    by_q: dict[str, list[dict]] = {}
    for c in sorted(calls, key=lambda c: int(c.get("seq") or 0)):
        by_q.setdefault(c.get("query_id") or "", []).append({k: v for k, v in {
            "role": c.get("role") or None, "start": c.get("started_at") or None, "end": c.get("ended_at") or None,
            "ms": _num(c.get("ms")), "round_trip_ms": _num(c.get("round_trip_ms")),
            "correlation_id": c.get("correlation_id") or None, "bytes": _num(c.get("bytes"), int),
            "error": bool(c.get("error")), "error_text": c.get("error") or None,
            "table_id": c.get("table_id") or None, "tier": c.get("tier") or None}.items()})
    items = []
    for t in timings:
        q = t.get("query_id") or ""
        sb = {k: t.get(c) for k, c in (("tableId", "table_id"), ("tier", "served_tier"), ("mode", "served_mode"),
                                       ("measuredOn", "measured_on"), ("dataAsOf", "data_as_of")) if t.get(c)}
        ev = {"qid": q, "query": t.get("query_text") or None, "source": t.get("source_name") or None,
              "count": _num(t.get("times_run")), "median_ms": _num(t.get("median_ms")),
              "max_ms": _num(t.get("max_ms")), "min_ms": _num(t.get("min_ms")),
              "served_from": [x for x in (t.get("served_from") or "").split(",") if x],
              "query_cost_bytes": _num(t.get("bytes"), int), "rows_sha": t.get("rows_sha") or None,
              "error": t.get("error") or None, "served_by": sb, "ran_on": t.get("engine") or None,
              "tags": [x for x in (t.get("tags") or "").split(",") if x],
              "served_by_stable": _bool(t.get("served_by_stable")), "as_of_form": t.get("as_of_form") or None,
              "skipped": json.loads(t["skipped"]) if t.get("skipped") else [],
              "error_reason": t.get("error_reason") or None, "call_log": by_q.get(q, [])}
        if _bool(t.get("stable")) is not None:
            ev["unstable_rows"] = not _bool(t.get("stable"))
        ms = ev["median_ms"]
        items.append({"qid": q, "request": {"qid": q, "query": ev["query"], "count": ev["count"]},
                      "latency_s": None if ms is None else round(ms / 1000, 4), "error": ev["error"], "event": ev})
    ms_ = values.Measurement(instrument="replay", workload_id="", subject_id="", search_mode="",
                             started_at=m.get("started_at") or "", ended_at=m.get("ended_at") or "",
                             finished=(m.get("status") or "complete") == "complete", items=items,
                             settings={"run": run_id, "converted": True})
    first = timings[0] if timings else {}
    base = {"workflow_run_id": m.get("workflow_run_id") or first.get("workflow_run_id") or "",
            "target": m.get("target") or first.get("target") or ""}
    j = json.dumps
    from boxes import measure_replay, measure_rules
    return {
        "measurement_item": [{**base, "run_id": run_id, "qid": it["qid"], "seq": n, "latency_s": it["latency_s"],
                              "error": it["error"], "request_json": j(it["request"], sort_keys=True),
                              "event_json": j(it["event"], sort_keys=True, ensure_ascii=False),
                              **measure_replay.item_summary(it["event"])}
                             for n, it in enumerate(items, 1)],
        "replay_call": [{**base, "run_id": run_id, "qid": it["qid"], **c}
                        for it in items for c in measure_replay.call_rows(it["event"])],
        "scorecard": [{**base, "scorecard_id": f"sc-converted-{ms_.id}", "measurement_id": ms_.id,
                       "instrument": "replay", "items": len(items), "undecided": 0, "scorer_id": "convert_record",
                       "at": m.get("ended_at") or m.get("started_at") or "",
                       "totals_json": j(measure_rules.replay_numbers(
                           {"median_ms": it["event"]["median_ms"], "times_run": it["event"]["count"]} for it in items),
                           sort_keys=True)}],
        "_measurement_id": [{"id": ms_.id}]}


def decision_values(rows: list[dict]) -> tuple[str, str, dict[str, list[dict]]]:
    """One R decision's decision_question rows as what holds them now: a
    pooled Comparison whose items are the questions' tries on each side, and
    the decision's reading of each question (role, moved, flip) as JSON.
    Returns (the comparison's id, that JSON, the rows to write)."""
    from boxes import compare_rules, values

    def n(x: Any) -> int:
        return int(float(x)) if x not in (None, "") else 0
    items, reading = [], []
    for r in rows:
        r = convert_row("decision_question", dict(r), {})
        bt, ct = n(r.get("base_attempts")), n(r.get("candidate_attempts"))
        bp, cp = bt - n(r.get("base_failed")), ct - n(r.get("candidate_failed"))
        bf, cf = n(r.get("base_fails")), n(r.get("candidate_fails"))
        way = ("set_aside" if r.get("role") == "set_aside" else
               ("same" if not bt and not ct else "undecided") if not bt or not ct else
               compare_rules.moved((bp, bf, bt), (cp, cf, ct)) or "same")
        items.append({"qid": r["qid"], "base_status": None, "candidate_status": None,
                      "base_score": compare_rules.share((bp, bf, bt)),
                      "candidate_score": compare_rules.share((cp, cf, ct)),
                      "moved": way, "split": r.get("split") or None, "tags": [],
                      "base_tries": bt, "base_passes": bp, "base_measured": None, "base_doubted": None,
                      "candidate_tries": ct, "candidate_passes": cp, "candidate_measured": None,
                      "candidate_doubted": None, "base_fails": bf, "candidate_fails": cf})
        reading.append({"qid": r["qid"], "role": r.get("role") or "other", "moved": r.get("moved") or "",
                        "flip": r.get("flip") or "", "flip_title": r.get("flip_title") or None})
    c = values.Comparison(instrument="answer", workload_version="", search_mode="", base_scorecard_id="",
                          candidate_scorecard_id="", base_subject_id="", candidate_subject_id="", items=items,
                          base_totals={"converted": True}, candidate_totals={"converted": True})
    base = {"workflow_run_id": rows[0].get("workflow_run_id") or "", "target": rows[0].get("target") or ""}
    count = {w: sum(1 for i in items if i["moved"] == w) for w in ("gained", "lost", "same", "undecided", "set_aside")}
    j = json.dumps
    return c.id, j(reading), {
        "comparison": [{**base, "comparison_id": c.id, "instrument": "answer", **count,
                        "base_totals_json": j(c.base_totals), "candidate_totals_json": j(c.candidate_totals)}],
        "comparison_item": [{**base, "comparison_id": c.id, "seq": k,
                             **{x: j(v) if isinstance(v, list) else v for x, v in i.items()}}
                            for k, i in enumerate(items, 1)]}


def confirm_base(confirm: dict, runs: list[dict], replays: dict[str, dict]) -> tuple[str, str] | None:
    """The base an old confirm replay was shown against, and its kind
    (record.BASE_KINDS), as the history model chose it before the confirm
    stored its Comparison: the run replayed beside it, else the newest replay
    of its workflow run that no other candidate measured, else the newest
    baseline of its candidate. `replays` maps a replay's run to its
    measurement row."""
    cid, rid = confirm.get("candidate_id"), confirm.get("run_id")
    beside = [r["run_id"] for r in runs if r.get("role") == "beside_confirm" and r.get("candidate_id") == cid
              and r.get("paired_with") == rid and r["run_id"] in replays]
    if beside:
        return max(beside), "beside"
    measured = {r.get("run_id") for r in runs if r.get("role") != "baseline"}
    wf = (replays.get(rid) or {}).get("workflow_run_id") or confirm.get("workflow_run_id")
    same = [r for r, m in replays.items() if m.get("workflow_run_id") == wf and r != rid and r not in measured]
    if same:
        return max(same), "same_run"
    base = [r["run_id"] for r in runs if r.get("role") == "baseline" and r.get("candidate_id") == cid
            and r["run_id"] in replays]
    return (max(base), "baseline") if base else None


def confirm_values(confirm: dict, base: tuple[str, str], events: dict[str, list[dict]], m: dict,
                   outcome: dict | None) -> dict[str, list[dict]]:
    """One old confirm replay's Comparison with its base (confirm_base), and
    the Decision its candidate's recorded `outcome` event (converted) holds,
    as rows. `events` maps a replay's run to its items' replay rows."""
    import dataclasses
    from boxes import chain, decide, decide_rules, values
    band = float(m.get("latency_band") or decide_rules.LATENCY_BAND)
    floor = float(m.get("min_delta_ms") or decide_rules.MIN_DELTA_MS)
    c = chain.rows_comparison(events[base[0]], events[confirm["run_id"]], band, floor)
    c = dataclasses.replace(c, base_scorecard_id="", candidate_scorecard_id="", base_subject_id="",
                            candidate_subject_id="")
    row = {"workflow_run_id": confirm.get("workflow_run_id") or "", "target": confirm.get("target") or ""}
    count = {w: sum(1 for i in c.items if i["moved"] == w) for w in ("gained", "lost", "same", "undecided", "set_aside")}
    j = json.dumps
    out: dict[str, list[dict]] = {
        "comparison": [{**row, "comparison_id": c.id, "instrument": "replay", "workload_version": c.workload_version,
                        **count, "base_totals_json": j(c.base_totals, sort_keys=True),
                        "candidate_totals_json": j(c.candidate_totals, sort_keys=True),
                        "candidate_id": confirm.get("candidate_id") or "", "base_run_id": base[0],
                        "candidate_run_id": confirm["run_id"], "base_kind": base[1]}],
        "comparison_item": [{**row, "comparison_id": c.id, "seq": k,
                             **{x: j(v) if isinstance(v, list) else v for x, v in i.items()}}
                            for k, i in enumerate(c.items, 1)]}
    if outcome and outcome.get("event") in record.OUTCOMES:
        # The outcome is the one recorded then, by the rule of that day: today's rule is not applied to it,
        # and the row does not say it was (no version, no condition, marked converted).
        rule = {"name": decide.replay_rule(band, floor)["name"], "instrument": "replay", "conditions": [],
                "converted": True}
        d = values.Decision(comparison_id=c.id, candidate_id=confirm.get("candidate_id") or "",
                            result=outcome["event"], rule=rule, aims=[], conditions=[],
                            lost=[], reason=f"{outcome['event']}: the outcome recorded before the confirm stored "
                                            f"its decision", at=outcome.get("at") or "")
        out["decision"] = [{**row, "candidate_id": d.candidate_id, "round": 1, "at": d.at, "rule": d.rule["name"],
                            "result": d.result, "reason": outcome.get("reason") or "", "gained": count["gained"],
                            "lost": count["lost"], "net": count["gained"] - count["lost"], "detail": d.reason,
                            "decision_id": d.id, "comparison_id": c.id, "instrument": "replay",
                            "rule_json": j(d.rule, sort_keys=True), "conditions_json": "[]", "aims_json": "[]",
                            "lost_json": "[]"}]
    return out


def old_confirms(runs: list[dict], replays: dict[str, dict], events: dict[str, list[dict]], compared: set,
                 candidate_events: list[dict]) -> list[tuple[dict, dict[str, list[dict]]]]:
    """Each confirm replay (a candidate_run row of role confirm) that has no
    stored Comparison (`compared` names the runs that do) and whose base is
    here, with its rows (confirm_values). `replays` maps a replay's run to its
    measurement row, `events` to its items' replay rows."""
    outcomes = sorted((convert_row("candidate_event", dict(e), {}) for e in candidate_events),
                      key=lambda e: e.get("at") or "")
    out = []
    for r in runs:
        if r.get("role") != "confirm" or r.get("run_id") in compared or r.get("run_id") not in events:
            continue
        base = confirm_base(r, runs, replays)
        if base is None or base[0] not in events:
            continue
        since = (replays.get(r["run_id"]) or {}).get("started_at") or ""
        outcome = next((e for e in outcomes if e.get("candidate_id") == r.get("candidate_id")
                        and (e.get("at") or "") >= since and e.get("event") in record.OUTCOMES), None)
        out.append((r, confirm_values(r, base, events, replays.get(r["run_id"]) or {}, outcome)))
    return out


CHECK_INTS = ("cases", "unscored", "no_golden", "doubted", "compared", "flips", "run_failed_flips",
              "passed_a", "passed_b")


def check_values(check: dict, runs: list[dict], splits: list[dict]) -> dict:
    """One old check row, with its check_run and check_split rows, as the
    stored Check's row. An old check never held the Scorecards it compared, so
    it names no Comparison."""
    from boxes import store, values
    nums = {**{k: int(float(check[k])) for k in CHECK_INTS if check.get(k) not in (None, "")},
            **{k: float(check[k]) for k in ("flip_low", "flip_high") if check.get(k) not in (None, "")}}
    side_runs = {s: [r["run_id"] for r in sorted((x for x in runs if x.get("side") == s),
                                                 key=lambda x: int(float(x.get("position") or 0)))]
                 for s in ("a", "b")}
    sp: dict[str, dict] = {}
    for r in splits:
        sp.setdefault(r["side"], {})[r["split"]] = {
            "passed": _num(r.get("passed"), int), "scored": _num(r.get("scored"), int),
            "low": _num(r.get("low")), "high": _num(r.get("high"))}
    k = values.Check(comparison_id="", result=(check.get("verdict") or "").lower(),
                     reasons=[x for x in (check.get("failed_test") or "").split(",") if x], numbers=nums,
                     splits=sp, runs=side_runs, at=check.get("at") or "")
    return {**{c: check.get(c) or "" for c in ("workflow_run_id", "target", "check_n", "role", "candidate_id")},
            "check_id": k.id, "comparison_id": "", "result": k.result, "reasons": ",".join(k.reasons),
            "at": k.at, **{n: nums.get(n) for n in store.Store.CHECK_NUMBERS},
            "splits_json": json.dumps(k.splits, sort_keys=True), "runs_json": json.dumps(k.runs, sort_keys=True)}


def flip_value(r: dict) -> dict:
    """One old flip row as the flip classifier's Finding about that pair. An
    old row never named the Scorecards of the two tries."""
    from boxes import values
    f = values.Finding(instrument="answer", scorecard_id="", measurement_id="", need="", cause=r.get("cause") or "",
                       code="flip", owner=diagnose_rules.flip_owner(r.get("cause")),
                       items=[{"qid": r["qid"], "split": r.get("split") or None, "verdict_a": r.get("verdict_a") or None,
                               "verdict_b": r.get("verdict_b") or None, "run_a": r["run_a"], "run_b": r["run_b"],
                               "scorecard_a": "", "dimension": r.get("dimension") or "",
                               "check_n": _num(r.get("check_n"), int)}], model={})
    return {"finding_id": f.id, "workflow_run_id": r.get("workflow_run_id") or "", "target": r.get("target") or "",
            "scorecard_id": "", "measurement_id": "", "instrument": "answer", "need": "", "cause": f.cause,
            "code": "flip", "owner": f.owner, "items": 1, "qids": r["qid"],
            "items_json": json.dumps(f.items, sort_keys=True, ensure_ascii=False), "model_json": "{}", "at": ""}


def table_of(f: pathlib.Path) -> str | None:
    """A CSV's table: R's batch (`opt_<table>__<batch>.csv`), or a file of
    the old local store's folder per table (`<table>/<order>__<batch>.csv`)."""
    if f.suffix == ".csv" and f.parent.name in record.SCHEMA and not f.stem.startswith(record.PREFIX):
        return f.parent.name
    return record.table_of(f) if f.suffix == ".csv" else None


def sibling(f: pathlib.Path, table: str) -> pathlib.Path:
    """Where `table`'s file of the same batch goes: beside a flat batch file,
    or in its own folder of local storage, under the same name."""
    if f.stem.startswith(record.PREFIX):
        return f.with_name(record.PREFIX + table + f.stem[len(record.PREFIX) + len(table_of(f) or ""):] + ".csv")
    return f.parent.parent / table / f.name


# ------------------------------------------------------------------ the folder

def read_csv(f: pathlib.Path) -> tuple[list[str], list[dict]]:
    with f.open(newline="") as fh:
        rd = csv.DictReader(fh)
        return list(rd.fieldnames or []), list(rd)


# Tables the record no longer has: an answer run's answers and needs are its
# Measurement and Scorecard now (answer_values), a replay's timings and calls
# its Measurement (replay_values), and the questions a decision read its
# Comparison and its own reading of each (decision_values).
DROPPED = ("answer", "retrieval_need", "timing", "timing_call", "decision_question", "check_run", "check_split",
           "flip")


def dropped_table(f: pathlib.Path) -> str | None:
    """A file of a dropped table: `opt_<table>__<batch>.csv`, or `<table>/<file>.csv` in local storage."""
    stem = f.stem
    if stem.startswith(record.PREFIX) and "__" in stem and stem[len(record.PREFIX):].split("__", 1)[0] in DROPPED:
        return stem[len(record.PREFIX):].split("__", 1)[0]
    return f.parent.name if f.parent.name in DROPPED and f.suffix == ".csv" else None


class AlreadyCurrent(SystemExit):
    """A record folder whose CSVs already have today's columns."""


def convert_rows(folder: pathlib.Path, runs: pathlib.Path | None, dry: bool,
                 fresh: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    dropped = sorted(f for f in folder.rglob("*.csv") if not f.name.startswith(".") and dropped_table(f))
    files = sorted(f for f in folder.rglob("*.csv") if not f.name.startswith(".") and table_of(f))
    data = {f: (table_of(f), *read_csv(f)) for f in files}
    gone = {f: (dropped_table(f), *read_csv(f)) for f in dropped}
    new_files: dict[pathlib.Path, tuple[str, list[dict]]] = {}
    # A check row with no check_id is the old check: it and its check_run and
    # check_split rows become the stored Check (check_values).
    for f in [f for f, (t, head, _) in data.items() if t == "check" and "check_id" not in head]:
        gone[f] = data.pop(f)
        dropped.append(f)
        new_files[f] = ("check", [])
    stale = {f for f, (t, head, _) in data.items() if head != record.columns(t)} | set(dropped) | {
        f for f, (t, _, rows) in data.items() if t == "verdict" and any(no_replies(r) for r in rows)}
    # A check stored before its tries' rows were (fill_check_values).
    if not any(t == "check_try_run" for t, _, _ in data.values()):
        stale |= {f for f, (t, _, rows) in data.items() if t == "check" and rows}
    if not files and not dropped:
        raise SystemExit(f"Refused: no record CSV under {folder}. Fix: name the folder that holds "
                         f"<table>/*.csv or opt_<table>__*.csv.")
    if not stale:
        raise AlreadyCurrent(f"Refused: {folder} is already in the go-forward shape: every file has the columns "
                         f"record.SCHEMA names. Nothing to convert.")
    # R kept the keep rule's reading of each decision beside its rows (<out>/accept): one_writer_shape reads it.
    ctx: dict[str, Any] = {"issues": {}, "unsure": {}, "diffs": {}, "accept_dir": folder / "accept"}
    ctx["instruments"] = {r.get("run_id"): r.get("instrument") for f, (t, _, rows) in data.items()
                          if t == "measurement" for r in rows}
    ctx["started"] = {r.get("run_id"): r.get("started_at") for f, (t, _, rows) in data.items()
                      if t == "measurement" for r in rows}
    ctx["wf_started"] = {r.get("workflow_run_id"): r.get("started_at") for f, (t, _, rows) in data.items()
                         if t == "workflow" for r in rows}
    for f, (t, _, rows) in [*data.items(), *gone.items()]:
        for r in rows:
            if t == "answer" and r.get("verdict") == "needs_human":
                ctx["unsure"][(r.get("run_id"), r.get("qid"), r.get("attempt"))] = True
            if t == "model_edit" and r.get("diff"):
                ctx["diffs"][r.get("candidate_id") or r.get("edit_id")] = r["diff"]
    if runs and runs.is_dir():
        for ev in [*runs.rglob("events.jsonl"), *runs.rglob("findings.jsonl")]:
            for e in read_jsonl(ev):
                if e.get("kind") == "issue":
                    ctx["issues"][(ev.parent.name, e.get("issue_id"))] = e
    # The answer runs measured before their measurements were values: each
    # becomes a Measurement and a Scorecard (answer_values), written beside it.
    answer_files: dict[str, list] = {}
    replay_files: dict[str, list] = {}
    decided_files: dict[tuple[str, str], list] = {}
    checked: dict[tuple[str, str], dict[str, list]] = {}
    for f, (t, _, rows) in gone.items():
        for r in rows:
            if t in ("check", "check_run", "check_split", "flip"):
                checked.setdefault((r.get("workflow_run_id") or "", str(r.get("check_n"))), {}).setdefault(
                    t, []).append((f, r))
                continue
            if t == "decision_question":
                decided_files.setdefault((r.get("candidate_id") or "", str(r.get("round"))), []).append((f, r))
                continue
            (replay_files if t in ("timing", "timing_call") else answer_files).setdefault(
                r.get("run_id") or "", []).append((f, t, r))
    framed = {r.get("run_id") for f, (t, _, rows) in data.items() if t == "measurement" for r in rows
              if r.get("measurement_id")}
    meas = {r.get("run_id"): r for f, (t, _, rows) in data.items() if t == "measurement" for r in rows}
    ctx["answer_runs"] = {}
    for rid, got in answer_files.items():
        # Converted first: the values hold the answer as the answer table now reads it.
        answers = [convert_answer({k: v for k, v in r.items() if k != "key"}) for _, t, r in got if t == "answer"]
        if rid in framed or not answers:
            continue
        made = answer_values(rid, answers, [r for _, t, r in got if t == "retrieval_need"], meas.get(rid) or {})
        ctx["answer_runs"][rid] = made.pop("_measurement_id")[0]["id"]
        home = next(f for f, t, _ in got if t == "answer")
        for t, rows in made.items():
            if rows:
                # Runs whose answers shared a batch share its files.
                new_files.setdefault(sibling(home, t), (t, []))[1].extend(rows)
    # The replays recorded before their measurements were values: each
    # becomes a Measurement (replay_values), written beside it.
    ctx["replay_runs"] = {}
    for rid, got in replay_files.items():
        timings = [r for _, t, r in got if t == "timing"]
        if rid in framed or not timings:
            continue
        made = replay_values(rid, timings, [r for _, t, r in got if t == "timing_call"], meas.get(rid) or {})
        ctx["replay_runs"][rid] = made.pop("_measurement_id")[0]["id"]
        home = next(f for f, t, _ in got if t == "timing")
        for t, rows in made.items():
            if rows:
                new_files.setdefault(sibling(home, t), (t, []))[1].extend(rows)
    # The confirm replays recorded before their Comparison was stored: each
    # gets one, and the Decision its recorded outcome holds (confirm_values).
    replays = {r: meas.get(r) or {} for r in ctx["replay_runs"]}
    replays.update({r.get("run_id"): r for r in meas.values() if r.get("instrument") == "replay"})
    events: dict[str, list[dict]] = {}
    for f, (t, rows) in [*((f, (t, rows)) for f, (t, rows) in new_files.items()),
                         *((f, (t, rows)) for f, (t, _, rows) in data.items())]:
        if t == "measurement_item":
            for r in rows:
                if r.get("run_id") in replays:
                    events.setdefault(r["run_id"], []).append(json.loads(r["event_json"]))
    compared = {r.get("candidate_run_id") for f, (t, _, rows) in data.items() if t == "comparison" for r in rows}
    runs_rows = [(f, r) for f, (t, _, rows) in data.items() if t == "candidate_run" for r in rows]
    home = {id(r): f for f, r in runs_rows}
    for r, made in old_confirms([r for _, r in runs_rows], replays, events, compared, [
            r for f, (t, _, rows) in data.items() if t == "candidate_event" for r in rows]):
        for t, rows in made.items():
            new_files.setdefault(sibling(home[id(r)], t), (t, []))[1].extend(rows)
    # The decisions recorded before their questions were values: each
    # becomes a Comparison and the decision's reading of each question.
    ctx["decided"] = {}
    for k, got in decided_files.items():
        cid, reading, made = decision_values([r for _, r in got])
        ctx["decided"][k] = (cid, reading)
        for t, rows in made.items():
            new_files.setdefault(sibling(got[0][0], t), (t, []))[1].extend(rows)
    # The checks recorded before a check was a value: each becomes its Check,
    # and each flip the classifier's Finding about that pair.
    for got in checked.values():
        for f, r in got.get("check", []):
            new_files.setdefault(f, ("check", []))[1].append(check_values(
                r, [x for _, x in got.get("check_run", [])], [x for _, x in got.get("check_split", [])]))
        for f, r in got.get("flip", []):
            new_files.setdefault(sibling(f, "finding"), ("finding", []))[1].append(flip_value(r))
    ctx["replies"] = old_replies([*((t, rows) for t, _, rows in data.values()), *new_files.values()], runs)
    for f, (t, rows) in new_files.items():
        if t == "verdict":
            rows[:] = [with_replies(r, ctx) for r in rows]
    changed: dict[str, int] = {}
    shas: dict[str, str] = {}
    # Cases and goldens first: their new hashes are what the other tables name.
    order = sorted(data, key=lambda f: data[f][0] not in record.CONTENT_TABLES)
    out = {}
    for f in order:
        t, head, rows = data[f]
        new_rows = []
        for r in rows:
            before = dict(r)
            r = {k: v for k, v in r.items() if k != "key"}
            r = convert_row(t, r, ctx)
            if t in record.CONTENT_TABLES:
                old = r.get("content_sha") or ""
                r["content_sha"] = record.content_sha({k: r.get(k) for k in record.columns(t)[1:]})
                if old and old != r["content_sha"]:
                    shas[old] = r["content_sha"]
            new_rows.append(r)
            if {k: v for k, v in r.items() if k in before} != {k: v for k, v in before.items() if k in r}:
                changed[t] = changed.get(t, 0) + 1
        if t == "step":
            fill_commands(new_rows)
        out[f] = (t, new_rows)
    # Each item a Finding names, as its own row (an older record held them comma-joined only).
    listed = {r.get("finding_id") for f, (t, rows) in [*out.items(), *new_files.items()] if t == "finding_item"
              for r in rows}
    for f, (t, rows) in [*out.items(), *list(new_files.items())]:
        if t != "finding":
            continue
        made = [{"finding_id": r["finding_id"], "workflow_run_id": r.get("workflow_run_id") or "",
                 "target": r.get("target") or "", "qid": q.strip(), "seq": n}
                for r in rows if r.get("finding_id") not in listed
                for n, q in enumerate([q for q in (r.get("qids") or "").split(",") if q.strip()], 1)]
        if made:
            new_files.setdefault(sibling(f, "finding_item"), ("finding_item", []))[1].extend(made)
    fill_route_origins(out)
    fill_search_outcome(out, new_files, fresh, runs)
    fill_check_values(out, new_files)
    fill_answer_values(out, new_files)
    fill_replay_values(out, new_files)
    fill_decision_items(out, new_files)
    tables: dict[str, list[dict]] = {}
    for t, rows in [*out.values(), *new_files.values()]:
        tables.setdefault(t, []).extend(rows)
    fill_search_values(tables)
    for f, (t, rows) in out.items():
        for r in rows:
            for col in ("case_sha", "golden_sha"):
                if r.get(col) in shas:
                    r[col] = shas[r[col]]
            r["key"] = row_key(t, r)
        if not dry:
            record.write_csv(f, record.columns(t), rows)
    for f, (t, rows) in new_files.items():
        for r in rows:
            r["key"] = row_key(t, r)
        changed[t] = changed.get(t, 0) + len(rows)
        if not dry:
            f.parent.mkdir(parents=True, exist_ok=True)
            record.write_csv(f, record.columns(t), rows)
    for f in dropped:
        name = gone[f][0]
        changed[f"{name} (dropped)"] = changed.get(f"{name} (dropped)", 0) + len(gone[f][2])
        if not dry and f not in new_files:  # an old check file is written over by its Check
            f.unlink()
            if f.parent.name in DROPPED and not any(f.parent.iterdir()):
                f.parent.rmdir()
    return {"files": len(files), "stale_files": len(stale), "rows_changed": changed, "hashes": shas}


# ------------------------------------------------------------------ into the Parquet store

def old_store(folder: pathlib.Path) -> bool:
    """The old local store: a folder of CSV batches per table."""
    return any((folder / t).is_dir() and any((folder / t).glob("*.csv")) for t in record.SCHEMA)


def batches_of(folder: pathlib.Path, table: str) -> list[pathlib.Path]:
    """A table's CSV batches in the order the old model read them: the old
    store's by the order its file names start with, R's batches by name."""
    if (folder / table).is_dir():
        return sorted((folder / table).glob("*.csv"), key=lambda f: int(f.name.split("__", 1)[0]))
    return sorted(folder.glob(f"{record.PREFIX}{table}__*.csv"))


def store_sql(table: str, files: list[pathlib.Path], dst: pathlib.Path) -> str:
    """One table's batches as the old model read them, written as the typed
    Parquet the store holds. The old model cast every column with try_cast (a
    value that does not parse read as null) and kept one row per declared key
    (and revision, and content, where the table has them, which the store
    keeps): the row written last by its `at`, then the batch read last. Its
    key is made again from its columns (row_key's rule), so a later write
    merges into it."""
    keys, cols = record.SCHEMA[table]
    names = {c for c, _, _ in cols}
    typed = ['"key"::varchar as "key"'] + [
        f'"{c}"::varchar as "{c}"' if t == "varchar" else
        f'try_cast("{c}" as timestamptz)::timestamp as "{c}"' if t == "timestamp" else
        f'try_cast("{c}" as {t}) as "{c}"' for c, t, _ in cols]
    part = [f'"{k}"' for k in keys] + (['"content_sha"'] if table in record.CONTENT_TABLES else []) + (
        ['"revision"'] if "revision" in names and "revision" not in keys else [])
    key = "concat_ws('|', " + ", ".join(f'"{k}"' for k in keys) + ")" + (
        " || '|' || left(\"content_sha\", 16)" if table in record.CONTENT_TABLES else "")
    empty = ", ".join(f'null::varchar as "{c}"' for c in record.columns(table))
    reads = [f"select {empty}, 0 as __p, 0 as __n where false"] + [
        f"select *, {i} as __p, row_number() over () as __n from read_csv({record.sql_text(f)}, all_varchar = true, "
        f"header = true)" for i, f in enumerate(files, 1)]
    union = "\n    union all by name\n    ".join(reads)
    order = ('try_cast("at" as timestamptz) desc nulls last, ' if "at" in names else "") + "__p desc, __n desc"
    return (f"copy (select * exclude (__p, __n) replace ({key} as \"key\") from (\n  select {', '.join(typed)}, "
            f"__p, __n from (\n    {union}\n  ) qualify row_number() over (partition by {', '.join(part)} "
            f"order by {order}) = 1\n) order by __p, __n) to {record.sql_text(dst)} (format parquet);\n")


def into_store(folder: pathlib.Path, store: pathlib.Path, dry: bool) -> dict[str, int]:
    """Every table's CSV batches in `folder` (the old store, or R's out
    folder) as one Parquet file per table in `store`, in one DuckDB run. The
    old store's CSV folders are deleted after; R's batches are left, since R
    reads them. Returns the rows stored per table."""
    if any((store / f"{t}.parquet").is_file() for t in record.SCHEMA):
        raise SystemExit(f"Refused: {store} already holds a Parquet store. Fix: convert into an empty folder, or "
                         f"load new batches with R push.")
    groups = {t: batches_of(folder, t) for t in record.SCHEMA}
    counts = {t: 0 for t in record.SCHEMA}
    for t, files in groups.items():
        for f in files:
            counts[t] += len(read_csv(f)[1])
    if dry:
        return counts
    store.mkdir(parents=True, exist_ok=True)
    tmps = {t: store / f".{t}.parquet.convert.tmp" for t in record.SCHEMA}
    try:
        # A writer of the store like any other: it holds the store's lock (record.store_lock).
        with record.store_lock(store):
            record.duckdb("set TimeZone = 'UTC';\n" + "".join(store_sql(t, groups[t], tmps[t]) for t in record.SCHEMA))
            for t, tmp in tmps.items():
                os.replace(tmp, record.store_file(store, t))
    finally:
        for tmp in tmps.values():
            tmp.unlink(missing_ok=True)
    if old_store(folder):
        for t in record.SCHEMA:
            if (folder / t).is_dir():
                shutil.rmtree(folder / t)
    return {t: len(record.parquet_rows(record.store_file(store, t))) for t in record.SCHEMA}


def read_jsonl(p: pathlib.Path) -> list[dict]:
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]


def write_jsonl(p: pathlib.Path, rows: list[dict]) -> None:
    p.write_text("".join(json.dumps(r) + "\n" for r in rows))


def convert_run(run: pathlib.Path, dry: bool) -> list[str]:
    """One run folder: findings out of events.jsonl, old event shapes, Diagnose's run.json fields."""
    said = []
    ev = run / "events.jsonl"
    events = read_jsonl(ev) if ev.is_file() else []
    keep, findings = [], []
    for e in events:
        if e.get("kind") == "gate":
            e["kind"] = "acceptance_check"
            said.append("gate event renamed acceptance_check")
        for old, new in OLD_SCORE_FIELDS.items():
            if old in e:
                e[new] = e.pop(old)
                said.append(f"{old} renamed {new}")
        if isinstance(e.get("contaminated"), str) and e["contaminated"] in ("true", "false"):
            e["contaminated"] = e["contaminated"] == "true"
            said.append("contaminated string made a bool")
        if e.get("kind") in ("issue", "issue_status"):
            if e.get("kind") == "issue":
                e["primary_code"] = OLD_CODES.get(e.get("primary_code"), e.get("primary_code"))
                e["contributing_codes"] = [OLD_CODES.get(c, c) for c in e.get("contributing_codes") or []]
            findings.append(e)
        else:
            keep.append(e)
    for e in keep:
        if e.get("kind") == "score" and e.get("verdict") == "near_match":
            e.update(verdict="no_match", wrong_tag=near_match_tag(e.get("reason")))
            said.append("a near_match score became no_match with a wrong-answer tag")
    replies = near_match_replies(run)
    if replies:
        said.append(f"{len(replies)} saved judge repl(ies) said near_match: now no_match with a wrong-answer tag")
    meta_p = run / "run.json"
    meta = json.loads(meta_p.read_text()) if meta_p.is_file() else {}
    diag = {k: meta.pop(k) for k in ("diagnoserModel", "diagnoserManifest", "diagnoseCostUsd") if k in meta}
    for d in meta.get("doubtedGoldens") or []:
        if isinstance(d, dict) and "gold_status" in d:
            d["judge_doubt"] = d.pop("gold_status")
            said.append("doubtedGoldens: gold_status renamed judge_doubt")
    if diag:
        findings.append({"kind": "diagnoser", "model": diag.get("diagnoserModel") or "",
                         "manifest": diag.get("diagnoserManifest"), "cost_usd": diag.get("diagnoseCostUsd")})
    if findings:
        said.append(f"{len(findings)} finding event(s) moved to findings.jsonl")
    jc = run / "judge_check.json"
    report = json.loads(jc.read_text()) if jc.is_file() else None
    if report and any("stable" in x and "mixed" not in x for x in report.get("rows") or []):
        for x in report["rows"]:
            if "stable" in x and "mixed" not in x:
                x["mixed"] = not x.pop("stable")
        said.append("judge_check.json: stable read as mixed")
    if said and not dry:
        if events:
            write_jsonl(ev, keep)
        if findings:
            fp = run / "findings.jsonl"
            write_jsonl(fp, (read_jsonl(fp) if fp.is_file() else []) + findings)
        if diag or any("doubtedGoldens" in x for x in said):
            meta_p.write_text(json.dumps(meta, indent=2))
        if report is not None and "judge_check.json: stable read as mixed" in said:
            jc.write_text(json.dumps(report, indent=1) + "\n")
        for f, text in replies.items():
            f.write_text(text)
    return sorted(set(said))


NEAR_MATCH_REPLY = re.compile(r'("verdict"\s*:\s*)"near_match"')


def near_match_replies(run: pathlib.Path) -> dict[pathlib.Path, str]:
    """{saved judge reply: its text rewritten} for each reply under the run's artifacts whose verdict was
    near_match: the verdict becomes no_match and the reply gains the wrong-answer tag its reason names
    (near_match_tag), so Score reads it as a judge of today would have written it."""
    from boxes import score_answer
    out = {}
    art = run / "artifacts"
    for d in sorted(p for p in art.iterdir() if p.is_dir()) if art.is_dir() else []:
        for n in range(1, score_answer.JUDGE_VOTES + 1):
            f = d / score_answer.vote_file(n)
            if not f.is_file():
                break
            text = f.read_text()
            if not NEAR_MATCH_REPLY.search(text):
                continue
            v = score_answer.verdict_object(text.replace('"near_match"', '"no_match"')) or {}
            tag = near_match_tag(v.get("why"))
            out[f] = NEAR_MATCH_REPLY.sub(lambda m: f'{m.group(1)}"no_match", "wrong_tag": "{tag}"', text)
    return out


def convert_set(set_dir: pathlib.Path, shas: dict[str, str], target: str, dry: bool) -> list[str]:
    said = []
    for p in (set_dir / "cases.jsonl", set_dir / "held-out" / "cases.jsonl"):
        if not p.is_file():
            continue
        lines = p.read_text().splitlines()
        out, n = [], 0
        for line in lines:
            if not line.strip():
                out.append(line)
                continue
            c, was = json.loads(line), n
            for k in ("caseSha", "goldenSha"):
                if c.get(k) in shas:
                    c[k], n = shas[c[k]], n + 1
            # Only a line whose stamp moved is written again; the rest keep their bytes.
            out.append(json.dumps(c, ensure_ascii=False) if n > was else line)
        if n:
            said.append(f"{p.relative_to(set_dir)}: {n} stamp(s) pointed at the new hashes")
            if not dry:
                p.write_text("\n".join(out) + "\n")
    sj = set_dir / "set.json"
    if sj.is_file():
        new = convert_set_json(sj.read_text(), target)
        if new != sj.read_text():
            said.append("set.json: the old <target>-opt truth package renamed optimization")
            if not dry:
                sj.write_text(json.dumps(json.loads(new), indent=2) + "\n")
    att = set_dir / "attempts.jsonl"
    if att.is_file():
        rows = read_jsonl(att)
        n = sum(1 for r in rows if r.get("outcome") in OLD_OUTCOMES)
        if n:
            said.append(f"attempts.jsonl: {n} outcome(s) said in kept, dropped, undecided")
            if not dry:
                write_jsonl(att, [{**r, "outcome": OLD_OUTCOMES.get(r.get("outcome"), r.get("outcome"))} for r in rows])
    return said


def convert_routines(workdir: pathlib.Path, dry: bool) -> list[str]:
    said = []
    for p in sorted((workdir / "routines").glob("*.json")):
        r = json.loads(p.read_text())
        imp = r.get("improve") or {}
        edits = imp.get("edits") or []
        n = sum(1 for e in edits if e.get("outcome") in OLD_OUTCOMES) + ("accepted" in imp)
        if not n:
            continue
        for e in edits:
            e["outcome"] = OLD_OUTCOMES.get(e.get("outcome"), e.get("outcome"))
        if "accepted" in imp:
            imp["kept"] = imp.pop("accepted")
        said.append(f"routines/{p.name}: {n} outcome word(s)")
        if not dry:
            p.write_text(json.dumps(r, indent=1) + "\n")
    return said


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("rows", type=pathlib.Path, nargs="?",
                    help="the record folder; leave it out to convert only --runs, --set or --workdir")
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path)
    ap.add_argument("--runs", type=pathlib.Path, help="a folder of run folders")
    ap.add_argument("--workdir", type=pathlib.Path)
    ap.add_argument("--into", type=pathlib.Path, default=None,
                    help="the Parquet store to write the converted rows into; default the folder itself when "
                         "it is the old local store (a folder of CSVs per table). R's out folder is converted "
                         "in place, and written into a store only when this names one")
    ap.add_argument("--dry-run", action="store_true", help="say what would change, write nothing")
    ap.add_argument("--fresh", type=pathlib.Path, default=None,
                    help="a folder --gather wrote into: each old search check of a model version it holds is "
                         "read from that version's fresh sends and today's routes, in place of its one merged "
                         "request")
    ap.add_argument("--gather", type=pathlib.Path, default=None, metavar="FOLDER",
                    help="write into FOLDER what --fresh needs for the model version now served: every call "
                         "the answerers of --run made, sent again as a search check sends them, and the set's "
                         "routes for that version. Free. Needs --set, --run, --publisher, --mcp, --environment "
                         "and --package. Serve each model version of the record in turn and run it for each")
    ap.add_argument("--run", dest="gather_runs", type=pathlib.Path, action="append", default=[],
                    help="with --gather: a run folder of the old record's base check (repeat for each try)")
    ap.add_argument("--publisher", help="with --gather: the model server's REST address")
    ap.add_argument("--mcp", help="with --gather: the model server's MCP address")
    ap.add_argument("--environment", help="with --gather: the environment the package is served in")
    ap.add_argument("--package", help="with --gather: the package")
    ap.add_argument("--model-path", default="", help="with --gather: the model file searches are scoped to, if any")
    a = ap.parse_args(argv)
    if a.gather:
        need = [f"--{k.replace('_', '-')}" for k in ("set_dir", "publisher", "mcp", "environment", "package")
                if not getattr(a, k)] + ([] if a.gather_runs else ["--run"])
        if need:
            ap.error(f"--gather needs {', '.join(x.replace('--set-dir', '--set') for x in need)}")
        got = gather_fresh(a.set_dir, a.gather_runs, a.publisher, a.mcp, a.environment, a.package, a.model_path,
                           a.gather)
        print(f"{got['content_hash'][:12]}: {got['said']}; {got['routes']} route(s) of the set for this version; "
              f"searches from {got['from']}; wrote {got['file']}")
        return 0
    if not (a.rows or a.runs or a.set_dir or a.workdir):
        ap.error("name a record folder, or --runs, --set or --workdir")
    got: dict[str, Any] = {"hashes": {}}
    targets: set = set()
    if a.rows:
        into = a.into or (a.rows if old_store(a.rows) else None)
        try:
            got = convert_rows(a.rows, a.runs, a.dry_run, read_fresh(a.fresh))
        except AlreadyCurrent as e:
            if not into:
                print(e, file=sys.stderr)
                return 1
            print(f"{a.rows}: every file already has the columns record.SCHEMA names")
        except SystemExit as e:
            print(e, file=sys.stderr)
            return 1
        else:
            verb = "would change" if a.dry_run else "changed"
            print(f"{got['stale_files']} of {got['files']} file(s) had old columns; rows whose values it {verb}, "
                  f"by table:")
            for t, n in sorted(got["rows_changed"].items()):
                print(f"  {t}: {n}")
            if got["hashes"]:
                print(f"  {len(got['hashes'])} case or golden content hash(es) computed again; every row naming "
                      f"one follows")
        if not any(table_of(f) == "search_candidate" for f in a.rows.rglob("*.csv")):
            print("  the record holds no trace of what the server ranked for a search (search_candidate): it was "
                  "made before the search check kept one, so a question's page says so")
        targets = {r.get("target") for f in a.rows.rglob("*.csv") if table_of(f) == "set_meta"
                   for r in read_csv(f)[1]} - {None, ""}
        if into:
            try:
                kept = into_store(a.rows, into, a.dry_run)
            except (SystemExit, OSError) as e:
                print(e, file=sys.stderr)
                return 1
            print(f"{'would store' if a.dry_run else 'stored'} as one Parquet file per table in {into}: "
                  + ", ".join(f"{t} {n}" for t, n in kept.items() if n))
    for run in sorted({p.parent for p in a.runs.rglob("run.json")} if a.runs else []):
        for line in convert_run(run, a.dry_run):
            print(f"  run {run.name}: {line}")
    if a.set_dir:
        for line in convert_set(a.set_dir, got["hashes"], next(iter(targets), ""), a.dry_run):
            print(f"  set: {line}")
    if a.workdir:
        for line in convert_routines(a.workdir, a.dry_run):
            print(f"  workdir: {line}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
