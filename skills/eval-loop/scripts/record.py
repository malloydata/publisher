#!/usr/bin/env python3
"""Record an optimize workflow run, one verb per step. Stdlib only.

R = python3 record.py. State lives in <out>/state.json: you never type an id,
a step number, a role or a link. Each verb writes one small CSV per table
into <out> and prints one JSON line per CSV, to load into storage.

  R begin --task T --target X [--origin local|hosted] [--base-version V]
          [--request "..."] [--agents-version V] [--new]
                    open a workflow run and its step (or a new step in the
                    current run, when the last task leads into this one)
  R begin --resume W --tables FILE [--rows DIR]
                    rebuild state from stored table names; with --rows (the
                    stored answer and measurement rows, as CSVs), a check
                    whose run folders are gone is compared from those rows
  R measure [--select all|focus] [--slice S] [--quick] [--confirm C] [--workload FILE] [-- EXTRA]
                    quality: one eval run (a check is two: run a, run b) of
                    the questions its selection names (default all; run b
                    answers run a's questions); latency: one cold replay
  R measure --rerun quality: one rerun of the questions R decide asked for,
                    on the model it names (the candidate, or its base)
  R check [--skip-triage]
                    quality, after run b: classify flips, test validity
  R judge-check [--run LABEL] [--sample 10] [--repeat 3] [--again]
                    judge a sample of a quality run's answers again and store
                    how often a sure verdict changed; once per set version
  R candidate --targets q1,q2 | --option O  --title "..." [--what "..."]
  R decide          quality: the keep rule, by eval.py accept: kept, rejected,
                    inconclusive, or more runs needed (then R measure --rerun)
  R predict --metric p95_ms|p50_ms|total_ms|usd_per_day --before X --after Y
            --basis exact|predicted|not_knowable          (latency)
  R reject --reason no_table_serves|worse_than_predicted|constraint|other [--note "..."]
  R pr --url U [--number N]
  R candidate-status --candidate C --merged|--published --version V [--target X]
  R end [--status done|stopped|skipped] [--reason CODE]
                    CODE says why a step stopped or was skipped, as one short
                    code: logs_unreadable, no_questions, budget_reached,
                    turn_limit, refused, check_invalid, nothing_to_do,
                    blocked, or `exit N`. Another lowercase_code is stored
                    too; a sentence is not
  R exec -- COMMAND ...        a step around a command; a first word EVAL is
                               eval.py with the env file sourced
  R sample-logs pick --rows FILE [--n 20] [--since D --until D]
  R sample-logs keys [--minutes 7]
  R set-rows --from DIR [--batch NAME]
                    store a set directory as case, golden and set_meta rows
                    (a first set for a target, or a migration). With no
                    --batch the batch is named by a hash of its rows, so a
                    changed set is a new batch. A row the same as the stored
                    one is not written again; a changed row whose revision is
                    not above the stored one is stored as the next revision
  R review [--accept QIDS] [--reject QIDS] [--retire QIDS] [--select QIDS]
           [--reviewer WHO]
                    a person's decisions on the set, as rows: accept or reject
                    a golden that needs review; stop or start measuring a
                    question. The only writer of a review and of a case's state
  R repair --qid Q --golden FILE [--record FILE] --reason "..."
                    the repair agent only: a key or rubric it fixed, scored at
                    once as `repaired` until a person reviews it; at most 2 a
                    workflow run, and never the question
  R check --abandon drop a half-measured or unfinished check; it is stored as
                    INVALID with the test `abandoned`
  R options --simulation DIR
  R flush [--loaded TABLE ...]
                    hosted: what to load since the last flush, once a turn:
                    a table resume reads by name batch by batch, every other
                    table's batches merged into one table. With a local or
                    command [storage] R loads them; else it prints them, and
                    a table printed before and not confirmed --loaded prints
                    again
  R parquet FILE.csv ...      each batch as Parquet, with its keyed table and key
  R push [--database DB] [--per-batch]
                    load every CSV not yet loaded, with the set's [storage]:
                    local files, or the host's append/create commands

Every verb takes --out (/tmp/opt), --set (/tmp/set), --workdir (from the
set's eval.toml), --env-file (/tmp/eval-env.sh) and --transcript (what the key
audit in `end` and `decide` reads; default $R_TRANSCRIPT, else this Claude
Code session's transcript).

Exit 0 done, 1 refused or failed, 3 when a command stopped for the turn and
continues next turn (the step stays open).

SCHEMA in this file is the only declaration of tables, columns, types, keys and
allowed values. The writers here and history_model.py both read it.

What is stored, and what is not:

- The eval set is stored: the tables `case`, `golden`, `review`, `case_ask`
  and `set_meta` hold each target's questions, their goldens with both
  derivation queries, a person's review of a golden, the asks each log sample
  found, and the set's own description. Only `<target>-opt`'s model reads
  them (Malloy is the only way in), and only modelers can read `-opt`. A row
  is never changed: a change is a new row with a higher `revision`, and
  readers take the highest revision per key (`set_store.py`).
- A run's rows hold ids, verdicts, timings, classes, numbers and versions,
  and the text a person needs to see why an answer got its verdict or why a
  pull request holds what it does (STORED_TEXT below names every such
  column and its length limit): per answer, the answerer's final query, its
  answer and the judge's one-line reason; per replayed query, its text; per
  candidate, its title and summary; per step, what it did and, when it
  stopped early, why as one code (`R end --reason`). An answer that
  passed states its golden, so these rows are as private as the goldens:
  only `<target>-opt`'s model reads them. The history app shows goldens to
  the person; nothing R prints holds one. Nothing else an agent wrote is
  stored: no transcript, diagnosis prose or rejection note. Those stay in
  the run folder and <out>/notes/<candidate>.md.

Every measurement first checks what the model server serves (`served_guards`):
no package with models but the target, no stored table named in the target's
models, and, when the set's eval.toml has a [published] section, a baseline
or confirm run on a model equal to the published version.
"""
from __future__ import annotations

import argparse
import base64
import csv
import datetime
import hashlib
import json
import math
import pathlib
import re
import os
import shlex
import subprocess
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
EVAL_PY = HERE / "eval.py"

PREFIX = "opt_"
NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

# A step's kind is decided by its task, here, once.
TASK_KIND = {
    "measure-quality": "measure_quality", "sample-logs": "measure_quality",
    "improve-quality": "improve_quality", "measure-latency": "measure_latency",
    "improve-latency": "improve_latency", "build-history-app": "report", "review-set": "review_set",
}
TASK_CODE = {"measure-quality": "mq", "sample-logs": "sl", "improve-quality": "iq",
             "measure-latency": "ml", "improve-latency": "il", "build-history-app": "bh", "review-set": "rs"}
CODE_TASK = {v: k for k, v in TASK_CODE.items()}
# A task that leads into another stays in the same workflow run.
LEADS_INTO = {"sample-logs": ("measure-quality", "improve-quality")}
# A workflow that only runs other tasks in one workflow run. It is recorded as
# those tasks, so it has no task, kind or code of its own; LEADS_INTO is what
# keeps its tasks in one run.
CHAINS = {"optimize-quality": ("sample-logs", "measure-quality", "improve-quality")}
KINDS = ("measure_quality", "improve_quality", "measure_latency", "improve_latency", "report", "review_set")
# Kinds that measure nothing, so the app gives them no column of numbers.
KINDS_NO_COLUMN = ("report", "review_set")
KIND_LABEL = {"measure_quality": "Measure quality", "improve_quality": "Improve quality",
              "measure_latency": "Measure latency", "improve_latency": "Improve latency",
              "report": "Report", "review_set": "Review the set"}
# Candidate events, in the order a candidate moves through them, (candidate,
# event) the key. The last three are a confirm replay's outcome: a candidate
# may be confirmed more than once, and a later outcome of the same kind
# replaces the earlier row: written again, it goes out as a new batch
# (`write`, AGAIN), and the reader keeps the row written later (`at`). Among
# outcomes the latest wins, whatever its kind (history_model.py
# CANDIDATE_STATUS); the others rank in this order.
EVENTS = ("open", "kept", "rejected", "inconclusive", "predicted", "pr_opened", "merged", "published",
          "confirmed", "answers_changed", "undecided", "key_read")
# key_read: the key audit found that an agent of the run read an answer key
# (`key_audit.py`), so the run's candidates are void, whatever was measured.
OUTCOMES = ("confirmed", "answers_changed", "undecided", "key_read")
EVENT_CODE = {"open": "op", "kept": "kp", "rejected": "rj", "inconclusive": "ic", "predicted": "pd", "pr_opened": "pr",
              "merged": "mg", "published": "pb", "confirmed": "cf", "answers_changed": "ac", "undecided": "ud",
              "key_read": "kr"}
# Why a confirm replay left its candidate undecided (the event's `reason`).
# No label says "query": a managed database refuses that word in SQL text.
UNDECIDED_LABEL = {"aborted": "its confirm replay failed on every call",
                   "none_from_storage": "no stored table answered its confirm replay",
                   "data_moved": "the data of its sources moved since the baseline, so some answers could not be compared"}
CODE_EVENT = {v: k for k, v in EVENT_CODE.items()}
STATUS_LABEL = {"done": "done", "stopped": "stopped", "skipped": "skipped", "running": "running",
                # A command that failed and then passed when it was run again
                # (history_model.py decides it; R never stores it).
                "retried": "failed once, then passed when it was run again",
                "lost": "no end recorded", "open": "open", "kept": "kept", "rejected": "rejected",
                "inconclusive": "inconclusive", "predicted": "proposed, with its prediction",
                "pr_opened": "PR open", "merged": "merged",
                "published": "published", "confirmed": "confirmed",
                "answers_changed": "refused: its confirm replay changed an answer",
                "undecided": "undecided", "key_read": "void: an agent of its run read an answer key"}
# Why a step stopped or was skipped (`R end --reason`), in the words the app
# shows after the status: "stopped: the logs could not be read". A code that
# is not here is stored too and shown with its underscores as spaces, so a
# run is never unable to end a step; add it here when it should read better.
STEP_REASON_LABEL = {"logs_unreadable": "the logs could not be read",
                     "no_questions": "there were no questions to work on",
                     "budget_reached": "the budget was reached",
                     "turn_limit": "the turn limit was reached",
                     "refused": "a command refused to run",
                     "check_invalid": "the check came out invalid",
                     "nothing_to_do": "there was nothing to do",
                     "blocked": "it was blocked and needs a person",
                     "needs_person": "incomplete: a question needs a person"}
STEP_REASON = re.compile(r"exit \d+|[a-z][a-z0-9_]{1,39}")
REJECT_REASONS = ("no_table_serves", "worse_than_predicted", "constraint", "other")
# accept.py's rule names, as enums. A rejection stores these and nothing else.
ACCEPT_RULES = ("twice", "no_regression", "targets_fixed", "both_splits", "one_change", "rows_held",
                "doubted_golden")
# Why a candidate was not kept, in words: accept.py's rules and R reject's reasons.
REASON_LABEL = {"twice": "fewer than two runs of the candidate",
                "no_regression": "a question that passed on the base failed on the candidate",
                "targets_fixed": "a target still failed on the candidate",
                "both_splits": "the runs did not answer both dev and holdout questions",
                "one_change": "something besides the model changed between the runs",
                "rows_held": "the replay returned different rows",
                # No comma in a label here: words_sql reads a comma as the gap between two codes.
                "doubted_golden": "the judge thought the answer key of a question it was scored on might be wrong: a person must check that key before the edit can be judged",
                "no_table_serves": "no table serves the queries",
                "worse_than_predicted": "the replay was slower than predicted",
                "constraint": "it broke a constraint", "other": "another reason (see the pull request or notes)"}
FLIP_CLASSES = ("model_ambiguous", "question_or_rubric", "key_wrong", "run_failed", "answerer_slip")
FLIP_OWNER = {"model_ambiguous": "model", "question_or_rubric": "set", "key_wrong": "set",
              "run_failed": "harness", "answerer_slip": "skills"}
FLIP_LABEL = {"model_ambiguous": "the model allows two readings", "question_or_rubric": "the question or rubric is open",
              "key_wrong": "the key is wrong", "run_failed": "a run failed",
              "answerer_slip": "the answerer ignored what the model says"}
TEST_LABEL = {"unscored": "too many answers had no verdict", "doubted_goldens": "the judge doubted too many keys",
              "run_failed": "a flip came from a failed run", "unclassified_flips": "its flips were not classified",
              "quick": "it is one measurement, not two", "triage_skipped": "its flips were not classified (skipped)",
              "abandoned": "it was abandoned"}
CHECK_VERDICTS = ("VALID", "INVALID", "unverified")
CHECK_TESTS = ("unscored", "doubted_goldens", "run_failed", "unclassified_flips",
               "quick", "triage_skipped", "abandoned")
# Validity of a check (concepts.md): the one place these numbers live. A
# check is INVALID only for the harness's faults; the flip share is reported
# with its range and never gated, because flips are often the model's gaps.
MAX_UNSCORED_SHARE = 0.05
MAX_DOUBTED = 2
MAX_TRIES = 3
# Reruns (concepts.md, "The keep rule"): each round reruns the asked
# questions this many times on each model it names, and a candidate gets at
# most this many rounds before it is decided on what is there.
RERUNS = 3
MAX_RERUN_ROUNDS = 2
# Selection (concepts.md, "Selection"): which questions one measurement
# answers. `all` is every question in the set; `focus` is a candidate's
# targets, every holdout question that passed both runs of the baseline check,
# and a fixed-seed sample of the dev questions that did; `rerun` is the
# questions R decide asked to rerun. A row stored before selections existed
# has none, and means `all`.
SELECTIONS = ("all", "focus", "rerun")
SELECTION_LABEL = {"all": "every question in the set",
                   "focus": "the targets of a candidate, and a guard of questions that passed the baseline",
                   "rerun": "the questions the keep rule asked to rerun"}
# When `focus` is too thin to guard the keep rule, the candidate is measured
# on `all`, and the measurement stores the reason as one of these codes.
FOCUS_MIN_SET = 30
FOCUS_MIN_TARGETS = 3
FALLBACK_LABEL = {"small_set": f"the set has fewer than {FOCUS_MIN_SET} questions",
                  "few_targets": f"the candidate names fewer than {FOCUS_MIN_TARGETS} targets",
                  "no_holdout_stable_pass": "no holdout question passed both runs of the baseline check",
                  "base_kept_on_all": "the candidate it builds on was measured on every question"}
# The 95% Wilson score interval around a pass rate (concepts.md, "How sure a
# pass rate is").
WILSON_Z = 1.959963984540054
ROLES = ("baseline", "candidate", "confirm")
# What a latency prediction is stated in. The default goal is per-query
# latency, so `p95_ms` (or `p50_ms`); the others are for a cost goal.
METRICS = ("p95_ms", "p50_ms", "total_ms", "usd_per_day")
BASES = ("exact", "predicted", "not_knowable")
# What the candidate's dry run (simulate --candidate) said: its tables serve;
# no table would serve; it could not be checked here (over a proxy to a host
# every storage= table is refused as storage_source_unsupported, which says
# nothing about the host); or no dry run ran.
DRY_RUNS = ("serves", "no_table_serves", "not_checkable", "not_run")

V = None  # any value
from set_store import CASE_STATES, GOLDEN_STATUSES, REVIEW_DECISIONS  # noqa: E402
# The tables that hold the eval set rather than a run's results.
SET_TABLES = ("case", "golden", "review", "case_ask", "set_meta")
# table -> (key columns, [(column, type, allowed values or None)])
SCHEMA: dict[str, tuple[tuple[str, ...], list[tuple[str, str, tuple[str, ...] | None]]]] = {
    "workflow": (("workflow_run_id",), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("origin", "varchar", ("local", "hosted")), ("started_at", "timestamp", V),
        ("base_version", "varchar", V), ("request", "varchar", V), ("agents_version", "varchar", V)]),
    "step": (("workflow_run_id", "seq", "event"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("seq", "integer", V),
        ("task", "varchar", tuple(TASK_KIND)), ("kind", "varchar", KINDS),
        ("event", "varchar", ("started", "ended")), ("at", "timestamp", V),
        ("status", "varchar", ("done", "stopped", "skipped", "")), ("reason", "varchar", V),
        ("run_id", "varchar", V),
        # A command's step (R exec, R measure, ...) inside a workflow step, which
        # `R begin` opens. The app reads an open command followed by any later
        # step as done, and an open workflow step only once another task began.
        ("command", "boolean", V),
        # What the step did, in plain words R writes ("Baseline, run a of
        # check 1"). Never a command line or its output.
        ("label", "varchar", V)]),
    "measurement": (("run_id",), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("seq", "integer", V), ("kind", "varchar", ("quality", "latency")),
        ("role", "varchar", (*ROLES, "")), ("candidate_id", "varchar", V), ("check_n", "integer", V),
        ("side", "varchar", ("a", "b", "")), ("slice", "varchar", V),
        ("base_version", "varchar", V), ("draft", "boolean", V), ("content_hash", "varchar", V),
        ("set_or_workload_id", "varchar", V), ("retrieval_mode", "varchar", V),
        ("started_at", "timestamp", V), ("status", "varchar", V),
        # Which questions it answered (SELECTIONS; empty on an old row: all),
        # and how they were chosen, as JSON: the selection asked for
        # (`requested`), why it fell back (`reason`, FALLBACK_LABEL), the
        # seed, and how many questions it named (`members`).
        ("selection", "varchar", (*SELECTIONS, "")), ("selection_params", "varchar", V),
        # The round of a rerun of a candidate's chosen questions; empty for a
        # run of the whole set.
        ("rerun", "integer", V),
        # How it was run and what it cost (answerer plus judge, US dollars).
        ("answerer_model", "varchar", V), ("judge_model", "varchar", V), ("max_turns", "integer", V),
        ("ended_at", "timestamp", V), ("cost_usd", "double", V),
        # The package it ran against, as the run recorded it: a confirm
        # replay of a test package and its baseline name different ones.
        ("package", "varchar", V),
        # Where it ran: the Publisher's host and environment, and whether the
        # version it measured was published (a local package served from its
        # folder is not). Empty on a row written before these were recorded.
        ("host", "varchar", V), ("environment", "varchar", V), ("published", "boolean", V)]),
    "answer": (("run_id", "qid", "attempt"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("attempt", "integer", V),
        ("split", "varchar", ("dev", "holdout", "test", "")), ("verdict", "varchar", V),
        ("passed", "boolean", V), ("golden_revision", "varchar", V),
        # The judge doubted this golden in this run: what `R check` needs to
        # count doubts when the run folder is gone.
        ("doubted", "boolean", V),
        # No verdict because the golden is missing or not established: the
        # set's gap, counted apart from the run's.
        ("no_golden", "boolean", V),
        # What the answerer did, for the app's page of one answer (STORED_TEXT
        # has the limits). `cost_usd` is the answerer's and the judge's.
        ("final_query", "varchar", V), ("answer_text", "varchar", V), ("judge_reason", "varchar", V),
        ("seconds", "double", V), ("turns", "integer", V), ("tool_calls", "integer", V),
        ("cost_usd", "double", V),
        # The answerer's tokens: everything it read (fresh input, cache reads
        # and cache writes together) and everything it wrote.
        ("input_tokens", "bigint", V), ("output_tokens", "bigint", V),
        # The model entities the golden depends on, and the ones of those
        # retrieval returned to the answerer: entity ids, comma-joined.
        ("entities_required", "varchar", V), ("entities_delivered", "varchar", V),
        # The content of the key it was scored against (golden.content_sha).
        ("golden_sha", "varchar", V),
        # Terms the answer depended on that the model does not define, or
        # defines in competing versions, as the judge named them: a gap for
        # the model to close (eval-judge rule 15). Joined with "; "; never a value.
        ("model_gap", "varchar", V),
        # Who scored it: `llm` (the judge) or `code` (run_baseline.code_score,
        # no judge). Every judge vote, in order (`match,match,no_match`); one
        # vote unless the judge was unsure or the verdict changed since the
        # previous run. judge_agree: the votes agreed (null for one vote). A
        # split vote is the judge's noise, not the answer's.
        ("scorer", "varchar", ("llm", "code", "")), ("judge_votes", "varchar", V),
        ("judge_agree", "boolean", V)]),
    # One sample of a run's answers judged again (check_judge.py --from-run),
    # once per set version: how often a verdict the judge was sure of came out
    # differently, which says whether its confidence can be trusted.
    "judge_check": (("workflow_run_id", "run_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("set_or_workload_id", "varchar", V), ("at", "timestamp", V), ("judge_model", "varchar", V),
        ("repeat", "integer", V), ("sampled", "integer", V), ("sure", "integer", V),
        ("sure_changed", "integer", V), ("changed", "integer", V), ("unstable", "integer", V)]),
    "timing": (("run_id", "query_id"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("query_id", "varchar", V), ("source_name", "varchar", V), ("median_ms", "double", V),
        ("max_ms", "double", V), ("served_from", "varchar", V), ("bytes", "bigint", V),
        ("rows_sha", "varchar", V), ("stable", "boolean", V), ("error", "varchar", V),
        # The fastest of the query's repeats: with max_ms, its noise band.
        ("min_ms", "double", V),
        # The replayed query, and how often the workload says it ran.
        ("query_text", "varchar", V), ("times_run", "double", V)]),
    "issue": (("run_id", "issue_id", "qid"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("issue_id", "varchar", V), ("qid", "varchar", V), ("code", "varchar", V),
        ("owner", "varchar", V), ("component", "varchar", V)]),
    "flip": (("run_a", "run_b", "qid"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("run_a", "varchar", V), ("run_b", "varchar", V), ("qid", "varchar", V),
        ("split", "varchar", V), ("verdict_a", "varchar", V), ("verdict_b", "varchar", V),
        ("cause", "varchar", FLIP_CLASSES), ("dimension", "varchar", V), ("owner", "varchar", V)]),
    "check": (("workflow_run_id", "check_n"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("role", "varchar", (*ROLES, "")), ("candidate_id", "varchar", V),
        ("run_a", "varchar", V), ("run_b", "varchar", V), ("verdict", "varchar", CHECK_VERDICTS),
        ("failed_test", "varchar", V), ("cases", "integer", V), ("unscored", "integer", V),
        ("no_golden", "integer", V),
        ("doubted", "integer", V), ("compared", "integer", V), ("flips", "integer", V),
        ("run_failed_flips", "integer", V), ("passed_a", "integer", V), ("passed_b", "integer", V),
        ("at", "timestamp", V),
        # The flip share's 95% Wilson range, as fractions: reported, never gated.
        ("flip_low", "double", V), ("flip_high", "double", V)]),
    # A check's pass rate per run and split (`all` is the whole set): passed
    # of scored, and the 95% Wilson range around it as fractions. One row per
    # run side and split, so a split's range is a row, not two more columns
    # per split on the check.
    "check_split": (("workflow_run_id", "check_n", "side", "split"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("side", "varchar", ("a", "b")), ("split", "varchar", ("all", "dev", "holdout", "test", "none")),
        ("passed", "integer", V), ("scored", "integer", V), ("low", "double", V), ("high", "double", V)]),
    "candidate": (("candidate_id",), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("kind", "varchar", ("quality", "latency")), ("base_version", "varchar", V),
        ("option_id", "varchar", V), ("target_qids", "varchar", V),
        # The kept candidate this one was built on, in the same workflow run;
        # empty when it started from the published model.
        ("base_candidate_id", "varchar", V),
        # `R candidate --title` and `--what`: what the edit is, and why.
        ("title", "varchar", V), ("summary", "varchar", V)]),
    "candidate_run": (("candidate_id", "run_id"), [
        ("candidate_id", "varchar", V), ("run_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("role", "varchar", ROLES)]),
    "candidate_event": (("candidate_id", "event"), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("at", "timestamp", V), ("event", "varchar", EVENTS), ("metric", "varchar", (*METRICS, "")),
        ("before", "double", V), ("after", "double", V), ("basis", "varchar", (*BASES, "")),
        ("reason", "varchar", V), ("pr_number", "integer", V), ("pr_url", "varchar", V),
        ("version", "varchar", V), ("dry_run", "varchar", (*DRY_RUNS, ""))]),
    # One read of the logs over a window: questions for a quality set, or
    # queries for a latency workload.
    "log_sample": (("sample_id",), [
        ("sample_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("log_kind", "varchar", ("questions", "queries")),
        ("question_source", "varchar", ("logs", "synthesized", "person")),
        ("window_start", "timestamp", V), ("window_end", "timestamp", V),
        ("texts_read", "integer", V), ("asks", "integer", V), ("question_groups", "integer", V),
        ("asks_covered_by_set", "integer", V), ("new_groups", "integer", V),
        ("sampled", "integer", V), ("sampled_asks", "integer", V),
        ("no_text", "integer", V), ("label", "integer", V), ("instruction", "integer", V),
        ("discovery", "integer", V), ("follow_up", "integer", V)]),
    "option": (("simulation_id", "option"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("simulation_id", "varchar", V), ("option", "varchar", V), ("kind", "varchar", V),
        ("source", "varchar", V), ("grain", "varchar", V), ("measures", "varchar", V),
        ("covered", "integer", V), ("objective_before", "double", V),
        ("objective_after", "double", V),
        # Per-query latency, each query counted as often as it runs, before
        # and after: the typical query, the slowest 5%, and the share of
        # runs over `slow_query_ms`. `faster_queries`: how many the option
        # is forecast to make faster by more than the noise band.
        ("p50_before_ms", "double", V), ("p50_after_ms", "double", V),
        ("p95_before_ms", "double", V), ("p95_after_ms", "double", V),
        ("slow_share_before", "double", V), ("slow_share_after", "double", V),
        ("slow_query_ms", "double", V), ("faster_queries", "integer", V),
        # One refresh of every table, how many a day, the day's total, and
        # the budget it must fit. Build time is a limit, never netted
        # against the time saved, so no net column is stored.
        ("build_ms", "double", V), ("refreshes_per_day", "double", V),
        ("build_ms_per_day", "double", V), ("max_build_ms_per_day", "double", V),
        ("stored_bytes", "double", V), ("usd_per_day", "double", V),
        ("warehouse_usd_per_day", "double", V), ("build_usd_per_day", "double", V),
        ("storage_usd_per_day", "double", V), ("feasible", "varchar", V),
        ("why_not", "varchar", V),
        # What the option costs the warehouse, in bytes and time: the bytes
        # one refresh of its tables reads, and a day of the workload with it
        # (its runs and its builds), in bytes read and in time.
        ("build_bytes", "double", V), ("warehouse_bytes_per_day", "double", V),
        ("warehouse_ms_per_day", "double", V)]),
    # One simulated option's forecast for one workload row: its time before
    # and with the option, whether a table of the option answers it
    # (`covered`), which one (`stored_table`), and why not when none does.
    "option_query": (("simulation_id", "option", "query_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("simulation_id", "varchar", V), ("option", "varchar", V), ("query_id", "varchar", V),
        ("source_name", "varchar", V), ("times_run", "double", V),
        ("before_ms", "double", V), ("predicted_ms", "double", V),
        ("covered", "boolean", V), ("stored_table", "varchar", V), ("why_not", "varchar", V),
        # The bytes the warehouse reads for it with the option (0 when a table answers).
        ("bytes", "double", V)]),
    # The eval set (set_store.py). Keyed on target and qid with a revision:
    # readers take the highest revision per key, and nothing is updated.
    "case": (("target", "qid"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("revision", "integer", V),
        ("workflow_run_id", "varchar", V), ("at", "timestamp", V),
        ("question", "varchar", V), ("question_sha", "varchar", V),
        # Chosen once, by a hash of the qid for a new case; never moved.
        ("split", "varchar", ("dev", "holdout", "test", "")),
        # Only `selected` cases are measured.
        ("state", "varchar", CASE_STATES), ("source", "varchar", V),
        # Every other case field (tags, paraphrases, weight, context, ...).
        ("extra_json", "varchar", V),
        # A hash of the row's content (record.CONTENT_SKIP left out), in its key: a load
        # never replaces different content that shares a revision.
        ("content_sha", "varchar", V)]),
    "golden": (("target", "qid"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("revision", "integer", V),
        ("workflow_run_id", "varchar", V), ("at", "timestamp", V),
        ("kind", "varchar", V), ("status", "varchar", GOLDEN_STATUSES),
        ("value_json", "varchar", V), ("canonical_query", "varchar", V), ("verify_query", "varchar", V),
        # Whether the two derivations returned the same rows on the truth model.
        ("agree", "boolean", V), ("agreement_note", "varchar", V),
        # As the derivation wrote it (a date or a time): text, so it comes back the same.
        ("derived_at", "varchar", V), ("data_as_of", "varchar", V), ("truth_package", "varchar", V),
        # The rest of the golden (rubric, mustState, evidence, ...), and both
        # derivations' rows.
        ("golden_json", "varchar", V), ("record_json", "varchar", V),
        # A hash of the row's content (record.CONTENT_SKIP left out), in its key: a load
        # never replaces different content that shares a revision.
        ("content_sha", "varchar", V)]),
    # A person's decision on one revision of a golden that needs review.
    "review": (("target", "qid", "revision"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("revision", "integer", V),
        ("workflow_run_id", "varchar", V), ("decision", "varchar", REVIEW_DECISIONS),
        ("reviewer", "varchar", V), ("at", "timestamp", V),
        # What the person saw: a review settles that content only (set_store.effective_status).
        ("golden_sha", "varchar", V)]),
    # How often a question was asked in one log sample.
    "case_ask": (("target", "qid", "sample_id"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("sample_id", "varchar", V),
        ("workflow_run_id", "varchar", V), ("asks", "integer", V), ("users", "integer", V),
        ("first_seen", "timestamp", V), ("last_seen", "timestamp", V)]),
    # The set's description, conventions and notes: set.json, whole.
    "set_meta": (("target",), [
        ("target", "varchar", V), ("revision", "integer", V), ("workflow_run_id", "varchar", V),
        ("at", "timestamp", V), ("set_json", "varchar", V)]),
}


# The text columns of a run's rows, and the most characters each holds. A
# longer value is cut, and ends with CUT.
STORED_TEXT = {("answer", "final_query"): 4000, ("answer", "answer_text"): 2000,
               ("answer", "judge_reason"): 4000, ("timing", "query_text"): 4000,
               ("candidate", "title"): 200, ("candidate", "summary"): 2000, ("step", "label"): 120}
CUT = " […]"


def clip(table: str, column: str, text, one_line: bool = False) -> str | None:
    """`text` cut to the column's limit in STORED_TEXT; None when there is none."""
    if text in (None, ""):
        return None
    t = " ".join(str(text).split()) if one_line else str(text).strip()
    n = STORED_TEXT[(table, column)]
    return t if len(t) <= n else t[:n - len(CUT)].rstrip() + CUT


# A step's label: what it did, in plain words.
TASK_LABEL = {"measure-quality": "Measure quality", "sample-logs": "Sample questions from the logs",
              "improve-quality": "Improve quality", "measure-latency": "Measure latency",
              "improve-latency": "Improve latency", "build-history-app": "Rebuild the history app",
              "review-set": "Review the set"}
EVAL_LABEL = {"diagnose": "Diagnose the failures", "simulate": "Simulate materialization options",
              "accept": "Apply the keep rule", "run": "Eval run", "query-replay": "Replay the workload",
              "check": "Check the setup"}


def command_label(words: list[str]) -> str:
    """A command's label: its name only, never its arguments or output."""
    if words[:1] == ["EVAL"] and len(words) > 1:
        return EVAL_LABEL.get(words[1], f"Run eval.py {words[1]}")
    if words[:1] == ["SCRIPT"] and len(words) > 1:
        return f"Run {words[1]}"
    return f"Run {pathlib.PurePath(words[0]).name}" if words else "Run a command"


def measure_label(role: str, cand: int | None, check_n: int, side: str, slice_: str | None = None,
                  confirm: bool = False, selection: str = "all") -> str:
    who = {"baseline": "Baseline", "candidate": f"Candidate {cand}", "confirm": f"Confirm candidate {cand}"}.get(role)
    if confirm:
        who = f"Confirm the kept edits (through candidate {cand})"
    parts = [p for p in (slice_, "focus" if selection == "focus" else "") if p]
    return ((f"{who}, run {side}" if who else f"Run {side}") + f" of check {check_n}"
            + (f" ({', '.join(parts)})" if parts else ""))


class Refused(SystemExit):
    """A verb refused: exit 1 with the reason and a Fix line."""

    def __init__(self, why: str, fix: str):
        super().__init__(f"Refused: {why}\nFix: {fix}")


def columns(table: str) -> list[str]:
    return ["key", *(c for c, _, _ in SCHEMA[table][1])]


def slug(s: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", str(s).lower()).strip("_")


def utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def now() -> str:
    return utcnow().isoformat(timespec="seconds")


def digests(path: pathlib.Path) -> tuple[str, str]:
    sha, md5 = hashlib.sha256(), hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
            md5.update(chunk)
    return sha.hexdigest(), base64.b64encode(md5.digest()).decode()


def check_row(table: str, row: dict) -> dict:
    """Refuse a value outside a column's allowed set; fill `key`."""
    keys, cols = SCHEMA[table]
    for c, _, allowed in cols:
        v = row.get(c)
        if allowed is not None and v not in (None, "") and v not in allowed:
            raise SystemExit(f"Invalid {table}.{c}: expected one of {', '.join(a for a in allowed if a)}, "
                             f"got {v!r}. Fix: use one of the allowed values.")
    for k in keys:
        if row.get(k) in (None, ""):
            raise SystemExit(f"Missing {table}.{k}: it is part of the key.")
    row["key"] = "|".join(str(row[k]) for k in keys)
    if table in CONTENT_TABLES:
        row["content_sha"] = content_sha(row)
        row["key"] += "|" + row["content_sha"][:16]
    return row


# The eval set's revisioned tables carry a hash of their content, in their
# key too: two rows of one question at one revision with different content
# then stay two rows in a keyed table, and a review names the content it saw.
CONTENT_TABLES = ("case", "golden")
CONTENT_SKIP = ("at", "workflow_run_id", "revision", "key", "batch", "content_sha", "target")


def content_sha(row: dict) -> str:
    norm = {k: ("true" if v is True else "false" if v is False else "" if v is None else str(v))
            for k, v in row.items() if k not in CONTENT_SKIP}
    return hashlib.sha256(json.dumps(norm, sort_keys=True).encode()).hexdigest()


def table_name(table: str, batch: str) -> str:
    name = f"{PREFIX}{table}__{slug(batch)}"
    if not NAME.match(name):
        raise SystemExit(f"Table name {name!r} is {len(name)} characters, over 63, or not a plain name.")
    return name


# Loading in batches (`R begin --origin hosted`). Each verb still writes its
# own CSV, one per batch, which every local reader uses; but it prints no load
# line. `R flush`, once a turn, prints what to load: the tables whose batch
# names `begin --resume` reads state from stay one table per batch, and every
# other table's batches are merged into one table per flush. A hosted load
# takes about 13 seconds a table, so this cuts a run's loading by the number of
# batches merged.
BATCHING = ".batching"   # in <out>: present when loads wait for R flush
WRITTEN = ".written"     # every batch CSV written, in order
FLUSHED = ".flushed"     # every batch CSV R flush has printed
# The tables `begin --resume` reads state from by batch name. `step` is merged
# too, and its flushed table's name carries the step state instead.
NAMED_BATCHES = ("measurement", "check", "candidate", "candidate_event", "case", "review", "golden", "log_sample",
                 "option")


def write_csv(path: pathlib.Path, fields: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("true" if v is True else "false" if v is False else v) for k, v in r.items()})


def load_line(path: pathlib.Path, table: str, rows: int) -> str:
    sha, md5 = digests(path)
    return json.dumps({"table": path.stem, "dir": str(path.parent), "filename": path.name,
                       "size_bytes": path.stat().st_size, "sha256": sha, "content_md5": md5, "rows": rows,
                       "keyed_table": f"{KEYED_SCHEMA}.{table}", "load_key": list(LOAD_KEYS[table])})


# A batch written again after it was loaded or printed to load keeps its
# first file and goes out under the next name, `<batch>_w2`, `_w3` ...: a load
# is done once per name, so rows written again under the same name would never
# reach storage. `begin --resume` reads a batch name without this ending.
AGAIN = re.compile(r"_w\d+$")


def shipped(out: pathlib.Path) -> set[str]:
    """The batch files a push loaded or a flush printed."""
    names: set[str] = set()
    for f, cut in ((out / ".loaded", True), (out / FLUSHED, False)):
        if f.is_file():
            names |= {(l.split("\t")[0] if cut else l) for l in f.read_text().splitlines() if l.strip()}
    return names


def write(out: pathlib.Path, table: str, batch: str, rows: list[dict]) -> None:
    name = table_name(table, batch)
    if not rows:
        return
    rows = [check_row(table, dict(r)) for r in rows]
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{name}.csv"
    if path.is_file() and path.name in shipped(out):
        tmp = out / f".{name}.new"
        write_csv(tmp, columns(table), rows)
        if tmp.read_bytes() == path.read_bytes():
            tmp.unlink()
            return
        n = 2
        while (out / f"{table_name(table, f'{batch}_w{n}')}.csv").exists():
            n += 1
        name = table_name(table, f"{batch}_w{n}")
        path = out / f"{name}.csv"
        tmp.rename(path)
    else:
        write_csv(path, columns(table), rows)
    with (out / WRITTEN).open("a") as f:
        f.write(path.name + "\n")
    if (out / BATCHING).exists():
        print(f"# {name}: written; R flush prints it to load", file=sys.stderr)
        return
    print(load_line(path, table, len(rows)), flush=True)


# ---------------------------------------------------------------- batch names
# Every batch name encodes what `begin --resume` needs, so state can be
# rebuilt from table names alone.

def role_code(role: str, cand: int | None) -> str:
    return {"baseline": "b", "candidate": f"c{cand}", "confirm": f"f{cand}"}.get(role, "n")


def parse_role(code: str) -> tuple[str, int | None]:
    if code == "b":
        return "baseline", None
    if code[:1] in ("c", "f") and code[1:].isdigit():
        return ("candidate" if code[0] == "c" else "confirm"), int(code[1:])
    return "", None


def step_batch(wf: str, seq: int, event: str, task: str = "", command: bool = False) -> str:
    if event == "ended":
        return f"{wf}_{seq}_e"
    return f"{wf}_{seq}_{'c' if command else 'b'}_{TASK_CODE[task]}"


def check_batch(wf: str, n: int, role: str, cand: int | None, verdict: str) -> str:
    return f"{wf}_{n}_{role_code(role, cand)}_{verdict[0].lower()}"


# A check's run label carries what `begin --resume` needs to rebuild its
# selection from names alone: `f` for a candidate screened on `focus`, `k` for
# the confirm check of the kept edits. Its members come back from the run's
# answers (its folder, or its stored rows).
LABEL_MARK = {"focus": "f", "confirm": "k"}


def quality_label(wf: str, n: int, side: str, slice_: str | None, mark: str = "") -> str:
    return f"q-{wf}-{n}{side}" + (f"-{mark}" if mark else "") + (f"-{slice_}" if slice_ else "")


def rerun_label(wf: str, cand: int, round_: int, side: str, i: int) -> str:
    """A rerun of candidate `cand`'s chosen questions: round, model (b the
    base, c the candidate) and which of the round's runs."""
    return f"q-{wf}-c{cand}r{round_}{side[0]}{i}"


def latency_label(wf: str, n: int) -> str:
    return f"l-{wf}-{n}"


def measurement_batch(label: str, role: str, cand: int | None) -> str:
    return f"{label}_{role_code(role, cand)}"


def candidate_id(wf: str, n: int) -> str:
    return f"{wf}_c{n}"


def workflow_id(target: str, at: datetime.datetime) -> str:
    return slug(target)[:16].strip("_") + "_" + at.strftime("%y%m%d%H%M")


# ---------------------------------------------------------------- state

class State(dict):
    path: pathlib.Path

    @classmethod
    def load(cls, out: pathlib.Path) -> "State":
        p = out / "state.json"
        try:
            s = cls(json.loads(p.read_text()))
        except (OSError, ValueError):
            s = cls()
        s.path = p
        return s

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self, indent=1))
        tmp.replace(self.path)

    @property
    def wf(self) -> str:
        if not self.get("workflow"):
            raise Refused("no workflow run is open here.",
                          "R begin --task <task> --target <target>, or R begin --resume <W> --tables <file>")
        return self["workflow"]

    def next_seq(self) -> int:
        n = int(self.get("seq", 1))
        self["seq"] = n + 1
        return n

    def task(self) -> str:
        st = self.get("step")
        if not st:
            raise Refused("no step is open.", "R begin --task <task>")
        return st["task"]

    def cands(self) -> dict[str, dict]:
        return self.setdefault("candidates", {})

    def open_candidate(self) -> tuple[int, dict] | None:
        for k, c in self.cands().items():
            if c.get("last") == "open":
                return int(k), c
        return None


def base_row(st: State) -> dict:
    return {"workflow_run_id": st.wf, "target": st.get("target")}


# ---------------------------------------------------------------- commands run for a verb

def expand(words: list[str], env_file: pathlib.Path) -> list[str]:
    """A first word EVAL is eval.py with the env file sourced: the model keys
    the scripts' agents need. Anything else runs as given."""
    if words[:1] == ["EVAL"]:
        line = " ".join(shlex.quote(w) for w in [sys.executable, str(EVAL_PY), *words[1:]])
        return ["sh", "-c", f"if [ -f {shlex.quote(str(env_file))} ]; then . {shlex.quote(str(env_file))}; fi; {line}"]
    if words[:1] == ["SCRIPT"]:  # a sibling script, with the env file sourced
        line = " ".join(shlex.quote(w) for w in [sys.executable, str(HERE / words[1]), *words[2:]])
        return ["sh", "-c", f"if [ -f {shlex.quote(str(env_file))} ]; then . {shlex.quote(str(env_file))}; fi; {line}"]
    return words


def call(words: list[str], env_file: pathlib.Path, capture: bool = False) -> tuple[int, str]:
    """Run a command. Its output goes to stderr, so stdout holds only the
    JSON lines of the tables written. Tests replace this function."""
    argv = expand(words, env_file)
    if capture:
        p = subprocess.run(argv, stdout=subprocess.PIPE, text=True)
        sys.stderr.write(p.stdout)
        return p.returncode, p.stdout
    return subprocess.run(argv, stdout=sys.stderr).returncode, ""


def workdir(a) -> pathlib.Path:
    if a.workdir:
        return a.workdir
    try:
        import config
        return config.load(a.set_dir).workdir()
    except Exception:  # noqa: BLE001 -- no eval.toml: the documented default
        return pathlib.Path("/tmp/eval-work")


def run_dir(a, label: str) -> pathlib.Path:
    return workdir(a) / "runs" / label


def need_dir(path: pathlib.Path, what: str) -> pathlib.Path:
    if not (path / "run.json").is_file():
        raise Refused(f"{what} {path.name} is not here ({path}): it was on another machine, or "
                      f"did not finish.", "measure the baseline again (R measure), then go on")
    return path


# ---------------------------------------------------------------- steps

def write_step(a, st: State, seq: int, event: str, task: str, command: bool = False,
               status: str = "", reason: str = "", run_id: str = "", label: str = "") -> None:
    write(a.out, "step", step_batch(st.wf, seq, event, task, command), [{
        **base_row(st), "seq": seq, "task": task, "kind": TASK_KIND[task], "event": event,
        "at": now(), "status": status, "reason": reason, "run_id": run_id, "command": command,
        "label": clip("step", "label", label or ("" if command else TASK_LABEL[task]), one_line=True)}])


def command_step(a, st: State, words: list[str], run_id: str = "",
                 capture: bool = False, label: str = "") -> tuple[int, str, int]:
    """Started, the command, ended with its exit. Exit 3 leaves it open."""
    task = st.task()
    seq = st.next_seq()
    st.save()
    label = label or command_label(words)
    write_step(a, st, seq, "started", task, command=True, run_id=run_id, label=label)
    rc, out = call(words, a.env_file, capture)
    if rc == 3:
        print(f"# exit 3: continue next turn; step {seq} stays open.", file=sys.stderr)
    else:
        write_step(a, st, seq, "ended", task, command=True, status="done" if rc == 0 else "stopped",
                   reason="" if rc == 0 else f"exit {rc}", run_id=run_id, label=label)
    return rc, out, seq


def run_started(wf: str) -> str:
    """When workflow run `wf` started, from its id (UTC, to the minute), as a
    Malloy timestamp literal takes it: the start of this run's own asks in
    the logs (`sample-logs`)."""
    m = re.search(r"_(\d{10})$", wf)
    if not m:
        return ""
    return datetime.datetime.strptime(m[1], "%y%m%d%H%M").strftime("%Y-%m-%d %H:%M:00")


# The tasks that edit the target's files and reload them to measure the edit.
EDITING_TASKS = ("improve-quality", "improve-latency")


def watch_guard(a) -> None:
    """An improve loop edits the target's files and reloads them. A local
    model server must watch the target's environment (watch mode mounts its
    folder in place); a published version is immutable, so a reload answers
    it unchanged and every candidate would measure the base. Skipped for a
    hosted run, which edits a host's draft, and when the set names no
    server."""
    if a.task not in EDITING_TASKS or a.origin == "hosted":
        return
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception:  # noqa: BLE001 -- no readable eval.toml: nothing to check against
        return
    if not cfg.path:
        return
    base, env = cfg.model_publisher(), cfg.get("model", "environment")
    try:
        status = publisher_rest.get_json(base, "api/v0/watch-mode/status")
    except (OSError, ValueError) as exc:
        print(f"# cannot read {base}'s watch mode ({exc}): check that it watches {env} before the "
              f"first edit", file=sys.stderr)
        return
    status = status if isinstance(status, dict) else {}
    if status.get("enabled") and status.get("environmentName") == env:
        return
    now_ = (f"it watches {status.get('environmentName')}" if status.get("enabled")
            else "it is not in watch mode")
    raise Refused(f"the model server at {base} does not watch {env} ({now_}). An improve loop edits the "
                  f"target's files and reloads them; a published version never changes, so a reload "
                  f"answers it unchanged and every candidate would measure the base.",
                  f"stop it, then start it watching: python3 eval.py serve model --set {a.set_dir} "
                  f"--watch-env {env} --reinit (--reinit, once, when the package was first loaded "
                  f"without watching). See reference/optimizing-locally.md")


def repo_guard(a) -> None:
    """eval.toml's [model] repo, when it names one, must exist: every edit,
    model read and simulation goes through it, and a stale path (a moved
    checkout, a deleted worktree) otherwise fails deep inside a later step."""
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception:  # noqa: BLE001 -- no readable eval.toml: nothing to check
        return
    repo = cfg.get("model", "repo") if cfg.path else None
    if repo and not pathlib.Path(repo).is_dir():
        raise Refused(f"{cfg.file_hint} names [model] repo {repo}, which does not exist.",
                      "point repo at the target package's folder (relative to eval.toml), or remove the line")


def cmd_begin(a) -> int:
    if a.task and not a.resume:
        repo_guard(a)
        watch_guard(a)
    if a.origin == "hosted":
        a.out.mkdir(parents=True, exist_ok=True)
        (a.out / BATCHING).touch()
    if a.resume:
        return resume(a)
    if not a.task:
        raise Refused("begin needs --task.", "R begin --task <task> --target <target>")
    st = State.load(a.out)
    same = (st.get("workflow") and (not a.target or slug(a.target) == slug(st.get("target", "")))
            and not a.new and (not a.target or a.task in LEADS_INTO.get(st.get("last_task", ""), ())))
    if same:
        open_step = st.get("step")
        if open_step:
            # The workflow moved on to its next step: the one it leaves ended.
            # Left open, it read as running in the app, then lost.
            write_step(a, st, open_step["seq"], "ended", open_step["task"], status="done")
            print(f"# step {open_step['seq']} {open_step['task']} ended: the next step began", file=sys.stderr)
        seq = st.next_seq()
        st["step"] = {"seq": seq, "task": a.task}
        st["last_task"] = a.task
        st.save()
        write_step(a, st, seq, "started", a.task)
        print(f"# workflow {st.wf}: step {seq} {a.task} started", file=sys.stderr)
        return 0
    if not a.target:
        raise Refused("no workflow run to continue.", "R begin --task <task> --target <target>")
    wf = workflow_id(a.target, utcnow())
    if wf == st.get("workflow"):
        raise Refused(f"workflow run {wf} was started this minute; a new one would reuse its id.",
                      "wait a minute, or continue it: R begin --task <task> (no --target)")
    known = {**st.get("known", {}), **{c["id"]: {"baseline": c.get("baseline"), "target": st.get("target"),
                                               "last": c.get("last"), "kind": c.get("kind")}
                                       for c in st.get("candidates", {}).values()}}
    st = State()
    st.path = a.out / "state.json"
    st.update(workflow=wf, target=a.target, base_version=a.base_version, seq=1, last_task=a.task,
              started_at=now(),
              checks={}, candidates={}, check_n=0, replay_n=0, option_n=0, known=known)
    write(a.out, "workflow", wf, [{"workflow_run_id": wf, "target": a.target, "origin": a.origin,
                                   "started_at": now(), "base_version": a.base_version,
                                   "request": a.request, "agents_version": a.agents_version}])
    seq = st.next_seq()
    st["step"] = {"seq": seq, "task": a.task}
    st.save()
    write_step(a, st, seq, "started", a.task)
    print(f"# workflow {wf}: step {seq} {a.task} started; this run's own asks in the logs are "
          f"those since @{run_started(wf)} (UTC)", file=sys.stderr)
    storage_note(a)
    return 0


def storage_note(a) -> None:
    """Say at the start of a run when the set does not say where rows go,
    so the conductor asks before the first R push instead of at the end."""
    try:
        storage(a)
    except Refused as exc:
        print("# " + str(exc).replace("\n", "\n# "), file=sys.stderr)


def resume(a) -> int:
    """Rebuild state from table names: next step, open step, checks and their
    roles, the baseline, candidates and their last event."""
    wf = slug(a.resume)
    if not a.tables:
        raise Refused("--resume needs --tables.", "list the stored tables into a file, then "
                      "R begin --resume <W> --tables <file>")
    names = sorted({l.strip() for l in a.tables.read_text().splitlines() if l.strip()})
    target = a.target or set_target(a.set_dir)
    if not target or not wf.startswith(slug(target)[:16].strip("_") + "_"):
        raise Refused(f"cannot tell the target of {wf} from {a.set_dir}/eval.toml.",
                      "pass --target <target>")
    st = State()
    st.path = a.out / "state.json"
    st.update(workflow=wf, target=target, base_version="", checks={}, candidates={},
              check_n=0, replay_n=0, option_n=0, resumed=True,
              rows_dir=str(a.rows.resolve()) if a.rows else None)
    started: dict[int, str] = {}
    ended: set[int] = set()
    seq_max = 0
    flushed: dict | None = None  # the newest flushed step table's state
    meas: list[tuple[str, str]] = []  # (label slug, role code)
    for n in names:
        if not n.startswith(PREFIX) or "__" not in n:
            continue
        table, batch = n[len(PREFIX):].split("__", 1)
        batch = AGAIN.sub("", batch)  # a batch written again names the same thing
        if not batch.startswith(wf + "_") and not (table == "measurement" and f"_{wf}_" in batch):
            continue
        rest = batch[len(wf) + 1:]
        if table == "step":
            f = re.fullmatch(r"l(\d+)_s(\d+)_([a-z]{2})(?:_o(\d+))?", rest)
            if f:  # a flushed step table: the step state at that flush
                if int(f[1]) > int((flushed or {}).get("n", 0)):
                    flushed = {"n": int(f[1]), "seq": int(f[2]), "task": CODE_TASK.get(f[3]),
                               "open": int(f[4]) if f[4] else None}
                continue
            m = re.fullmatch(r"(\d+)_(?:([bc])_([a-z]{2})|e)", rest)
            if m:
                seq = int(m[1])
                seq_max = max(seq_max, seq)
                if m[2] == "b" and m[3] in CODE_TASK:
                    started[seq] = CODE_TASK[m[3]]
                elif m[2] is None:
                    ended.add(seq)
        elif table == "check":
            m = re.fullmatch(r"(\d+)_([a-z0-9]+)_([viu])", rest)
            if m:
                role, cand = parse_role(m[2])
                verdict = {"v": "VALID", "i": "INVALID", "u": "unverified"}[m[3]]
                st["checks"][m[1]] = {"role": role, "cand": cand, "verdict": verdict, "a": [], "b": []}
                st["check_n"] = max(st["check_n"], int(m[1]))
        elif table == "candidate" and re.fullmatch(r"c\d+", rest):
            st.cands().setdefault(rest[1:], {"id": f"{wf}_{rest}", "last": "open", "kind": ""})
        elif table == "candidate_event":
            m = re.fullmatch(r"c(\d+)_([a-z]{2})", rest)
            if m and m[2] in CODE_EVENT:
                c = st.cands().setdefault(m[1], {"id": f"{wf}_c{m[1]}", "last": "open", "kind": ""})
                ev = CODE_EVENT[m[2]]
                if EVENTS.index(ev) >= EVENTS.index(c.get("last", "open")):
                    c["last"] = ev
        elif table == "case" and re.fullmatch(r"k\d+", rest):
            st["set_rows_n"] = max(int(st.get("set_rows_n", 0)), int(rest[1:]))
        elif table in ("golden", "case") and re.fullmatch(r"rp\d+", rest):
            # A hold writes an `rp` batch too, so after a resume a hold can
            # count toward MAX_REPAIRS: the safe side of that limit.
            st["repair_rows"] = max(int(st.get("repair_rows", 0)), int(rest[2:]))
            st["repair_n"] = max(int(st.get("repair_n", 0)), int(rest[2:]))
        elif table in ("case", "review") and re.fullmatch(r"rv\d+", rest):
            st["review_n"] = max(int(st.get("review_n", 0)), int(rest[2:]))
        elif table == "log_sample" and rest.startswith("ask_"):
            st["sample_id"] = max(st.get("sample_id") or "", batch)  # the newest: its name ends in its date
        elif table == "option":
            m = re.fullmatch(r"o(\d+)", rest)
            if m:
                st["option_n"] = max(st["option_n"], int(m[1]))
        elif table == "measurement":
            m = re.fullmatch(r"(.*)_([a-z0-9]+)", batch)
            if m:
                meas.append((m[1], m[2]))
    flush_n = max([int(m[1]) for n in names for m in [re.search(rf"__{re.escape(wf)}_l(\d+)", n)] if m] or [0])
    if flush_n:
        st["flush_n"] = flush_n
    if flushed and flushed["seq"] >= seq_max:
        # Steps were flushed: the newest flush says where they stood.
        st["seq"] = flushed["seq"] + 1
        if flushed["task"]:
            st["last_task"] = flushed["task"]
        if flushed["open"] and flushed["task"]:
            st["step"] = {"seq": flushed["open"], "task": flushed["task"]}
    else:
        st["seq"] = seq_max + 1
        open_steps = [s for s in started if s not in ended]
        if started:
            st["last_task"] = started[max(started)]
        if open_steps:
            st["step"] = {"seq": max(open_steps), "task": started[max(open_steps)]}
    kind = "latency" if any("latency" in TASK_KIND.get(t, "") for t in [*started.values(), st.get("last_task") or ""]) \
        else "quality"
    for c in st.cands().values():
        c["kind"] = kind
    slices = slice_names(a.set_dir)
    for lab, code in meas:
        role, cand = parse_role(code)
        m = re.fullmatch(rf"q_{re.escape(wf)}_c(\d+)r(\d+)([bc])(\d+)", lab)
        if m:  # a rerun: its round is spent; the plan itself is not rebuilt
            c = st.cands().setdefault(m[1], {"id": f"{wf}_c{m[1]}", "last": "open", "kind": ""})
            c["rounds"] = max(int(c.get("rounds") or 0), int(m[2]))
            side = "candidate" if m[3] == "c" else "baseline"
            c.setdefault("reruns", {"baseline": [], "candidate": []})[side].append(
                rerun_label(wf, int(m[1]), int(m[2]), side, int(m[4])))
            continue
        m = re.fullmatch(rf"q_{re.escape(wf)}_(\d+)([ab])(?:_([fk])(?=_|$))?(?:_(.+))?", lab)
        if m:
            sl = slices.get(m[4], m[4]) if m[4] else None
            label = quality_label(wf, int(m[1]), m[2], sl, m[3] or "")
            ck = st["checks"].get(m[1])
            if ck is None:  # measured, not yet checked: the pending check
                p = st.setdefault("pending", {"n": int(m[1]), "role": role, "cand": cand, "a": [], "b": []})
                p[m[2]].append({"label": label, "slice": sl})
                p["mark"] = m[3] or ""
            else:
                ck[m[2]].append(label)
                ck["mark"] = m[3] or ""
            continue
        m = re.fullmatch(rf"l_{re.escape(wf)}_(\d+)", lab)
        if m:
            st["replay_n"] = max(st["replay_n"], int(m[1]))
            if role == "baseline":
                st["baseline_replay"] = latency_label(wf, int(m[1]))
    rows = pathlib.Path(a.rows) if a.rows else None
    for f in sorted(rows.glob(f"{PREFIX}candidate__{wf}_c*.csv")) if rows else []:
        with f.open() as fh:
            for r in csv.DictReader(fh):
                c = st.cands().get(str(r.get("candidate_id", "")).rsplit("_c", 1)[-1])
                if c is not None and r.get("target_qids") is not None:
                    c["targets"] = qid_list(r["target_qids"])
    for n, ck in sorted(st["checks"].items(), key=lambda x: int(x[0])):
        if ck["role"] == "baseline" and ck["verdict"] == "VALID":
            st["baseline_check"] = int(n)
            st.setdefault("origin", {"check": int(n), "a": ck["a"], "b": ck["b"]})
        if ck.get("mark") == LABEL_MARK["confirm"]:
            continue  # the confirm check is rebuilt below, once the candidates' states are known
        if ck["role"] == "candidate" and str(ck["cand"]) in st.cands():
            c = st.cands()[str(ck["cand"])]
            c["check"] = int(n)
            c["selection"] = "focus" if ck.get("mark") == LABEL_MARK["focus"] else "all"
            st["focus_used"] = st.get("focus_used") or c["selection"] == "focus"
    # The newest kept candidate is the base of the next one.
    kept = [(int(k), c) for k, c in st.cands().items() if c.get("check")
            and c.get("last") in ("kept", "pr_opened", "merged", "published")]
    if kind == "quality" and kept:
        _, c = max(kept, key=lambda x: x[0])
        st["baseline_check"], st["base_candidate"] = c["check"], c["id"]
    for n, ck in st["checks"].items():
        if ck.get("mark") == LABEL_MARK["confirm"]:
            ids = [c["id"] for _, c in kept_quality(st)]
            st["confirm"] = {"check": int(n), "verdict": ck["verdict"], "cids": ids, "a": ck["a"], "b": ck["b"],
                             "decided": None if ids or ck["verdict"] != "VALID" else "regressed"}
    if st.get("pending"):
        rebuild_selection(a, st, st["pending"], rows)
    st.save()
    summary = {"workflow": wf, "target": target, "next_seq": st["seq"], "open_step": st.get("step"),
               "baseline_check": st.get("baseline_check"), "baseline_replay": st.get("baseline_replay"),
               "checks": {n: c["verdict"] for n, c in st["checks"].items()},
               "pending_check": (st.get("pending") or {}).get("n"),
               "candidates": {c["id"]: c["last"] for c in st.cands().values()}}
    print("# rebuilt: " + json.dumps(summary), file=sys.stderr)
    print("# local run folders are not rebuilt: a verb that needs one that is gone says so.",
          file=sys.stderr)
    return 0


def rebuild_selection(a, st: State, p: dict, rows: pathlib.Path | None) -> None:
    """A half-measured check's selection, from its label's mark and the
    stored rows: run b answers run a's questions, which come back from run
    a's folder or its stored answer rows."""
    mark = p.pop("mark", "")
    stored = {}
    for lab in [r["label"] for r in p["a"]][:1]:
        for f in sorted(rows.glob(f"{PREFIX}measurement__{slug(lab)}_*.csv")) if rows else []:
            with f.open() as fh:
                stored = next(iter(csv.DictReader(fh)), {}) or {}
    try:
        params = json.loads(stored.get("selection_params") or "{}") or {}
    except ValueError:
        params = {}
    if mark == LABEL_MARK["confirm"]:
        ids = [c["id"] for _, c in kept_quality(st)]
        n = max((int(k) for k, c in st.cands().items() if c["id"] in ids), default=p.get("cand"))
        p.update(selection="all", requested="all", members=None, confirm=ids or None,
                 cid=st.cands().get(str(n), {}).get("id", ""),
                 params={"requested": "all", "members": count_lines(a.set_dir / "cases.jsonl"), "confirm": ids})
        return
    if mark == LABEL_MARK["focus"]:
        try:
            members = sorted(side_verdicts(a, [r["label"] for r in p["a"]], st.get("rows_dir")))
        except SystemExit:
            members = None
        p.update(selection="focus", requested="focus", members=members or None, confirm=None,
                 params=params or {"requested": "focus", "members": len(members or [])})
        print(f"# check {p['n']}: focus, rebuilt from run a: {len(members or [])} questions", file=sys.stderr)
    else:
        p.update(selection="all", requested=params.get("requested") or "all", members=None, confirm=None,
                 params=params or {"requested": "all", "members": count_lines(a.set_dir / "cases.jsonl")})
    if p.get("cand") is not None and not p.get("cid"):
        p["cid"] = st.cands().get(str(p["cand"]), {}).get("id", "")


def set_target(set_dir: pathlib.Path) -> str:
    try:
        import config
        return str(config.load(set_dir).get("model", "package") or "")
    except Exception:  # noqa: BLE001
        return ""


def slice_names(set_dir: pathlib.Path) -> dict[str, str]:
    """slug -> the slice's name, from the set's slices.json."""
    try:
        return {slug(k): k for k in json.loads((set_dir / "slices.json").read_text())}
    except (OSError, ValueError):
        return {}


def cmd_end(a) -> int:
    st = State.load(a.out)
    step = st.get("step")
    if not step:
        raise Refused("no step is open.", "nothing to end")
    if a.reason and not STEP_REASON.fullmatch(a.reason):
        raise Refused(f"--reason {a.reason!r} is not a code: expected one short lowercase_code "
                      f"(at most 40 characters) or 'exit N'.",
                      f"--reason {' | '.join(STEP_REASON_LABEL)}, or a code of your own such as "
                      f"warehouse_down; put the sentence in your reply")
    held = sorted(st.get("held") or [])
    reason = a.reason or ("needs_person" if held else "")
    write_step(a, st, step["seq"], "ended", step["task"], status=a.status, reason=reason)
    st["step"] = None
    st.save()
    if held:
        print(f"# Incomplete: needs a person: {', '.join(held)}. The repair agent could not settle "
              f"{'it' if len(held) == 1 else 'them'}. A person decides each (the review-set workflow), or "
              f"lets an agent decide (R repair --qid <qid> --decide).", file=sys.stderr)
    key_audit_gate(a, st)
    return 0


def audit_transcripts(a) -> list[str]:
    """The transcripts the key audit reads: --transcript, else $R_TRANSCRIPT
    (paths split by the path separator), else this Claude Code session's."""
    if getattr(a, "transcript", None):
        return list(a.transcript)
    if os.environ.get("R_TRANSCRIPT"):
        return [p for p in os.environ["R_TRANSCRIPT"].split(os.pathsep) if p]
    import key_audit
    p = key_audit.session_transcript()
    return [str(p)] if p else []


def key_audit_gate(a, st: State) -> list[dict]:
    """Audit the run's transcripts since it began for reads of an answer key
    (the blind rule, concepts.md). A strong hit voids every candidate of the
    run that is not void yet: a `key_read` event naming the agent and call.
    The report goes to <out>/audit/<workflow>.json. Returns the strong hits."""
    if not st.get("workflow"):
        return []
    paths = audit_transcripts(a)
    if not paths:
        print("# key audit: no transcript to read. Run inside Claude Code, or pass --transcript "
              "(or set R_TRANSCRIPT) on a host that keeps it elsewhere.", file=sys.stderr)
        return []
    import key_audit
    since = key_audit.parse_time(st.get("started_at") or run_started(st.wf))
    try:
        hits = key_audit.audit(a.set_dir, key_audit.transcript_files(paths), since)
    except (OSError, ValueError) as exc:
        print(f"# key audit could not run: {exc}", file=sys.stderr)
        return []
    d = a.out / "audit"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{st.wf}.json").write_text(json.dumps(hits, indent=1))
    print("# " + key_audit.summary(hits).replace("\n", "\n# "), file=sys.stderr)
    strong = [h for h in hits if h["strength"] == "strong"]
    if strong:
        h = strong[0]
        call = f", call {h['tool']} {h['tool_use_id']}" if h["tool"] else ""
        why = (f"{h['agent']} read {', '.join(h['what'])}"
               + (f" of {h['qid']}" if h["qid"] else "")
               + f" ({pathlib.Path(h['file']).name} line {h['line']}{call})")[:300]
        for n, c in st.cands().items():
            if c.get("last") == "key_read":
                continue
            event(a, st, c.get("id") or f"{st.wf}_c{n}", "key_read", reason=why)
            c["last"] = "key_read"
        st.save()
        print(f"# key audit: an agent read an answer key, so this run's candidates are void: {why}",
              file=sys.stderr)
    return strong


def cmd_exec(a) -> int:
    st = State.load(a.out)
    st.wf
    words = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not words:
        raise Refused("nothing to run.", "R exec -- <command ...>")
    diagnosed = None
    if words[:2] == ["EVAL", "diagnose"] and "--run" in words[:-1]:
        diagnosed = pathlib.Path(words[words.index("--run") + 1])
        diagnosed = diagnosed if diagnosed.is_dir() else run_dir(a, str(diagnosed))
    rc, _, _ = command_step(a, st, words, run_id=diagnosed.name if diagnosed else "")
    # A diagnosis adds issues to a run: record them, as ids and codes only.
    if diagnosed and rc == 0:
        run = diagnosed
        if (run / "events.jsonl").is_file():
            write_issues(a, st, run, f"{run.name}_d")
    return rc


# ---------------------------------------------------------------- what is served

# Only `<target>-opt`'s model may name a stored table: in any other model it
# would publish the key to that model's users. What a stored table's name looks
# like is defined once, beside the answerer's own check.
from check_contamination import STORED_TABLE  # noqa: E402
import publisher_rest  # noqa: E402


def served_guards(a, st: State, role: str) -> None:
    """Before every measurement, from what the model server serves:

    1. no package with models but the target (`<target>-opt`, or another
       package in the chat's scope, would put the key or other answers within
       the answerer's reach);
    2. no model of the target names a stored table (an edit that did would
       publish the key to the target's users);
    3. for a baseline or confirm run, when the set's eval.toml has a
       [published] section, the served models equal the published version's.
       A host may hand a run an open draft of the package, so an unmerged
       edit can be on the draft before this run made one.

    Skipped, with a note, when the set has no eval.toml (no server named)."""
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception as exc:  # noqa: BLE001
        raise Refused(f"the set's eval.toml cannot be read ({exc}).", "fix it, then measure")
    if not cfg.path:
        print("# no eval.toml in the set: what the model server serves is not checked", file=sys.stderr)
        return
    base, env = cfg.model_publisher(), cfg.get("model", "environment")
    target = st.get("target") or cfg.get("model", "package")
    try:
        pkgs = publisher_rest.package_names(base, env)
        if target not in pkgs:
            raise Refused(f"{base} does not serve {target} in {env} (it serves {', '.join(map(str, pkgs)) or 'nothing'}).",
                          "serve the target (reload it), then measure")
        others = [p for p in pkgs if p != target and publisher_rest.model_paths(base, env, p)]
        models = publisher_rest.package_models(base, env, target)
    except (OSError, ValueError) as exc:
        raise Refused(f"cannot read what {base} serves in {env} ({exc}).",
                      "start or reload the model server, then measure")
    if others:
        raise Refused(f"the model server also serves {', '.join(sorted(others))}, with models: an answerer "
                      f"could reach them.", f"serve only {target} on the model server ({target}-opt belongs on the truth "
                      f"server, never here), then measure")
    named = {path: sorted(set(STORED_TABLE.findall(text))) for path, text in models.items()}
    named = {k: v for k, v in named.items() if v}
    if named:
        raise Refused("the target's model names stored tables: " + "; ".join(
            f"{k}: {', '.join(v)}" for k, v in sorted(named.items())) + ". Only <target>-opt may read them.",
                      "remove those references from the target, reload, then measure")
    if role not in ("", "baseline", "confirm") or st.get("base_candidate"):
        return
    data_url = cfg.get("published", "publisher") if "published" in cfg.data else None
    if not data_url:
        print("# no [published] in eval.toml: the served model is not compared with the published version",
              file=sys.stderr)
        return
    cenv = cfg.get("published", "environment") or env
    try:
        published = publisher_rest.package_models(data_url, cenv, target)
    except (OSError, ValueError) as exc:
        raise Refused(f"cannot read {target}'s published models from {data_url} ({exc}).",
                      "check [published] publisher and environment in eval.toml, and export "
                      "EVAL_PUBLISHER_TOKEN if that server needs one (your host's setup says how), then measure")
    sha = lambda t: hashlib.sha256(t.encode()).hexdigest()  # noqa: E731
    differ = sorted(p for p in set(published) | set(models) if sha(published.get(p, "\0")) != sha(models.get(p, "\0")))
    if differ:
        raise Refused(f"the served {target} is not its published version: {', '.join(differ)} differ. A chat "
                      f"takes over any open draft, so these may be someone else's unmerged edits.",
                      "put back the published text of those files and reload; or, if they are this run's "
                      "edit, open a candidate for them (R candidate) and measure it as one")
    print(f"# the served {target} matches its published version", file=sys.stderr)


# ---------------------------------------------------------------- measure

def role_for(st: State, kind: str, confirm: str | None) -> tuple[str, int | None, str]:
    """(role, candidate n, candidate id) from state, never typed."""
    if confirm:
        if confirm.isdigit():
            c = st.cands().get(confirm)
            if not c:
                raise Refused(f"no candidate {confirm} in {st.wf}.", "name it by its full id")
            return "confirm", int(confirm), c["id"]
        m = re.fullmatch(r"(.+)_c(\d+)", confirm)
        if not m:
            raise Refused(f"--confirm {confirm!r} is not a candidate id.", "--confirm <workflow>_c<n>")
        return "confirm", int(m[2]), confirm
    oc = st.open_candidate()
    if oc:
        if kind == "latency":
            raise Refused("a latency candidate is not measured before it is published: an editable "
                          "copy cannot build tables.",
                          "dry-run it (R exec -- EVAL simulate ... --candidate <copy>), then R predict or R reject")
        return "candidate", oc[0], oc[1]["id"]
    improve = st.task().startswith("improve-")
    if improve and kind == "quality" and not st.get("baseline_check"):
        return "baseline", None, ""
    due = confirm_due(st)
    if improve and kind == "quality" and due:
        # The confirm check: the stacked kept edits, the newest kept
        # candidate's model, on every question.
        n = max(int(k) for k, c in st.cands().items() if c["id"] in due)
        return "candidate", n, st.cands()[str(n)]["id"]
    if improve and kind == "latency" and not st.get("baseline_replay"):
        return "baseline", None, ""
    return "", None, ""


def kept_quality(st: State) -> list[tuple[int, dict]]:
    """This run's quality candidates the keep rule kept, oldest first."""
    return sorted(((int(k), c) for k, c in st.cands().items()
                   if c.get("kind") == "quality" and c.get("last") == "kept"), key=lambda x: x[0])


def confirm_due(st: State) -> list[str]:
    """The kept candidates a confirm check must still measure: every kept
    edit, once any candidate of this run was screened on `focus` (a focus
    check left most dev questions unanswered). Empty when no candidate was
    screened on focus, which is today's loop: no confirm check."""
    if not st.get("focus_used") or (st.get("confirm") or {}).get("decided"):
        return []
    return [c["id"] for _, c in kept_quality(st)]


def base_is_origin(st: State, n: int) -> bool:
    """Whether candidate `n`'s keep rule compares with the baseline check of
    every question: true for the first candidate, and for one built on a
    kept candidate screened on `focus`. False for one built on a candidate
    kept on `all`, whose runs are its base, as before selections existed."""
    c, origin = st.cands()[str(n)], st.get("origin")
    if not origin:
        return False
    if c.get("base_labels"):
        return c["base_labels"] == origin["a"] + origin["b"]
    kept = [k for k, x in st.cands().items() if int(k) < n and x.get("kind") == "quality"
            and x.get("last") in ("kept", "pr_opened", "merged", "published")]
    return not kept or st.cands()[max(kept, key=int)].get("selection") == "focus"


def side_verdicts(a, labels: list[str], rows_dir: str | None) -> dict[str, str | None]:
    """qid -> verdict over one side of a check (its slices together), from the
    run folders or, when they are gone, the stored answer rows."""
    out: dict[str, str | None] = {}
    for label in labels:
        out.update(with_summary(a, {"label": label}, rows_dir)["verdicts"])
    return out


def case_splits(set_dir: pathlib.Path) -> dict[str, str]:
    """qid -> split, read from cases.jsonl. Never reads a golden."""
    out = {}
    f = set_dir / "cases.jsonl"
    if f.is_file():
        for line in f.read_text().splitlines():
            if line.strip():
                c = json.loads(line)
                out[c.get("qid")] = c.get("split") or ""
    return out


def choose_selection(a, st: State, role: str, cand: int | None) -> dict:
    """The selection of a new check, from `--select` (default all). Refuses
    what cannot be built; falls back to `all`, with the reason stored, when
    `focus` would be too thin to guard the keep rule (concepts.md)."""
    import flip_table
    requested = a.select or "all"
    set_size = count_lines(a.set_dir / "cases.jsonl")
    confirm = confirm_due(st) if role == "candidate" and not st.open_candidate() else []
    if confirm and requested != "all":
        raise Refused("this is the confirm check of the kept edits, and it answers every question.",
                      "R measure --select all (or no --select)")
    def every(reason: str = "") -> dict:
        params = {"requested": requested, "members": set_size, **({"reason": reason} if reason else {}),
                  **({"confirm": confirm} if confirm else {})}
        return {"selection": "all", "requested": requested, "params": params, "members": None,
                "confirm": confirm or None}
    if requested == "all":
        return every()
    origin = st.get("origin")
    if role != "candidate":
        if not origin:
            raise Refused("--select focus needs a check of every question of the published model in this "
                          "workflow run (the baseline check), and there is none yet.",
                          "R measure, R measure, R check on the published model first, without --select")
        raise Refused("--select focus is for a candidate's check: it is built from the candidate's targets.",
                      "R measure without --select")
    c = st.cands()[str(cand)]
    if not origin:
        if c.get("base_candidate"):
            raise Refused(f"the base is {c['base_candidate']}, whose check may have answered only its focus "
                          f"questions, and this state does not hold the baseline check of every question that "
                          f"focus is built from.",
                          "R begin --resume <W> --tables <file> --rows <dir> with the baseline check's tables "
                          "listed; or R measure --select all")
        raise Refused("--select focus needs the baseline check of every question in this workflow run, and "
                      "this state holds none.", "R measure --select all")
    if "targets" not in c:
        raise Refused("the candidate's targets are not known here (state was rebuilt), so focus cannot be built.",
                      "R measure --select all")
    targets = list(c["targets"])
    if set_size < FOCUS_MIN_SET:
        return every("small_set")
    if len(targets) < FOCUS_MIN_TARGETS:
        return every("few_targets")
    if not base_is_origin(st, cand):
        return every("base_kept_on_all")
    va = side_verdicts(a, origin["a"], st.get("rows_dir"))
    vb = side_verdicts(a, origin["b"], st.get("rows_dir"))
    stable = {q for q in set(va) & set(vb)
              if flip_table.outcome(va[q]) == "pass" and flip_table.outcome(vb[q]) == "pass"}
    split = case_splits(a.set_dir)
    holdout = sorted(q for q in stable if split.get(q) == "holdout")
    if not holdout:
        return every("no_holdout_stable_pass")
    # As many dev stable passes as holdout ones, drawn by a hash seeded with
    # the workflow run: every candidate of this run gets the same guard, and
    # only its targets differ.
    seed = st.wf
    dev = sorted((q for q in stable if split.get(q) == "dev"),
                 key=lambda q: hashlib.sha256(f"{seed}|{q}".encode()).hexdigest())[:len(holdout)]
    members = sorted(set(targets) | set(holdout) | set(dev))
    params = {"requested": "focus", "seed": seed, "members": len(members), "targets": len(targets),
              "holdout": len(holdout), "dev_sample": len(dev), "baseline_check": origin["check"]}
    return {"selection": "focus", "requested": "focus", "params": params, "members": members, "confirm": None}


def wilson(passed: int, n: int) -> tuple[float, float] | None:
    """The 95% Wilson score interval for `passed` of `n`, as fractions.

    None when nothing was scored: there is no rate to put a range around.
    Wilson, not the plain normal range, because a small split is often all
    pass, where the normal range shrinks to a single point.
    """
    if n <= 0:
        return None
    p, z2 = passed / n, WILSON_Z ** 2
    centre = (p + z2 / (2 * n)) / (1 + z2 / n)
    half = WILSON_Z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / (1 + z2 / n)
    # At 0 of n and n of n the bound is exactly 0 or 1; say so, not 0.9999999999999999.
    low = 0.0 if passed == 0 else max(0.0, centre - half)
    high = 1.0 if passed == n else min(1.0, centre + half)
    return low, high


def split_counts(rows: list[dict]) -> dict[str, dict[str, int]]:
    """passed and scored per split, and `all` for the whole set. Scored is any
    verdict, near_match included, as in `quality_summary`. A case with no split
    is counted under `none`."""
    out: dict[str, dict[str, int]] = {}
    for r in rows:
        for k in ("all", r.get("split") or "none"):
            c = out.setdefault(k, {"passed": 0, "scored": 0})
            c["scored"] += r.get("verdict") is not None
            c["passed"] += r.get("passed") is True
    return out


def quality_summary(run: pathlib.Path, set_dir: pathlib.Path) -> dict:
    """One quality run's answer rows and the numbers a check needs."""
    import export_run as ex
    from ledger import read_jsonl
    meta = json.loads((run / "run.json").read_text())
    events = read_jsonl(run / "events.jsonl") if (run / "events.jsonl").is_file() else []
    cases = {c["qid"]: c for c in read_jsonl(set_dir / "cases.jsonl")} if (set_dir / "cases.jsonl").is_file() else {}
    rows = ex.rows_attempts(run, events, cases)
    # A case whose golden is missing or not established gets no verdict by
    # design: that is the set's gap, not the run's, so it is counted apart.
    no_golden = sorted({e.get("qid") for e in events if e.get("kind") == "score"
                        and e.get("verdict") is None and str(e.get("reason") or "").startswith("golden_")})
    return {"rows": rows, "verdicts": {r["qid"]: r.get("verdict") for r in rows},
            "no_golden": no_golden, "detail": answer_detail(run, events, cases),
            # Any verdict counts as scored, near_match included; only a missing one does not.
            "scored": sum(r.get("verdict") is not None for r in rows),
            "passed": sum(r.get("passed") is True for r in rows),
            "splits": split_counts(rows),
            "doubted": sorted({d.get("qid") for d in meta.get("doubtedGoldens") or [] if d.get("qid")})}


def with_summary(a, r: dict, rows_dir: str | None = None) -> dict:
    """A run entry of a check, with its numbers read again when state was
    rebuilt: from its run folder, else from its stored answer rows (`R begin
    --resume ... --rows DIR`), so a check survives a move to a new machine."""
    if "verdicts" not in r:
        run = run_dir(a, r["label"])
        if (run / "run.json").is_file() or not rows_dir:
            q = quality_summary(need_dir(run, "Run"), a.set_dir)
        else:
            q = stored_summary(pathlib.Path(rows_dir), r["label"])
        r.update({k: v for k, v in q.items() if k not in ("rows", "detail")})
    return r


def stored_summary(rows_dir: pathlib.Path, label: str) -> dict:
    """quality_summary's numbers from a run's stored answer rows (the CSVs
    record.py wrote, as a folder): what a check needs when the run folder is
    on another machine. Refuses when the rows are not there either."""
    files = sorted(rows_dir.glob(f"{PREFIX}answer__{slug(label)}.csv"))
    if not files:
        raise Refused(f"run {label} is in neither its run folder nor the stored rows in {rows_dir}.",
                      "fetch its answer rows (pull_set.py --answers <W>), or R check --abandon and measure again")
    rows = []
    for f in files:
        with f.open() as fh:
            rows += list(csv.DictReader(fh))
    def b(v):
        return None if v in (None, "") else str(v).lower() == "true"
    rows = [{"qid": r["qid"], "split": r.get("split") or "", "verdict": r.get("verdict") or None,
             "passed": b(r.get("passed")), "doubted": b(r.get("doubted")), "no_golden": b(r.get("no_golden"))}
            for r in rows]
    return {"rows": rows, "verdicts": {r["qid"]: r["verdict"] for r in rows},
            "no_golden": sorted(r["qid"] for r in rows if r["no_golden"]),
            "scored": sum(r["verdict"] is not None for r in rows),
            "passed": sum(r["passed"] is True for r in rows),
            "splits": split_counts(rows), "doubted": sorted(r["qid"] for r in rows if r["doubted"]),
            "stored": True}


def total(*costs) -> float | None:
    """The sum of the costs that are known; None when none is."""
    known = [float(c) for c in costs if isinstance(c, (int, float))]
    return round(sum(known), 6) if known else None


def tokens(*counts) -> int | None:
    """Token counts added up; None when the run stored none of them."""
    have = [c for c in counts if isinstance(c, (int, float))]
    return int(sum(have)) if have else None


def file_time(path: pathlib.Path) -> str | None:
    """When a file was last written (UTC): a run's end, when run.json names none."""
    try:
        return datetime.datetime.fromtimestamp(path.stat().st_mtime, datetime.timezone.utc).isoformat(timespec="seconds")
    except OSError:
        return None


def answer_detail(run: pathlib.Path, events: list[dict], cases: dict[str, dict]) -> dict[tuple, dict]:
    """(qid, sample) -> what the answerer did for that answer, from the run's
    ledger: the columns of `answer` a verdict does not carry. Text is cut to
    STORED_TEXT's limits. The entities come from score_retrieval, the code
    that scores retrieval for a run; a case that names no required entity
    gets none."""
    import score_retrieval
    scores = {(e.get("qid"), e.get("sample")): e for e in events if e.get("kind") == "score"}
    out = {}
    for e in events:
        if e.get("kind") != "attempt":
            continue
        k = (e.get("qid"), e.get("sample"))
        s = scores.get(k, {})
        text = e.get("answer_text")
        if text in (None, ""):
            try:
                text = (run / "artifacts" / str(e.get("qid")) / "answer.md").read_text()
            except (OSError, UnicodeDecodeError):
                text = None
        calls = e.get("host_tool_uses")
        if calls is None and (e.get("n_get_context") is not None or e.get("n_execute") is not None):
            calls = (e.get("n_get_context") or 0) + (e.get("n_execute") or 0)
        required = delivered = None
        case = cases.get(e.get("qid")) or {}
        if score_retrieval.groups(case.get("expectedEntities") or {}):
            try:
                route = score_retrieval.score_case(case, events, score_retrieval.attempt_key(e),
                                                   s.get("verdict"))["delivery"]
                required = ",".join(sorted(route))
                delivered = ",".join(sorted(k_ for k_, v in route.items() if v != "missing"))
            except Exception:  # noqa: BLE001 -- a ledger this scorer cannot read: store none
                pass
        out[k] = {"final_query": clip("answer", "final_query", e.get("final_query")),
                  "answer_text": clip("answer", "answer_text", text),
                  "judge_reason": clip("answer", "judge_reason", s.get("reason"), one_line=True),
                  "model_gap": "; ".join(s.get("model_gap") or []) or None,
                  "seconds": e.get("wall_seconds"), "turns": e.get("num_turns"), "tool_calls": calls,
                  "cost_usd": total(e.get("cost_usd"), s.get("judge_cost_usd")),
                  "input_tokens": tokens(e.get("input_tokens"), e.get("cache_read_tokens"),
                                         e.get("cache_write_tokens")),
                  "output_tokens": tokens(e.get("output_tokens")),
                  "entities_required": required, "entities_delivered": delivered,
                  "scorer": s.get("scorer") or ("llm" if s.get("verdict") else ""),
                  "judge_votes": s.get("judge_votes"), "judge_agree": s.get("judge_agree")}
    return out


def write_issues(a, st: State, run: pathlib.Path, batch: str) -> None:
    from ledger import read_jsonl
    events = read_jsonl(run / "events.jsonl")
    write(a.out, "issue", batch, [{
        **base_row(st), "run_id": run.name, "issue_id": e.get("issue_id"), "qid": q,
        "code": e.get("primary_code"), "owner": e.get("owner"), "component": e.get("component")}
        for e in events if e.get("kind") == "issue" for q in (e.get("qids") or [])])


def served(v) -> str:
    """The exporter writes served_from as a JSON list; store its names, comma-joined."""
    try:
        v = json.loads(v) if isinstance(v, str) else v
    except ValueError:
        return v
    return ",".join(map(str, v)) if isinstance(v, list) else (v or "")


def host_of(url: str | None) -> str | None:
    """The host a run's Publisher answered on, `localhost:4000` or a hostname."""
    import urllib.parse
    return urllib.parse.urlparse(url).netloc or None if url else None


def record_measurement(a, st: State, run: pathlib.Path, seq: int, kind: str, role: str,
                       cand: int | None, cid: str, check_n: int | None = None, side: str = "",
                       slice_: str | None = None, rerun: int | None = None, selection: str = "",
                       params: dict | None = None, link_role: str | None = None) -> dict:
    """The measurement's rows. `link_role` is the role its candidate_run row
    takes when it differs from the measurement's: `confirm` for the confirm
    check of the kept edits, a draft measured as the newest kept candidate."""
    import export_run as ex
    meta = json.loads((run / "run.json").read_text())
    pv = meta.get("packageVersion") or {}
    rid = run.name
    write(a.out, "measurement", measurement_batch(rid, role, cand), [{
        **base_row(st), "run_id": rid, "seq": seq, "kind": kind, "role": role, "candidate_id": cid,
        "check_n": check_n, "side": side, "slice": slice_ or "",
        "base_version": pv.get("id") or pv.get("baseVersion") or st.get("base_version"),
        "draft": role == "candidate", "content_hash": pv.get("contentHash") or meta.get("packageSha"),
        "set_or_workload_id": meta.get("datasetSha"), "retrieval_mode": meta.get("retrievalMode"),
        "started_at": meta.get("started"), "status": meta.get("status"), "rerun": rerun,
        "selection": selection if kind == "quality" else "",
        "selection_params": json.dumps(params, sort_keys=True) if kind == "quality" and params else None,
        "answerer_model": meta.get("answererModel"), "judge_model": meta.get("judgeModel"),
        "max_turns": meta.get("maxTurns"), "ended_at": meta.get("ended") or file_time(run / "run.json"),
        "cost_usd": total(meta.get("answererCostUsd"), meta.get("judgeCostUsd")),
        "package": meta.get("package"), "host": host_of(meta.get("publisher")),
        "environment": meta.get("environment"),
        "published": bool(pv.get("id")) if isinstance(meta.get("packageVersion"), dict) else None}])
    out: dict = {"label": rid, "slice": slice_, "status": meta.get("status")}
    if kind == "quality":
        st["last_quality_run"] = rid
        q = quality_summary(run, a.set_dir)
        rows = q["rows"]
        import set_store
        sc = {c["qid"]: c for c in set_store.read_jsonl(a.set_dir / "cases.jsonl")} \
            if (a.set_dir / "cases.jsonl").is_file() else {}
        # Which key scored it: the run's own record, else the set it was run against
        # (a case with a golden and no revision is revision 1, as set_store stores it).
        def key_rev(r: dict):
            c = sc.get(r["qid"]) or {}
            return r.get("golden_revision") or c.get("goldenRevision") or (1 if c.get("golden") else None)
        write(a.out, "answer", rid, [{
            **base_row(st), "run_id": rid, "qid": r["qid"], "attempt": r.get("sample") or 0,
            "split": r.get("split") or "", "verdict": r.get("verdict"), "passed": r.get("passed"),
            "golden_revision": key_rev(r), "golden_sha": (sc.get(r["qid"]) or {}).get("goldenSha") or "",
            "doubted": r["qid"] in q["doubted"],
            "no_golden": r["qid"] in q["no_golden"],
            **q["detail"].get((r["qid"], r.get("sample")), {})} for r in rows])
        if (run / "events.jsonl").is_file():
            write_issues(a, st, run, rid)
        out.update({k: v for k, v in q.items() if k not in ("rows", "detail")})
    else:
        write(a.out, "timing", rid, [{
            **base_row(st), "run_id": rid, "query_id": t.get("qid"), "source_name": t.get("source"),
            "median_ms": t.get("median_ms"), "max_ms": t.get("max_ms"), "served_from": served(t.get("served_from")),
            "bytes": t.get("query_cost_bytes"), "rows_sha": t.get("rows_sha"),
            "stable": not t.get("unstable_rows"), "error": t.get("error"), "min_ms": t.get("min_ms"),
            "query_text": clip("timing", "query_text", t.get("query")), "times_run": t.get("count")}
            for t in ex.rows_timings(run, meta)])
    if cid and (role in ("candidate", "confirm") or rerun):
        write(a.out, "candidate_run", f"{rid}_{role_code(link_role or role, cand)}", [{
            **base_row(st), "candidate_id": cid, "run_id": rid, "role": link_role or role}])
    return out


def side_complete(side: list[dict], slices: dict[str, str]) -> bool:
    if any(not r.get("slice") for r in side):
        return True
    return bool(slices) and {r["slice"] for r in side} >= set(slices.values())


def cmd_measure(a) -> int:
    st = State.load(a.out)
    st.wf
    kind = {"measure_quality": "quality", "improve_quality": "quality", "measure_latency": "latency",
            "improve_latency": "latency"}.get(TASK_KIND[st.task()]) if st.task() != "sample-logs" else None
    if kind is None:
        raise Refused(f"R measure has nothing to measure in the {st.task()} task.",
                      "R begin --task measure-quality (or measure-latency) first")
    extra = a.extra[1:] if a.extra[:1] == ["--"] else a.extra
    if a.select and a.quick:
        raise Refused("--quick is one run of the whole set, recorded as unverified; a selection is for a check.",
                      "R measure --quick without --select, or R measure --select ... twice and R check")
    if a.select and (a.rerun or kind != "quality"):
        raise Refused("--select is for a quality check: a rerun answers the questions R decide named, and a "
                      "replay times the workload.", "drop --select")
    if a.rerun:
        if kind != "quality" or a.confirm or a.quick or a.slice or a.workload:
            raise Refused("--rerun is a quality candidate's reruns, alone.", "R measure --rerun")
        served_guards(a, st, "rerun")
        return measure_rerun(a, st, extra)
    role, cand, cid = role_for(st, kind, a.confirm)
    p = st.get("pending")
    served_guards(a, st, p["role"] if p and not a.confirm and role != "candidate" else role)
    if kind == "latency":
        return measure_latency(a, st, role, cand, cid, extra)
    return measure_quality(a, st, role, cand, cid, extra)


def measure_quality(a, st: State, role: str, cand: int | None, cid: str, extra: list[str]) -> int:
    if a.workload:
        raise Refused("--workload is for a latency replay.", "drop it")
    slices = slice_names(a.set_dir)
    p = st.get("pending")
    if p and not a.confirm and role != "candidate":
        role, cand, cid = p["role"], p.get("cand"), p.get("cid", "")  # run b of the same check
    if p and (p["role"], p.get("cand")) != (role, cand):
        raise Refused(f"check {p['n']} ({p['role'] or 'plain'}) is half measured.",
                      "R measure until it has run a and run b, then R check")
    if a.quick and p and (p["a"] or p["b"]):
        raise Refused("--quick is one run on its own, and a check is already started.",
                      "R measure without --quick")
    if p and a.select and a.select != p.get("requested", "all"):
        raise Refused(f"check {p['n']} was started with --select {p.get('requested', 'all')}, and run a and "
                      f"run b of a check answer the same questions.",
                      f"R measure --select {p.get('requested', 'all')} (or no --select)")
    if not p:
        sel = choose_selection(a, st, role, cand)
        if a.slice and sel["selection"] == "focus":
            raise Refused("a focus run answers only its chosen questions; it is not cut into slices.",
                          "R measure --select focus without --slice")
        st["check_n"] = int(st.get("check_n", 0)) + 1
        p = st["pending"] = {"n": st["check_n"], "role": role, "cand": cand, "cid": cid, "a": [], "b": [], **sel}
        say_selection(p)
    if a.slice and p.get("selection") == "focus":
        raise Refused("a focus run answers only its chosen questions; it is not cut into slices.",
                      "R measure without --slice")
    if p.get("selection") == "focus" and not p.get("members"):
        raise Refused(f"run a of check {p['n']} answered a focus selection, and its questions are not known "
                      f"here (its run folder and stored rows are both missing).",
                      "R begin --resume <W> --tables <file> --rows <dir> with its answer rows, or R check --abandon")
    side = "a" if not side_complete(p["a"], slices) else "b"
    if a.slice and a.slice not in slices.values():
        raise Refused(f"--slice {a.slice!r} is not in {a.set_dir}/slices.json.",
                      f"one of {', '.join(slices.values()) or '(none: the set has no slices)'}")
    if a.slice and a.slice in {r.get("slice") for r in p[side]}:
        raise Refused(f"run {side} already has {a.slice}.", "measure the other slice")
    mark = LABEL_MARK["confirm"] if p.get("confirm") else LABEL_MARK.get(p.get("selection") or "", "")
    label = quality_label(st.wf, p["n"], side, a.slice, mark)
    run = run_dir(a, label)
    st.save()
    words = ["EVAL", "run", "--set", str(a.set_dir), "--label", label, "--skip-golden-check",
             "--no-coverage", "--parallel", "5", "--max-cost-usd", "15",
             *(["--slice", a.slice] if a.slice else []),
             *(["--only", ",".join(p["members"])] if p.get("selection") == "focus" else []), *extra]
    rc = 0
    if not (run / "run.json").is_file():
        task = st.task()
        seq = st.next_seq()
        st.save()
        words_ = measure_label(role, cand, p["n"], side, a.slice, confirm=bool(p.get("confirm")),
                               selection=p.get("selection") or "all")
        write_step(a, st, seq, "started", task, command=True, run_id=label, label=words_)
        rc, _ = call(words, a.env_file)
        if not (run / "run.json").is_file():
            if rc in (0, 3):
                print(f"# {label}: no run.json, so the eval stopped for the turn. Continue next turn: "
                      f"R measure again (or with --slice, one half a turn). Step {seq} stays open.",
                      file=sys.stderr)
                return 3
            write_step(a, st, seq, "ended", task, command=True, status="stopped", reason=f"exit {rc}",
                       run_id=label, label=words_)
            return rc
        write_step(a, st, seq, "ended", task, command=True, status="done" if rc == 0 else "stopped",
                   reason="" if rc == 0 else f"exit {rc}", run_id=label, label=words_)
    else:
        seq = st.next_seq()
    s = record_measurement(a, st, run, seq, "quality", role, cand, cid, p["n"], side, a.slice,
                           selection=p.get("selection") or "all", params=p.get("params"),
                           link_role="confirm" if p.get("confirm") else None)
    if s["status"] != "complete":
        st.save()
        print(f"# {label} is {s['status']!r}, not complete: it does not count toward the check.",
              file=sys.stderr)
        return rc or 1
    p[side].append(s)
    if a.quick:
        finish_check(a, st, p, "unverified", ["quick"], {})
    elif side == "b" and side_complete(p["b"], slices):
        print(f"# check {p['n']}: run a and run b measured. Next: R check", file=sys.stderr)
    else:
        print(f"# check {p['n']}: run {side} measured" + ("" if side_complete(p[side], slices)
              else " (part)") + ". Next: R measure", file=sys.stderr)
    st.save()
    return 0


def say_selection(p: dict) -> None:
    """One line on what a new check answers, and why, when focus fell back."""
    prm = p.get("params") or {}
    if p.get("confirm"):
        print(f"# check {p['n']}: the confirm check of the kept edits ({', '.join(p['confirm'])}), on every "
              f"question", file=sys.stderr)
    elif p["selection"] == "focus":
        print(f"# check {p['n']}: focus, {prm['members']} questions ({prm['targets']} targets, {prm['holdout']} "
              f"holdout and {prm['dev_sample']} dev questions that passed both runs of check "
              f"{prm['baseline_check']}). Run b answers the same questions.", file=sys.stderr)
    elif prm.get("reason"):
        print(f"# check {p['n']}: --select {prm['requested']} fell back to every question: "
              f"{FALLBACK_LABEL.get(prm['reason'], prm['reason'])}. It is stored with the measurement; say "
              f"so in your reply.", file=sys.stderr)


def next_rerun(c: dict) -> tuple[str, int] | None:
    """The model and number of the next rerun in the candidate's open round:
    every candidate rerun first (it is the model being served), then the base."""
    plan = c.get("plan") or {}
    for side in ("candidate", "baseline"):
        if plan.get(side) and plan["done"][side] < RERUNS:
            return side, plan["done"][side] + 1
    return None


def measure_rerun(a, st: State, extra: list[str]) -> int:
    """One rerun of the questions R decide asked for, on the model it names.
    R sets the role: `candidate` for the candidate, `baseline` for the model
    the candidate started from."""
    oc = st.open_candidate()
    if not oc or oc[1].get("kind") != "quality":
        raise Refused("no open quality candidate.", "R candidate --targets ... first")
    n, c = oc
    nxt = next_rerun(c)
    if not nxt:
        raise Refused("no reruns are asked for" + (f" (round {c['plan']['round']} is done)" if c.get("plan") else "")
                      + ".", "R decide: it says when more runs are needed, and which")
    side, i = nxt
    plan = c["plan"]
    label = rerun_label(st.wf, n, plan["round"], side, i)
    run = run_dir(a, label)
    model = ("the candidate: the editable copy with this candidate's edit" if side == "candidate" else
             "the base: the published model, without any edit of this workflow run (the keep rule compares "
             "this candidate with the baseline check)" if c.get("base_candidate") and base_is_origin(st, n) else
             "the base: the model this candidate started from, without its edit")
    print(f"# rerun {i} of {RERUNS}, round {plan['round']}, on {model}. Serve it before this run.",
          file=sys.stderr)
    words = ["EVAL", "run", "--set", str(a.set_dir), "--label", label, "--skip-golden-check",
             "--no-coverage", "--parallel", "5", "--max-cost-usd", "15", "--only", ",".join(plan[side]), *extra]
    rc = 0
    task = st.task()
    if not (run / "run.json").is_file():
        seq = st.next_seq()
        st.save()
        words_ = (f"Rerun {i} of {RERUNS} for candidate {n}, round {plan['round']}, on "
                  + ("the candidate" if side == "candidate" else "its base"))
        write_step(a, st, seq, "started", task, command=True, run_id=label, label=words_)
        rc, _ = call(words, a.env_file)
        if not (run / "run.json").is_file():
            if rc in (0, 3):
                print(f"# {label}: no run.json, so the eval stopped for the turn. Continue next turn: "
                      f"R measure --rerun again. Step {seq} stays open.", file=sys.stderr)
                return 3
            write_step(a, st, seq, "ended", task, command=True, status="stopped", reason=f"exit {rc}",
                       run_id=label, label=words_)
            return rc
        write_step(a, st, seq, "ended", task, command=True, status="done" if rc == 0 else "stopped",
                   reason="" if rc == 0 else f"exit {rc}", run_id=label, label=words_)
    else:
        seq = st.next_seq()
    s = record_measurement(a, st, run, seq, "quality", side, n, c["id"], rerun=plan["round"],
                           selection="rerun", params={"requested": "rerun", "members": len(plan[side])})
    if s["status"] != "complete":
        st.save()
        print(f"# {label} is {s['status']!r}, not complete: it does not count. Run R measure --rerun again.",
              file=sys.stderr)
        return rc or 1
    c.setdefault("reruns", {"baseline": [], "candidate": []})[side].append(label)
    plan["done"][side] += 1
    after = next_rerun(c)
    print("# reruns of round {} done. Next: R decide".format(plan["round"]) if not after else
          f"# next: R measure --rerun ({after[0]} {after[1]} of {RERUNS})", file=sys.stderr)
    st.save()
    return 0


def measure_latency(a, st: State, role: str, cand: int | None, cid: str, extra: list[str]) -> int:
    if a.quick or a.slice:
        raise Refused("--quick and --slice are for quality runs.", "drop them")
    if (getattr(a, "baseline_package", None) or getattr(a, "baseline_version", None)) and role != "confirm":
        raise Refused("--baseline-package and --baseline-version are the baseline a confirm replay is "
                      "compared with.", "R measure --confirm <candidate> --baseline-package <package>")
    if (getattr(a, "candidate_package", None) or getattr(a, "candidate_version", None)) and role != "confirm":
        raise Refused("--candidate-package and --candidate-version name where a published candidate is "
                      "served, for its confirm replay.",
                      "R measure --confirm <candidate> --candidate-package <test package>")
    st["replay_n"] = int(st.get("replay_n", 0)) + 1
    label = latency_label(st.wf, st["replay_n"])
    workload = a.workload or a.set_dir / "workload.jsonl"
    base = None
    if role == "confirm":
        mine = st.cands().get(str(cand)) if cid.startswith(st.wf + "_c") else None
        base = (mine or st.get("known", {}).get(cid) or {}).get("baseline")
        if getattr(a, "baseline_package", None) or getattr(a, "baseline_version", None):
            # The untouched package (or version) on the same host, replayed
            # now, right before the candidate: the two run side by side on
            # the same data, which an old baseline cannot.
            base = side_by_side_baseline(a, st, label, workload, extra)
            if base is None:
                return 1
    elif role != "baseline":
        base = st.get("baseline_replay")
    # A candidate published as its own package (or a version not made
    # latest) is replayed there. These come after `extra`, because
    # query_replay keeps the last --package it is given.
    served = [*(["--package", a.candidate_package] if getattr(a, "candidate_package", None) else []),
              *(["--target-version", a.candidate_version] if getattr(a, "candidate_version", None) else [])]
    words = ["EVAL", "query-replay", "--set", str(a.set_dir), "--queries", str(workload), "--label", label,
             "--cold", "--repeats", "3", *(["--baseline", base] if base else []), *extra, *served]
    st.save()
    rc, _, seq = command_step(a, st, words, run_id=label, label={
        "baseline": "Baseline replay", "confirm": f"Confirm replay of candidate {cand}"}.get(role, "Replay"))
    run = run_dir(a, label)
    if rc == 3:
        return 3
    if not (run / "run.json").is_file():
        st.save()
        return rc or 1
    record_measurement(a, st, run, seq, "latency", role, cand, cid)
    if role == "baseline":
        st["baseline_replay"] = label
    if role == "confirm" and json.loads((run / "run.json").read_text()).get("status") == "aborted":
        # Every query errored: the host did not answer, so nothing was compared.
        # That says nothing about the candidate's answers; it stays undecided.
        print(f"# candidate {cid} is undecided: every query in its confirm replay errored, so no answer "
              f"was compared. Fix what the first error names (often the host is not serving the package "
              f"yet) and run R measure --confirm {cid} again.", file=sys.stderr)
        undecided(a, st, cand, cid, "aborted")
        st.save()
        return rc or 1
    if role == "confirm":
        stored, told = storage_answered(run)
        if told and not stored:
            # The replay ran on the live tables only, so it measured the model
            # as it was: its answers and times say nothing about the candidate.
            try:
                ext = json.loads((run / "summary.json").read_text()).get("as_of_extended") or []
            except (OSError, ValueError):
                ext = []
            print(f"# candidate {cid} is undecided: none of its tables answered a query in its confirm "
                  f"replay {label}, so it measured the model as it was, not the candidate. Likely causes: "
                  f"the build is not READY yet; --as-of extended a query's source, which no stored table "
                  f"can answer (summary.json as_of_extended" + (f" ({', '.join(ext[:8])})" if ext else "")
                  + f"); or the router refused the tables (each row's path in results.jsonl says why). "
                  f"Fix the cause and run R measure --confirm {cid} again.", file=sys.stderr)
            undecided(a, st, cand, cid, "none_from_storage")
            st.save()
            return rc or 1
        if not told:
            print(f"# could not tell whether any of its tables answered a query in confirm replay {label}: "
                  f"the host reported neither servedFrom nor a path for any query. The verdict below rests "
                  f"on the answers alone; check the host's own query log before trusting the times.",
                  file=sys.stderr)
        # Same answers is a hard rule: a confirm replay that changed any
        # query's rows, or broke one, refuses the candidate however fast it
        # is. Rows that differ only because the source's data moved since
        # the baseline are not that (query_replay.compare, `data_moved`).
        try:
            cmp_ = json.loads((run / "summary.json").read_text()).get("compare") or {}
        except (OSError, ValueError):
            cmp_ = {}
        ev = "answers_changed" if cmp_.get("blocked") else "undecided" if cmp_.get("data_moved") else "confirmed"
        if ev == "undecided":
            undecided(a, st, cand, cid, "data_moved")
        else:
            event(a, st, cid, ev, target=st.get("target"))
            if str(cand) in st.cands() and cid.startswith(st.wf):
                st.cands()[str(cand)]["last"] = ev
        if ev == "answers_changed":
            changed = [*(cmp_.get("rows_changed") or []), *(cmp_.get("broke") or [])]
            print(f"# candidate {cid} is refused: its confirm replay changed the answer of {len(changed)} "
                  f"quer{'y' if len(changed) == 1 else 'ies'} ({', '.join(changed[:8])}). Take its annotations "
                  f"out and publish again; a faster wrong answer is never kept.", file=sys.stderr)
        elif cmp_.get("data_moved"):
            print(f"# {len(cmp_['data_moved'])} queries returned other rows because their source's data moved "
                  f"since the baseline: undecided, not refused. Replay the baseline and the candidate at the "
                  f"same time, right after a refresh, to settle them.", file=sys.stderr)
    st.save()
    return rc


def undecided(a, st: State, cand: int | None, cid: str, reason: str) -> None:
    """A confirm replay that settled nothing: an `undecided` event with why
    (UNDECIDED_LABEL), so it replaces an older outcome in the app."""
    event(a, st, cid, "undecided", target=st.get("target"), reason=reason)
    if str(cand) in st.cands() and cid.startswith(st.wf):
        st.cands()[str(cand)]["last"] = "undecided"


def without_flags(words: list[str], flags: tuple[str, ...]) -> list[str]:
    """`words` without each of `flags` and its value (`--f v` or `--f=v`)."""
    out, skip = [], False
    for w in words:
        if skip:
            skip = False
        elif w in flags:
            skip = True
        elif not any(w.startswith(f + "=") for f in flags):
            out.append(w)
    return out


def storage_answered(run: pathlib.Path) -> tuple[int, bool]:
    """How many queries of a replay a stored table answered, and whether the
    host said what answered any of them. A row says so in `served_from`
    (servedFrom: "storage") or in `served_by` (the path report's kind); a
    host that reports neither leaves both empty."""
    stored, told = 0, False
    try:
        lines = (run / "results.jsonl").read_text().splitlines()
    except OSError:
        return 0, False
    for line in lines:
        if not line.strip():
            continue
        r = json.loads(line)
        if r.get("error"):
            continue
        kind = (r.get("served_by") or {}).get("kind")
        froms = [f for f in r.get("served_from") or [] if f not in (None, "none")]
        told = told or kind is not None or bool(froms)
        stored += bool(kind not in (None, "live") or "storage" in froms)
    return stored, told


def side_by_side_baseline(a, st: State, label: str, workload: pathlib.Path, extra: list[str]) -> str | None:
    """Replay the baseline package or version named by --baseline-package /
    --baseline-version, as a baseline measurement of this workflow run, and
    return its label for the confirm replay to compare with. None when it
    could not be measured."""
    blabel = f"{label}b"
    # The flags after `--` name the candidate's package or version when it is
    # served apart; the baseline is never replayed there.
    words = ["EVAL", "query-replay", "--set", str(a.set_dir), "--queries", str(workload), "--label", blabel,
             "--cold", "--repeats", "3", *without_flags(extra, ("--package", "--target-version")),
             *(["--package", a.baseline_package] if a.baseline_package else []),
             *(["--target-version", a.baseline_version] if a.baseline_version else [])]
    what = " ".join(x for x in (a.baseline_package, a.baseline_version and f"version {a.baseline_version}") if x)
    rc, _, seq = command_step(a, st, words, run_id=blabel, label=f"Baseline replay of {what}, beside the confirm")
    run = run_dir(a, blabel)
    if not (run / "run.json").is_file():
        print(f"# the baseline replay of {what} did not complete (exit {rc}); the confirm was not replayed",
              file=sys.stderr)
        return None
    record_measurement(a, st, run, seq, "latency", "baseline", None, "")
    return blabel


# ---------------------------------------------------------------- check

def cmd_check(a) -> int:
    st = State.load(a.out)
    st.wf
    p = st.get("pending")
    slices = slice_names(a.set_dir)
    if a.abandon:
        return abandon_check(a, st, p)
    if not p or not p["a"] or not side_complete(p["a"], slices) or not side_complete(p["b"], slices):
        raise Refused("a check needs run a and run b of one model.", "R measure until both are measured")
    sliced = lambda side: sorted(r.get("slice") or "" for r in side)  # noqa: E731
    if sliced(p["a"]) != sliced(p["b"]):
        raise Refused("run a and run b were cut into different slices, so their questions do not pair.",
                      "measure run b the same way as run a")
    pairs = [(ra, next(rb for rb in p["b"] if (rb.get("slice") or "") == (ra.get("slice") or "")))
             for ra in p["a"]]
    for r in p["a"] + p["b"]:
        with_summary(a, r, st.get("rows_dir"))
    cases = check_size(a, p)
    flips: list[dict] = []
    untriaged = 0  # flips in a pair compared from stored rows: never classified
    if not a.skip_triage:
        for ra, rb in pairs:
            da, db = run_dir(a, ra["label"]), run_dir(a, rb["label"])
            if not ((da / "run.json").is_file() and (db / "run.json").is_file()):
                # Triage reads both answers, which are never stored: a pair
                # compared from stored rows has its flips unclassified.
                print(f"# {ra['label']} / {rb['label']}: a run folder is gone, so their flips are compared "
                      f"from stored rows and left unclassified", file=sys.stderr)
                untriaged += sum(is_flip(ra["verdicts"].get(q), rb["verdicts"].get(q))
                                 for q in set(ra["verdicts"]) & set(rb["verdicts"]))
                continue
            words = ["SCRIPT", "flip_triage.py", "--a", str(da), "--b", str(db), "--set", str(a.set_dir)]
            rc, _ = call(words, a.env_file)
            f = db / "flips.jsonl"
            if rc != 0 or not f.is_file():
                raise Refused(f"flip triage exited {rc}.", "R check --skip-triage (the check is then unverified)")
            rows = [json.loads(l) for l in f.read_text().splitlines() if l.strip()]
            flips += rows
            write(a.out, "flip", f"{st.wf}_{p['n']}_fl" + (f"_{ra['slice']}" if ra.get("slice") else ""), [{
                **base_row(st), "check_n": p["n"], "run_a": r["run_a"], "run_b": r["run_b"], "qid": r["qid"],
                "split": r.get("split"), "verdict_a": r.get("verdict_a"), "verdict_b": r.get("verdict_b"),
                "cause": r.get("class") or "", "dimension": r.get("dimension") or "",
                "owner": FLIP_OWNER.get(r.get("class") or "", "")} for r in rows])
    va = {q: v for r in p["a"] for q, v in r["verdicts"].items()}
    vb = {q: v for r in p["b"] for q, v in r["verdicts"].items()}
    compared = sorted(set(va) & set(vb))
    changed = [q for q in compared if is_flip(va[q], vb[q])]
    no_golden = sorted({q for r in p["a"] + p["b"] for q in r.get("no_golden") or []}
                       | set(unscorable_in_set(a.set_dir, p.get("members"))))
    unscored = max(cases - sum(r["scored"] for r in side) for side in (p["a"], p["b"])) if cases else \
        max(sum(1 for v in side_v.values() if v is None) for side_v in (va, vb))
    unscored = max(unscored - len(no_golden), 0)
    doubted, matched_elsewhere = split_doubts(p["a"] + p["b"])
    run_failed = sum(f.get("class") == "run_failed" for f in flips)
    unclassified = sum(not f.get("class") for f in flips) + untriaged
    flip_range = wilson(len(changed), len(compared))
    numbers = {"cases": cases, "unscored": unscored, "no_golden": len(no_golden), "doubted": len(doubted),
               "compared": len(compared),
               "flips": len(changed), "run_failed_flips": run_failed,
               "passed_a": sum(r["passed"] for r in p["a"]), "passed_b": sum(r["passed"] for r in p["b"]),
               "flip_low": flip_range[0] if flip_range else None,
               "flip_high": flip_range[1] if flip_range else None}
    if a.skip_triage:
        verdict, failed = "unverified", ["triage_skipped"]
    else:
        failed = [t for t, bad in (
            ("unscored", unscored > MAX_UNSCORED_SHARE * max(cases - len(no_golden), 1)),
            ("doubted_goldens", len(doubted) > MAX_DOUBTED),
            ("run_failed", run_failed > 0)) if bad]
        verdict = "INVALID" if failed else "VALID"
        if verdict == "VALID" and unclassified:
            verdict, failed = "unverified", ["unclassified_flips"]
    finish_check(a, st, p, verdict, failed, numbers)
    st.save()
    print(f"# check {p['n']}: {verdict}" + (f" ({', '.join(failed)})" if failed else "")
          + f"; {json.dumps(numbers)}", file=sys.stderr)
    if doubted:
        print(f"# doubted goldens (counted, limit {MAX_DOUBTED}): {', '.join(doubted)}", file=sys.stderr)
    for q, labels in matched_elsewhere.items():
        print(f"# {q}: doubted, but matched in run {', '.join(labels)}. Not counted as a doubt: "
              f"the key was reachable, so it counts with the flip", file=sys.stderr)
    if flip_range:
        print(f"# flips: {len(changed)} of {len(compared)}, {flip_range[0]:.0%} to {flip_range[1]:.0%}; "
              f"reported, not a test", file=sys.stderr)
    for side in ("a", "b"):
        if p[side]:
            print(f"# run {side} ({', '.join(r['label'] for r in p[side])}), passed of scored and the "
                  f"95% range: {ranges_line(p[side])}", file=sys.stderr)
    repaired = repaired_keys(a.set_dir)
    if repaired:
        # A key an agent repaired counts, and a person has not checked it yet:
        # the number without it travels with the number (concepts.md).
        for side in ("a", "b"):
            rows = [x for r in p[side] for x in r["rows"] if x["qid"] not in repaired]
            if rows:
                print(f"# run {side} without the {len(repaired)} key(s) repaired and not reviewed "
                      f"({', '.join(repaired)}): passed {sum(x.get('passed') is True for x in rows)} of "
                      f"{sum(x.get('verdict') is not None for x in rows)}", file=sys.stderr)
    return 0


def repaired_keys(set_dir: pathlib.Path) -> list[str]:
    """The questions whose key an agent repaired and no person has reviewed."""
    import set_store
    path = set_dir / "cases.jsonl"
    return sorted(c["qid"] for c in (set_store.read_jsonl(path) if path.is_file() else [])
                  if (c.get("golden") or {}).get("status") == "repaired")


def abandon_check(a, st: State, p: dict | None) -> int:
    """Drop the open check: stored as INVALID, test `abandoned`, with what it
    had. The next R measure starts a new check."""
    if not p:
        raise Refused("no check is open.", "nothing to abandon")
    for side in ("a", "b"):
        for r in p[side]:
            try:
                with_summary(a, r, st.get("rows_dir"))
            except SystemExit:
                r.update(verdicts={}, scored=0, passed=0, splits={}, doubted=[])
    numbers = {"cases": check_size(a, p),
               "passed_a": sum(r.get("passed") or 0 for r in p["a"]) if p["a"] else None,
               "passed_b": sum(r.get("passed") or 0 for r in p["b"]) if p["b"] else None}
    finish_check(a, st, p, "INVALID", ["abandoned"], numbers)
    st.save()
    print(f"# check {p['n']}: abandoned, stored as INVALID (abandoned). Next: R measure starts check "
          f"{int(st.get('check_n', 0)) + 1}", file=sys.stderr)
    return 0


def split_doubts(runs: list[dict]) -> tuple[list[str], dict[str, list[str]]]:
    """(counted, matched elsewhere) for the goldens the judge doubted in a
    check's runs (concepts.md). A doubt counts only when no run of the check
    matched that golden. When another run did match it exactly, the key was
    reachable and the doubt is the model's ambiguity, so it goes with the
    flip: matched elsewhere maps it to the labels of the runs that matched."""
    import flip_table
    doubted = sorted({d for r in runs for d in r.get("doubted") or []})
    matched = {q: [r["label"] for r in runs if flip_table.outcome((r.get("verdicts") or {}).get(q)) == "pass"]
               for q in doubted}
    return [q for q in doubted if not matched[q]], {q: m for q, m in matched.items() if m}


def unscorable_in_set(set_dir: pathlib.Path, members: list[str] | None = None) -> list[str]:
    """The set's questions whose key cannot be scored (missing, provisional,
    needs review, ...), limited to the selection when it has members.

    A run leaves these out by design (run_baseline's `skip_unscorable`), so a
    check counts them apart, with the no-golden ones, never as unscored.
    Read from the set rather than from the runs, so a check rebuilt from
    stored rows on another machine counts them the same way. Only qids leave
    this function; no key value does."""
    from ledger import read_jsonl
    from run_baseline import golden_refusal
    path = set_dir / "cases.jsonl"
    if not path.is_file():
        return []
    cases = read_jsonl(path)
    keep = set(members) if members else None
    gaps = sorted(c["qid"] for c in cases if (keep is None or c["qid"] in keep) and golden_refusal(c.get("golden")))
    # skip_unscorable answers every case when none is scorable (a set being
    # bootstrapped); then nothing was left out, and nothing is counted apart.
    in_scope = [c for c in cases if keep is None or c["qid"] in keep]
    return [] if len(gaps) == len(in_scope) else gaps


def check_size(a, p: dict) -> int:
    """How many questions a check answers: its selection's size, so a focus
    check is judged on its own denominator. Every question in the set for
    `all`."""
    return len(p["members"]) if p.get("members") else count_lines(a.set_dir / "cases.jsonl")


def is_flip(va: str | None, vb: str | None) -> bool:
    """A flip is a move between pass and fail, as flip_table defines it.
    near_match and a missing verdict are neither: a missing one is counted
    as unscored, and near_match is the judge hedging, not the answer moving."""
    import flip_table
    return {flip_table.outcome(va), flip_table.outcome(vb)} == {"pass", "fail"}


def count_lines(path: pathlib.Path) -> int:
    try:
        return sum(1 for l in path.read_text().splitlines() if l.strip())
    except OSError:
        return 0


def side_splits(side: list[dict]) -> dict[str, dict[str, int]]:
    """One side's split counts, summed over its slices."""
    out: dict[str, dict[str, int]] = {}
    for r in side:
        for k, c in (r.get("splits") or {}).items():
            t = out.setdefault(k, {"passed": 0, "scored": 0})
            t["passed"] += c["passed"]
            t["scored"] += c["scored"]
    return out


def ranges_line(side: list[dict]) -> str:
    """'all 6 of 7, 49% to 97%; dev ...': one side's pass rates and ranges."""
    parts = []
    for k, c in sorted(side_splits(side).items(), key=lambda kv: (kv[0] != "all", kv[0])):
        w = wilson(c["passed"], c["scored"])
        parts.append(f"{k} {c['passed']} of {c['scored']}" + (f", {w[0]:.0%} to {w[1]:.0%}" if w else ""))
    return "; ".join(parts)


def finish_check(a, st: State, p: dict, verdict: str, failed: list[str], numbers: dict) -> None:
    n, role, cand = p["n"], p["role"], p.get("cand")
    if not numbers:
        r = p["a"][0]
        cases = count_lines(a.set_dir / "cases.jsonl")
        numbers = {"cases": cases, "unscored": cases - r["scored"] if cases else None,
                   "doubted": len(r.get("doubted") or []), "passed_a": r["passed"]}
    write(a.out, "check", check_batch(st.wf, n, role, cand, verdict), [{
        **base_row(st), "check_n": n, "role": role, "candidate_id": p.get("cid") or "",
        "run_a": ",".join(r["label"] for r in p["a"]), "run_b": ",".join(r["label"] for r in p["b"]),
        "verdict": verdict, "failed_test": ",".join(failed), "at": now(), **numbers}])
    st["checks"][str(n)] = {"role": role, "cand": cand, "verdict": verdict,
                            "a": [r["label"] for r in p["a"]], "b": [r["label"] for r in p["b"]],
                            "sliced": any(r.get("slice") for r in p["a"] + p["b"])}
    write(a.out, "check_split", check_batch(st.wf, n, role, cand, verdict), [
        {**base_row(st), "check_n": n, "side": side, "split": k, "passed": c["passed"],
         "scored": c["scored"], "low": w[0] if w else None, "high": w[1] if w else None}
        for side in ("a", "b") for k, c in sorted(side_splits(p[side]).items())
        for w in (wilson(c["passed"], c["scored"]),)])
    if role == "baseline" and verdict == "VALID":
        st["baseline_check"] = n
        # The baseline check of every question: what focus is built from, and
        # what the confirm check compares with.
        st["origin"] = {"check": n, "a": [r["label"] for r in p["a"]], "b": [r["label"] for r in p["b"]]}
    if p.get("confirm"):
        st["confirm"] = {"check": n, "verdict": verdict, "cids": p["confirm"],
                         "a": [r["label"] for r in p["a"]], "b": [r["label"] for r in p["b"]], "decided": None}
    elif role == "candidate" and str(cand) in st.cands():
        st.cands()[str(cand)]["check"] = n
        st.cands()[str(cand)]["selection"] = p.get("selection") or "all"
        if p.get("selection") == "focus":
            st["focus_used"] = True
    if role == "confirm" and p.get("cid"):
        event(a, st, p["cid"], "confirmed", target=st.get("target"))
        if str(cand) in st.cands() and p["cid"].startswith(st.wf):
            st.cands()[str(cand)]["last"] = "confirmed"
    st["pending"] = None


# ---------------------------------------------------------------- candidates

def notes(a, cid: str, text: str) -> None:
    d = a.out / "notes"
    d.mkdir(parents=True, exist_ok=True)
    with (d / f"{cid}.md").open("a") as f:
        f.write(text.rstrip() + "\n\n")


def event(a, st: State, cid: str, ev: str, target: str | None = None, **cols) -> None:
    wf = re.fullmatch(r"(.+)_c\d+", cid)[1]
    write(a.out, "candidate_event", f"{cid}_{EVENT_CODE[ev]}", [{
        "workflow_run_id": wf, "target": target or st.get("target"), "candidate_id": cid, "at": now(),
        "event": ev, **cols}])


def doubted_in(a, labels: list[str]) -> set[str]:
    """The questions whose key the judge doubted in any of these runs."""
    out: set[str] = set()
    for label in labels:
        f = run_dir(a, label) / "run.json"
        meta = json.loads(f.read_text()) if f.is_file() else {}
        out |= {d.get("qid") for d in meta.get("doubtedGoldens") or [] if d.get("qid")}
    return out


def cmd_candidate(a) -> int:
    st = State.load(a.out)
    st.wf
    task = st.task()
    if not task.startswith("improve-"):
        raise Refused(f"a candidate belongs to an improve task, not {task}.",
                      "R begin --task improve-quality (or improve-latency)")
    kind = "quality" if task == "improve-quality" else "latency"
    if kind == "quality":
        if not a.targets:
            raise Refused("a quality candidate names the questions it targets.", "--targets q1,q2")
        if not st.get("baseline_check"):
            raise Refused("there is no VALID baseline check.", "R measure, R measure, R check on the published model")
    else:
        if not a.option:
            raise Refused("a latency candidate names the simulated option it writes.", "--option <option>")
        if getattr(a, "baseline_replay", None):
            st["baseline_replay"] = earlier_baseline(a, st, a.baseline_replay)
        if not st.get("baseline_replay"):
            raise Refused("there is no baseline replay.", "R measure on the published model, or "
                          "--baseline-replay <label> for one of the same model from an earlier workflow run")
    oc = st.open_candidate()
    if oc:
        raise Refused(f"candidate {oc[1]['id']} is still open.", "R decide, R predict or R reject it first")
    if kind == "quality" and (st.get("confirm") or (st.get("pending") or {}).get("confirm")):
        raise Refused("the confirm check of the kept edits has started, so this run tries no more candidates.",
                      "finish it (R measure, R check, R decide), then the pull request; or R end")
    if len(st.cands()) >= a.max_tries:
        raise Refused(f"{len(st.cands())} candidates were already tried in this workflow run "
                      f"(at most {a.max_tries}).", "R end, and report what the candidates showed")
    n = len(st.cands()) + 1
    cid = candidate_id(st.wf, n)
    targets = [t.strip() for t in (a.targets or "").split(",") if t.strip()]
    if kind == "quality":
        not_dev = non_dev_targets(a.set_dir, targets)
        if not_dev:
            raise Refused(f"targets must be dev questions; {', '.join(not_dev)} is not.",
                          "name only dev questions in --targets")
        ck0 = st["checks"][str(st["baseline_check"])]
        held = sorted(set(targets) & doubted_in(a, (st.get("base_labels") or ck0["a"] + ck0["b"])))
        if held:
            raise Refused(f"the judge doubted the key of {', '.join(held)} in the baseline check, so the keep "
                          f"rule holds it for repair and it cannot count as fixed.",
                          "leave it out of --targets; start the repair agent for it (reference/repair-agent.md)")
    base_cand = st.get("base_candidate") if kind == "quality" else ""
    write(a.out, "candidate", cid, [{**base_row(st), "candidate_id": cid, "kind": kind,
                                     "base_version": st.get("base_version"), "option_id": a.option or "",
                                     "target_qids": ",".join(targets), "base_candidate_id": base_cand or "",
                                     "title": clip("candidate", "title", a.title, one_line=True),
                                     "summary": clip("candidate", "summary", a.what)}])
    event(a, st, cid, "open")
    if kind == "quality":
        ck = st["checks"][str(st["baseline_check"])]
        # A kept candidate is the base of the next: its runs, reruns included,
        # are the baseline's. One screened on `focus` answered only its focus
        # questions, so the next is compared with the baseline check of every
        # question instead (concepts.md, "Selection").
        kept = kept_quality(st)
        if kept and kept[-1][1].get("selection") == "focus" and st.get("origin"):
            base_runs = st["origin"]["a"] + st["origin"]["b"]
        else:
            base_runs = st.get("base_labels") or ck["a"] + ck["b"]
    else:
        base_runs = [st["baseline_replay"]]
    write(a.out, "candidate_run", f"{cid}_b", [{**base_row(st), "candidate_id": cid, "run_id": r,
                                                "role": "baseline"} for r in base_runs])
    st.cands()[str(n)] = {"id": cid, "kind": kind, "last": "open", "targets": targets,
                          "option": a.option or "", "baseline": base_runs[0], "base_labels": base_runs,
                          "baseline_check": st.get("baseline_check"), "base_candidate": base_cand or ""}
    notes(a, cid, f"# {a.title}\n\n{a.what or ''}")
    st.save()
    print(f"# candidate {cid} open; notes in {a.out / 'notes' / (cid + '.md')}", file=sys.stderr)
    return 0


def earlier_baseline(a, st: State, label: str) -> str:
    """A baseline replay from an earlier workflow run, checked: it must be a
    complete query replay, and of the same model content as the target the
    server serves now (the package version's contentHash, where both are
    known). Says how old it is; an old one is allowed, a different model is
    not."""
    run = run_dir(a, label)
    if not (run / "run.json").is_file():
        raise Refused(f"no replay {label} in {run.parent}.", "name a replay in the workdir (eval.py runs --set <set>)")
    meta = json.loads((run / "run.json").read_text())
    if meta.get("phase") != "query-replay" or meta.get("status") not in (None, "complete"):
        raise Refused(f"{label} is not a complete query replay.", "name a complete baseline replay")
    # A published version's contentHash; else, for an unversioned package
    # (a watched or local one has no version to hash), the source hash the
    # server reported when the replay ran (`packageSha`).
    then = (meta.get("packageVersion") or {}).get("contentHash")
    then_sha = meta.get("packageSha")
    now_ = now_sha = None
    try:
        import config
        cfg = config.load(a.set_dir)
        if cfg.path:
            where = (cfg.model_publisher(), cfg.get("model", "environment"),
                     st.get("target") or cfg.get("model", "package"))
            now_ = publisher_rest.package_version(*where).get("contentHash")
            if not (then and now_) and then_sha:
                now_sha = publisher_rest.package_identity(*where).get("sourceContentSha")
    except Exception:  # noqa: BLE001 -- unknown is not "different"
        now_ = now_sha = None
    if not (then and now_) and then_sha and now_sha:
        then, now_ = then_sha, now_sha
    if then and now_ and then != now_:
        raise Refused(f"{label} replayed model content {then[:12]}, and the server now serves {now_[:12]}: "
                      f"another model, so its times are not this candidate's baseline.",
                      "R measure a new baseline replay of the model served now")
    started = meta.get("started")
    try:
        aware = lambda t: t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)  # noqa: E731
        age = aware(utcnow()) - aware(datetime.datetime.fromisoformat(str(started).replace("Z", "+00:00")))
        said = (f"{age.days} day(s)" if age.days else f"{round(age.total_seconds() / 3600, 1)} hour(s)") + " old"
    except (TypeError, ValueError):
        said = "of unknown age"
    same = ("the same model content" if then and now_ else
            f"model content that could not be compared: {label} recorded no hash of the model it "
            f"replayed (an unversioned package, replayed before replays recorded one). If the model "
            f"changed since, R measure a new baseline replay instead" if not (then or then_sha) else
            "model content that could not be compared: the server did not say what it serves now")
    print(f"# baseline replay {label}, from an earlier workflow run: {said}, {same}. Its data may have moved "
          f"since; compare like with like (measure-latency.md).", file=sys.stderr)
    return label


def non_dev_targets(set_dir: pathlib.Path, targets: list[str]) -> list[str]:
    """Targets on another split, or not in the set. Reads each case's split
    only, never its golden."""
    split = {}
    f = set_dir / "cases.jsonl"
    if f.is_file():
        for line in f.read_text().splitlines():
            if line.strip():
                c = json.loads(line)
                split[c.get("qid")] = c.get("split")
    if not split:
        return []
    return [t for t in targets if t not in split or split[t] not in ("dev", None, "")]


def accept_reasons(out: str) -> list[str]:
    got = []
    for line in out.splitlines():
        m = re.match(r"\s*FAIL\s+(.+?)\s{2,}", line + "  ")
        if m:
            r = slug(m[1])
            got.append(r if r in ACCEPT_RULES else "other")
        if "HALT: the judge doubts" in line:
            got.append("doubted_golden")
    return sorted(set(got)) or ["other"]


def cmd_decide(a) -> int:
    st = State.load(a.out)
    st.wf
    if key_audit_gate(a, st):
        raise Refused("an agent of this run read an answer key, so its candidates are void.",
                      "see <out>/audit/<workflow>.json; start the improvement again in a new run, "
                      "and keep every agent but the scripts' own away from keys")
    oc = st.open_candidate()
    cf = st.get("confirm") or {}
    if not oc and cf and not cf.get("decided"):
        return decide_confirm(a, st, cf)
    if not oc or oc[1].get("kind") == "latency":
        raise Refused("no open quality candidate.", "R candidate --targets ... first")
    n, c = oc
    bck = st["checks"].get(str(c.get("baseline_check") or st.get("baseline_check") or ""))
    cck = st["checks"].get(str(c.get("check") or ""))
    if not bck or bck["verdict"] != "VALID":
        raise Refused("the baseline check is not VALID.", "measure the baseline again")
    if not cck or cck["verdict"] != "VALID":
        raise Refused("the candidate's check is not VALID" + (f" ({cck['verdict']})" if cck else
                      ": it has none") + ".", "R measure, R measure, R check on the candidate, or R reject it")
    if next_rerun(c):
        side, i = next_rerun(c)
        raise Refused(f"round {c['plan']['round']} of reruns is not done ({side} {i} of {RERUNS} is next).",
                      "R measure --rerun")
    targets = a.targets or ",".join(c.get("targets") or [])
    if not targets:
        raise Refused("the candidate's targets are not known here (state was rebuilt).", "R decide --targets q1,q2")
    reruns = c.get("reruns") or {}
    if not c.get("base_labels") and base_is_origin(st, n):  # state was rebuilt
        c["base_labels"] = st["origin"]["a"] + st["origin"]["b"]
    base = (c.get("base_labels") or bck["a"] + bck["b"]) + reruns.get("baseline", [])
    cand = cck["a"] + cck["b"] + reruns.get("candidate", [])
    if not base or not cand:
        raise Refused("the runs of these checks are not known here.", "measure the baseline again")
    base_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in base]
    cand_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in cand]
    rounds = int(c.get("rounds") or 0)
    final = rounds >= MAX_RERUN_ROUNDS
    result = a.out / "accept" / f"{c['id']}_{rounds}.json"
    words = ["EVAL", "accept", "--set", str(a.set_dir), *(w for d in cand_dirs for w in ("--run", d)),
             *(w for d in base_dirs for w in ("--baseline", d)), "--aa", "none", "--targets", targets,
             "--no-record", "--result", str(result), *(["--final"] if final else [])]
    rc, out = call(words, a.env_file, capture=True)
    if rc == 0:
        event(a, st, c["id"], "kept")
        c["last"] = "kept"
        notes(a, c["id"], "Kept by the keep rule.")
        # Edits stack only when kept: this candidate is the next one's base.
        st["baseline_check"] = c["check"]
        st["base_labels"] = cand
        st["base_candidate"] = c["id"]
    elif rc == 1:
        reasons = accept_reasons(out)
        event(a, st, c["id"], "rejected", reason=",".join(reasons))
        c["last"] = "rejected"
        notes(a, c["id"], f"Rejected by the keep rule: {', '.join(reasons)}.")
    elif rc == 4:
        try:
            want = json.loads(result.read_text()).get("rerun") or {}
        except (OSError, ValueError):
            raise Refused(f"eval.py accept asked for more runs but wrote no result to {result}.",
                          "R decide again")
        c["rounds"] = rounds + 1
        c["plan"] = {"round": rounds + 1, "baseline": want.get("baseline") or [],
                     "candidate": want.get("candidate") or [], "done": {"baseline": 0, "candidate": 0}}
        runs = RERUNS * (bool(c["plan"]["baseline"]) + bool(c["plan"]["candidate"]))
        st.save()
        print(f"# {c['id']}: more runs needed (round {rounds + 1} of {MAX_RERUN_ROUNDS}). "
              f"Next: R measure --rerun, {runs} times, then R decide.", file=sys.stderr)
        return 0
    elif rc == 5:
        event(a, st, c["id"], "inconclusive")
        c["last"] = "inconclusive"
        notes(a, c["id"], "Inconclusive: the targets never failed on the candidate, but the runs allowed "
                          "could not show it. Not a rejection.")
    else:
        raise Refused(f"eval.py accept could not check (exit {rc}); nothing recorded.",
                      "read its message above; usually a run to measure again, or a rerun served "
                      "the wrong model")
    st.save()
    print(f"# {c['id']}: {c['last']}", file=sys.stderr)
    return 0


def decide_confirm(a, st: State, cf: dict) -> int:
    """The confirm check of the kept edits, decided: the regression rule on
    every question, against the baseline check (concepts.md, "Confirm
    check"). Accept runs with --final, so a question that failed once is
    noise and one that failed both runs is a regression. A regression
    rejects every kept candidate: their edits stack, so no one of them can
    be kept alone."""
    if cf.get("verdict") != "VALID":
        raise Refused(f"the confirm check (check {cf['check']}) is {cf.get('verdict')}, so it decides nothing.",
                      "measure it again (R measure, R measure, R check), or stop and report it")
    origin = st.get("origin")
    if not origin:
        raise Refused("this state does not hold the baseline check of every question the confirm check "
                      "compares with.", "R begin --resume <W> --tables <file> --rows <dir>")
    kept = [c for _, c in kept_quality(st) if c["id"] in cf["cids"]]
    targets = sorted({t for c in kept for t in c.get("targets") or []})
    base_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in origin["a"] + origin["b"]]
    run_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in cf["a"] + cf["b"]]
    result = a.out / "accept" / f"{st.wf}_confirm_{cf['check']}.json"
    words = ["EVAL", "accept", "--set", str(a.set_dir), *(w for d in run_dirs for w in ("--run", d)),
             *(w for d in base_dirs for w in ("--baseline", d)), "--aa", "none",
             *(["--targets", ",".join(targets)] if targets else []), "--no-record", "--result", str(result),
             "--final"]
    rc, _ = call(words, a.env_file, capture=True)
    try:
        rule = (json.loads(result.read_text()).get("rules") or {}).get("no regression") or {}
    except (OSError, ValueError):
        rule = None
    if rc not in (0, 1, 5) or rule is None or "ok" not in rule:
        raise Refused(f"eval.py accept could not check the confirm check (exit {rc}); nothing recorded.",
                      "read its message above; usually a run to measure again")
    if rule["ok"] is False:
        for c in kept:
            event(a, st, c["id"], "rejected", reason="no_regression")
            c["last"] = "rejected"
            notes(a, c["id"], f"Rejected at the confirm check (check {cf['check']}): with every kept edit, "
                              f"a question that passed both runs of the baseline check failed on every question.")
        cf["decided"] = "regressed"
        print(f"# confirm check {cf['check']}: a regression on every question ({rule.get('detail', '')}); "
              f"every kept candidate is rejected and there is nothing to put in a pull request.", file=sys.stderr)
    else:
        cf["decided"] = "confirmed"
        print(f"# confirm check {cf['check']}: no regression on every question against the baseline check. "
              f"Report its test split as the improve result.", file=sys.stderr)
    st.save()
    return 0


def cmd_predict(a) -> int:
    st = State.load(a.out)
    st.wf
    oc = st.open_candidate()
    if not oc or oc[1].get("kind") != "latency":
        raise Refused("no open latency candidate.", "R candidate --option ... first")
    extra = {"dry_run": a.dry_run} if a.dry_run else {}
    event(a, st, oc[1]["id"], "predicted", metric=a.metric, before=a.before, after=a.after, basis=a.basis,
          **extra)
    oc[1]["last"] = "predicted"
    st.save()
    return 0


def cmd_reject(a) -> int:
    st = State.load(a.out)
    st.wf
    oc = st.open_candidate()
    if not oc:
        raise Refused("no open candidate.", "nothing to reject")
    event(a, st, oc[1]["id"], "rejected", reason=a.reason)
    oc[1]["last"] = "rejected"
    notes(a, oc[1]["id"], f"Rejected ({a.reason}). {a.note or ''}")
    st.save()
    return 0


def cmd_pr(a) -> int:
    st = State.load(a.out)
    st.wf
    ready = [(int(k), c) for k, c in st.cands().items()
             if c.get("last") == ("kept" if c.get("kind") == "quality" else "predicted")]
    if not ready:
        raise Refused("no candidate is kept (quality) or predicted (latency).",
                      "R decide (quality) or R predict (latency) first")
    if ready[0][1].get("kind") == "latency" and (a.out / BATCHING).is_file():
        raise Refused("a hosted run opens no pull request for the target's latency annotations: "
                      "publish_package there merges and publishes at once, with no review.",
                      "leave the annotations in the target's draft; the candidate stays proposed, with "
                      "its prediction, and a person publishes it")
    if ready[0][1].get("kind") == "quality" and confirm_due(st):
        raise Refused("the kept edits were screened on focus questions and their confirm check has not "
                      "passed: no check has answered every question with them.",
                      "R measure, R measure, R check, R decide: the confirm check of every question")
    # One pull request carries every kept quality edit (they stack); a
    # latency one carries the newest predicted candidate.
    if ready[0][1].get("kind") != "quality":
        ready = [max(ready, key=lambda x: x[0])]
    num = a.number
    if num is None:
        m = re.search(r"/(\d+)/?$", a.url)
        num = int(m[1]) if m else None
    for _, c in ready:
        event(a, st, c["id"], "pr_opened", pr_url=a.url, pr_number=num)
        c["last"] = "pr_opened"
    st.save()
    return 0


def cmd_candidate_status(a) -> int:
    st = State.load(a.out)
    if not re.fullmatch(r".+_c\d+", a.candidate):
        raise Refused(f"{a.candidate!r} is not a candidate id.", "--candidate <workflow>_c<n>")
    known = next((c for c in st.get("candidates", {}).values() if c["id"] == a.candidate), None)
    target = a.target or (st.get("target") if known else (st.get("known", {}).get(a.candidate) or {}).get("target"))
    if not target:
        raise Refused("this candidate is not in the state here, so its target is not known.", "--target <target>")
    ev = "merged" if a.merged else "published"
    if known:
        # A candidate left in the draft for a person (kept, or proposed with
        # its prediction) is published with no pull request of this run's.
        need = {"merged": ("pr_opened",), "published": ("merged", "pr_opened", "predicted", "kept")}[ev]
        if known.get("last") not in need:
            raise Refused(f"{a.candidate} is {known.get('last')}; {ev} follows {need[0]}.", "record the step before it")
        known["last"] = ev
        st.save()
    event(a, st, a.candidate, ev, target=target, version=a.version)
    return 0


# ---------------------------------------------------------------- logs, options, push

def cmd_sample_logs(a) -> int:
    st = State.load(a.out)
    st.wf
    if st.task() != "sample-logs":
        raise Refused(f"the open step is {st.task()}, not sample-logs.", "R begin --task sample-logs")
    a.logs.mkdir(parents=True, exist_ok=True)
    if a.action == "pick":
        if not a.rows:
            raise Refused("pick needs --rows.", "R sample-logs pick --rows <logs>/questions.json")
        until = a.until or datetime.date.today().isoformat()
        since = a.since or (datetime.date.fromisoformat(until[:10]) - datetime.timedelta(days=7)).isoformat()
        rc, _, _ = command_step(a, st, ["SCRIPT", "sample_logs.py", "--rows", str(a.rows), "--set",
                                        str(a.set_dir), "--target", st["target"], "--since", since,
                                        "--until", until, "--n", str(a.n), "--out", str(a.logs)]
                                + (["--allow-no-identity"] if a.allow_no_identity else [])
                                + (["--exclude-identity"] if a.exclude_identity else []),
                                label="Pick questions from the logs")
        if rc != 0:
            return rc
        sm = json.loads((a.logs / "summary.json").read_text())
        kinds = sm.get("by_kind") or {}
        sid = f"{st.wf}_ask_{until[:10].replace('-', '')}"
        st["sample_id"] = sid
        st.save()
        write(a.out, "log_sample", sid, [{
            **base_row(st), "sample_id": sid, "log_kind": "questions", "question_source": "logs",
            "window_start": since, "window_end": until,
            **{k: sm.get(k) for k in ("texts_read", "asks", "question_groups", "asks_covered_by_set",
                                      "new_groups", "sampled", "sampled_asks")},
            **{k: (kinds.get(k) or {}).get("asks") for k in ("no_text", "label", "instruction", "discovery",
                                                             "follow_up")}}])
        write_covered_asks(a, st, sid)
        return 0
    # keys
    sm_path = a.logs / "summary.json"
    if not (a.logs / "candidates.jsonl").is_file() or not sm_path.is_file():
        raise Refused(f"no picked questions in {a.logs}.", "R sample-logs pick first")
    sm = json.loads(sm_path.read_text())
    words = ["SCRIPT", "derive_keys.py", "--candidates", str(a.logs / "candidates.jsonl"),
             "--set", str(a.set_dir), "--source", f"logs {sm.get('window_start')}..{sm.get('window_end')}",
             "--minutes", str(a.minutes)] + truth_flags(a.set_dir)
    rc, _, _ = command_step(a, st, words, label="Derive answer keys for the picked questions")
    if rc != 0:
        return rc
    import set_store
    # The cases to store are fixed before they are appended to the set, and
    # kept in state until their rows are written: a seal that fails after the
    # append must not leave them in <set> and out of storage.
    if not st.get("keys_to_store"):
        had = {c.get("qid") for c in set_store.read_jsonl(a.set_dir / "cases.jsonl")}
        st["keys_to_store"] = [c["qid"] for c in set_store.read_jsonl(a.logs / "new_cases.jsonl")
                               if c.get("qid") not in had]
        st.save()
    new = st["keys_to_store"]
    added = append_cases(a.logs / "new_cases.jsonl", a.set_dir / "cases.jsonl")
    rc2, _ = call([sys.executable, str(HERE.parent.parent / "eval-import" / "scripts" / "import_cases.py"),
                   "--set", str(a.set_dir), "--stamp"], a.env_file)
    print(f"# {added} new case(s) appended to the set and sealed (exit {rc2}).", file=sys.stderr)
    if rc2 != 0:
        return rc2
    # The only writer of golden.status. It re-runs both derivations on the
    # truth model the set's eval.toml [truth] names (`<target>-opt`'s truth/,
    # often over REST) and marks a key verified where they agree. A refusal key has
    # no value to re-derive and is verified here. Exit 3 means no truth model:
    # expected, and every key with a value then needs a person's review.
    call([sys.executable, str(HERE.parent.parent / "eval-answer" / "scripts" / "verify_goldens.py"),
          "--set", str(a.set_dir), "--promote"], a.env_file)
    store_new_cases(a, st, new)
    st["keys_to_store"] = []
    st.save()
    return 0


def write_covered_asks(a, st: State, sid: str) -> None:
    """case_ask rows for the asks of questions the set already holds
    (sample_logs.py's covered.jsonl), so every stored question people asked
    in the window has its asks stored, not only the new ones. Groups that
    matched one question are added up: their asks summed, the most users of
    any group, the earliest first and latest last ask."""
    f = a.logs / "covered.jsonl"
    if not f.is_file():
        return
    by: dict[str, dict] = {}
    for line in f.read_text().splitlines():
        if not line.strip():
            continue
        g = json.loads(line)
        r = by.setdefault(g["qid"], {**base_row(st), "qid": g["qid"], "sample_id": sid, "asks": 0, "users": 0,
                                     "first_seen": g.get("first_seen"), "last_seen": g.get("last_seen")})
        r["asks"] += int(g.get("asks") or 0)
        r["users"] = max(r["users"], int(g.get("users") or 0))
        r["first_seen"] = min(x for x in (r["first_seen"], g.get("first_seen")) if x) if g.get("first_seen") else r["first_seen"]
        r["last_seen"] = max(x for x in (r["last_seen"], g.get("last_seen")) if x) if g.get("last_seen") else r["last_seen"]
    write(a.out, "case_ask", f"{sid}_cov", list(by.values()))


def truth_flags(set_dir: pathlib.Path) -> list[str]:
    """derive_keys.py's flags for the truth model, from the set: the [truth]
    server in eval.toml, and set.json's truthPackage and truthModel. None when
    the set names no truth server: the deriver then works on the model server,
    and its keys need a person's review."""
    try:
        import config
        cfg = config.load(set_dir)
    except Exception:  # noqa: BLE001
        return []
    meta = cfg.set_meta or {}
    url = cfg.truth_publisher()
    if not url or not meta.get("truthPackage"):
        mcp = model_setting(set_dir, "mcp_url")
        return ["--mcp-url", mcp] if mcp else []
    version = cfg.get("truth", "version")
    return ["--truth-url", url, "--truth-environment", str(cfg.get("truth", "environment")),
            "--truth-package", meta["truthPackage"], "--truth-model", meta.get("truthModel") or "truth.malloy",
            *(["--truth-version", str(version)] if version else [])]


def golden_status_to_store(case: dict) -> str | None:
    """A new key is stored verified only when verify_goldens promoted it (both
    derivations agreed on the truth model); any other key needs a person's
    review and is not scored until one accepts it."""
    g = case.get("golden")
    if not isinstance(g, dict):
        return None
    return "verified" if g.get("status") == "verified" else "needs_review"


def store_new_cases(a, st: State, qids: list[str]) -> None:
    """case, golden and case_ask rows for the cases this sample added. The
    goldens go to storage, never to the screen."""
    import set_store
    if not qids:
        return
    cases = {c["qid"]: c for c in set_store.read_jsonl(a.set_dir / "cases.jsonl")}
    statuses = {q: s for q in qids if q in cases for s in (golden_status_to_store(cases[q]),) if s}
    rows = set_store.rows_from_set(a.set_dir, st["target"], st.wf, now(), only=qids, statuses=statuses,
                                   meta=False)
    n = int(st.get("set_rows_n", 0)) + 1
    st["set_rows_n"] = n
    st.save()
    write(a.out, "case", f"{st.wf}_k{n}", rows["case"])
    write(a.out, "golden", f"{st.wf}_k{n}", rows["golden"])
    asks = {}
    for c in set_store.read_jsonl(a.logs / "candidates.jsonl"):
        import derive_keys
        asks[derive_keys.qid_of(c["question"])] = c
    write(a.out, "case_ask", f"{st.wf}_k{n}", [{
        **base_row(st), "qid": q, "sample_id": st.get("sample_id") or "", "asks": asks[q].get("asks"),
        "users": asks[q].get("users"), "first_seen": asks[q].get("first_seen"),
        "last_seen": asks[q].get("last_seen")} for q in qids if q in asks])
    told = {}
    for q in qids:
        k = statuses.get(q, "no key")
        told[k] = told.get(k, 0) + 1
    print("# stored: " + ", ".join(f"{v} {k}" for k, v in sorted(told.items())), file=sys.stderr)


def cmd_set_rows(a) -> int:
    """Store a set directory as rows: a target's first set, or a migration.
    Its own batch, so it does not need a workflow run."""
    import set_store
    src = a.src
    if not (src / "cases.jsonl").is_file() or not (src / "set.json").is_file():
        raise Refused(f"{src} is not a set directory (no cases.jsonl or set.json).",
                      "--from <a directory holding cases.jsonl, gold/ and set.json>")
    meta = json.loads((src / "set.json").read_text())
    target = a.target or meta.get("targetPackage")
    if not target:
        raise Refused("set.json names no targetPackage.", "--target <package>")
    st = State.load(a.out)
    wf = st.get("workflow") or ""
    rows = set_store.rows_from_set(src, target, wf, now())
    bumped = {}
    for t in ("case", "golden", "set_meta"):
        rows[t], bumped[t] = new_revisions(t, rows[t], stored_rows(a, t))
    # The default batch name carries a hash of what it holds, so storing a
    # changed set again is a new batch, never the old name with new content.
    content = {t: [{k: v for k, v in r.items() if k not in ROW_IDENTITY_SKIP} for r in rs]
               for t, rs in rows.items()}
    digest = hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()[:8]
    if not any(rows.values()):
        print(f"# {target}: nothing changed since the set was last stored; nothing written", file=sys.stderr)
        return 0
    batch = a.batch or f"{slug(target)}_seed_{digest}"
    for t in ("case", "golden", "set_meta"):
        write(a.out, t, batch, rows[t])
    for t, qids in bumped.items():
        if qids:
            print(f"# {t}: {len(qids)} changed since stored, so stored as the next revision: "
                  f"{', '.join(qids[:10])}", file=sys.stderr)
    print(f"# {target}: {len(rows['case'])} case(s), {len(rows['golden'])} golden(s), set.json "
          f"(batch {batch})", file=sys.stderr)
    return 0


# What makes two stored rows of a case or a golden the same row; the rest
# (when and by which run it was written, its revision, its key) does not.
ROW_IDENTITY_SKIP = ("at", "workflow_run_id", "revision", "key", "batch", "content_sha")


def stored_rows(a, table: str) -> list[dict]:
    """The rows of `table` R knows were stored: its own CSVs in --out, and,
    with local storage, the store's folder. A command loader's storage is
    not read back here."""
    import pull_set
    dirs = [a.out]
    try:
        st = storage(a)
        if st["kind"] == "local":
            dirs.append(st["dir"])
    except Refused:
        pass
    return pull_set.from_csv([d for d in dirs if d.is_dir()], tables={table: None}).get(table, [])


def new_revisions(table: str, rows: list[dict], stored: list[dict]) -> tuple[list[dict], list[str]]:
    """The rows to store: a row the same as the latest stored one for its
    qid is left out; a changed row whose revision is not above the stored
    one gets the next revision, so the two can be ordered (a status changed
    by hand keeps its goldenRevision). Returns (rows, the qids bumped)."""
    import set_store
    def same(x: dict, y: dict) -> bool:
        norm = lambda r: {k: ("true" if v is True else "false" if v is False else "" if v is None else str(v))
                          for k, v in r.items() if k not in ROW_IDENTITY_SKIP}
        nx, ny = norm(x), norm(y)
        return all(nx.get(k, "") == ny.get(k, "") for k in set(nx) | set(ny))
    latest = set_store.latest(stored)
    out, bumped = [], []
    for r in rows:
        prev = latest.get((str(r.get("target") or ""), str(r.get("qid") or "")))
        if prev is None:
            out.append(r)
            continue
        if same(r, prev):
            continue
        if set_store.revision(r) <= set_store.revision(prev):
            r = {**r, "revision": set_store.revision(prev) + 1}
            bumped.append(str(r.get("qid")))
        out.append(r)
    return out, bumped


def qid_list(v: str | None) -> list[str]:
    return [q.strip() for q in (v or "").split(",") if q.strip()]


def cmd_review(a) -> int:
    """A person's decisions on the set, stored as rows. The person decides;
    this writes what they said and never reads or prints a golden value.

    --accept, --reject: a `review` row on the golden's current revision. Only
    for a golden that needs review, or one a review rejected (the later
    review wins): accepted, it is scored as verified; rejected, it is invalid
    and not scored (set_store.py).
    --retire, --select: a new `case` revision with that state. Only a
    `selected` case is measured.

    It reads <set> as `pull_set.py` wrote it. Pull the set again afterwards:
    the new rows are in <out>."""
    import set_store
    st = State.load(a.out)
    st.wf
    if st.task() != "review-set":
        raise Refused(f"the open step is {st.task()}, not review-set.", "R begin --task review-set")
    accept, reject = qid_list(a.accept), qid_list(a.reject)
    retire, select = qid_list(a.retire), qid_list(a.select)
    if not (accept or reject or retire or select):
        raise Refused("no decision named.", "R review --accept <qids> (or --reject, --retire, --select)")
    twice = sorted({q for q in accept + reject + retire + select
                    if (accept + reject + retire + select).count(q) > 1})
    if twice:
        raise Refused(f"{', '.join(twice)} named more than once.", "one decision per question")
    if (accept or reject) and not a.reviewer:
        raise Refused("a review names who decided.", "--reviewer <the person's name or email>")
    target = st["target"]
    measured = {c["qid"]: c for c in set_store.read_jsonl(a.set_dir / "cases.jsonl")}
    held = {c["qid"]: c for c in set_store.read_jsonl(a.set_dir / set_store.NOT_SELECTED)}
    wrong = [f"{q} is not a measured question of {a.set_dir}" for q in accept + reject + retire if q not in measured]
    wrong += [f"{q} is not a retired question of {a.set_dir}" for q in select if q not in held]
    for q in accept + reject:
        status = ((measured.get(q) or {}).get("golden") or {}).get("status")
        if q in measured and status not in ("needs_review", "repaired", "invalid"):
            wrong.append(f"{q} is not waiting for a review (its golden is {status or 'missing'})")
    if wrong:
        raise Refused("; ".join(wrong) + ".", "pull the set again (pull_set.py) and name questions it lists; "
                      "the app's Keys to review page lists the goldens that wait")
    wf, at = st.wf, now()
    n = int(st.get("review_n", 0)) + 1
    st["review_n"] = n
    st.save()
    batch = f"{wf}_rv{n}"
    write(a.out, "review", batch, [
        {"target": target, "qid": q, "revision": int(measured[q].get("goldenRevision") or 1),
         "golden_sha": measured[q].get("goldenSha") or "",
         "workflow_run_id": wf, "decision": d, "reviewer": a.reviewer, "at": at}
        for d, qids in (("accept", accept), ("reject", reject)) for q in qids])
    write(a.out, "case", batch, [
        set_store.case_row({**src[q], "caseRevision": int(src[q].get("caseRevision") or 1) + 1},
                           target, wf, at, state=state)
        for state, qids, src in (("retired", retire, measured), ("selected", select, held)) for q in qids])
    print(f"# {target}: {len(accept)} accepted, {len(reject)} rejected, {len(retire)} retired, "
          f"{len(select)} selected again. Load the CSVs, then pull the set again.", file=sys.stderr)
    return 0


def cmd_judge_check(a) -> int:
    """Judge a sample of one quality run's answers again (`check_judge.py
    --from-run`), and store how often a verdict changed as a `judge_check` row.
    Once per set version is enough: the rejudge rule re-checks unsure and
    changed verdicts on every run, and this measures whether the judge's sure
    verdicts can be trusted. The run is the last quality run this workflow run
    measured, unless --run names another.

    It writes counts only. The judge's reasons quote the key, so neither they
    nor the verdicts' text reach the conductor or the table."""
    st = State.load(a.out)
    st.wf
    label = a.run or st.get("last_quality_run")
    if not label:
        raise Refused("this workflow run has measured no quality run yet.", "R measure first, or --run <label>")
    run = run_dir(a, label)
    if not (run / "events.jsonl").is_file():
        raise Refused(f"no run folder at {run}.", "R judge-check --run <a label this machine still has>")
    meta = json.loads((run / "run.json").read_text())
    sha = meta.get("datasetSha")
    done = [r for r in stored_rows(a, "judge_check")
            if r.get("target") == st.get("target") and (r.get("set_or_workload_id") or "") == (sha or "")]
    if done and not a.again:
        print(f"# set version {str(sha)[:12]} already has a judge check ({done[0].get('run_id')}); "
              f"--again to run another.", file=sys.stderr)
        return 0
    report = run / "judge_check.json"
    rc, _ = call(["SCRIPT", "check_judge.py", "--set", str(a.set_dir), "--from-run", str(run),
                  "--sample", str(a.sample), "--repeat", str(a.repeat), "--out", str(report)], a.env_file)
    if rc != 0 or not report.is_file():
        raise Refused(f"check_judge.py exited {rc} and wrote no report.", "read its output above, fix, run again")
    r = json.loads(report.read_text())
    write(a.out, "judge_check", label, [{
        **base_row(st), "run_id": label, "set_or_workload_id": sha, "at": now(),
        "judge_model": r.get("judgeModel"), "repeat": r.get("repeat"), "sampled": r.get("sampled"),
        "sure": r.get("sure"), "sure_changed": r.get("sureChanged"), "changed": r.get("changed"),
        "unstable": r.get("unstable")}])
    print(f"# judge check on {label}: {r.get('sureChanged')} of {r.get('sure')} sure verdicts changed, "
          f"{r.get('unstable')} of {r.get('sampled')} split across {r.get('repeat')} judgements.",
          file=sys.stderr)
    return 0


# The most keys `R repair` changes in one workflow run. A run that needs more
# has a set problem for a person, not something to clear while measuring.
MAX_REPAIRS = 2


def cmd_repair(a) -> int:
    """What the repair agent settles for one question, stored as rows. The
    repair agent runs this, never the conductor, which does not read keys (the
    blind rule). Exactly one of:

    --golden FILE [--record FILE]: the key or its rubric was wrong. A new golden
      revision with status `repaired`: scored at once, and listed for a
      person's review, which accepts it (verified) or rejects it (invalid). A
      changed value or query needs the derivation record, and its two
      derivations must agree on the truth model.
    --question TEXT [--golden FILE]: the question read two fair ways. A new
      case revision with the new wording, and a new golden revision marked
      `repaired` (the same key unless --golden changes it), so the question is
      set aside in every comparison with a run scored before.
    --hold: it cannot be settled here. A new golden revision with status
      `needs_review`: not scored, and the workflow run ends "Incomplete: needs
      a person". A person decides it, or lets an agent decide (--decide).
    --retire --decide: a person let an agent decide a held question, and it
      retires it. A new case revision with state `retired`.

    --decide marks a held question's resolution as the agent's choice, which a
    person asked for. Only a held question takes it, and only --retire needs
    it. A new revision of anything sets the question aside in every comparison
    with a run scored on the old one, so a repair never counts as an edit
    fixing it. It writes the new case into <set> too, so the rest of this
    workflow run uses it, and prints no value."""
    import set_store
    st = State.load(a.out)
    wf = st.wf
    reason = " ".join((a.reason or "").split())
    if len(reason) < 40:
        raise Refused("a repair says what was wrong and how the new key settles it.",
                      '--reason "<one paragraph: the judge\'s doubt, what you found, what changed>"')
    modes = [m for m, on in (("--hold", a.hold), ("--retire", a.retire), ("--question", a.question is not None))
             if on]
    if len(modes) > 1 or (a.golden and (a.hold or a.retire)):
        raise Refused(f"{' and '.join(modes + (['--golden'] if a.golden else []))} together.",
                      "one of: --golden, --question (with --golden if the key changes too), --hold, "
                      "--retire --decide")
    if not modes and not a.golden:
        raise Refused("nothing to store.", "--golden FILE, --question TEXT, --hold, or --retire --decide")
    if a.retire and not a.decide:
        raise Refused("retiring a question is a person's call.",
                      "--hold it for a person; with their go-ahead, --retire --decide")
    path = a.set_dir / "cases.jsonl"
    cases = set_store.read_jsonl(path)
    old = next((c for c in cases if c.get("qid") == a.qid), None)
    if old is None:
        raise Refused(f"{a.qid} is not a measured question of {a.set_dir}.", "pull the set again (pull_set.py)")
    g0 = old.get("golden") or {}
    held = bool((g0.get("repair") or {}).get("held"))
    if a.decide and not held:
        raise Refused(f"{a.qid} is not held for a person, so no one asked an agent to decide it.",
                      "--hold it first; a person then lets an agent decide")
    if a.hold and held:
        raise Refused(f"{a.qid} is already held for a person.", "nothing to do: list it in your reply")
    done = list(st.get("repaired") or [])
    counts = not (a.hold or a.retire)
    if counts and a.qid in done:
        raise Refused(f"{a.qid} was already repaired in this workflow run.",
                      "a second repair is a person's call: R review --reject, then repair in a new run")
    n = max(len(done), int(st.get("repair_n", 0)))
    if counts and n >= MAX_REPAIRS:
        raise Refused(f"this workflow run already repaired {MAX_REPAIRS} keys ({', '.join(done) or 'see its rows'}).",
                      "hold the rest for a person: R repair --hold, with the evidence")
    new, record = dict(g0), None
    if a.golden:
        try:
            new = json.loads(a.golden.read_text())
            record = json.loads(a.record.read_text()) if a.record else None
        except (OSError, ValueError) as e:
            raise Refused(f"could not read the repair's files: {e}.", "--golden FILE (and --record FILE) as JSON")
        if not isinstance(new, dict) or "question" in new or "qid" in new:
            raise Refused("--golden is the golden object alone (kind, value, rubric, canonicalQuery, ...), "
                          "with no question: the wording changes with --question.",
                          "R repair --question TEXT, with --golden FILE when the key changes too")
    question = " ".join((a.question or "").split())
    if a.question is not None and (len(question) < 10 or question == " ".join(str(old.get("question") or "").split())):
        raise Refused("--question is the new wording, and it differs from the old.", '--question "<the new wording>"')
    moved = any(new.get(k) != g0.get(k) for k in ("value", "canonicalQuery"))
    if moved and not ((record or {}).get("agreement") or {}).get("agree") is True:
        raise Refused("a repair that changes the key's value or query needs the derivation record, with "
                      "its two derivations agreeing on the truth model.",
                      "derive it twice on the truth model (truth_query.py), write the record, then --record FILE "
                      "(reference/repair-agent.md)")
    changed = ("held" if a.hold else "retired" if a.retire else "question" if question
               else "key" if moved else "rubric")
    note = {"reason": reason, "workflowRun": wf, "changed": changed,
            **({"decidedBy": "agent"} if a.decide else {})}
    target, at = st["target"], now()
    case = dict(old)
    rows_golden, rows_case = [], []
    if a.retire or question:
        case["caseRevision"] = int(old.get("caseRevision") or 1) + 1
        case["repair"] = note
        if question:
            case["question"] = question
            # A recorded rewording, not drift: the seal follows the new
            # wording, and the old seal stays in the note.
            if old.get("questionSha"):
                stamp = str(old["questionSha"])
                case["repair"] = {**note, "fromQuestionSha": stamp}
                case["questionSha"] = hashlib.sha256(question.encode()).hexdigest()[:max(16, len(stamp))]
        rows_case.append(set_store.case_row(case, target, wf, at, state="retired" if a.retire else None))
    if not a.retire:
        rev = int(old.get("goldenRevision") or 1) + 1
        golden = {k: v for k, v in new.items() if k not in ("status", "repair")}
        golden.update(status="needs_review" if a.hold else "repaired",
                      repair={**note, "fromRevision": rev - 1, **({"held": True} if a.hold else {})})
        case.update(golden=golden, goldenRevision=rev)
        rec = record
        if rec is None:
            gp = a.set_dir / "gold" / f"{a.qid}.json"
            rec = json.loads(gp.read_text()) if gp.is_file() else None
        row = set_store.golden_row(case, rec, target, wf, at)
        case["goldenSha"] = check_row("golden", dict(row))["content_sha"]
        rows_golden.append(row)
    if counts:
        done.append(a.qid)
        st.update(repaired=done, repair_n=n + 1)
    if a.hold:
        st["held"] = sorted({*(st.get("held") or []), a.qid})
    elif a.decide:
        st["held"] = sorted(set(st.get("held") or []) - {a.qid})
    k = int(st.get("repair_rows", 0)) + 1
    st["repair_rows"] = k
    st.save()
    if rows_golden:
        write(a.out, "golden", f"{wf}_rp{k}", rows_golden)
    if rows_case:
        write(a.out, "case", f"{wf}_rp{k}", rows_case)
    if a.retire:
        path.write_text("".join(json.dumps(c, ensure_ascii=False) + "\n" for c in cases if c.get("qid") != a.qid))
        with (a.set_dir / set_store.NOT_SELECTED).open("a") as f:
            f.write(json.dumps({**case, "state": "retired"}, ensure_ascii=False) + "\n")
    else:
        path.write_text("".join(json.dumps(case if c.get("qid") == a.qid else c, ensure_ascii=False) + "\n"
                                for c in cases))
    if record is not None:
        (a.set_dir / "gold").mkdir(exist_ok=True)
        (a.set_dir / "gold" / f"{a.qid}.json").write_text(json.dumps(record, indent=1, ensure_ascii=False) + "\n")
    said = {"held": "held for a person: not scored until a person decides it, or lets an agent decide "
                    "(R repair --decide). The workflow run ends incomplete",
            "retired": "retired, as the agent decided at a person's request. Not measured from now on",
            "question": "reworded, and its key marked repaired. Scored from now on; a person reviews it "
                        "(R review --accept or --reject)",
            "key": "repaired (key). Scored from now on; a person reviews it (R review --accept or --reject)",
            "rubric": "repaired (rubric). Scored from now on; a person reviews it (R review --accept or --reject)"}
    print(f"# {target}: {a.qid} {said[changed]}{' (the agent decided)' if a.decide else ''}. Load the CSV.",
          file=sys.stderr)
    return 0


def append_cases(src: pathlib.Path, dst: pathlib.Path) -> int:
    """Append the cases whose qid the destination lacks, without printing any."""
    if not src.is_file():
        return 0
    have = {json.loads(l).get("qid") for l in dst.read_text().splitlines() if l.strip()} if dst.is_file() else set()
    new = [l for l in src.read_text().splitlines() if l.strip() and json.loads(l).get("qid") not in have]
    if new:
        dst.parent.mkdir(parents=True, exist_ok=True)
        with dst.open("a") as f:
            f.write("".join(l + "\n" for l in new))
    return len(new)


def model_setting(set_dir: pathlib.Path, key: str) -> str:
    """A [model] value from the set's eval.toml, or "" when there is none."""
    try:
        import config
        r = config.load(set_dir).get("model", key)
    except Exception:  # noqa: BLE001
        return ""
    return str(r) if r else ""


def cmd_options(a) -> int:
    st = State.load(a.out)
    st.wf
    src = a.simulation / "options.csv"
    if not src.is_file():
        raise Refused(f"no options.csv in {a.simulation}.", "R exec -- EVAL simulate ... first")
    with src.open() as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise Refused(f"no options in {src}: the simulation wrote none.",
                      "R exec -- EVAL simulate --from <replay> again and read its report")
    st["option_n"] = int(st.get("option_n", 0)) + 1
    keep = [c for c, _, _ in SCHEMA["option"][1]]
    write(a.out, "option", f"{st.wf}_o{st['option_n']}", [{
        **{k: r.get(k) for k in keep}, **base_row(st), "run_id": a.run or st.get("baseline_replay") or "",
        "simulation_id": a.simulation.name} for r in rows])
    # Each option's forecast for each workload row, when the simulation wrote
    # it: what the app's page of one replayed row reads.
    preds = a.simulation / "predictions.csv"
    if preds.is_file():
        with preds.open() as f:
            write(a.out, "option_query", f"{st.wf}_oq{st['option_n']}", [{
                **base_row(st), "run_id": a.run or st.get("baseline_replay") or "",
                "simulation_id": a.simulation.name, "option": p.get("option"), "query_id": p.get("qid"),
                "source_name": p.get("source"), "times_run": p.get("count") or None,
                "before_ms": p.get("before_ms") or None, "predicted_ms": p.get("predicted_ms") or None,
                "covered": {"yes": True, "no": False}.get(p.get("covered")),
                "stored_table": p.get("table") or None, "why_not": p.get("why_not") or None,
                "bytes": p.get("bytes") if p.get("bytes") not in (None, "") else None}
                for p in csv.DictReader(f) if p.get("option") and p.get("qid")])
    st.save()
    names = [r.get("option") or "?" for r in rows]
    print(f"# recorded {len(rows)} option{'s' if len(rows) != 1 else ''} from {a.simulation.name} "
          f"({', '.join(names)}), against replay {a.run or st.get('baseline_replay') or '(none)'}. "
          f"Next: R candidate --option <name> --title ...", file=sys.stderr)
    return 0


# ---------------------------------------------------------------- loading

# Two ways a batch reaches storage. Merged by key into one keyed table per
# record type, `opt.<table>`, keyed by LOAD_KEYS (a revisioned table keeps every
# revision, so its revision is part of the key), with load_database_table, which
# reached dev in ms2data/service #8439 and reaches every other cell with its next
# release; or loaded as a table of its own, `opt_<table>__<batch>`, where that
# tool is missing. history_model.py reads both. Remove the per-batch fallback
# once every cell has load_database_table.
KEYED_SCHEMA = "opt"
LOAD_KEYS = {t: ("key", "revision") if "revision" in {c for c, _, _ in cols} else ("key",)
             for t, (_, cols) in SCHEMA.items()}


def keyed_table(csv_name: str) -> tuple[str, str] | None:
    """(the keyed table, its key columns) a batch file appends to."""
    stem = pathlib.Path(csv_name).stem
    if not stem.startswith(PREFIX) or "__" not in stem:
        return None
    t = stem[len(PREFIX):].split("__", 1)[0]
    return (f"{KEYED_SCHEMA}.{t}", ",".join(LOAD_KEYS[t])) if t in SCHEMA else None


def to_parquet(src: pathlib.Path) -> pathlib.Path:
    """The CSV as Parquet, which a keyed load takes. Every column as text,
    as history_model.py reads a CSV, so a later batch never widens a type.
    The DuckDB CLI where there is one (a laptop), else `uv run --with duckdb`
    (a hosted machine has uv and no DuckDB). Tests replace this function."""
    dst = src.with_suffix(".parquet")
    sql = (f"copy (select * from read_csv('{src}', all_varchar = true, header = true)) "
           f"to '{dst}' (format parquet)")
    import shutil
    if shutil.which("duckdb"):
        argv = ["duckdb", "-c", sql]
    else:
        argv = ["uv", "run", "-q", "--with", "duckdb", "python3", "-c",
                f"import duckdb; duckdb.sql({sql!r})"]
    r = subprocess.run(argv, capture_output=True, text=True)
    if r.returncode != 0 or not dst.is_file():
        raise OSError(f"Parquet conversion failed: {(r.stderr or r.stdout)[-300:]}")
    return dst


def flush_batch(st: State, n: int, table: str) -> str:
    """A flushed table's batch name: `<wf>_l<n>`. The step table's also
    carries the step state at the flush, which `begin --resume` reads in
    place of each step's own batch name: the highest step number, the last
    task begun, and the open step if there is one."""
    wf = st.get("workflow") or "rows"
    name = f"{wf}_l{n:03d}"
    if table == "step" and st.get("workflow"):
        name += f"_s{int(st.get('seq', 1)) - 1}_{TASK_CODE.get(st.get('last_task') or '', 'xx')}"
        if st.get("step"):
            name += f"_o{st['step']['seq']}"
    return name


PRINTED = "load/printed.jsonl"  # every load line R flush printed
LOADED = "load/loaded.txt"      # the tables a load confirmed (R flush --loaded)


def cmd_flush(a) -> int:
    """Print what to load, once a turn, when loads wait for it (batching):
    every batch written since the last flush. A table `begin --resume` reads
    by batch name is printed batch by batch; every other table's batches are
    merged into <out>/load/opt_<table>__<wf>_l<n>.csv, one row per key (the
    last written wins), with a `batch` column naming the batch it came from.

    A load can fail on the host's side. Every line printed before and not
    yet confirmed with `R flush --loaded <table> ...` is printed again, first,
    so a failed load is retried at the next flush instead of lost."""
    st = State.load(a.out)
    printed_path, loaded_path = a.out / PRINTED, a.out / LOADED
    loaded = set(loaded_path.read_text().split()) if loaded_path.is_file() else set()
    if a.loaded:
        loaded_path.parent.mkdir(parents=True, exist_ok=True)
        with loaded_path.open("a") as fh:
            fh.write("".join(t + "\n" for t in a.loaded))
        known = {json.loads(l)["table"] for l in printed_path.read_text().splitlines()} \
            if printed_path.is_file() else set()
        unknown = [t for t in a.loaded if t not in known]
        if unknown:
            print(f"# not a table R flush printed: {', '.join(unknown)}", file=sys.stderr)
        return 0
    # With a loader R can run (local, command), R loads what it would print;
    # with none set, or `manual`, it prints each file for the host to load.
    try:
        auto = storage(a)
    except Refused:
        auto = None
    if auto and auto["kind"] == "manual":
        auto = None
    earlier = [json.loads(l) for l in printed_path.read_text().splitlines()] if printed_path.is_file() else []
    retry = [l for l in {e["table"]: e for e in earlier}.values() if l["table"] not in loaded]
    if auto:
        for line in list(retry):
            if load_one(auto, pathlib.Path(line["dir"]) / line["filename"]) is not None:
                loaded.add(line["table"])
                loaded_path.parent.mkdir(parents=True, exist_ok=True)
                with loaded_path.open("a") as fh:
                    fh.write(line["table"] + "\n")
        retry = [l for l in retry if l["table"] not in loaded]
    written = (a.out / WRITTEN).read_text().splitlines() if (a.out / WRITTEN).is_file() else []
    done = set((a.out / FLUSHED).read_text().splitlines()) if (a.out / FLUSHED).is_file() else set()
    pending = list(dict.fromkeys(f for f in written if f and f not in done and (a.out / f).is_file()))
    for line in retry:
        print(json.dumps(line), flush=True)
    if retry:
        print(f"# {len(retry)} table(s) printed before and not confirmed loaded: load them again "
              f"(DATABASE_TABLE_EXISTS means it was loaded), then R flush --loaded <table> ...", file=sys.stderr)
    if not pending:
        print("# nothing written since the last flush", file=sys.stderr)
        return 0
    n = int(st.get("flush_n", 0)) + 1
    merged: dict[str, dict[tuple, dict]] = {}
    lines = []
    for f in pending:
        stem = f[:-4]
        table, batch = stem[len(PREFIX):].split("__", 1)
        with (a.out / f).open(newline="") as fh:
            rows = list(csv.DictReader(fh))
        if table in NAMED_BATCHES:
            lines.append(load_line(a.out / f, table, len(rows)))
            continue
        keep = merged.setdefault(table, {})
        for r in rows:
            k = tuple(r.get(c) for c in LOAD_KEYS[table])
            keep.pop(k, None)  # the last written wins, and keeps its place last
            keep[k] = {**r, "batch": batch}
    load = a.out / "load"
    load.mkdir(parents=True, exist_ok=True)
    for table, keep in merged.items():
        path = load / f"{table_name(table, flush_batch(st, n, table))}.csv"
        write_csv(path, [*columns(table), "batch"], list(keep.values()))
        lines.append(load_line(path, table, len(keep)))
    st["flush_n"] = n
    st.save()
    with printed_path.open("a") as fh:
        fh.write("".join(line + "\n" for line in lines))
    with (a.out / FLUSHED).open("a") as fh:
        fh.write("".join(f + "\n" for f in pending))
    if auto:
        # A loader R can run itself: load each table now and confirm it.
        ok = []
        for line in lines:
            d = json.loads(line)
            if load_one(auto, pathlib.Path(d["dir"]) / d["filename"]) is not None:
                ok.append(d["table"])
        if ok:
            with loaded_path.open("a") as fh:
                fh.write("".join(t + "\n" for t in ok))
        print(f"# flush {n}: {len(pending)} batch(es) in {len(lines)} table(s); {len(ok)} loaded", file=sys.stderr)
        return 0 if len(ok) == len(lines) else 1
    for line in lines:
        print(line, flush=True)
    print(f"# flush {n}: {len(pending)} batch(es) in {len(lines)} table(s) to load", file=sys.stderr)
    return 0


def cmd_parquet(a) -> int:
    """Each CSV as Parquet, for a keyed load: one JSON line per file, with
    the keyed table, its key and the digests a load asks for."""
    for f in a.files:
        keyed = keyed_table(f.name)
        if not keyed:
            raise Refused(f"{f.name} is not a batch record.py wrote.", "name the CSVs R printed")
        pq = to_parquet(f)
        sha, md5 = digests(pq)
        print(json.dumps({"keyed_table": keyed[0], "load_key": keyed[1].split(","), "dir": str(pq.parent),
                          "filename": pq.name, "size_bytes": pq.stat().st_size, "sha256": sha,
                          "content_md5": md5, "batch": f.stem}), flush=True)
    return 0


# ---------------------------------------------------------------- storage
# Where the rows go is eval.toml's [storage], set once per set. `kind` is one of:
#
#   local    files, no host needed: each batch is copied to <dir>/<table>/ as
#            <order>__<batch>.csv, and <target>-opt's model reads every file
#            of a table with one glob (history_model.py --local <dir>). <dir>
#            is [storage] dir, else <[truth] package_dir>/rows: inside the
#            -opt package, so the server that serves it may read the files.
#   command  a loader your host gives you, run by the shell. `append` loads a
#            batch into its keyed table, `create` loads it as a table of its
#            own; either may be left out. Placeholders, each shell-quoted:
#              append: {database} {table} {key} {csv} {parquet}
#              create: {database} {name} {csv}
#            {table} is the keyed table (opt.<table>), {key} its key columns,
#            comma-separated, {name} the batch's table name. {parquet} makes
#            R write the batch as Parquet first. Exit 0 means loaded.
#   manual   R prints each file to load; your host loads it with its own
#            tool, and `R flush --loaded <table> ...` confirms it.
#
# With no [storage], R push and R flush refuse: the conductor asks the person
# which they want and writes it into eval.toml (workflows/concepts.md).

STORAGE_KINDS = ("local", "command", "manual")
LOCAL_ORDER = re.compile(r"^(\d{16})__")


def storage(a) -> dict:
    """The set's [storage], checked. Refused when it is missing or invalid."""
    try:
        import config
        cfg = config.load(a.set_dir)
    except SystemExit as exc:
        raise Refused(f"the set's eval.toml cannot be read ({exc}).", "fix it, then load")
    st = dict(cfg.data.get("storage") or {}) if cfg.path else {}
    if not st:
        raise Refused(f"{cfg.file_hint if cfg.path else a.set_dir / 'eval.toml'} has no [storage]: R does not "
                      f"know where the rows go.",
                      "ask the person which they want, then write it into eval.toml: "
                      "[storage] kind = \"local\" (files beside <target>-opt, no host needed), or "
                      "kind = \"command\" with the append/create commands their host gives them")
    kind = st.get("kind")
    if kind not in STORAGE_KINDS:
        raise Refused(f"[storage] kind is {kind!r}.", "kind = \"local\", \"command\" or \"manual\"")
    if kind == "local":
        d = cfg.get("storage", "dir")
        if not d:
            pkg = cfg.get("truth", "package_dir")
            if not pkg:
                raise Refused("[storage] kind = \"local\" names no dir, and [truth] has no package_dir.",
                              "set [storage] dir, or [truth] package_dir (the <target>-opt package)")
            d = pathlib.Path(pkg) / "rows"
        st["dir"] = pathlib.Path(d)
    if kind == "command":
        if not (st.get("append") or st.get("create")):
            raise Refused("[storage] kind = \"command\" names neither append nor create.",
                          "append = \"<loader> {database} {table} {parquet} --key {key}\", "
                          "create = \"<loader> {database} {name} {csv}\"")
        if getattr(a, "database", None):
            st["database"] = a.database
        if not st.get("database"):
            raise Refused("[storage] kind = \"command\" names no database.", "database = \"<name>\"")
    return st


def init_local_store(store: pathlib.Path) -> None:
    """A folder per table, each with a header-only file sorted first, so the
    model's glob for a table always matches a file, and a table with no rows
    yet reads as empty instead of failing."""
    for t in SCHEMA:
        d = store / t
        d.mkdir(parents=True, exist_ok=True)
        empty = d / f"{0:016d}__empty.csv"
        if not empty.is_file():
            write_csv(empty, columns(t), [])


def local_load(store: pathlib.Path, src: pathlib.Path) -> str:
    """Copy one batch into the local store, ordered after every file there:
    the model reads a later file's row over an earlier one's with the same
    key and revision. Returns the stored path, relative to the store."""
    import shutil
    import time
    stem = src.stem
    table, batch = stem[len(PREFIX):].split("__", 1)
    if table not in SCHEMA:
        raise OSError(f"{src.name} is not a batch of a table record.py declares")
    init_local_store(store)
    last = max([int(m[1]) for f in store.glob("*/*.csv") for m in [LOCAL_ORDER.match(f.name)] if m] or [0])
    order = max(last + 1, time.time_ns() // 1000)
    dst = store / table / f"{order:016d}__{batch}.csv"
    shutil.copyfile(src, dst)
    return f"{table}/{dst.name}"


def run_loader(template: str, **values: str) -> tuple[int, str]:
    """One [storage] command, its placeholders shell-quoted. Tests replace
    subprocess.run."""
    try:
        cmd = template.format(**{k: shlex.quote(v) for k, v in values.items()})
    except (KeyError, IndexError, ValueError) as e:
        raise Refused(f"[storage] command {template!r} uses a placeholder it may not ({e!r}).",
                      "use only " + ", ".join("{" + k + "}" for k in values)
                      + "; double a literal brace") from None
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def command_load(st: dict, src: pathlib.Path, per_batch: bool = False) -> str | None:
    """Load one batch with the host's commands: append to its keyed table when
    `append` is set, else (or when the append fails) `create` a table of its
    own. Returns the stored table's name, or None when nothing loaded it."""
    keyed = None if per_batch or not st.get("append") else keyed_table(src.name)
    db = str(st["database"])
    if keyed:
        try:
            pq = str(to_parquet(src)) if "{parquet}" in st["append"] else ""
            rc, out = run_loader(st["append"], database=db, table=keyed[0], key=keyed[1],
                                 csv=str(src), parquet=pq)
            if rc == 0:
                return keyed[0]
            print(f"{src.stem}: append to {keyed[0]} failed" + (", loading it as its own table"
                  if st.get("create") else "") + f"\n{out[-300:]}", file=sys.stderr)
        except OSError as exc:
            print(f"{src.stem}: {exc}", file=sys.stderr)
    if not st.get("create"):
        return None
    rc, out = run_loader(st["create"], database=db, name=src.stem, csv=str(src))
    # A create that says the table exists was loaded by an earlier push.
    if rc != 0 and "EXISTS" not in out.upper():
        print(f"{src.stem}: failed\n{out[-600:]}", file=sys.stderr)
        return None
    return src.stem


def load_one(st: dict, f: pathlib.Path, per_batch: bool = False) -> str | None:
    if st["kind"] == "local":
        return f"{st['dir']}/{local_load(st['dir'], f)}"
    return command_load(st, f, per_batch)


def cmd_push(a) -> int:
    """Load every CSV in --out not loaded before, with the set's [storage]
    loader, and mark it loaded. A command loader also keeps every loaded table
    name in <out>/tables.txt for history_model.py; local storage needs no
    listing, since the model reads each table's folder whole."""
    st = storage(a)
    if st["kind"] == "manual":
        raise Refused("[storage] kind = \"manual\": your host loads each file R printed.",
                      "load them with your host's tool; R flush --loaded <table> ... confirms them")
    done = a.out / ".loaded"
    loaded = [l.split("\t") for l in done.read_text().splitlines() if l.strip()] if done.is_file() else []
    seen = {r[0] for r in loaded}
    # A batch is loaded once, by name. One whose CSV changed after it was
    # loaded would never reach storage, so refuse before loading anything.
    shas = {r[0]: r[2] for r in loaded if len(r) > 2}
    stale = sorted(f.name for f in a.out.glob(f"{PREFIX}*.csv")
                   if f.name in shas and digests(f)[0] != shas[f.name])
    if stale:
        raise Refused(f"{len(stale)} batch(es) were loaded before and have changed since, so storage still "
                      f"holds the old rows: {', '.join(stale)}.",
                      "do not edit a batch file by hand: run the R verb that wrote it again, which writes "
                      "changed rows under a new batch name (<batch>_w2), then R push")
    failed = 0
    if st["kind"] == "local":
        init_local_store(st["dir"])
    for f in sorted(a.out.glob(f"{PREFIX}*.csv")):
        if f.name in seen:
            continue
        name = load_one(st, f, a.per_batch)
        if name is None:
            failed += 1
            continue
        print(f"{f.stem}: loaded into {name}")
        loaded.append([f.name, name])
        seen.add(f.name)
        with done.open("a") as m:
            m.write(f"{f.name}\t{name}\t{digests(f)[0]}\n")
    if st["kind"] == "local":
        print(f"# history_model.py reads it with --local {st['dir']}", file=sys.stderr)
    else:
        names = sorted({r[1] if len(r) > 1 else r[0][:-4] for r in loaded})
        (a.out / "tables.txt").write_text("".join(n + "\n" for n in names))
        print(f"# history_model.py reads it with --tables {a.out / 'tables.txt'} --database {st['database']}",
              file=sys.stderr)
    return 1 if failed else 0


# ---------------------------------------------------------------- main

def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="record.py", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True, metavar="VERB")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--out", type=pathlib.Path, default=pathlib.Path("/tmp/opt"))
    common.add_argument("--set", dest="set_dir", type=pathlib.Path, default=pathlib.Path("/tmp/set"))
    common.add_argument("--workdir", type=pathlib.Path, default=None,
                        help="where eval runs go; default: the set's eval.toml, else /tmp/eval-work")
    common.add_argument("--env-file", type=pathlib.Path, default=pathlib.Path("/tmp/eval-env.sh"))
    common.add_argument("--transcript", action="append", default=[],
                        help="a transcript the key audit reads (repeatable); default: $R_TRANSCRIPT, "
                             "else this Claude Code session's")
    P = lambda name, h: sub.add_parser(name, parents=[common], help=h)  # noqa: E731

    b = P("begin", "open a workflow run, a step in it, or resume one")
    b.add_argument("--task", choices=tuple(TASK_KIND))
    b.add_argument("--target")
    b.add_argument("--origin", choices=("local", "hosted"), default="local",
                   help="hosted: loads wait for R flush, once a turn (also with --resume)")
    b.add_argument("--base-version", default="")
    b.add_argument("--request", default="")
    b.add_argument("--agents-version", default="")
    b.add_argument("--new", action="store_true", help="always a new workflow run")
    b.set_defaults(database=None)
    b.add_argument("--resume", metavar="WORKFLOW")
    b.add_argument("--tables", type=pathlib.Path, help="with --resume: stored table names, one a line")
    b.add_argument("--rows", type=pathlib.Path, default=None,
                   help="with --resume: a folder of stored answer rows (record.py CSVs), for a check "
                        "whose run folders are gone")

    m = P("measure", "one quality run or one latency replay")
    m.add_argument("--select", choices=("all", "focus"), default=None,
                   help="quality: the questions this check answers. all (the default) is every question; focus "
                        "is the open candidate's targets plus a guard of baseline stable passes, and falls back "
                        "to all, with its reason stored, when it would be too thin. Run b answers run a's "
                        "questions; naming another selection for it is refused")
    m.add_argument("--slice", default=None, help="quality: one slice of the set (half-a, half-b)")
    m.add_argument("--quick", action="store_true", help="quality: one run, recorded as unverified")
    m.add_argument("--baseline-package", default=None, metavar="PACKAGE",
                   help="latency, with --confirm: replay this package on the same host first, as the "
                        "baseline the confirm is compared with (the untouched package beside a test one)")
    m.add_argument("--baseline-version", default=None, metavar="VERSION",
                   help="latency, with --confirm: the baseline is this version (of --baseline-package, "
                        "else of the target), replayed right before the confirm")
    m.add_argument("--candidate-package", default=None, metavar="PACKAGE",
                   help="latency, with --confirm: the candidate is published as this package (a test package "
                        "beside the untouched one); only the confirm replay runs it")
    m.add_argument("--candidate-version", default=None, metavar="VERSION",
                   help="latency, with --confirm: the candidate is this version, not made latest; only the "
                        "confirm replay runs it")
    m.add_argument("--confirm", default=None, metavar="CANDIDATE",
                   help="measure a published candidate: its number in this run, or its id")
    m.add_argument("--rerun", action="store_true",
                   help="quality: one rerun of the questions R decide asked for, on the model it names")
    m.add_argument("--workload", type=pathlib.Path, default=None,
                   help="latency: the queries to replay; default <set>/workload.jsonl")
    m.add_argument("extra", nargs=argparse.REMAINDER, help="-- then flags passed to eval.py")

    c = P("check", "quality: classify flips and test validity of run a and run b")
    c.add_argument("--skip-triage", action="store_true", help="when triage cannot run: unverified")
    c.add_argument("--abandon", action="store_true",
                   help="drop the open check (stored as INVALID, abandoned); the next R measure starts anew")

    cd = P("candidate", "open the next candidate")
    cd.add_argument("--targets", default="", help="quality: the qids it targets, comma-separated")
    cd.add_argument("--option", default="", help="latency: the simulated option it writes")
    cd.add_argument("--title", required=True)
    cd.add_argument("--what", default="")
    cd.add_argument("--max-tries", type=int, default=MAX_TRIES)
    cd.add_argument("--baseline-replay", default=None, metavar="LABEL",
                    help="latency: a baseline replay of the same model from an earlier workflow run "
                         "(refused only when the model content differs)")

    d = P("decide", "quality: keep or reject the open candidate, by eval.py accept")
    d.add_argument("--targets", default="", help="only when state was rebuilt and lost them")

    pr = P("predict", "latency: the open candidate's predicted effect")
    pr.add_argument("--metric", required=True, choices=METRICS)
    pr.add_argument("--before", required=True, type=float)
    pr.add_argument("--after", required=True, type=float)
    pr.add_argument("--basis", required=True, choices=BASES)
    pr.add_argument("--dry-run", default=None, choices=DRY_RUNS,
                    help="what the candidate's dry run said; not_checkable when it could not check the "
                         "tables here (storage_source_unsupported over a proxy), not_run when none ran")

    rj = P("reject", "reject the open candidate")
    rj.add_argument("--reason", required=True, choices=REJECT_REASONS)
    rj.add_argument("--note", default="", help="free text: kept in <out>/notes, never stored")

    p = P("pr", "the pull request of the kept or predicted candidate")
    p.add_argument("--url", required=True)
    p.add_argument("--number", type=int, default=None)

    cs = P("candidate-status", "a candidate was merged or published")
    cs.add_argument("--candidate", required=True)
    g = cs.add_mutually_exclusive_group(required=True)
    g.add_argument("--merged", action="store_true")
    g.add_argument("--published", action="store_true")
    cs.add_argument("--version", required=True)
    cs.add_argument("--target", default=None)

    e = P("end", "end the open step")
    e.add_argument("--status", choices=("done", "stopped", "skipped"), default="done")
    e.add_argument("--reason", default="",
                   help="why it stopped or was skipped, as a code: " + ", ".join(STEP_REASON_LABEL)
                        + ", another lowercase_code, or 'exit N'")

    x = P("exec", "a step around a command")
    x.add_argument("cmd", nargs=argparse.REMAINDER)

    sl = P("sample-logs", "pick questions from the logs, or derive their goldens")
    sl.add_argument("action", choices=("pick", "keys"))
    sl.add_argument("--rows", type=pathlib.Path)
    sl.add_argument("--n", type=int, default=20)
    sl.add_argument("--since", default=None)
    sl.add_argument("--until", default=None)
    sl.add_argument("--logs", type=pathlib.Path, default=pathlib.Path("/tmp/logs"))
    sl.add_argument("--minutes", type=float, default=7)
    sl.add_argument("--allow-no-identity", action="store_true",
                    help="pick: rows with no own_asks (a log query that could not name this run's identity)")
    sl.add_argument("--exclude-identity", action="store_true",
                    help="pick: leave out every ask of the run's identity, not only those made since this "
                         "workflow run started")

    sr = P("set-rows", "store a set directory as case, golden and set_meta rows")
    sr.add_argument("--from", dest="src", required=True, type=pathlib.Path)
    sr.add_argument("--target", default=None, help="default: set.json's targetPackage")
    sr.add_argument("--batch", default=None, help="the batch name; default <target>_seed")

    rv = P("review", "a person's decisions on the set: accept or reject a golden, retire or select a question")
    rv.add_argument("--accept", default=None, help="qids, comma-separated: goldens that need review, accepted")
    rv.add_argument("--reject", default=None, help="qids: goldens that need review, rejected (not scored)")
    rv.add_argument("--retire", default=None, help="qids: questions to stop measuring")
    rv.add_argument("--select", default=None, help="qids: retired questions to measure again")
    rv.add_argument("--reviewer", default=None, help="who decided")

    rp = P("repair", "what the repair agent settled for one question: a key, a rubric or a wording repaired, "
                     "or the question held for a person (the repair agent only)")
    rp.add_argument("--qid", required=True)
    rp.add_argument("--golden", default=None, type=pathlib.Path,
                    help="JSON: the new golden object (kind, value, rubric, canonicalQuery, ...), no question")
    rp.add_argument("--question", default=None, help="the question's new wording, when it read two fair ways")
    rp.add_argument("--hold", action="store_true",
                    help="it cannot be settled here: not scored until a person decides it")
    rp.add_argument("--retire", action="store_true", help="with --decide: retire a held question")
    rp.add_argument("--decide", action="store_true",
                    help="a person let an agent decide this held question; recorded as the agent's choice")
    rp.add_argument("--record", type=pathlib.Path, default=None,
                    help="JSON: the derivation record verify_goldens.py wrote; needed when the value or query changes")
    rp.add_argument("--reason", required=True, help="one paragraph: the doubt, what you found, what changed")

    jc = P("judge-check", "judge a sample of a quality run's answers again; once per set version")
    jc.add_argument("--run", default=None, help="the run's label; default the last quality run measured")
    jc.add_argument("--sample", type=int, default=10, help="how many answers to judge again")
    jc.add_argument("--repeat", type=int, default=3, help="how many times each")
    jc.add_argument("--again", action="store_true", help="even when this set version has a check")

    o = P("options", "the simulator's options")
    o.add_argument("--simulation", required=True, type=pathlib.Path)
    o.add_argument("--run", default="", help="the replay simulated; default the baseline replay")

    fl = P("flush", "print what to load since the last flush, merged into few tables (hosted: once a turn)")
    fl.set_defaults(database=None)
    fl.add_argument("--loaded", nargs="+", default=None, metavar="TABLE",
                    help="the tables a load confirmed (READY or DATABASE_TABLE_EXISTS); the rest print again")

    pq = P("parquet", "each CSV as Parquet, for an append to its keyed table")
    pq.add_argument("files", nargs="+", type=pathlib.Path)

    pu = P("push", "load every CSV not loaded yet, with the set's [storage] loader")
    pu.add_argument("--database", default=None, help="command storage: overrides [storage] database")
    pu.add_argument("--per-batch", action="store_true",
                    help="command storage: load each batch as its own table, never append")
    return ap


VERBS = {"begin": cmd_begin, "measure": cmd_measure, "check": cmd_check, "candidate": cmd_candidate,
         "decide": cmd_decide, "predict": cmd_predict, "reject": cmd_reject, "pr": cmd_pr,
         "candidate-status": cmd_candidate_status, "end": cmd_end, "exec": cmd_exec,
         "sample-logs": cmd_sample_logs, "options": cmd_options, "push": cmd_push,
         "set-rows": cmd_set_rows, "parquet": cmd_parquet, "review": cmd_review, "repair": cmd_repair,
         "flush": cmd_flush, "judge-check": cmd_judge_check}


def main(argv: list[str]) -> int:
    a = parser().parse_args(argv)
    return VERBS[a.command](a)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
