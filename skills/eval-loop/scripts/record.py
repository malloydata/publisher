#!/usr/bin/env python3
"""Record an optimize workflow run, one verb per step. Stdlib only, apart from
DuckDB, which writes and reads the stored record's Parquet (`duckdb`).

R = python3 record.py. State lives in <out>/state.json: you never type an id,
a step number, a role or a link. Each verb writes one small CSV per table
into <out> and prints one JSON line per CSV, to load into storage.

  R begin --task T --target X [--origin local|hosted] [--base-version V]
          [--request "..."] [--agents-version V] [--caveat "..."] [--new]
          [--skip-set-audit "<why>"] [--stale-set "<why>"]
                    open a workflow run and its step (or a new step in the
                    current run, when the last task leads into this one).
                    A new quality run audits the set first (set_audit.py)
                    and refuses on a gap, unless --skip-set-audit gives a
                    reason, which is stored. It also refuses a set behind
                    the newest stored keys (pull it again), unless
                    --stale-set gives a reason.
                    Every begin prints a golden-audit mark last: the audit
                    reads the transcript of the agent that got it back
  R caveat --text "..."
                    the open run's caveat, shown wherever the run or its
                    candidates appear: for example, that the flaw it fixes
                    was planted on purpose for a demo
  R begin --mark    a new mark for the open run, for the agent conducting it now
  R begin --take-over
                    quality: a fresh agent session goes on with a run that
                    stopped before its first candidate, and keeps its paid
                    checks. Refused unless the model served and the set's
                    goldens are what those checks measured (take_over)
  R begin --resume W --rows DIR | --print-queries
                    rebuild state from the run's stored rows (DIR holds them,
                    one file or folder per table); --print-queries names the
                    query that reads each table
  R measure [--select all|focus] [--slice S] [--quick] [--confirm C] [--workload FILE]
            [--rewritten QIDS] [--minutes 7] [-- EXTRA]
                    quality: one eval run (a check is two: run a, run b) of
                    the questions its selection names (default all; run b
                    answers run a's questions); latency: one cold replay.
                    Before run a of a baseline check, the scored goldens
                    with a value and no route on the served model get one:
                    an earlier version's is run again, and the golden agent
                    writes the rest in one paid call of at most --minutes
                    (default 7). Too little time left: exit 3, run it again
  R measure --rerun quality: one rerun of the questions R decide asked for,
                    on the model it names (the candidate, or its base)
  R measure --search
                    quality: the search check. No open candidate: of
                    the base, sending the searches its check's runs sent.
                    An open one: of the served edit, decided by the search
                    rule; dropped there, it gets no answer run. An open
                    answer candidate: the same searches on its edit, each
                    aimed question's status against its routes; it decides
                    nothing
  R check [--skip-triage]
                    quality, after run b: classify flips, test validity
  R judge-check [--run LABEL] [--sample N (default about $1 of answers)] [--repeat 2] [--again] [--max-cost-usd X]
                    judge a sample of a quality run's answers again and store
                    how often a sure verdict changed; once per set version.
                    It prints what it expects to spend (each judgement at
                    what the run's judge spent per answer) and stops judging
                    new answers at its cost cap (default that, with
                    measure_rules.cost_cap's margin) and then stores nothing
  R candidate --targets q1,q2 | --option O  --title "..." [--what "..."]
              [--edit-kind describe|structure|define|curate|index] [--attested-by "..." ...]
              [--target-ok QIDS] [--max-tries N] [--why "..."] [--skip-search "..."]
                    a gate it would refuse (no judge check, too many mixed
                    verdicts, past 3 candidates, a flagged target) opens with
                    --why, stored on the candidate row. While the search
                    phase is open a describe, index or curate edit is a
                    search candidate; --skip-search says why search cannot
                    see this one (it changes only a guide or a convention),
                    and it needs --why too. A define edit is an answer
                    candidate by its kind. R measure sends an edit that
                    changed the model's fields the searches already sent,
                    before its answer run is paid for
  R decide [--no-auto]
                    quality: the keep rule, by eval.py accept: kept, dropped
                    or undecided (with a reason; more_runs asks for reruns).
                    When R can serve each
                    model ($R_SERVE, or eval.toml's [model] repo) it
                    runs the reruns itself, inside the budget, and decides.
                    It names each golden the decision held for repair and
                    repairs none: the Golden step does (record.repair_held,
                    which eval.py optimize runs next)
  R show [--json]   the run as the conductor needs it: scores for each group,
                    each working question's verdicts, the failure clusters,
                    each candidate, and what the keep rule waits for. No
                    holdout answer and no golden: read this, never a run file
  R publish-recording [--package DIR] [--recording]
                    build the history app over this run's rows, in a
                    subprocess; refused while a step is open
  R unlock [--force]
                    clear this conductor's lock (R begin takes it, R end gives
                    it back); --force clears another's, when it is gone
  R predict --metric p95_ms|p50_ms|total_ms|usd_per_day --before X --after Y
            --basis exact|predicted|not_knowable          (latency)
  R reject --reason no_table_serves|worse_than_predicted|constraint|other [--note "..."]
  R redact --target T --qid Q | --run R [--rows DIR]
                    store the answers again with their text blank
  R target --add PKG --environment E [--loops quality,latency] | --remove PKG --environment E
                    the list of targets: which packages the loops optimize,
                    and which loops are on; a scheduled run that names no
                    target takes the one whose loop ran longest ago
  R void --step N --why "..." | --run RUN --why "..."
                    a step, or a measurement, that must not count: a `voided`
                    step row, or a measurement_void row; the old rows stay. A
                    voided rerun of the open candidate is run again, under a
                    new label. A run the open check or the open decision reads
                    is refused: R check --abandon drops the open check
  R override --run R --qid Q --outcome pass|fail --reviewer P --why "..."
                    a person's correction of one verdict; the judge's row stays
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
                    the repair agent only: a golden or rubric it fixed, scored at
                    once as `repaired` until a person reviews it; usually at
                    most 2 a workflow run (more with --why), and never the
                    question
  R check --abandon drop a half-measured or unfinished check; it is stored as
                    INVALID with the test `abandoned`
  R options --simulation DIR
  R flush [--loaded TABLE ...]
                    hosted: what was written since the last flush, once a
                    turn, each table's batches merged into one typed Parquet
                    file. With a local or command [storage] R stores them;
                    else it prints them, and a table printed before and not
                    confirmed --loaded prints again
  R parquet FILE.csv ...      each batch as typed Parquet, with its keyed table and key
  R push            store every CSV not stored yet, with the set's [storage]:
                    merged by key into the local store's Parquet files, or
                    loaded into the hosted keyed tables with the host's append

Every verb takes --out (/tmp/opt), --set (/tmp/set), --workdir (from the
set's eval.toml), --env-file (/tmp/eval-env.sh) and --transcript (what the golden
audit searches for the conductor's own, by the marks `begin` printed;
default $R_TRANSCRIPT, else this Claude Code session's transcript and its
sub-agents'). The audit is free and runs at `begin`, before every verb of a
quality run that can cost money (AUDIT_FIRST), at `show`, `candidate`,
`decide` and `end`. A hit voids the run: each of those verbs then gives one
refusal (void_refusal), and `show` says the one thing to do next.

Exit 0 done, 1 refused or failed, 3 when a command stopped for the turn and
continues next turn (the step stays open).

SCHEMA in this file is the only declaration of tables, columns, types, keys and
allowed values. The writers here and history_model.py both read it. A record
written by an older eval-loop is never read or converted: nothing of an older
record migrates (RECORD_SCHEMA_VERSION). Start a new record.

What is stored, and what is not:

- The eval set is stored: the tables `case`, `golden`, `review`, `case_ask`
  and `set_meta` hold each target's questions, their goldens with both
  derivation queries, a person's review of a golden, the asks each log sample
  found, and the set's own description. Only the history package's model
  reads them (Malloy is the only way in), and only modelers can read it. A row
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
  only the history package's model reads them. The history app shows goldens to
  the person; nothing R prints holds one. Each answer's transcript is
  stored too (`message`, message_rows.py), as private as the goldens.
  Nothing else an agent wrote is stored: no diagnosis prose or rejection
  note. Those stay in the run folder and <out>/notes/<candidate>.md.

Every measurement first checks what the model server serves (`served_guards`):
no package with models but the target, no stored table named in the target's
models, and, when the set's eval.toml has a [published] section, a baseline
or confirm run on a model equal to the published version. A quality
measurement then waits while the server builds the target's retrieval index
(`search_ready`, Pin's one readiness check): a reload starts it again.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import csv
import io
import datetime
import hashlib
import json
import math
import pathlib
import re
import os
import shlex
import shutil
import subprocess
import sys
import time
from typing import Callable

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__
# A golden's record_json holds its truth rows, uncapped: a long list key goes
# past csv's default 131,072 characters. Every reader of the record's CSVs
# (pull_set.py, and history_model.py through it) imports this module.
csv.field_size_limit(sys.maxsize)

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
from boxes import compare_rules, diagnose_rules, golden_rules, propose_rules, score_rules  # noqa: E402
from boxes import facts as fact_columns  # noqa: E402
from boxes import decide_rules  # noqa: E402  (the keep rules, their numbers and words)
from boxes import loop_rules, measure_rules  # noqa: E402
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
# Candidate events, (candidate, event) the golden. Its life, in the order a
# candidate moves through it: open, predicted (a latency prediction), then
# the release steps pr_opened, merged and published. Its outcome is one of
# Decide's three results (decide_rules.OUTCOMES) with the reason code in
# `reason` (decide_rules.REASONS): kept, dropped or undecided, written by R
# decide, a confirm check or replay, R reject, or the golden audit. A later
# outcome replaces an earlier one: written again, it goes out as a new batch
# (`write`, AGAIN), and the reader keeps the row written later (`at`).
# reopened: a dropped or undecided quality candidate opened again (`R
# candidate --reopen`) because the keep rule or a golden it was decided on
# changed since. Its status is read from the events after it, so it reads as
# open. A candidate's status (history_model.py CANDIDATE_STATUS) is its latest
# outcome, a release step past a kept outcome, or else its furthest life event.
OUTCOMES = decide_rules.OUTCOMES
# A change's events and where they leave it are Decide's (decide_rules.standing).
RELEASE_EVENTS = decide_rules.RELEASE_EVENTS
KEPT_STATES = decide_rules.KEPT_STATES  # a candidate whose edit the next one is built on
EVENTS = decide_rules.CANDIDATE_EVENTS
# Not steps of a candidate's life: R could not serve a model the run goes on from (serve_owed: the tree to
# serve, as candidate_id's side, and the tree the files held then; owe_model), and later served it
# (owed_served). A resume reads them back, so it owes what the state owed (resume_owed_serve). No status or
# timeline reads them.
SERVE_EVENTS = decide_rules.SERVE_EVENTS
EVENT_CODE = {"open": "op", "predicted": "pd", "kept": "kp", "dropped": "dp", "undecided": "ud",
              "pr_opened": "pr", "merged": "mg", "published": "pb", "reopened": "ro",
              "serve_owed": "ow", "owed_served": "os"}
STATUS_LABEL = {"done": "done", "stopped": "stopped", "skipped": "skipped", "running": "running",
                # A command that failed and then passed when it was run again
                # (history_model.py decides it; R never stores it).
                "retried": "failed once, then passed when it was run again",
                "lost": "no end recorded", "open": "open", "reopened": "reopened",
                "predicted": "proposed, with its prediction", "pr_opened": "PR open", "merged": "merged",
                "published": "published",
                # Decide's three results, in its words (decide_rules.OUTCOME_WORDS).
                **decide_rules.OUTCOME_WORDS}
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
                     "needs_person": "incomplete: a question needs a person",
                     # What the audit can know: a call named the place (paid run 9, item 10: the app said
                     # an agent read a golden when a command had only named the sealed folder). What it found
                     # in a run is on the step's own row (`why`).
                     "golden_read": "the golden audit found a call that names a place a held-out golden is kept",
                     "golden_audit_skipped": "no transcript to audit, so nobody checked the held-out goldens"}
STEP_REASON = re.compile(r"exit \d+|[a-z][a-z0-9_]{1,39}")
# The reasons that end a run normally, never a stop, are the run's (loop_rules.step_end).
NORMAL_END_REASONS = loop_rules.NORMAL_END_REASONS
# The reasons `R reject` takes (decide_rules.REASONS, each a drop).
REJECT_REASONS = ("no_table_serves", "worse_than_predicted", "serving_rule", "constraint", "trade", "other")
FLIP_LABEL = {"model_ambiguous": "the model allows two readings", "question_or_rubric": "the question or rubric is open",
              "golden_wrong": "the golden is wrong", "run_failed": "a run failed",
              "answerer_slip": "the answerer ignored what the model says"}
TEST_LABEL = {"unscored": "too many answers had no verdict", "doubted_goldens": "the judge doubted too many goldens",
              "run_failed": "a flip came from a failed run", "unclassified_flips": "its flips were not classified",
              "quick": "it is one measurement, not two", "triage_skipped": "its flips were not classified (skipped)",
              "abandoned": "it was abandoned",
              "voided": "an answer had no verdict because its run failed, ran out of turns or was contaminated"}
# A check's result (boxes/values.Check); R prints and keeps VALID and INVALID.
CHECK_RESULTS = ("valid", "invalid", "unverified")
# The tests a voided answer can fail, and so the only ones `R check
# --recover` answers again for (reference/measurement.md, "Voided answers").
RECOVERABLE_TESTS = ("unscored", "run_failed", "voided")
# Validity of a check (concepts.md): the one place these numbers live. A
# check is INVALID only for the harness's faults; the flip share is reported
# with its range and never gated, because flips are often the model's gaps.
from boxes.score_rules import JUDGE_MIXED_MAX, MAX_DOUBTED  # noqa: E402
# Candidates in one workflow run before R candidate asks for --why: a loop
# limit, the loop's (boxes/loop_rules.py).
from boxes.loop_rules import MAX_CANDIDATES as MAX_TRIES  # noqa: E402
# The gates the conductor may go past with a written reason (`--why`), which
# is stored on the row: R candidate's, on the candidate row; R repair's, in
# the repair note of the golden it writes. Each is advice, not an honesty guard.
CANDIDATE_GATES = ("no_judge_check", "judge_mixed", "max_tries", "doubted_target", "mixed_target",
                   # Propose's checks a reason may go past (boxes/propose_rules.check_candidate).
                   "not_actionable", "leaked_golden", "repeated_edit",
                   # A candidate search cannot test while search findings are open (loop_rules.PHASES).
                   "search_first",
                   # R measure's answer check of the kept edits while search findings are open: stored
                   # on the row of the candidate it confirms.
                   "search_open",
                   # A target an earlier kept edit aimed at, which the base now passes every try.
                   "right_target",
                   # The checks an edit's kind adds that a reason may pass (propose_rules.edit_refusals),
                   # and a define edit that names no attested source: flagged, with the reason.
                   "define_outside_model", "curate_workload", "curate_reports", "curate_apps",
                   propose_rules.UNATTESTED_GATE,
                   # An edit whose new route the searches already sent do not reach (propose_rules.unreached).
                   propose_rules.SEARCH_REACH_GATE)
GATE_WORDS = {"no_judge_check": "no judge check of this set version",
              "judge_mixed": f"more than {JUDGE_MIXED_MAX:.0%} of answers got mixed verdicts in the judge check",
              "max_tries": f"more than {MAX_TRIES} candidates that cost an answer check in one workflow run",
              "doubted_target": "a target whose golden the judge doubted in the baseline check",
              "mixed_target": "a target the judge check gave mixed verdicts",
              "right_target": "a target an earlier kept edit aimed at, which the base now gets right on every try",
              "not_actionable": "a target in no open finding owned by the model or a package skill",
              "leaked_golden": "an edit that states a working question's answer",
              "repeated_edit": "an edit that repeats one already dropped",
              "search_first": "an edit search cannot test, before the search phase ended",
              "define_outside_model": "a define edit that changes no model file",
              propose_rules.UNATTESTED_GATE: "a define edit that names no attested source, flagged for a person",
              "curate_workload": "a curate edit not shown to leave the queries people ran working",
              "curate_reports": "a curate edit not shown to leave every report of the package loading its tiles",
              "curate_apps": "a curate edit not shown to leave what the package's data app queries queryable",
              propose_rules.SEARCH_REACH_GATE: "an edit whose new route the searches already sent do not reach",
              "search_open": "the answer check of the kept edits, while a question the first search did not find was open",
              "max_repairs": f"more than {golden_rules.MAX_REPAIRS_PER_RUN} repairs in one workflow run",
              "repeat_repair": "a second repair of the same question in one workflow run",
              "unkept_model": "a base replay of a model other than the one this run keeps"}
# Reruns (concepts.md, "The keep rule"): each round reruns the asked
# questions at most RERUNS times on each model it names, and a candidate gets
# at most MAX_RERUN_ROUNDS rounds before it is decided on what is there.
# Decide's numbers (boxes/decide_rules.py), as improve mode reads them.
from boxes.decide_rules import MAX_RERUN_ROUNDS, RERUNS  # noqa: E402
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
                  # The stored code says "stable pass"; it means passed both runs of
                  # the check, not compare_rules.stable_pass (three tries or more).
                  "no_holdout_stable_pass": "no holdout question passed both runs of the baseline check",
                  "no_holdout": "No holdout: this set has one group, so every question is answered",
                  "base_kept_on_all": "the candidate it builds on was measured on every question"}
# The 95% Wilson score interval around a pass rate (concepts.md, "How sure a
# pass rate is").
WILSON_Z = score_rules.WILSON_Z
ROLES = ("baseline", "candidate", "confirm")
# What a latency prediction is stated in. The default goal is per-query
# latency, so `p95_ms` (or `p50_ms`); the others are for a cost goal.
METRICS = ("p95_ms", "p50_ms", "total_ms", "usd_per_day")
BASES = ("exact", "predicted", "not_knowable")
# What the candidate's dry run (simulate --candidate) said: its tables serve
# or its extracts are planned; no table would serve; it could not be checked
# here (every extract's origin was unreachable from this server, over a
# publisher proxy most often; before extracts, every storage= table refused
# as storage_source_unsupported); the package would not load (load_fails:
# kept only when the one finding is that this server has no managed DuckLake
# destination); or no dry run ran.
DRY_RUNS = ("serves", "no_table_serves", "not_checkable", "load_fails", "not_run")

V = None  # any value
BUILD_FROM = ("replay", "production", "forecast")
# Where a domain_result row came from: a simulation's forecast, or a replay
# of the built option.
DOMAIN_FROM = ("forecast", "replay")
SIZE_METHODS = ("replay_count", "simulate_count", "eval_toml")
ALL_ROWS = "all"  # source_size.grain of a count of every row
BUILD_STATUSES = ("built", "failed", "building", "unknown")
# A table's serve verdict (publisher_rest.serve_verdicts).
SERVING_STATES = ("serves", "awaiting_build", "live")
# A model_edit row: a candidate's own edit, or a change the run did not
# make and a reader must know about (a flaw planted for a demo).
EDIT_KINDS = ("candidate", "planted")
# The most bytes of a change's diff stored: a longer one is cut at a line.
DIFF_CAP = 200_000
from set_store import CASE_STATES, GOLDEN_STATUSES, REVIEW_DECISIONS  # noqa: E402
import costmodel  # noqa: E402
import rules  # noqa: E402
import search_rows  # noqa: E402
import message_rows  # noqa: E402
import host_build_rows  # noqa: E402
import domains  # noqa: E402
# The tables that hold the eval set rather than a run's results.
SET_TABLES = ("case", "golden", "review", "case_ask", "set_meta")
# What one answer's verdict means: score_rules.answer_outcome.
from boxes.score_rules import ANSWER_OUTCOMES, ROUTE_CHECKS, TRY_OUTCOMES, WRONG_TAGS, answer_outcome  # noqa: E402
# The boxes' instruments (reference/boxes.md).
BOX_INSTRUMENTS = ("search", "answer", "simulation", "replay")
# The base a latency confirm was compared with: the untouched package
# replayed beside it (`beside`), a replay of the same workflow run
# (`same_run`, the run's baseline), or a baseline of another run.
BASE_KINDS = decide_rules.BASE_KINDS
# What the keep rule decided (Decide's three results; the reason code beside
# it in `reason`), and the part each question played: a target, unstable
# (the base passed it only sometimes, so the score set it aside:
# compare_rules.counted), a regression, held for repair, set aside (its
# question or key changed), or read only to look for regressions.
DECISION_RESULTS = decide_rules.OUTCOMES
DECISION_ROLES = ("target", "unstable", "regression", "held", "set_aside", "other")
# What a question did in a decision's score: passed a larger share of its
# tries with the candidate, a smaller one, the same, or was not in it.
DECISION_MOVES = ("gained", "lost", "same", "")
# The triggers that make R decide ask the conductor for an explanation
# before it keeps an edit: accept.py's, and the flip R decide finds.
EXPLAIN_TRIGGERS = ("movement", "easy_lost", "critical_lost", "flip", "easy_neither")
# The kinds of gap a diagnosis names: eval-diagnose's codes, read once from
# its SKILL.md tables by Diagnose's rules, with the renamed old codes a run
# recorded before the rename still holds, and OTHER for a code no list knows.
ISSUE_CODES = diagnose_rules.STORED_CODES
# A finding's statuses (ledger.ISSUE_STATUSES, its issue_status events).
from ledger import ISSUE_STATUSES as _ISSUE_STATUSES  # noqa: E402
ISSUE_STATUSES = tuple(sorted(_ISSUE_STATUSES))


# What a `spend` row is for (spend).
SPEND_KINDS = ("judge_check", "golden_routes", "agent_call", "search_probe", "derived_goldens")
# Which total of the state each kind of spend is added to (spend, restore_spend): spend_by_step reads them.
SPEND_KEY = {"agent_call": "agent_usd", "search_probe": "probe_usd", "derived_goldens": "derived_usd"}


def spend_key(what: str, cid: str | None) -> str:
    """The total a spend is added to (SPEND_KEY). The golden agent's routes for no candidate (the questions
    sampled from the logs) have their own, or they would read as the judge check's."""
    return "routes_usd" if what == "golden_routes" and not cid else SPEND_KEY.get(what, "extra_usd")

# table -> (key columns, [(column, type, allowed values or None)])
SCHEMA: dict[str, tuple[tuple[str, ...], list[tuple[str, str, tuple[str, ...] | None]]]] = {
    "workflow": (("workflow_run_id",), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        # The set audit `R begin` runs before a quality run (set_audit.py, reference/sizing-a-set.md), on the
        # run's own row: when (`set_audit_at`), the tier and group sizes, whether it found gaps, the gaps with
        # their fixes, and the reason when a person ran anyway. The JSON columns carry each check's status, the
        # questions per pattern and group, and each held-out question's patterns that have no working question.
        # Also the search mode the model server is set up for, and the previous run's, so a change of mode is
        # seen. Empty on a run that audited nothing.
        ("set_audit_at", "timestamp", V),
        ("questions", "integer", V), ("dev", "integer", V), ("holdout", "integer", V), ("test", "integer", V),
        ("tier", "varchar", ("regression", "growing", "reliability", "")), ("ok", "boolean", V),
        ("skip_reason", "varchar", V), ("label", "varchar", V), ("gaps_json", "varchar", V),
        ("checks_json", "varchar", V), ("patterns_json", "varchar", V), ("no_working_json", "varchar", V),
        ("retrieval_configured", "varchar", V), ("retrieval_previous", "varchar", V),
        # The set's `[performance]` price card as the run priced its options with it (`R options`), on the
        # run's own row: when (`price_card_at`) and costmodel.PRICE_CARD's columns. Readers take each target's
        # newest card; the history package's cost.malloy prices from it. `R options` writes the whole row back
        # (write_workflow_row), so no other column of it is blanked.
        ("price_card_at", "timestamp", V), *costmodel.PRICE_CARD,
        ("origin", "varchar", ("local", "hosted")), ("started_at", "timestamp", V),
        ("base_version", "varchar", V), ("request", "varchar", V), ("agents_version", "varchar", V),
        # The commit of the skills this run's scripts and agents read, and
        # whether the skills differed from it: what reproduces the run.
        ("harness_commit", "varchar", V), ("harness_dirty", "boolean", V),
        # A caveat from whoever ran it, shown wherever the run or its
        # candidates appear (`R begin --caveat`, `R caveat`): for example, that
        # the flaw the run fixes was planted on purpose for a demo.
        ("caveat", "varchar", V),
        # Who signs a change to a golden off, as the set's eval.toml said when
        # the run began (golden_rules.signoff). Written once, at R begin; R
        # caveat copies it. A resume reads it back, so a setting changed since
        # is still refused (signoff_guard). Empty on a row written before it
        # was stored: the run is then read as the strictest, a person signs.
        ("signoff_by", "varchar", (*golden_rules.SIGNERS, "")), ("signoff_turned_on_by", "varchar", V),
        # How the model server searched when the run pinned it (measure_rules.pinned_mode): how it ranks,
        # with `+model` when its chat model picks the fields. Pinned at R begin when the server answers,
        # else by the run's first measurement (pin_search_mode). A measurement on a server in another mode
        # is refused before it starts (search_mode_guard), and a resume reads the pin back.
        ("search_mode", "varchar", V),
        # The model's files when an improve-latency run began, as a git tree
        # (snapshot_tree): the model the run keeps until a candidate is kept
        # (kept_tree). Empty with no model repository, and on another task.
        ("start_tree", "varchar", V),
        # What the whole run may spend (`R begin --budget-usd`): every step
        # that spends is refused once it would pass it (budget_refusal). And
        # who conducts when it is not an agent session: `optimize` for
        # `eval.py optimize`, whose conductor calls are the transcripts the
        # golden audit reads. Both empty when not set. A resume reads them.
        ("budget_usd", "double", V), ("conductor", "varchar", ("optimize", "")),
        # What a quality run works for (loop_rules.RUN_OBJECTIVES), set once at R begin. A resume reads it back.
        # Empty on another kind of run, and on a row written before it was stored: loop_rules.DEFAULT_OBJECTIVE.
        ("objective", "varchar", (*loop_rules.RUN_OBJECTIVES, "")),
        # The record shape the loop that began the run wrote (RECORD_SCHEMA_VERSION): a run an older loop began
        # stores rows this loop never reads, so a resume refuses it.
        ("record_shape", "integer", V)]),
    "step": (("workflow_run_id", "seq", "event"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("seq", "integer", V),
        ("task", "varchar", tuple(TASK_KIND)), ("kind", "varchar", KINDS),
        # `voided` (`R void --step`): the step must not count, and `why` says
        # why. Its own row, so the started and ended rows stay as written.
        ("event", "varchar", ("started", "ended", "voided")), ("at", "timestamp", V),
        ("status", "varchar", ("done", "stopped", "skipped", "")), ("reason", "varchar", V),
        ("run_id", "varchar", V),
        # A command's step (R exec, R measure, ...) inside a workflow step, which
        # `R begin` opens. The app reads an open command followed by any later
        # step as done, and an open workflow step only once another task began.
        ("command", "boolean", V),
        # What the step did, in plain words R writes ("Baseline, run a of
        # check 1"). Never a command line or its output.
        ("label", "varchar", V),
        ("why", "varchar", V)]),
    "measurement": (("run_id",), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("seq", "integer", V), ("kind", "varchar", ("quality", "latency")),
        ("role", "varchar", (*ROLES, "")), ("candidate_id", "varchar", V), ("check_n", "integer", V),
        ("side", "varchar", ("a", "b", "")), ("slice", "varchar", V),
        ("base_version", "varchar", V), ("draft", "boolean", V), ("content_hash", "varchar", V),
        # What it measured: a quality run's set (set_version.set_sha,
        # ledger.dataset_sha) or a latency replay's workload file, hashed.
        ("set_sha", "varchar", V), ("workload_sha", "varchar", V), ("retrieval_mode", "varchar", V),
        ("started_at", "timestamp", V), ("status", "varchar", V),
        # The workload file a latency replay ran (R measure --workload, else
        # the set's own), as R was given it: a confirm after a resume replays
        # the workload its base replayed. A path on the machine that measured.
        ("workload_path", "varchar", V),
        # Which questions it answered (SELECTIONS; empty on an old row: all),
        # and how they were chosen, as JSON: the selection asked for
        # (`requested`), why it fell back (`reason`, FALLBACK_LABEL), the
        # seed, and how many questions it named (`members`).
        ("selection", "varchar", (*SELECTIONS, "")), ("selection_params", "varchar", V),
        # The three the history app reads, as columns: what was asked for, why
        # it fell back (FALLBACK_LABEL), and how many questions it named.
        ("selection_requested", "varchar", (*SELECTIONS, "")), ("selection_reason", "varchar", V),
        ("selection_members", "integer", V),
        # The round of a rerun of a candidate's chosen questions; empty for a
        # run of the whole set.
        ("rerun", "integer", V),
        # How it was run. What it cost is the sum of its answers' cost_usd.
        ("answerer_model", "varchar", V), ("judge_model", "varchar", V), ("max_turns", "integer", V),
        ("ended_at", "timestamp", V),
        # The package it ran against, as the run recorded it: a confirm
        # replay of a test package and its baseline name different ones.
        ("package", "varchar", V),
        # Where it ran: the Publisher's host and environment, and whether the
        # version it measured was published (a local package served from its
        # folder is not). Empty on a row written before these were recorded.
        ("host", "varchar", V), ("environment", "varchar", V), ("published", "boolean", V),
        # A full measurement (`full_measurement`): it ran to the end, is no
        # rerun, and answered every question (selection `all`; a latency
        # replay has no selection). Readers take "the model's number" only
        # from these. Empty on a row written before it was stored.
        ("full", "boolean", V),
        # The model it measured: run.json's `modelSha`, the hash of the model
        # files run_baseline.py pinned. Not `content_hash`, which is a
        # version's hash of every file when one was served, else packageSha.
        # Empty on a latency replay, whose run.json carries no modelSha.
        ("model_sha", "varchar", V),
        # The thresholds a latency replay compared with: a change under
        # `latency_band` (a fraction) or under `min_delta_ms` is noise. From
        # its summary.json `compare`; empty when it compared nothing.
        ("latency_band", "double", V), ("min_delta_ms", "double", V),
        # Written by the boxes (boxes/, reference/boxes.md): the instrument
        # that made it, and the ids of the Subject and Workload it measured.
        # Empty on a row R writes.
        ("instrument", "varchar", (*BOX_INSTRUMENTS, "")), ("subject_id", "varchar", V),
        ("workload_id", "varchar", V),
        # How a box Measurement was run (its settings, as JSON). Empty on a row R writes.
        ("settings_json", "varchar", V),
        # The unfinished box Measurement this one finishes (boxes/finish.py).
        ("finishes", "varchar", V),
        # The Measurement's id (boxes/values.py). `run_id` is the name the
        # workflow gives the run (its folder's label), which check_run,
        # candidate_run, step and the app name it by; a measurement box.py
        # makes alone has the id as its name too.
        ("measurement_id", "varchar", V)]),
    # A measurement that must not count (`R void --run`): who voided it, when
    # and why. The measurement's own rows stay as written; readers leave a
    # voided run out of every number.
    "measurement_void": (("run_id",), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("at", "timestamp", V), ("by", "varchar", V), ("why", "varchar", V)]),
    # A run judged or answered again as a copy (R repair, R candidate
    # --reopen): the run it replaces, the copy every comparison reads from
    # then on, why it was made (COPY_WHY) and for which questions. The copy
    # is a run folder, never a stored measurement, so only this row says it
    # exists: a resume reads it back (st["rejudged"]), and a decision whose
    # copy is not on this machine refuses instead of reading the run as it
    # was first judged.
    "run_copy": (("workflow_run_id", "run_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("copy_run_id", "varchar", V), ("why", "varchar", ("cleared", "rejudged", "reopened", "reanswered")),
        ("qids", "varchar", V), ("at", "timestamp", V)]),
    # What a run paid for that no run folder holds (spend): the judge check,
    # the golden agent's routes on an edit, and each agent call of `eval.py
    # optimize`. One row a payment, written when it is charged. A resume
    # adds them up again, so the run's spend and its budget do not undercount.
    "spend": (("workflow_run_id", "n"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("n", "integer", V),
        ("what", "varchar", SPEND_KINDS), ("candidate_id", "varchar", V), ("usd", "double", V),
        # How much of `usd` is an estimate: a call that was cut off reports no cost, and may have been billed.
        ("estimated_usd", "double", V), ("at", "timestamp", V)]),
    # A person's correction of one answer's verdict (`R override`). The
    # judge's answer row stays as it was; the history reads this outcome
    # over it, with `scorer` read as `person`.
    "answer_override": (("run_id", "qid", "attempt"), [
        ("run_id", "varchar", V), ("qid", "varchar", V), ("attempt", "integer", V),
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("at", "timestamp", V),
        ("outcome", "varchar", ANSWER_OUTCOMES), ("reviewer", "varchar", V), ("reason", "varchar", V),
        # The answer's search group with the person's outcome
        # (score_rules.answer_search_group), read over the verdict's.
        ("search_group", "varchar", V),
        # The try's outcome as the person decided it (score_rules.TRY_OUTCOMES, by
        # name) and, for a wrong one, how (score_rules.WRONG_TAGS): read over the verdict's.
        ("try_outcome", "varchar", (*(o["name"] for o in score_rules.TRY_OUTCOMES.values()), "")),
        ("wrong_tag", "varchar", (*score_rules.WRONG_TAGS, ""))]),
    # One sample of a run's answers judged again (check_judge.py --from-run),
    # once per set version and judge: how often a verdict the judge was sure of came out
    # differently, which says whether its confidence can be trusted.
    "judge_check": (("workflow_run_id", "run_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("set_sha", "varchar", V), ("at", "timestamp", V), ("judge_model", "varchar", V),
        # The judge the check judged with (judge_version_of): a later run of the
        # same set version and judge reuses the check.
        ("judge_version", "varchar", V),
        ("repeat", "integer", V), ("sampled", "integer", V), ("sure", "integer", V),
        ("sure_changed", "integer", V), ("changed", "integer", V), ("unstable", "integer", V)]),
    # What each answer searched for and got back (search_rows.py has the
    # rules). One row per MCP call the answerer made, in order.
    "tool_call": (("run_id", "qid", "attempt", "seq"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("attempt", "integer", V), ("seq", "integer", V),
        ("tool", "varchar", V), ("mode", "varchar", search_rows.MODES), ("arguments", "varchar", V),
        ("error", "varchar", V), ("retrieval_mode", "varchar", V), ("entities_returned", "integer", V),
        # A get_context response that was not recorded: what it returned is unknown.
        ("unmeasured", "boolean", V),
        # The scope a get_context call was sent under, as columns: the one source it named ("" when it
        # searched the package) and the model file it named.
        ("scope_source", "varchar", V), ("scope_model_path", "varchar", V)]),
    # One row per search target of a get_context call, kept when it got nothing.
    "search_target": (("run_id", "qid", "attempt", "seq", "target_index"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("attempt", "integer", V), ("seq", "integer", V),
        ("target_index", "integer", V), ("target_type", "varchar", V), ("search_text", "varchar", V),
        ("example_values", "varchar", V), ("entities_returned", "integer", V),
        ("required_returned", "integer", V), ("attribution", "varchar", ("server", "kind", ""))]),
    # One row per entity a call returned, under the target it was returned
    # for (target 0: matched no target). Ranks are positions, never scores.
    "search_hit": (("run_id", "qid", "attempt", "seq", "target_index", "entity_id"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("attempt", "integer", V), ("seq", "integer", V),
        ("target_index", "integer", V), ("entity_id", "varchar", V), ("entity_kind", "varchar", V),
        ("source", "varchar", V), ("source_rank", "integer", V), ("entity_rank_in_target", "integer", V),
        ("position", "integer", V), ("is_required", "boolean", V), ("relevance", "double", V),
        # Whether it was returned for a target: false for target 0, the
        # entities that matched none. Null on a row written before it was.
        ("matched", "boolean", V)]),
    # The builds a hosted package ran, from the replay folder's host_builds.json
    # (host_build_rows.py): one row per build run, and one per source or index
    # it named. `overlaps_replay`: it ran while the replay did.
    "host_build": (("run_id", "build_id"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("build_id", "varchar", V), ("build_number", "integer", V), ("trigger", "varchar", V),
        ("status", "varchar", V), ("version", "varchar", V), ("started_at", "timestamp", V),
        ("ended_at", "timestamp", V), ("build_ms", "double", V), ("overlaps_replay", "boolean", V),
        ("partial_failure", "boolean", V), ("error", "varchar", V), ("has_plan", "boolean", V),
        ("sources_built", "integer", V), ("sources_reused", "integer", V), ("sources_failed", "integer", V),
        ("sources_refused", "integer", V), ("indexes_built", "integer", V), ("indexes_reused", "integer", V),
        ("indexes_failed", "integer", V), ("indexes_skipped", "integer", V)]),
    "host_build_unit": (("run_id", "build_id", "unit_kind", "name"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("build_id", "varchar", V), ("unit_kind", "varchar", host_build_rows.UNIT_KINDS),
        ("name", "varchar", V), ("outcome", "varchar", host_build_rows.OUTCOMES),
        ("reason", "varchar", V), ("message", "varchar", V)]),
    # Each answer's transcript, as the answerer saw it (message_rows.py): one
    # row per block, cut into pieces of message_rows.CHUNK characters.
    "message": (("run_id", "qid", "attempt", "seq", "part"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("attempt", "integer", V), ("seq", "integer", V), ("part", "integer", V),
        ("parts", "integer", V), ("role", "varchar", V), ("kind", "varchar", message_rows.KINDS),
        ("tool", "varchar", V), ("tool_use_id", "varchar", V), ("is_error", "boolean", V), ("text", "varchar", V)]),
    # A Finding of the diagnose agent (the run's findings.jsonl), stored in `finding` (a kind of it), one row an
    # issue; the questions it names are its `finding_item` rows. `finding_id` is `<run_id>:<the diagnosis's own
    # issue id>` (stored_issue_id): a script names its issue the same in every run. `issue_key` names the same
    # gap from run to run (diagnose_rules.finding_key: target, cause, subject). `subject` is what it is about (a
    # field, a term or a source), `kind` quality or performance, and `status` its latest issue_status.
    "issue": (("finding_id",), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("finding_id", "varchar", V), ("code", "varchar", ISSUE_CODES),
        ("owner", "varchar", (*diagnose_rules.OWNERS, "")), ("component", "varchar", V),
        ("issue_key", "varchar", V), ("subject", "varchar", V), ("kind", "varchar", diagnose_rules.KINDS),
        ("status", "varchar", ISSUE_STATUSES),
        # The code's failure group (boxes/diagnose_rules.finding_group: X1 to X15, or `none`).
        ("failure_group", "varchar", V)]),
    # A check (boxes/values.Check): whether two tries of one model can be
    # trusted as a measurement, read from the Comparison of their Scorecards
    # (`comparison_id`, empty for a check abandoned before both were
    # measured). `result` and `reasons` (comma-joined) are its own words; its
    # numbers are columns; `splits_json` holds each side's passed and scored
    # per split with the 95% range, `runs_json` each side's run names in
    # order. A flip's class is a Finding (code `flip`). `workflow_run_id`,
    # `check_n`, `role` and `candidate_id` are the workflow's names for it.
    "check": (("workflow_run_id", "check_n"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("role", "varchar", (*ROLES, "")), ("candidate_id", "varchar", V),
        ("check_id", "varchar", V), ("comparison_id", "varchar", V),
        ("result", "varchar", CHECK_RESULTS), ("reasons", "varchar", V),
        ("cases", "integer", V), ("unscored", "integer", V), ("no_golden", "integer", V),
        ("doubted", "integer", V), ("compared", "integer", V), ("flips", "integer", V),
        ("run_failed_flips", "integer", V), ("passed_a", "integer", V), ("passed_b", "integer", V),
        ("at", "timestamp", V),
        # The flip share's 95% Wilson range, as fractions: reported, never gated.
        ("flip_low", "double", V), ("flip_high", "double", V),
        ("splits_json", "varchar", V), ("runs_json", "varchar", V)]),
    # Each run of a check's two tries, in order (`position` from 0): what the
    # Check's runs_json lists, a row each.
    "check_try_run": (("workflow_run_id", "check_n", "run_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("side", "varchar", ("a", "b")), ("position", "integer", V), ("run_id", "varchar", V)]),
    # Each try's pass rate on each split of a check, with its 95% range: what
    # the Check's splits_json holds, a row each.
    "check_try_split": (("workflow_run_id", "check_n", "side", "split"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("check_n", "integer", V),
        ("side", "varchar", ("a", "b")), ("split", "varchar", V), ("passed", "integer", V),
        ("scored", "integer", V), ("low", "double", V), ("high", "double", V)]),
    "candidate": (("candidate_id",), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("kind", "varchar", ("quality", "latency")), ("base_version", "varchar", V),
        # Its number in the workflow run ("Candidate 2"), and the simulated
        # option it wrote: the option's name in that simulation.
        ("n", "integer", V), ("option_id", "varchar", V), ("simulation_id", "varchar", V),
        # The kept candidate this one was built on, in the same workflow run;
        # empty when it started from the published model.
        ("base_candidate_id", "varchar", V),
        # `R candidate --title` and `--what`: what the edit is, and why.
        ("title", "varchar", V), ("summary", "varchar", V),
        # The gates `R candidate` went past (CANDIDATE_GATES, comma-joined),
        # and the conductor's reason (`--why`).
        ("gates", "varchar", V), ("why", "varchar", V),
        # A Candidate the boxes recorded: the Subject it applies to.
        ("base_subject_id", "varchar", V),
        # A latency Candidate the boxes recorded: the stored tables it adds
        # (a simulate option's `tables`), as JSON. Empty for a diff.
        ("tables_json", "varchar", V),
        # The kind of edit a quality candidate states (propose_rules.KINDS_OF_EDIT,
        # by name), and, for a define edit, who or what says the business
        # means it (propose_rules.attested_source). Empty for a latency one.
        ("edit_kind", "varchar", (*(k["name"] for k in propose_rules.KINDS_OF_EDIT.values()), "")),
        ("attested_source", "varchar", V),
        # The overfit note of a kept quality edit, written by `R end` (compare_rules.overfit_note): a key
        # of compare_rules.OVERFIT_WORDS, and the sibling questions it rests on (qids, comma-joined).
        # Empty until the run ends, and for an edit that was not kept.
        ("overfit", "varchar", (*compare_rules.OVERFIT_WORDS, "")), ("overfit_siblings", "varchar", V),
        # Why the note reads as it does, in a sentence (compare_rules.overfit_reason): what the edit
        # changed that no asked question rests on, and that it was kept at an answer check.
        ("overfit_why", "varchar", V),
        # The questions whose routes the golden agent wrote again on this edit (routes_on_edit), qids
        # comma-joined: their routes on the edit's model version are the ones written for it. Empty for
        # an edit that changed none of the model's fields.
        ("routes_written", "varchar", V),
        # Where the edit starts, when R candidate opened it: the commit, and
        # the model's files as a git tree. And the edit's own files as a git
        # tree (`tree`), written when R first recorded them: when it served
        # the edit for a rerun, or kept it. A resume reads them back, so R can
        # still serve each model and the kept-model guard still speaks. Empty
        # with no model repository.
        ("base_commit", "varchar", V), ("base_tree", "varchar", V), ("tree", "varchar", V)]),
    # `beside_confirm`: the baseline replayed beside a confirm replay on the
    # same host, which that confirm (`paired_with`) is compared with.
    "candidate_run": (("candidate_id", "run_id"), [
        ("candidate_id", "varchar", V), ("run_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("role", "varchar", (*ROLES, "beside_confirm")),
        ("paired_with", "varchar", V)]),
    # A quality candidate's target questions, one row each.
    "candidate_target": (("candidate_id", "qid"), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V)]),
    "candidate_event": (("candidate_id", "event"), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("at", "timestamp", V), ("event", "varchar", (*EVENTS, *SERVE_EVENTS)),
        ("metric", "varchar", (*METRICS, "")),
        ("before", "double", V), ("after", "double", V), ("basis", "varchar", (*BASES, "")),
        # An outcome's reason code (decide_rules.REASONS); on `reopened`, why; on serve_owed and owed_served,
        # the debt's id (when R owed it, to the microsecond: `at` holds seconds, and R may pay one debt and
        # owe the next within a second).
        ("reason", "varchar", V), ("pr_number", "integer", V), ("pr_url", "varchar", V),
        ("version", "varchar", V), ("dry_run", "varchar", (*DRY_RUNS, "")),
        # On serve_owed: the model R owes (owe_model): the git tree to serve, the side the serve command is
        # asked for (of candidate_id), and the git tree the model's files held when the serve failed.
        ("tree", "varchar", V), ("side", "varchar", ("candidate", "baseline", "")), ("files", "varchar", V)]),
    # Each time the keep rule read a quality candidate's runs (`R decide`):
    # its result (DECISION_RESULTS) and reason (decide_rules.REASONS: the
    # first rule that failed, or `more_runs` when it asks for a rerun round),
    # the statistic it decided on (`rule` names it: the rise in the pass rate
    # over every working question), the pooled target tallies, every rule
    # that failed, how many working questions it gained and lost and the net,
    # the regressions (qids, comma-joined), the triggers that asked for an
    # explanation (EXPLAIN_TRIGGERS, comma-joined) and the conductor's
    # explanation. The app reads these, never working the rule out again.
    "decision": (("candidate_id", "round"), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        # `rule`: the keep rule's own name (the answer run's is
        # decide.ANSWER_RULE_NAME, the confirm check's decide.CONFIRM_RULE_NAME).
        ("round", "integer", V), ("at", "timestamp", V), ("rule", "varchar", V),
        # `reason`: the Decision's reason code (boxes/decide.reason_code): a
        # code of decide_rules.REASONS, the same for every caller. A kept
        # decision has one too (decide_rules.KEPT_REASON): every decision ends
        # with a reason.
        ("result", "varchar", DECISION_RESULTS), ("reason", "varchar", V),
        ("statistic", "double", V), ("failed_rules", "varchar", V),
        ("base_failed", "integer", V), ("base_attempts", "integer", V),
        ("candidate_failed", "integer", V), ("candidate_attempts", "integer", V),
        ("gained", "integer", V), ("lost", "integer", V), ("net", "integer", V),
        # `explanation`: the reason a person or agent wrote when the rule
        # asked for one. The rule's own words are `detail`.
        ("regressions", "varchar", V), ("explain_triggers", "varchar", V), ("explanation", "varchar", V),
        # Every decision is a Decision, written by one function
        # (boxes/store.Store.write_decision): its id, the Comparison it read
        # ("" when there was none to read), the instrument, and the keep rule
        # whole, each condition's outcome and the aimed items, as JSON.
        ("decision_id", "varchar", V), ("comparison_id", "varchar", V),
        ("instrument", "varchar", (*BOX_INSTRUMENTS, "")), ("rule_json", "varchar", V),
        ("conditions_json", "varchar", V), ("aims_json", "varchar", V),
        # The version of the rule that decided it (the rule's own `version`),
        # so a resume and R candidate --reopen read it from the record; the
        # rule's own words for the result; and the items the Decision counted
        # lost, as JSON (for an answer decision `regressions` is the keep
        # rule's list, so the Decision's own list is kept here).
        ("rule_version", "integer", V), ("detail", "varchar", V), ("lost_json", "varchar", V),
        # R decide's reading of each question of the Comparison it decided on
        # (`comparison_id`), as JSON: its role (DECISION_ROLES), what it did in
        # the score (DECISION_MOVES), and, when it undoes an earlier kept edit,
        # that edit's candidate id and title (`flip`, `flip_title`). The
        # question's tries on each side are the Comparison's items.
        ("questions_json", "varchar", V),
        # A change kept at the search check: the search loop's standing after
        # it (boxes/search_loop.account), from the loop's base: the working
        # items found there and how many, the items it found that are now
        # lost, and whether the gain reached the bar that sends the loop to
        # its answer check (loop_rules.search_gain_reached). Empty otherwise.
        ("loop_base_found", "integer", V), ("loop_base_items", "integer", V), ("loop_lost", "integer", V),
        ("bar_reached", "boolean", V),
        # On a decision that asks for a round of reruns (reason more_runs):
        # the round it asked for, as JSON (rerun_plan_of): its number, the
        # questions to try again on each side, and which of them each rerun
        # answers. Question ids only. A resume reads it back, so a round half
        # done goes on where it stopped and is not paid for again.
        ("rerun_plan_json", "varchar", V)]),
    # R decide's reading of each question of a decision's Comparison, a row
    # each (the decision row's questions_json): its role (DECISION_ROLES), what
    # it did in the score (DECISION_MOVES), the earlier kept edit it undoes
    # (`flip`, `flip_title`), the finding of a question set aside as unstable,
    # and how it changed with the candidate (compare_rules.question_change),
    # decided with the decision.
    "decision_item": (("candidate_id", "round", "qid"), [
        ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("round", "integer", V), ("qid", "varchar", V), ("comparison_id", "varchar", V),
        ("role", "varchar", DECISION_ROLES), ("moved", "varchar", DECISION_MOVES), ("flip", "varchar", V),
        ("flip_title", "varchar", V), ("finding", "varchar", V),
        ("change", "varchar", (*compare_rules.CHANGES, ""))]),
    # What a change did to the model's files: a candidate's edit (`edit_id`
    # is its candidate id), or a change the run did not make, such as a flaw
    # planted for a demo (`kind` planted, with the run's caveat). The commit
    # it started from and its own commit (empty while the edit was not
    # committed), the branch, the pull request when one is known, and the
    # unified diff of the model's files: `files`, `added` and `removed`
    # count the whole diff, and `diff` holds at most DIFF_CAP bytes of it,
    # cut at a line, with `truncated` set. `undoes`: the change it undoes.
    "model_edit": (("edit_id",), [
        ("edit_id", "varchar", V), ("candidate_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("kind", "varchar", EDIT_KINDS), ("at", "timestamp", V),
        ("base_commit", "varchar", V), ("commit", "varchar", V), ("branch", "varchar", V),
        ("pr_url", "varchar", V), ("undoes", "varchar", V), ("caveat", "varchar", V),
        ("files", "varchar", V), ("added", "integer", V), ("removed", "integer", V),
        ("diff", "varchar", V), ("diff_bytes", "integer", V), ("truncated", "boolean", V)]),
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
        # Where its warehouse prices came from (costmodel.with_list_prices).
        ("price_basis", "varchar", (*costmodel.PRICE_BASES, "")),
        ("storage_usd_per_day", "double", V), ("feasible", "varchar", V),
        # Why it does not fit the limits (simulate's `why_not`); empty when it does.
        ("infeasible_because", "varchar", V),
        # What the option costs the warehouse, in bytes and time: the bytes
        # one refresh of its tables reads, and a day of the workload with it
        # (its runs and its builds), in bytes read and in time.
        ("build_bytes", "double", V), ("warehouse_bytes_per_day", "double", V),
        ("warehouse_ms_per_day", "double", V),
        # When `R options` recorded the simulation: each simulation its own
        # time, so the newest of two in one run is told apart.
        ("simulated_at", "timestamp", V)]),
    # One simulated option's forecast for one workload row: its time before
    # and with the option, whether a table of the option answers it
    # (`covered`), which one (`stored_table`), and when none does why
    # (`missed_because`), with the code it starts with (`missed_code`,
    # diagnose_rules.table_miss).
    "option_query": (("simulation_id", "option", "query_id"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("simulation_id", "varchar", V), ("option", "varchar", V), ("query_id", "varchar", V),
        ("source_name", "varchar", V), ("times_run", "double", V),
        ("before_ms", "double", V), ("predicted_ms", "double", V),
        ("covered", "boolean", V), ("stored_table", "varchar", V), ("missed_because", "varchar", V),
        ("missed_code", "varchar", V),
        # The bytes the warehouse reads for it with the option (0 when a table answers).
        ("bytes", "double", V)]),
    # One option's result for one analytical domain (simulate.py's
    # domains.csv, domains.py): the domain's targets, what the option
    # delivers against them, and whether it meets them. `recorded_from`
    # `forecast` is a simulation's; `replay` is what a replay of the built
    # option measured, so a forecast and its outcome sit side by side.
    # `option_usd_per_day` is the whole option's cost: tables are shared
    # across domains, so it is not split.
    "domain_result": (("simulation_id", "option", "domain", "recorded_from"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("simulation_id", "varchar", V), ("option", "varchar", V), ("domain", "varchar", V),
        ("recorded_from", "varchar", DOMAIN_FROM), ("serving", "varchar", (rules.LAKE, rules.WAREHOUSE, "")),
        ("freshness_hours", "double", V), ("tail_ms", "double", V),
        ("staleness_hours", "double", V), ("refreshes_per_day", "double", V),
        ("p95_ms", "double", V), ("p95_basis", "varchar", ("measured", "forecast", "")),
        ("queries", "integer", V), ("runs_per_day", "double", V),
        ("slowest_tile", "varchar", V), ("slowest_tile_ms", "double", V),
        ("slowest_report", "varchar", V), ("report_load_ms", "double", V), ("report_tiles", "integer", V),
        ("report_load_basis", "varchar", ("estimate", "")),
        ("option_usd_per_day", "double", V), ("price_basis", "varchar", (*costmodel.PRICE_BASES, "")),
        # `target_missed_because`: each target it misses, naming the domain and the tile, report or query.
        ("meets", "boolean", V), ("target_missed_because", "varchar", V), ("closest", "boolean", V),
        ("chosen", "boolean", V),
        # When `R options` recorded the simulation (the option's simulated_at).
        ("simulated_at", "timestamp", V)]),
    # One table built: by a package when a replay read it (`replay`, from
    # the newest materialization's manifest), by the host (`production`), or
    # in a simulated option (`forecast`). Keyed by build, never by source:
    # two tables of one source are two rows. A number the server did not
    # report is null, and a build with no time is `unknown`, never `built`
    # (reference/latency-data.md).
    "build": (("build_id",), [
        ("build_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("recorded_from", "varchar", BUILD_FROM), ("run_id", "varchar", V), ("candidate_id", "varchar", V),
        ("simulation_id", "varchar", V), ("option", "varchar", V),
        ("source", "varchar", V), ("kind", "varchar", V), ("grain", "varchar", V),
        ("table_id", "varchar", V), ("physical_table", "varchar", V), ("storage_destination", "varchar", V),
        ("started_at", "timestamp", V), ("ended_at", "timestamp", V),
        ("build_ms", "double", V), ("rows", "bigint", V), ("scanned_bytes", "bigint", V),
        ("stored_bytes", "bigint", V), ("status", "varchar", BUILD_STATUSES), ("error", "varchar", V),
        ("refresh", "varchar", V), ("serving_state", "varchar", (*SERVING_STATES, "")),
        ("data_as_of", "varchar", V)]),
    # How large a source, or one of its tables, was each time it was
    # measured: a replay's count() per source, `simulate --count-rows`, or
    # the set's `[performance] source_bytes`. `grain` is `all` for every
    # row. Readers take the newest row per source, kind and grain.
    "source_size": (("target", "source", "kind", "grain", "measured_at"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("run_id", "varchar", V),
        ("simulation_id", "varchar", V), ("source", "varchar", V), ("kind", "varchar", V),
        ("grain", "varchar", V), ("measured_at", "timestamp", V), ("rows", "bigint", V),
        ("bytes", "bigint", V), ("method", "varchar", SIZE_METHODS), ("error", "varchar", V),
        # A replay's count: when it ran, and the --as-of cutoff it counted
        # to (null: every row the source held when it ran).
        ("counted_at", "timestamp", V), ("as_of", "timestamp", V)]),
    # A version of the set a quality run measured, by its hash
    # (measurement.set_sha): written the first time a workflow run measures
    # it, with a `set_member` row per question and each member's `case` and
    # `golden` row, so the stored set is the set the runs measured.
    # When it was first measured is the earliest measurement of it.
    "set_version": (("target", "set_sha"), [
        ("target", "varchar", V), ("set_sha", "varchar", V), ("workflow_run_id", "varchar", V),
        ("at", "timestamp", V), ("questions", "integer", V), ("dev", "integer", V),
        ("holdout", "integer", V), ("test", "integer", V)]),
    "set_member": (("target", "set_sha", "qid"), [
        ("target", "varchar", V), ("set_sha", "varchar", V), ("qid", "varchar", V),
        ("workflow_run_id", "varchar", V), ("split", "varchar", ("dev", "holdout", "test", "")),
        ("state", "varchar", CASE_STATES), ("case_sha", "varchar", V), ("golden_sha", "varchar", V)]),
    # A workflow run's pin of each golden (boxes/pin.workload's golden_sha, the
    # hash of the golden's fixed part), one row per question, written when its
    # improve-quality step begins (pin 1, `why` begin) and never written again.
    # A question whose golden's hash differs from its pin is set aside for the
    # rest of the run (CO2). A change nobody signs (a rename the model made)
    # moves the pin with a row of its own, the next `pin` (`why` rename); the
    # first stays. A resume reads each question's highest pin back
    # (restore_pins), never the set as it is now.
    "golden_pin": (("workflow_run_id", "qid", "pin"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("qid", "varchar", V),
        ("pin", "integer", V), ("golden_sha", "varchar", V), ("why", "varchar", ("begin", "rename")),
        ("at", "timestamp", V)]),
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
        # Its family (questions that ask the same thing; collect_rules.family_of),
        # and its patterns and tags, each comma-joined (set_store.CASE_LISTS).
        ("family", "varchar", V), ("patterns", "varchar", V), ("tags", "varchar", V),
        # Every other case field (paraphrases, weight, context, ...).
        ("extra_json", "varchar", V),
        # A hash of the row's content (record.CONTENT_SKIP left out), in its key: a load
        # never replaces different content that shares a revision.
        ("content_sha", "varchar", V)]),
    "golden": (("target", "qid"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("revision", "integer", V),
        ("workflow_run_id", "varchar", V), ("at", "timestamp", V),
        ("kind", "varchar", V), ("status", "varchar", GOLDEN_STATUSES),
        # Who has the authority over the answer (golden_rules.AUTHORITY_OF_NAME); empty for a golden
        # that states none.
        ("authority", "varchar", (*golden_rules.AUTHORITY_OF_NAME, "")),
        ("value_json", "varchar", V), ("canonical_query", "varchar", V), ("verify_query", "varchar", V),
        # Whether the two derivations returned the same rows on the truth model.
        ("agree", "boolean", V), ("agreement_note", "varchar", V),
        # As the derivation wrote it (a date or a time): text, so it comes back the same.
        ("derived_at", "varchar", V), ("data_as_of", "varchar", V), ("truth_package", "varchar", V),
        # Why a `needs_review` key needs one (golden_rules.NEEDS_REVIEW_BECAUSE),
        # and how a golden came to be verified (golden_rules.VERIFIED_BY_*).
        ("needs_review_because", "varchar", (*golden_rules.NEEDS_REVIEW_BECAUSE, "")),
        ("verified_by", "varchar", V),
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
        ("golden_sha", "varchar", V),
        # Who signed: a person, or the review agent a person turned on (golden_rules.SIGNERS),
        # and the act it signed (golden_rules.REPAIR_ACTS).
        ("signer", "varchar", (*golden_rules.SIGNERS, "")), ("act", "varchar", (*golden_rules.REPAIR_ACTS, ""))]),
    # How often a question was asked in one log sample.
    "case_ask": (("target", "qid", "sample_id"), [
        ("target", "varchar", V), ("qid", "varchar", V), ("sample_id", "varchar", V),
        ("workflow_run_id", "varchar", V), ("asks", "integer", V), ("users", "integer", V),
        ("first_seen", "timestamp", V), ("last_seen", "timestamp", V)]),
    # The set's description, conventions and notes: set.json, whole.
    "set_meta": (("target",), [
        ("target", "varchar", V), ("revision", "integer", V), ("workflow_run_id", "varchar", V),
        ("at", "timestamp", V), ("set_json", "varchar", V)]),
    # The list of targets (`R target`): each package the loops optimize, in
    # its environment, and which loops are on for it. A change is a new
    # revision; readers take the highest. When each loop last ran is read
    # from the runs, never stored here. `workflow_run_id` is empty: a person
    # changes the list, not a run.
    "target": (("environment", "target"), [
        ("environment", "varchar", V), ("target", "varchar", V), ("revision", "integer", V),
        ("workflow_run_id", "varchar", V), ("at", "timestamp", V),
        ("quality", "boolean", V), ("latency", "boolean", V), ("removed", "boolean", V),
        ("changed_by", "varchar", V)]),
    # ---- The boxes (boxes/, reference/boxes.md). Every row names the ids of
    # the values it came from. A value's id is a hash of its content and its
    # parents' ids (boxes/values.py).
    # A Workload: the set version it is (set_version.set_sha), and each item
    # as sent to an instrument, with no golden in it.
    # A Workload's id is made from its items alone, so one pinned again after
    # a golden repair is a second row of the same id with another set_sha and
    # goldens_version.
    "workload": (("workload_id", "set_sha"), [
        ("workload_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("set_sha", "varchar", V),
        ("set_name", "varchar", V), ("set_dir", "varchar", V), ("items", "integer", V),
        ("at", "timestamp", V),
        # A hash of every item's item_sha, and of every item's golden_sha (boxes/values.Workload).
        ("items_version", "varchar", V), ("goldens_version", "varchar", V)]),
    "workload_item": (("workload_id", "set_sha", "qid"), [
        ("workload_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("item_json", "varchar", V),
        # What Measure reads of the item, and what only Score reads, each hashed.
        ("goldens_version", "varchar", V), ("item_sha", "varchar", V), ("golden_sha", "varchar", V),
        ("set_sha", "varchar", V),
        # The item's split, and whether it is a working item: not held out
        # (boxes/search_loop.working).
        ("split", "varchar", V), ("working", "boolean", V)]),
    # A Subject: the served model's content hash, the server, and how it searches.
    "subject": (("subject_id",), [
        ("subject_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("content_hash", "varchar", V),
        ("environment", "varchar", V), ("package", "varchar", V), ("model_path", "varchar", V),
        ("mcp_url", "varchar", V), ("publisher", "varchar", V), ("search_mode", "varchar", V),
        ("gate", "varchar", V), ("version_id", "varchar", V), ("at", "timestamp", V),
        # What it takes to serve this model again (boxes/pin.rebuild_steps): the
        # model repository, its commit, and when dirty the uncommitted change
        # whole with its hash, and the untracked files it left out, as JSON.
        ("model_repo", "varchar", V), ("model_commit", "varchar", V), ("model_diff", "varchar", V),
        ("model_diff_sha", "varchar", V), ("model_untracked_json", "varchar", V)]),
    # Each item of a boxes Measurement (its `measurement` row is `run_id`):
    # the request sent and the tool_call event that came back, whole, so the
    # Measurement reads back as it was. search_hit cannot: it keeps neither a
    # response's doc text nor which search text a hit matched.
    "measurement_item": (("run_id", "qid"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("latency_s", "double", V), ("error", "varchar", V),
        ("request_json", "varchar", V), ("event_json", "varchar", V),
        # A search check's item (boxes/measure_search.item_summary): the
        # searches it sent, how many, and the first fields that came back.
        ("searches", "varchar", V), ("searches_sent", "integer", V), ("first_hits", "varchar", V),
        # An answer's item (boxes/measure_answer.item_summary): its final query
        # and answer, its time in seconds and turns, its tool calls, what the
        # answerer cost, and its tokens read and written.
        ("final_query", "varchar", V), ("answer_text", "varchar", V), ("seconds", "double", V),
        ("turns", "integer", V), ("tool_calls", "integer", V), ("cost_usd", "double", V),
        ("input_tokens", "bigint", V), ("output_tokens", "bigint", V),
        # A replayed query's item (boxes/measure_replay.item_summary): its
        # source, typical, slowest and fastest time, what answered it, where it
        # ran, the bytes read, its rows' hash and whether they held, its error
        # on one line, its text, how often it runs, its tags, and how many rows
        # its source held.
        ("source_name", "varchar", V), ("median_ms", "double", V), ("max_ms", "double", V),
        ("min_ms", "double", V), ("served_from", "varchar", V), ("query_bytes", "bigint", V),
        ("rows_sha", "varchar", V), ("rows_stable", "boolean", V), ("error_line", "varchar", V),
        ("query_text", "varchar", V), ("times_run", "double", V), ("table_id", "varchar", V),
        ("ran_on", "varchar", V), ("tags", "varchar", V), ("served_tier", "varchar", V),
        ("served_mode", "varchar", V), ("measured_on", "varchar", V), ("served_by_stable", "boolean", V),
        ("as_of_form", "varchar", V), ("skipped", "varchar", V), ("data_as_of", "varchar", V),
        ("error_reason", "varchar", V), ("source_rows", "bigint", V)]),
    # Each call a replayed query sent, in order (boxes/measure_replay.call_rows).
    "replay_call": (("run_id", "qid", "seq"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("role", "varchar", V), ("started_at", "timestamp", V),
        ("ended_at", "timestamp", V), ("ms", "double", V), ("round_trip_ms", "double", V),
        ("correlation_id", "varchar", V), ("bytes", "bigint", V), ("error", "varchar", V),
        ("table_id", "varchar", V), ("tier", "varchar", V)]),
    # A Scorecard: the Measurement and Golden it read, what they measured, and
    # its totals (`totals_json` whole; the search check's as columns too).
    "scorecard": (("scorecard_id",), [
        ("scorecard_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("measurement_id", "varchar", V),
        ("golden_id", "varchar", V), ("workload_id", "varchar", V), ("workload_version", "varchar", V),
        ("subject_id", "varchar", V), ("instrument", "varchar", BOX_INSTRUMENTS),
        ("search_mode", "varchar", V), ("statuses_json", "varchar", V), ("totals_json", "varchar", V),
        ("items", "integer", V), ("undecided", "integer", V), ("at", "timestamp", V),
        # The Candidate it scores, when it has no Measurement of its own (the
        # simulation).
        ("candidate_id", "varchar", V),
        # The Scorer that made its verdicts (the `scorer` table).
        ("scorer_id", "varchar", V),
        # The workload's items and keys versions as Score read them.
        ("items_version", "varchar", V), ("goldens_version", "varchar", V),
        # The Routes value Score read the needs and routes from (boxes/values.Routes).
        ("routes_id", "varchar", V),
        # A search Scorecard's items by search outcome (score_rules, "the search outcome"; an item has the
        # worst search outcome of its tries), the items with no route, the mean score of
        # the judged items' search outcomes, and how the searches were ranked (lexical, semantic or mixed).
        ("first_search", "integer", V), ("later_search", "integer", V), ("listing", "integer", V),
        ("never", "integer", V), ("no_route", "integer", V), ("search_outcome_score", "double", V),
        ("ranked_by", "varchar", V),
        # Who picked the fields of the answers (measure_rules.PICKED): the server's model, nobody (top hits
        # only), or the model for some answers and not others. Read from the answers.
        ("picked_by", "varchar", ("model", "none", "degraded", "")),
        # What a search check cost the server's model: the calls and the tokens its answers reported
        # (measure_rules.model_use_total). No answer run is paid for a search check; where a model picks the
        # fields, these are what it costs. Empty when no answer said. Never a price.
        ("model_calls", "integer", V), ("model_tokens_in", "integer", V), ("model_tokens_out", "integer", V)]),
    # A Comparison of two Scorecards, and how each item moved (boxes/compare.py).
    "comparison": (("comparison_id",), [
        ("comparison_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("base_scorecard_id", "varchar", V),
        ("candidate_scorecard_id", "varchar", V), ("base_subject_id", "varchar", V),
        ("candidate_subject_id", "varchar", V), ("instrument", "varchar", BOX_INSTRUMENTS),
        ("workload_version", "varchar", V), ("search_mode", "varchar", V),
        ("gained", "integer", V), ("lost", "integer", V), ("same", "integer", V), ("undecided", "integer", V),
        ("base_totals_json", "varchar", V), ("candidate_totals_json", "varchar", V), ("at", "timestamp", V),
        # A pooled comparison (compare.pool): every scorecard of each side, as
        # a JSON list. Empty on a pair.
        ("base_scorecard_ids_json", "varchar", V), ("candidate_scorecard_ids_json", "varchar", V),
        # Items set aside: their question or key changed between the sides.
        ("set_aside", "integer", V),
        # A latency confirm's Comparison, in the workflow's names: the
        # candidate, the run label of each side, and which base the confirm
        # was compared with (BASE_KINDS).
        ("candidate_id", "varchar", V), ("base_run_id", "varchar", V), ("candidate_run_id", "varchar", V),
        ("base_kind", "varchar", (*BASE_KINDS, ""))]),
    "comparison_item": (("comparison_id", "qid"), [
        ("comparison_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("base_status", "varchar", V), ("candidate_status", "varchar", V),
        ("base_score", "double", V), ("candidate_score", "double", V),
        ("moved", "varchar", ("gained", "lost", "same", "undecided", "set_aside")),
        # A pooled comparison (compare.pool: several scorecards a side, the
        # answer run's tries): the item's split and tags, and on each side how
        # many judged tries it had, how many passed, how many scorecards held
        # it, and whether any doubted its golden. Empty on a pair.
        ("split", "varchar", V), ("tags", "varchar", V),
        ("base_tries", "integer", V), ("base_passes", "integer", V), ("base_measured", "integer", V),
        ("base_doubted", "boolean", V), ("candidate_tries", "integer", V),
        ("candidate_passes", "integer", V), ("candidate_measured", "integer", V),
        ("candidate_doubted", "boolean", V),
        # Why an item is set aside: its item or key changed, each hash before and after.
        ("why", "varchar", V),
        # A pooled comparison: the tries that failed on each side. A try that
        # neither passed nor failed (judges not sure) is in
        # tries and in neither count.
        ("base_fails", "integer", V), ("candidate_fails", "integer", V),
        # A replay comparison: how the query's typical time moved, by the
        # keep rule's band and floor (boxes/decide.with_moves). Empty when
        # either side did not time it.
        ("move", "varchar", (*decide_rules.MOVES, ""))]),
    # Each need of a search check's Scorecard (boxes/score_search.py), keyed
    # by the Scorecard: two Scorecards of one Measurement keep their own.
    "search_need": (("scorecard_id", "qid", "need"), [
        ("scorecard_id", "varchar", V), ("measurement_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("qid", "varchar", V), ("need", "varchar", V), ("kind", "varchar", V),
        ("found", "boolean", V),
        # Which kind of call first delivered the need (score_rules.need_delivery), or `missing`. The older
        # words (exact, copy, alias, in_docs) are a converted record's.
        ("delivery", "varchar", ("first_search", "later_search", "listing", "exact", "copy", "alias", "in_docs",
                                 "missing", "")),
        ("miss_reason", "varchar", search_rows.MISS_REASONS), ("unmeasured", "boolean", V),
        # Which card held the need (score_rules.FOUND_ON): the route's own source's, or the own card of a
        # source the route joins, whose join the route's source's card listed. Empty when none did.
        ("found_on", "varchar", (*score_rules.FOUND_ON, ""))]),
    # A Finding (boxes/diagnose_search.py): items that miss or are shaky on
    # one needed field for one cause, its eval-diagnose code and owner, and
    # per item what was searched and what came back instead, as JSON.
    "finding": (("finding_id",), [
        ("finding_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("scorecard_id", "varchar", V), ("measurement_id", "varchar", V),
        ("instrument", "varchar", (*BOX_INSTRUMENTS, "model_reader")), ("need", "varchar", V),
        ("cause", "varchar", V),
        ("code", "varchar", V), ("owner", "varchar", V), ("items", "integer", V), ("qids", "varchar", V),
        ("items_json", "varchar", V), ("model_json", "varchar", V), ("at", "timestamp", V),
        # The code's failure group (boxes/diagnose_rules.group_of: X1 to X15, or `none` when no group fits),
        # and, for a Finding of the model reader (DI2), the model version it read: its parent, in place of
        # a Scorecard.
        ("failure_group", "varchar", V), ("subject_id", "varchar", V)]),
    # Each item a Finding names, one row each: what `qids` lists.
    "finding_item": (("finding_id", "qid"), [
        ("finding_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V),
        # A flip's item (code `flip`, record.flip_values): the check, its two
        # tries' runs and verdicts, the question's split and the dimension it
        # flipped on. Empty on another Finding's item.
        ("check_n", "integer", V), ("run_a", "varchar", V), ("run_b", "varchar", V), ("split", "varchar", V),
        ("verdict_a", "varchar", V), ("verdict_b", "varchar", V), ("dimension", "varchar", V)]),
    # One verdict of a Scorecard, for every instrument (boxes/store.py): its
    # status and score (higher is better), its flags (`doubted`: the judge
    # doubts the golden, still counted), its item's two hashes, and the rest of
    # the verdict, which differs by instrument, as JSON (`detail_json`).
    "verdict": (("scorecard_id", "qid"), [
        ("scorecard_id", "varchar", V), ("measurement_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("instrument", "varchar", BOX_INSTRUMENTS), ("qid", "varchar", V),
        ("seq", "integer", V), ("status", "varchar", V), ("score", "double", V), ("flags", "varchar", V),
        ("item_sha", "varchar", V), ("golden_sha", "varchar", V), ("detail_json", "varchar", V),
        # A search verdict: whether search found the item (boxes/score_rules.SEARCH_FOUND).
        ("found", "boolean", V),
        # An answer verdict (boxes/score_answer.verdict_columns): its split,
        # the judge's verdict, outcome, reason, votes, scorer and cost, whether
        # it counts, the golden revision, the model gaps the judge named, what
        # search delivered, and the answer's search group.
        ("split", "varchar", V), ("judge_verdict", "varchar", V), ("outcome", "varchar", V),
        ("golden_revision", "varchar", V), ("no_golden", "boolean", V), ("judge_reason", "varchar", V),
        ("counts", "boolean", V), ("judge_cost_usd", "double", V), ("model_gap", "varchar", V),
        ("scorer", "varchar", V), ("judge_votes", "varchar", V), ("judge_agree", "boolean", V),
        ("entities_required", "varchar", V), ("entities_delivered", "varchar", V), ("retrieval", "varchar", V),
        ("retrieval_recall", "double", V), ("retrieval_recall_exact", "double", V),
        ("retrieval_needed", "integer", V), ("retrieval_found", "integer", V), ("search_group", "varchar", V),
        # The try's outcome (score_rules.TRY_OUTCOMES, by name), how a wrong one was wrong
        # (score_rules.WRONG_TAGS), whether the final query took a route (score_rules.ROUTE_CHECKS), and
        # SC3: right, search returned every field the final query read, and the routes said it missed.
        ("try_outcome", "varchar", (*(o["name"] for o in TRY_OUTCOMES.values()), "")),
        ("wrong_tag", "varchar", (*WRONG_TAGS, "")), ("route_check", "varchar", (*ROUTE_CHECKS, "")),
        ("stale_routes", "boolean", V),
        # The one search measure, on a search verdict and on an answer verdict alike (score_rules, "the
        # search outcome"): how the try got its fields (a search verdict's is the worst search outcome of its tries),
        # the source that held every field of one route and its rank among the sources that call returned,
        # the fields no call returned (for a try that got them late, what the first search lacked), how the
        # searches were ranked, and how many searches and listings the try made. Each try of a search
        # verdict is a `search_try` row.
        ("search_outcome", "varchar", (*score_rules.SEARCH_STATUSES, score_rules.SEARCH_UNDECIDED, "")),
        ("search_source", "varchar", V), ("search_rank", "integer", V), ("search_missing", "varchar", V),
        ("search_ranked_by", "varchar", V), ("searches", "integer", V), ("listings", "integer", V),
        ("search_picked_by", "varchar", ("model", "none", "degraded", "")),
        # Whether the try's first get_context call was a search that held every field of one route
        # (score_rules.first_call_complete); a search verdict's is over all its tries. Empty: the question is
        # not in that count, or the row was stored before it. Reported only: no keep rule reads it.
        ("first_call_complete", "varchar", (*score_rules.FIRST_CALL_READINGS, ""))]),
    # How far two Scorecards of the same items agree (boxes/agree.py): each
    # side's instrument, Scorer and the reading that reduced its verdicts to
    # pass, fail or undecided, the counts, and the share that agree over the
    # items decided on both sides. It decides nothing.
    "agreement": (("agreement_id",), [
        ("agreement_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("a_scorecard_id", "varchar", V), ("b_scorecard_id", "varchar", V),
        ("a_instrument", "varchar", BOX_INSTRUMENTS), ("b_instrument", "varchar", BOX_INSTRUMENTS),
        ("a_reading", "varchar", V), ("b_reading", "varchar", V), ("both_pass", "integer", V),
        ("both_fail", "integer", V), ("only_a", "integer", V), ("only_b", "integer", V),
        ("undecided_a", "integer", V), ("undecided_b", "integer", V), ("agree_share", "double", V),
        ("at", "timestamp", V)]),
    "agreement_item": (("agreement_id", "qid"), [
        ("agreement_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("a_status", "varchar", V), ("b_status", "varchar", V),
        ("a", "varchar", ("pass", "fail", "undecided")), ("b", "varchar", ("pass", "fail", "undecided"))]),
    # How a Scorecard's verdicts were made (boxes/values.Scorer): the
    # instrument and its settings whole, with the judge's model, the
    # simulation's method and the search check's credited routes as columns.
    "scorer": (("target", "scorer_id"), [
        ("scorer_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("instrument", "varchar", BOX_INSTRUMENTS), ("judge_model", "varchar", V), ("method", "varchar", V),
        ("credits", "varchar", V), ("settings_json", "varchar", V), ("at", "timestamp", V)]),
    # The served model's fields when Pin pinned a Subject (boxes/pin.py,
    # check_findable.field_facts): each dimension, measure and view of each
    # source, and each field a join reaches by its dotted path, with whether
    # it carries its own #(doc) line and whether it is tagged #(index).
    "subject_field": (("subject_id", "source", "name"), [
        ("subject_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("model_path", "varchar", V), ("source", "varchar", V), ("name", "varchar", V), ("kind", "varchar", V),
        ("described", "boolean", V), ("indexed", "boolean", V),
        # The field's `#(doc)` as the model writes it, and the sentences of it the server's word list files
        # as rules (check_findable.rule_sentences), joined by " | ", with the words that did it. With no
        # chat model configured a rule sentence is not embedded or keyword-indexed, so search cannot find
        # the field by it. With a model configured the model splits the doc and this does not say how.
        ("doc", "varchar", V), ("rule_sentences", "varchar", V), ("rule_words", "varchar", V),
        # For a field reached through a join: the source its first join reads, as the server's entities
        # route names it (check_findable.join_sources). Empty for a field of the source itself, and for a
        # join that reads no named source. Score reads it to say a field on that source's own card was
        # within reach (score_rules.joins_of).
        ("joined_source", "varchar", V),
        # Whether Pin could read that route when it stored this row. False, or empty on a row stored
        # before this column, says nothing was read: an empty `joined_source` is then not "reads no named
        # source", and Score says the model's joins were not known.
        ("joins_read", "boolean", V)]),
    # Each query an answer ran (ME1; boxes/measure_rules.query_record), keyed by its Measurement's run
    # and the question: what it entered and read, as the served model reports it (`known` False when the
    # server sent no report), whether it failed and its error, and whether it is the final query, whose
    # fields Score reads. A field the query defines inline is recorded as the fields it reads.
    "query_run": (("run_id", "qid", "seq"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("seq", "integer", V), ("query", "varchar", V), ("model_path", "varchar", V),
        ("source", "varchar", V), ("view", "varchar", V), ("joins", "varchar", V), ("fields_json", "varchar", V),
        ("failed", "boolean", V), ("error", "varchar", V), ("final", "boolean", V), ("known", "boolean", V)]),
    # A Routes value (boxes/values.Routes, golden_routes.py): the routes of a workload's goldens on one model
    # version, one row a value. Its parents are the Workload and the Subject; `content_hash` is the model
    # version, `at` when it was stored. Its routes are its `route` rows.
    "routes": (("routes_id",), [
        ("routes_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("workload_id", "varchar", V), ("subject_id", "varchar", V), ("content_hash", "varchar", V),
        ("at", "timestamp", V)]),
    # A route of a question in a Routes value: one row per route, and one row with no query for a question
    # with no route. `golden_sha` is the fixed part the routes were checked against.
    "route": (("routes_id", "qid", "seq"), [
        ("routes_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V),
        ("qid", "varchar", V), ("golden_sha", "varchar", V), ("seq", "integer", V),
        # The question's best route state, or nothing_to_find (it rests on a definition the model
        # lacks) or none.
        ("question_state", "varchar", (*golden_rules.ROUTE_STATES, "nothing_to_find", "none", "")),
        ("query", "varchar", V), ("reading", "integer", V), ("source", "varchar", V), ("view", "varchar", V),
        ("joins", "varchar", V), ("fields_json", "varchar", V), ("needs_json", "varchar", V),
        # A route's own state (ROUTE_STATES: `runs` for one with no value to reproduce) or a copy's (COPY_STATES).
        ("state", "varchar", (*dict.fromkeys((*golden_rules.ROUTE_STATES, *golden_rules.COPY_STATES)), "")),
        ("why_state", "varchar", V),
        # The definitions the model lacks, as `term: why` lines, on every row of the question.
        ("missing_json", "varchar", V),
        # Where the route came from (golden_rules.ROUTE_ORIGINS: the golden agent, a copy of another
        # route's source, or a right answer's final query), that in words (the source a copy is built on, the
        # run an answer came from), and for a copy the file its query was sent to and how it is built.
        # Its Routes' `content_hash` is the model version the route's `state` holds for.
        ("origin", "varchar", (*golden_rules.ROUTE_ORIGINS, "")), ("origin_from", "varchar", V),
        ("sent_to", "varchar", V), ("built", "varchar", V),
        # `judges` on a route taken from a right answer whose value no script could find in its query's
        # rows: it rests on the judges who called the answer right (golden_rules.ATTESTED_BY_JUDGES).
        ("attested_by", "varchar", (golden_rules.ATTESTED_BY_JUDGES, "")),
        # When the question's routes were run against its golden, as the set's routes line says it: text, so
        # it comes back the same. Its Routes' `at` is when they were stored, which can be long after.
        ("checked_at", "varchar", V)]),
    # ---- the search measure (search-eval build, 2026-12-14): two tables, both written by Score ----
    # One try of one question as the search measure read it (boxes/score_search.reading): a row per
    # Scorecard, question and try. A search check's Scorecard has one row per stored try it sent again
    # (`run` names the answer run whose calls they were); an answer run's Scorecard has one row per
    # question, its own try (`run` is the run itself). So the check's reading and the answer run's own
    # sit in one table, in the same words, and pair on `run` and `qid`. `route_seq` is the `route`
    # row the reading names (the route completed, or for `never` the closest).
    "search_try": (("scorecard_id", "qid", "try_n"), [
        ("scorecard_id", "varchar", V), ("measurement_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("instrument", "varchar", BOX_INSTRUMENTS), ("qid", "varchar", V),
        ("try_n", "integer", V), ("run", "varchar", V), ("split", "varchar", V),
        # Whether the question is a working one (not held out): the headline is said over these.
        ("working", "boolean", V),
        ("search_outcome", "varchar", (*score_rules.SEARCH_STATUSES, score_rules.SEARCH_UNDECIDED)),
        ("route_seq", "integer", V), ("source", "varchar", V), ("source_rank", "integer", V),
        ("missing", "varchar", V), ("first_missing", "varchar", V), ("by_listing", "varchar", V),
        # The needs held by the own card of a source the route joins (score_rules.found_on), joined by commas.
        ("by_join", "varchar", V),
        ("ranked_by", "varchar", V), ("searches", "integer", V), ("listings", "integer", V),
        # The words of the first search; and, when a later search or a listing was needed, the search that
        # fell short just before it, the scope it was sent under and the first fields it returned.
        ("first_search", "varchar", V), ("fell_short", "varchar", V), ("fell_short_scope", "varchar", V),
        ("fell_short_returned", "varchar", V), ("why", "varchar", V),
        # For a question with no route: what it lacks, `definition` (a gap in the model) or `data`.
        ("lacks", "varchar", (*golden_rules.MISSING_LACKS, "")),
        # The missing fields a description that came back names, or a guide the answerer fetched: the
        # agent could read of them without any search or listing returning them, which the measure cannot
        # count as returned.
        ("named_in_docs", "varchar", V),
        # Who picked the fields of this try's answers (measure_rules.PICKED), read from the answers.
        ("picked_by", "varchar", ("model", "none", "degraded", "")),
        # True on a try an older loop's converter made from a search check stored before this measure: the old
        # check sent ONE merged request a question, so the try cannot show a second search or a listing.
        ("converted", "boolean", V),
        # Whether this try's first get_context call was a search that held every field of one route
        # (score_rules.first_call_complete). Empty: not in that count, or stored before it.
        ("first_call_complete", "varchar", (*score_rules.FIRST_CALL_READINGS, "")),
        # The stored values the route's query filters on, how many came back on the field that holds them,
        # and the rest with where each stands (score_rules.value_reading). `values_unknown` says why there is
        # no count. All empty: not in that count, or stored before it. Reported only: no keep rule reads it.
        ("values_needed", "integer", V), ("values_returned", "integer", V), ("values_missing", "varchar", V),
        ("values_unknown", "varchar", (*score_rules.VALUES_UNKNOWN, ""))]),
    # Each field the final query of an answer read, with which call first returned it on the source the
    # query entered (score_rules.field_delivery): the first search, a later search, a listing, or no call.
    # `call_seq` is that call's `seq` among the answer's `tool_call` rows.
    "try_field": (("scorecard_id", "qid", "field"), [
        ("scorecard_id", "varchar", V), ("measurement_id", "varchar", V), ("workflow_run_id", "varchar", V),
        ("target", "varchar", V), ("qid", "varchar", V), ("source", "varchar", V), ("field", "varchar", V),
        ("delivery", "varchar", ("first_search", "later_search", "listing", "no_call")),
        ("call_seq", "integer", V),
        # Which card held the field when a call delivered it (score_rules.FOUND_ON).
        ("found_on", "varchar", (*score_rules.FOUND_ON, ""))]),
    # The server's own trace of each ranked call a search check sent (boxes/measure_rules.trace_of): one
    # row per candidate of each target, in the server's fused rank order. `run_id`, `qid`, `attempt` and
    # `seq` name the call as its `tool_call` row does. `cosine` is the closeness of the target's words to
    # the field's best embedding row (`facet` names the row), `bm25` its keyword score, each with its rank
    # on its own list; a lexical answer has no cosine. `kept`: grouping kept its source and offers it.
    # `served`: the response served it. `picked_by_model`: the server's model picked it (empty when no
    # model picked). `cut_by` says why it was not served (measure_rules.CUT_WORDS). `picking` is how the
    # fields of the answer were picked: judged (by the model), unjudged or degraded. A check of a server
    # that sends no trace has no row here.
    "search_candidate": (("run_id", "qid", "attempt", "seq", "target_index", "entity_id"), [
        ("run_id", "varchar", V), ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("qid", "varchar", V),
        ("attempt", "integer", V), ("seq", "integer", V), ("target_index", "integer", V),
        ("target_type", "varchar", V), ("target_text", "varchar", V), ("picking", "varchar", V),
        ("fused_rank", "integer", V), ("entity_id", "varchar", V), ("kind", "varchar", V), ("source", "varchar", V),
        ("field", "varchar", V), ("cosine", "double", V), ("facet", "varchar", V), ("cosine_rank", "integer", V),
        ("bm25", "double", V), ("keyword_rank", "integer", V), ("kept", "boolean", V), ("served", "boolean", V),
        # Served is of the call: the response held it. for_target says it held it because of this target.
        ("for_target", "boolean", V),
        ("picked_by_model", "boolean", V), ("cut_by", "varchar", (*measure_rules.CUT_WORDS, ""))]),
}

# The stored facts (boxes/facts.py): each a column on the row of the box that owns it, worked out by one
# rule of that box, and `fact_rules` naming each rule and version that made the row's facts. `check_item`
# is one row a question of a check. fill_facts writes them, after every command that stores a row (write_facts).
for _table, _cols in fact_columns.COLUMNS.items():
    SCHEMA[_table][1].extend([*((c, t, V) for c, t, _, _ in _cols), (fact_columns.FACT_RULES, "varchar", V)])
for _item, _ in fact_columns.ITEM_KINDS.values():
    SCHEMA[_item[0]] = (_item[1], [*((c, t, V) for c, t in _item[2]), (fact_columns.FACT_RULES, "varchar", V)])

# ---- The stored tables, and the kinds of row that share one (HISTORY-MODEL-tables-per-box.md) ----
# A value's table holds one row a value, and its items table one row an item. Rows of several kinds that are one
# thing a reader lists together share a table: each kind keeps its own columns, key and allowed values (ROW_KINDS, what
# a writer writes and a reader reads by the kind's name), and its rows say which kind they are in `from_table`.
# Their `key` is the kind's own key after the kind's name ("step|<wf>|3|ended"), so two kinds' rows never collide.
# write() and read_rows() take a kind's name: no writer or reader of a kind knows where it is stored.
MERGED_INTO: dict[str, str] = {
    **dict.fromkeys(("step", "spend", "golden_pin", "candidate_event", "measurement_void", "run_copy",
                     "answer_override", "candidate_run", "judge_check"), "workflow_event"),
    **dict.fromkeys(("check_item", "check_try_run", "check_try_split", "candidate_route"), "check_item"),
    **dict.fromkeys(("search_try", "search_need", "try_field"), "search_try"),
    **dict.fromkeys(("tool_call", "query_run", "replay_call"), "call"),
    **dict.fromkeys(("search_target", "search_hit", "search_candidate"), "call_field"),
    # A Finding of a script, and one of the diagnose agent (an issue): both a Finding, their questions items.
    **dict.fromkeys(("finding", "issue"), "finding")}
# A kind's mark in its batch names, so two kinds' batches of one table never share a file name.
KIND_CODE = {"step": "st", "spend": "sp", "golden_pin": "gp", "candidate_event": "ce", "measurement_void": "mv",
             "run_copy": "rc", "answer_override": "ao", "candidate_run": "cr", "judge_check": "jc",
             "check_item": "ci", "check_try_run": "tr", "check_try_split": "ts", "candidate_route": "cq",
             "search_try": "sy", "search_need": "sn", "try_field": "tf",
             "tool_call": "tc", "query_run": "qr", "replay_call": "rp",
             "search_target": "sg", "search_hit": "sh", "search_candidate": "sc", "finding": "fd", "issue": "is"}
FROM_TABLE = "from_table"
# The record's shape. A record written under another shape is refused, never read in part: a store or a folder
# that holds a table a kind was merged out of (an older loop's `step`, say) is an older record.
RECORD_SCHEMA_VERSION = 3
# Tables an older record shape had whose rows are now columns of another table's row: their files are refused.
MERGED_AWAY = {"set_audit": "workflow", "price_card": "workflow"}
ROW_KINDS = {k: SCHEMA.pop(k) for k in list(MERGED_INTO)}
_DOC_KIND = {"workflow_event": "one thing a workflow run did or recorded", "check_item": "a question of a check, a "
             "run of a side, a side's split, or the routes a change's page reads for a question", "search_try": "a try, a need, or a field under one search verdict",
             "call": "a call an answerer, a search check or a replay made", "call_field": "a search target of a "
             "call, or an entity it returned or ranked", "finding": "a Finding, a script's or the diagnose agent's"}
for _t in dict.fromkeys(MERGED_INTO.values()):
    _cols: dict[str, tuple] = {FROM_TABLE: (FROM_TABLE, "varchar", tuple(k for k, t in MERGED_INTO.items() if t == _t)),
                               "kind_key": ("kind_key", "varchar", V)}
    for _k in (k for k, t in MERGED_INTO.items() if t == _t):
        for _c, _ty, _ in ROW_KINDS[_k][1]:
            if _c in _cols and _cols[_c][1] != _ty:
                raise SystemExit(f"Invalid record.SCHEMA: {_c} is {_cols[_c][1]} in one kind of {_t} and {_ty} in {_k}.")
            _cols.setdefault(_c, (_c, _ty, V))
    SCHEMA[_t] = ((FROM_TABLE, "kind_key"), list(_cols.values()))
del _t, _k, _c, _ty, _cols


STORAGE_DOC = HERE.parent / "reference" / "recording.md"
STORAGE_BEGIN = "<!-- stored tables: generated by record.write_storage_reference() from record.SCHEMA -->"
STORAGE_END = "<!-- end of the stored tables -->"


def storage_reference() -> str:
    """The table of stored tables recording.md shows: each table of record.SCHEMA, its key, how many columns
    it has, and the kinds of row it holds (MERGED_INTO). Written from SCHEMA, so it is never stale
    (record_test checks)."""
    lines = [STORAGE_BEGIN, "", "| Table | One row a | Columns | Kinds of row (`from_table`) |", "|---|---|---|---|"]
    for t, (keys, cols) in sorted(SCHEMA.items()):
        kinds = [k for k, x in MERGED_INTO.items() if x == t]
        one = " and ".join(f"`{k}`" for k in keys) if not kinds else "kind and the kind's key"
        lines.append(f"| `{t}` | {one} | {len(cols)} | {', '.join(f'`{k}`' for k in kinds)} |")
    return "\n".join(lines + ["", STORAGE_END])


def write_storage_reference() -> None:
    """Write storage_reference() into recording.md between its markers."""
    text = STORAGE_DOC.read_text()
    a, b = text.index(STORAGE_BEGIN), text.index(STORAGE_END) + len(STORAGE_END)
    STORAGE_DOC.write_text(text[:a] + storage_reference() + text[b:])


def kind_of(name: str) -> tuple[tuple[str, ...], list[tuple]]:
    """A stored table's or a kind's keys and columns."""
    return SCHEMA[name] if name not in ROW_KINDS else ROW_KINDS[name]


def stored_table(name: str) -> str:
    """The stored table a kind's rows are in (a table is its own)."""
    return MERGED_INTO.get(name, name)


def as_stored(kind: str, row: dict) -> dict:
    """A kind's checked row as its stored table holds it: `from_table` names the kind, the key is the kind's
    key after its name, and every other kind's column is empty."""
    t = MERGED_INTO[kind]
    return {**dict.fromkeys(table_columns(t)), **row, FROM_TABLE: kind, "kind_key": row["key"], "key": f"{kind}|{row['key']}"}


def as_kind(kind: str, row: dict) -> dict:
    """A stored row of a shared table as its kind holds it: the kind's columns, its own key."""
    return {"key": row.get("kind_key") or str(row.get("key") or "").split("|", 1)[-1],
            **{c: row.get(c, "") for c, _, _ in ROW_KINDS[kind][1]}}


# The package that holds every target's history in an environment (the history
# package): the history model over these tables, its app, and each quality
# target's frozen truth model under truth/<target>/. One per environment,
# readable by modelers only, never a target and never served to an answerer.
# Defined in check_contamination.py, which voids an answer that names it.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
from check_contamination import HISTORY_PACKAGE  # noqa: E402


# The text columns of a run's rows, and the most characters each holds. A
# longer value is cut, and ends with CUT.
STORED_TEXT = {("candidate", "title"): 200, ("candidate", "summary"): 2000, ("step", "label"): 120,
               ("answer_override", "reason"): 500, ("build", "error"): 1000,
               ("tool_call", "arguments"): 16000, ("tool_call", "error"): 4000,
               ("search_target", "search_text"): 1000, ("search_candidate", "target_text"): 1000, ("host_build_unit", "message"): 2000,
               ("host_build", "error"): 1000, ("decision", "explanation"): 2000, ("decision", "detail"): 8000, ("candidate", "why"): 2000, ("candidate", "attested_source"): 500,
               ("candidate", "overfit_why"): 1000,
               ("workflow", "caveat"): 2000, ("workflow", "skip_reason"): 2000,
               ("workflow", "label"): 400, ("candidate_event", "reason"): 1000,
               ("step", "why"): 1000, ("measurement_void", "why"): 1000,
               # An answer's own text, beside its item and verdict (the whole is in their JSON).
               ("measurement_item", "final_query"): 16000, ("measurement_item", "answer_text"): 16000,
               ("measurement_item", "query_text"): 16000,
               ("verdict", "judge_reason"): 4000, ("query_run", "query"): 16000, ("query_run", "error"): 4000}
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
    who = {"baseline": "Baseline", "candidate": f"Candidate {cand}", "confirm": f"After: candidate {cand} built and replayed"}.get(role)
    if confirm:
        who = f"After: every question, with the kept changes (through candidate {cand})"
    parts = [p for p in (slice_, "focus" if selection == "focus" else "") if p]
    return ((f"{who}, run {side}" if who else f"Run {side}") + f" of check {check_n}"
            + (f" ({', '.join(parts)})" if parts else ""))


# A refusal a script acts on carries a reason code, and the script reads the
# code, never the words: words are rewritten, and a script that matched them
# then lets the refusal through (optimize.py looked for "key audit could not
# run" after R said "golden audit could not run", and a run whose last audit
# failed exited 0).
#
# SAFETY_REFUSALS: the ones an unattended run must stop for and report as a
# safety stop (optimize.EXIT_SAFETY). A refusal whose words name a safety
# matter (SAFETY_WORDS) must carry one of these codes (record_test
# RefusalCodeTest), and each is raised through R's own code in
# optimize_test SafetyStopTest. Add a code here, its words to SAFETY_WORDS
# when they are new, and its case to that test.
SAFETY_REFUSALS = {
    "golden_read": "the golden audit found a call that named a place a held-out golden is kept: the run is void",
    "golden_audit_failed": "the golden audit could not run, so nothing shows the held-out goldens were left alone",
    "lock_held": "another conductor holds the run's lock",
    "lock_unwritable": "the run's lock could not be written, so nothing keeps a second conductor out",
}
SAFETY_WORDS = ("held-out golden", "golden audit", "run is void", "conductor holds", "run's lock")
# The other codes a script reads: the budget (a step's stop reason), the keep
# rule asking for a written reason (decide_rules.REASONS), and each gate a
# reason may pass (CANDIDATE_GATES), which a refusal at that gate carries.
REFUSAL_CODES = {**SAFETY_REFUSALS,
                 "budget_reached": "the step would pass the run's budget",
                 "needs_reason": "the keep rule asks for a written reason before it keeps the edit",
                 **{g: "a gate a reason may pass" for g in CANDIDATE_GATES}}


class Refused(SystemExit):
    """A verb refused: exit 1 with the reason and a Fix line. `reason` is its
    reason code (REFUSAL_CODES) when a script acts on this refusal; it is the
    last line of the message too, for a script that runs R as a command.
    (SystemExit's own `code` is the message, so the code is not named that.)"""

    def __init__(self, why: str, fix: str, reason: str = ""):
        if reason and reason not in REFUSAL_CODES:
            raise ValueError(f"Invalid refusal reason code {reason!r}: expected one of record.REFUSAL_CODES. "
                             f"Fix: add it to the list, with its test, or use one that is there.")
        super().__init__(f"Refused: {why}\nFix: {fix}" + (f"\nReason code: {reason}" if reason else ""))
        self.reason = reason


def columns(table: str) -> list[str]:
    """A kind's or a stored table's columns, `key` first: a kind's when the name is both (`check_item`)."""
    return ["key", *(c for c, _, _ in kind_of(table)[1])]


def table_columns(table: str) -> list[str]:
    """A stored table's columns as stored, `key` first."""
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


def check_row(table: str, row: dict, stored: bool = False) -> dict:
    """Refuse a value outside a column's allowed set; fill `key`. `stored`: `table` names a stored table, not a
    kind of the same name."""
    keys, cols = SCHEMA[table] if stored else kind_of(table)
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


def table_name(table: str, batch: str, stored: bool = False) -> str:
    """A batch's file name, without its suffix. A kind of a shared table (ROW_KINDS) is written in that table's
    batches, its own mark (KIND_CODE) first; `stored`: `table` names the stored table, not a kind."""
    if table in ROW_KINDS and not stored:
        table, batch = MERGED_INTO[table], f"{KIND_CODE[table]}_{batch}"
    name = f"{PREFIX}{table}__{slug(batch)}"
    if not NAME.match(name):
        raise SystemExit(f"Table name {name!r} is {len(name)} characters, over 63, or not a plain name.")
    return name


# Loading in batches (`R begin --origin hosted`). Each verb still writes its
# own CSV, one per batch, which every local reader uses; but it prints no load
# line. `R flush`, once a turn, prints what to load: each table's batches
# merged into one table per flush. A hosted load
# takes about 13 seconds a table, so this cuts a run's loading by the number of
# batches merged.
BATCHING = ".batching"   # in <out>: present when loads wait for R flush
WRITTEN = ".written"     # every batch CSV written, in order
FLUSHED = ".flushed"     # every batch CSV R flush has printed


# A strict write refuses a row whose columns differ from the table's: a
# column it lacks, or one the table does not have. Without it a missing column is null and an unknown
# one is dropped without a word, so a misspelt column name loses its value:
# R_REFUSE_UNKNOWN_COLUMNS=1 refuses an unknown column in every write
# (record_test sets it), while a writer may still leave a column out.
REFUSE_UNKNOWN_COLUMNS = "R_REFUSE_UNKNOWN_COLUMNS"


def row_mismatch(fields: list[str], row: dict) -> str | None:
    """Why `row` does not have exactly `fields`, or None."""
    extra, missing = sorted(set(row) - set(fields)), sorted(set(fields) - set(row))
    if not (extra or missing):
        return None
    return "; ".join(x for x in (f"not a column: {', '.join(extra)}" if extra else "",
                                 f"missing: {', '.join(missing)}" if missing else "") if x)


def write_csv(path: pathlib.Path, fields: list[str], rows: list[dict], strict: bool = False) -> None:
    if strict:
        for i, r in enumerate(rows):
            why = row_mismatch(fields, r)
            if why:
                raise SystemExit(f"Invalid row {i + 1} of {path.name}: {why}. Expected exactly the columns "
                                 f"{', '.join(fields)}. Fix: write every column, null where unknown, "
                                 f"and no other.")
    # Written beside it, then renamed over it: a run killed mid-write leaves
    # the old file whole, never a half batch that reads as complete.
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            for r in rows:
                w.writerow({k: ("true" if v is True else "false" if v is False else v) for k, v in r.items()})
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def load_line(path: pathlib.Path, table: str, rows: int) -> str:
    sha, md5 = digests(path)
    return json.dumps({"table": path.stem, "dir": str(path.parent), "filename": path.name,
                       "size_bytes": path.stat().st_size, "sha256": sha, "content_md5": md5, "rows": rows,
                       "keyed_table": record_tables("hosted")[table][2], "load_key": list(LOAD_KEYS[table])})


def shipped(out: pathlib.Path) -> set[str]:
    """The batch files a push loaded or a flush printed."""
    names: set[str] = set()
    for f, cut in ((out / ".loaded", True), (out / FLUSHED, False)):
        if f.is_file():
            names |= {(l.split("\t")[0] if cut else l) for l in f.read_text().splitlines() if l.strip()}
    return names


# What `write` adds to the name of a batch written again after it was loaded.
REWRITE_MARK = re.compile(r"(?:_w\d+)+$")


def write(out: pathlib.Path, table: str, batch: str, rows: list[dict], strict: bool = False,
          stored: bool = False) -> None:
    """Write one batch of `table`'s rows. `strict` refuses a row that lacks
    one of the table's columns or has one it does not; otherwise a missing
    column is null, and an unknown one is dropped unless the environment
    sets REFUSE_UNKNOWN_COLUMNS to 1."""
    if not rows:
        return
    # `stored`: the rows are already as their stored table holds them (write_stored).
    kind = table if table in ROW_KINDS and not stored else None
    if kind:
        table, batch = MERGED_INTO[kind], f"{KIND_CODE[kind]}_{batch}"
    name = table_name(table, batch, stored=True)
    if strict or os.environ.get(REFUSE_UNKNOWN_COLUMNS) == "1":
        for i, r in enumerate(rows):
            fields = (columns(kind) if kind else table_columns(table))[1:]
            # Not strict: only a column the table lacks is refused.
            why = row_mismatch(fields, r if strict else {**dict.fromkeys(fields), **r})
            if why:
                raise SystemExit(f"Invalid {kind or table} row {i + 1} in batch {batch}: {why}. Fix: write every "
                                 f"column of record.SCHEMA[{kind or table!r}], null where unknown, and no other.")
    rows = ([as_stored(kind, check_row(kind, dict(r))) for r in rows] if kind
            else [check_row(table, dict(r), stored=True) for r in rows])
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{name}.csv"
    if path.is_file() and path.name in shipped(out):
        tmp = out / f".{name}.new"
        write_csv(tmp, table_columns(table), rows)
        if tmp.read_bytes() == path.read_bytes():
            tmp.unlink()
            return
        # Counted from the batch's own name: a rewrite of `<batch>_w2` is `<batch>_w3`. Added to the rewrite's
        # name it would be `_w2_w2`, and a few rewrites later no table can be named that.
        batch, n = REWRITE_MARK.sub("", batch), 2
        while (out / f"{table_name(table, f'{batch}_w{n}', stored=True)}.csv").exists():
            n += 1
        name = table_name(table, f"{batch}_w{n}", stored=True)
        path = out / f"{name}.csv"
        tmp.rename(path)
    else:
        write_csv(path, table_columns(table), rows)
    with (out / WRITTEN).open("a") as f:
        f.write(path.name + "\n")
    if (out / BATCHING).exists():
        print(f"# {name}: written; R flush prints it to load", file=sys.stderr)
        return
    print(load_line(path, table, len(rows)), flush=True)


def write_stored(out: pathlib.Path, table: str, batch: str, rows: list[dict]) -> None:
    """Write a stored table's batch whose rows are already as stored (a shared table's file written again whole,
    each kind's row as its kind wrote it): each row is checked as its table, not as a kind."""
    write(out, table, batch, [{k: v for k, v in r.items() if k != "key"} for r in rows], stored=True)


# ---------------------------------------------------------------- batch names
# Every batch name encodes what `begin --resume` needs, so state can be
# rebuilt from table names alone.

def role_code(role: str, cand: int | None) -> str:
    return {"baseline": "b", "candidate": f"c{cand}", "confirm": f"f{cand}"}.get(role, "n")


def step_batch(wf: str, seq: int, event: str, task: str = "", command: bool = False) -> str:
    if event == "ended":
        return f"{wf}_{seq}_e"
    if event == "voided":
        return f"{wf}_{seq}_v"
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


def rerun_label(wf: str, cand: int, round_: int, side: str, i: int, taken: set[str] = frozenset()) -> str:
    """A rerun of candidate `cand`'s chosen questions: round, model (b the
    base, c the candidate) and which of the round's runs. A label `taken`
    already (a measurement recorded under it: voided, or not complete) gets
    the next free suffix, `-2`, `-3`, so a run id is never used twice."""
    label = f"q-{wf}-c{cand}r{round_}{side[0]}{i}"
    k = 1
    while (label if k == 1 else f"{label}-{k}") in taken:
        k += 1
    return label if k == 1 else f"{label}-{k}"


def latency_label(wf: str, n: int) -> str:
    return f"l-{wf}-{n}"


def measurement_batch(label: str, role: str, cand: int | None) -> str:
    return f"{label}_{role_code(role, cand)}"


def candidate_id(wf: str, n: int) -> str:
    return f"{wf}_c{n}"


# A workflow run's id: the second it began (UTC) and six random hex digits,
# `261204070312_3fa9c1`. It names no target (`target` is a column on every
# row), so two targets, or two runs in one second, never share an id; an id
# that named the target and the minute did, and the keyed tables kept one run.
WORKFLOW_ID = re.compile(r"(\d{12})_[0-9a-f]{6}")


def random_hex() -> str:
    return os.urandom(3).hex()


def workflow_id(at: datetime.datetime) -> str:
    return at.strftime("%y%m%d%H%M%S") + "_" + random_hex()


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
                          "R begin --task <task> --target <target>, or R begin --resume <W> --rows <dir>")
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


def resumed_tag(st: State) -> str:
    """A resumed run's counters for batch names start again from what its
    rows say, so a name it writes could be one an earlier machine wrote:
    a resumed run's batch names carry a tag of their own."""
    return f"_r{st['tag']}" if st.get("tag") else ""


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
    JSON lines of the tables written; with `capture` it is returned instead.
    Tests replace this function."""
    argv = expand(words, env_file)
    if capture:
        # Returned, not printed: the caller prints what is true of what it decides.
        p = subprocess.run(argv, stdout=subprocess.PIPE, text=True)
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


# Every run R starts is one step of a workflow: its report leaves out the commands and the run folder's
# path a conductor does not use here, and points a doubted golden at what R says (run_baseline.py).
CONDUCTED = "--conducted"


def eval_run(a, label: str) -> list[str]:
    """The start of every `EVAL run` R makes. The run folder is passed as
    --out: the eval run otherwise writes under eval.toml's workdir, and R
    reads it under --workdir when one is given."""
    from boxes import pin_rules
    index = pathlib.Path(a.out) / pin_rules.INDEX_FILE
    return ["EVAL", "run", "--set", str(a.set_dir), "--label", label, "--out", str(run_dir(a, label)), CONDUCTED,
            # The state of the search index R read before this run (index_whole): the run keeps it.
            *(["--search-index-file", str(index)] if index.is_file() else [])]


def paid_for(run: pathlib.Path) -> tuple[int, int]:
    """(answers, verdicts) saved in a run's folder: an answer is a question's
    transcript, a verdict the judge's saved reply or the code scorer's. They
    are what `EVAL run --rebuild` reads, with no model call."""
    art = run / "artifacts"
    answers = [d for d in (art.iterdir() if art.is_dir() else [])
               if d.is_dir() and (d / "answerer.jsonl").is_file()]
    return len(answers), sum(1 for d in answers
                             if (d / "judge.md").is_file() or (d / "code_score.json").is_file())


def stopped_after_paying(a, run: pathlib.Path, asked: int) -> tuple[str, str] | None:
    """(what happened, what to do) for a run that stopped before it recorded
    how it ended, though every answer it was asked for is saved in its
    folder: the answers, and the verdicts when there are any, were paid for.
    Measuring again would pay for them again, so the fix is the rebuild from
    what is saved, which calls no answerer; with no verdict saved it is
    `--rejudge`, which pays for the judging only. None for a run that ended
    by its own account (complete, incomplete, aborted) or that is short of
    answers: that one is run again."""
    try:
        status = json.loads((run / "run.json").read_text()).get("status")
    except (OSError, ValueError):
        return None
    answers, verdicts = paid_for(run)
    if status is not None or not answers or answers < asked:
        return None
    how = "--rebuild" if verdicts else "--rejudge"
    cost = ("It calls no model" if verdicts else "It pays for the judging only, not for the answers")
    return (f"{run.name} stopped before it recorded how it ended, after {answers} answer(s) and {verdicts} "
            f"verdict(s) were paid for and saved in {run}. Measuring it again would pay for them again.",
            f"rebuild the run from what is saved: R exec -- EVAL run --set {shlex.quote(str(a.set_dir))} "
            f"--label {run.name} --out {shlex.quote(str(run))} {how} --skip-golden-check --no-coverage {CONDUCTED}. "
            f"{cost}. "
            f"Then the same R measure command again: it records the rebuilt run and asks nothing again. If the "
            f"rebuild stops the same way, the fault is in the scripts: report it, and R check --abandon drops "
            f"the check")


def batch_names_run(f: pathlib.Path, run_id: str) -> bool:
    """Whether a batch file holds a row of the run labelled `run_id`."""
    with f.open(newline="") as fh:
        return any(r.get("run_id") == run_id for r in csv.DictReader(fh))


def set_aside_unfinished(a, run: pathlib.Path, asked: int = 0) -> None:
    """Move a run that ended incomplete or aborted out of runs/, so the next
    R measure runs it again under the same label instead of re-reading it.
    Its folder is kept, in <workdir>/set-aside/; the rerun writes the
    label's measurement rows again, with the new status, and the store keeps
    the first run's under <label>-<k> (Store.keep_replaced). A rerun of a
    candidate's questions never reaches here with a recorded label:
    rerun_label gives the next try a label of its own. A run that stopped
    with every answer of its `asked` questions paid for is not set aside:
    it is refused, with the free rebuild as the fix (stopped_after_paying)."""
    if not (run / "run.json").is_file():
        return
    try:
        status = json.loads((run / "run.json").read_text()).get("status")
    except (OSError, ValueError):
        status = "unreadable"
    if status == "complete":
        return
    paid = stopped_after_paying(a, run, asked) if asked else None
    if paid:
        raise Refused(*paid)
    # A judgement of this run is keyed on its label, and the run made again takes the label: it would read as a
    # judgement of the new run's answers (Store.keep_replaced copies the run's own rows, not these).
    judged = [t for t in ("answer_override", "measurement_void", "judge_check")
              if read_rows(pathlib.Path(a.out), t, run_id=run.name)]
    if judged:
        raise Refused(f"{run.name} ended {status!r} and would be measured again under the same label, but "
                      f"{' and '.join(judged)} row(s) name it. They judged this run's answers, and would be read as "
                      f"the new run's.",
                      "R check --abandon drops this check; the next R measure measures under new labels")
    # Rows of this run already stored (a push loaded them, or a flush printed them for the host) cannot be taken
    # back: a keyed load never deletes a row, and a new write of a stored batch goes to a batch of its own. Any row
    # the run made again does not write over (a search call it no longer makes) would stay under the label and read
    # as the new run's.
    out = pathlib.Path(a.out)
    stored = [f for f in sorted(shipped(out)) if (out / f).is_file()
              and batch_names_run(out / f, run.name)]
    if stored:
        raise Refused(f"{run.name} ended {status!r} and would be measured again under the same label, but "
                      f"{len(stored)} batch(es) of its rows are already stored ({stored[0]}"
                      + (", ..." if len(stored) > 1 else "") + "). A stored row cannot be taken back, so any the "
                      "new run does not write again would read as the new run's.",
                      "R check --abandon drops this check; the next R measure measures under new labels")
    aside = workdir(a) / "set-aside"
    aside.mkdir(parents=True, exist_ok=True)
    k = 1
    while (aside / f"{run.name}-{k}").exists():
        k += 1
    run.rename(aside / f"{run.name}-{k}")
    print(f"# {run.name} was {status!r}: moved to {aside / f'{run.name}-{k}'} and run again.",
          file=sys.stderr)


def fill_facts(rows_dir: pathlib.Path, to: pathlib.Path | None = None, at: str | None = None,
               whole: bool = True, stored: Callable[[str], list[dict]] | None = None,
               run: str | None = None) -> dict[str, int]:
    """Work out every stored fact of the record in `rows_dir` from its stored
    rows (boxes/facts.derive) and write it on the row that owns it, with the
    rules and versions that made it (`fact_rules`). Returns how many rows of
    each table changed.

    With no `to`, the rows are written where they are: each batch file that
    holds a changed row is written again under its own name, as any writer
    writes a row again, so a later write of the row by its own writer still
    comes after it. Only R's batches can be written that way. With `to`, the
    whole record is written to that folder: each table that holds a fact as
    one batch, facts filled, and every other table's files as they are. That
    is how a stored record (a Parquet store, which is one file a table) is
    rebuilt after a rule changed.

    `whole` says the folder holds the target's whole record. Without it, the
    facts that span runs (facts.CROSS_RUN) are not written: each such column
    keeps what the row holds, the row's `fact_rules` names its rule as
    pending, and each run's row says `facts_pending`.

    `stored` reads rows stored outside `rows_dir`: the rows a resume read from a folder of its own
    (`R begin --resume --rows`). They are read before the folder's own rows, which are newer and win.

    `run` is the open workflow run. A row of that run that no batch of R's in `rows_dir` holds (one a resume
    fetched, into a subfolder or the `stored` folder) is written, when a fact of it changed, in a batch of
    its own (facts_batch) that sorts before every batch of its table: a later write of the row by its own
    writer is then read, and loaded, after it. A row of another run, or of no run, is never written: its
    owner writes it. With no `run`, no such row is written."""
    seen: dict[str, list[dict]] = {}

    def merged(table: str) -> list[dict]:
        # Each row once, by its key: a stored row first, a row of the folder after it.
        if table not in seen:
            out: dict[object, dict] = {}
            for r in [*(stored(table) if stored else []), *read_rows(rows_dir, table)]:
                k = r.get("key") or tuple(str(r.get(c) or "") for c in kind_of(table)[0])
                out.pop(k, None)
                out[k] = r
            seen[table] = list(out.values())
        return seen[table]
    got = fact_columns.derive(merged, at or now())
    # Every row the fill writes from is read before anything is written.
    for t in (*fact_columns.COLUMNS, *fact_columns.ITEM_KINDS):
        merged(t)
    if not whole:
        got = fact_columns.within_run(got)
    changed: dict[str, int] = {}

    def filled(table: str, r: dict) -> dict:
        key = tuple(str(r.get(k) or "") for k in kind_of(table)[0])
        facts_ = got.get(table, {}).get(key)
        row = {c: (None if r.get(c) in ("", None) else r.get(c)) for c in columns(table)[1:]}
        if facts_ is None:
            return row
        # A fact the rules no longer give this row (a change whose every try was voided has no effect) is empty,
        # never what an earlier fill wrote. A fact that spans runs is left as stored when the folder is not the
        # whole record (within_run took it out).
        cross = () if whole else fact_columns.CROSS_RUN.get(table, ())
        cleared = {c: None for c, *_ in fact_columns.COLUMNS[table] if c not in cross}
        new = {**row, **cleared, **facts_, fact_columns.FACT_RULES: fact_columns.rules_of(table, whole, facts_)}
        if any(cell(new[c]) != cell(row[c]) for c in new):
            changed[table] = changed.get(table, 0) + 1
        return new

    def cell(v: object) -> str:
        # A value as its file holds it, and a number in one form: 1, 1.0 and "1.0" are the same cell.
        if v is None or isinstance(v, bool):
            return "" if v is None else "true" if v else "false"
        if isinstance(v, str) and not re.fullmatch(r"-?\d+(\.\d+)?(e-?\d+)?", v):
            return v  # text, a name that only looks like a number ("nan", "inf") included
        n = float(v)  # type: ignore[arg-type]
        return str(v) if not math.isfinite(n) else str(int(n)) if n == int(n) else repr(n)
    # The kinds of row whose every column is a fact (check_item, candidate_route), each written whole.
    items_of = {kind: [{**r, fact_columns.FACT_RULES: fact_columns.rules_of(kind)} for _, r in sorted(got[kind].items())]
                for kind in fact_columns.ITEM_KINDS}
    with contextlib.redirect_stdout(io.StringIO() if to else sys.stdout):
        if to:
            to.mkdir(parents=True, exist_ok=True)
            for f in sorted(f for f in rows_dir.rglob("*") if f.is_file() and not f.name.startswith(".")):
                # A table that holds no fact is copied as it is stored: its rows are not written again, so
                # what the set sealed by content (a case, a golden) is byte for byte what it was.
                # A shared table is copied too: it holds other kinds' rows, and its facts' kinds are written
                # after it, so their rows replace the copied ones by key.
                if table_of(f) and (table_of(f) not in fact_columns.COLUMNS and table_of(f) not in fact_columns.ITEM_KINDS
                                    or table_of(f) in MERGED_INTO.values()):
                    shutil.copy2(f, to / f.name)
            for table in fact_columns.COLUMNS:
                write(to, table, "rebuilt", [filled(table, r) for r in read_rows(rows_dir, table)])
            for kind, items in items_of.items():
                write(to, kind, "rebuilt", items)
                changed[kind] = len(items)
            return changed
        for table in fact_columns.COLUMNS:
            home = stored_table(table)
            files = sorted((f for f in rows_dir.glob(f"{PREFIX}{home}__*.csv") if table_of(f) == home), key=name_order)
            # Only the row a key is read from (the last batch that holds it) is filled. An older batch's row of the
            # key (a run's workflow row before its caveat was written) is left as it is: written again, it would be
            # loaded after the newer one and a keyed load would keep it.
            last: dict[str, pathlib.Path] = {}
            for f in files:
                with f.open(newline="") as fh:
                    for r in csv.DictReader(fh):
                        last[r.get("key") or ""] = f
            for f in files:
                with f.open(newline="") as fh:
                    rows = list(csv.DictReader(fh))
                before = changed.get(table, 0)
                if table in ROW_KINDS:
                    # A kind's rows in its shared table: only its own are filled, every other kind's row as it is.
                    mine = [r.get(FROM_TABLE) == table and last.get(r.get("key") or "") == f for r in rows]
                    rows = [as_stored(table, {**filled(table, as_kind(table, r)), "key": as_kind(table, r)["key"]}) if m
                            else {c: (None if r.get(c) in ("", None) else r.get(c)) for c in table_columns(home)}
                            for r, m in zip(rows, mine)]
                    if changed.get(table, 0) > before:
                        write_stored(rows_dir, home, f.stem[len(PREFIX) + len(home) + 2:], rows)
                    continue
                rows = [filled(table, r) if last.get(r.get("key") or "") == f else
                        {c: (None if r.get(c) in ("", None) else r.get(c)) for c in columns(table)[1:]} for r in rows]
                if changed.get(table, 0) > before:
                    write(rows_dir, table, f.stem[len(PREFIX) + len(table) + 2:], rows)
            # A row of the open run that no batch of R's here holds (a row a resume fetched): written when it
            # changed. A row of another run, or of none, is its owner's to write. A row with no key is no row of
            # the record (a host's marker row). A kind's row is keyed after its kind's name in its table (as_stored).
            here = {k.split("|", 1)[-1] for k in last if k.startswith(f"{table}|")} if table in ROW_KINDS else last
            new = [x for r in merged(table) if run and r.get("workflow_run_id") == run
                   and r.get("key") and r["key"] not in here
                   for x in [filled(table, r)] if any(cell(x[c]) != cell(r.get(c)) for c in x)]
            if new:
                write(rows_dir, table, facts_batch(rows_dir, table), new)
        for kind, items in items_of.items():
            was = merged(kind)
            if [{k: cell(v) for k, v in r.items()} for r in items] != [{k: r.get(k, "") for k in x} for r, x in zip(was, items)] \
                    or len(was) != len(items):
                write(rows_dir, kind, "facts", items)
                changed[kind] = len(items)
    return changed


# The batch a fill writes a row in that no batch of R's held (fill_facts): `0f<n>`, which sorts before every
# other batch of its table (name_order compares the number 0 with a run id's number, and a shorter name first).
FACTS_BATCH = "0f"


def facts_batch(out: pathlib.Path, table: str) -> str:
    """The next FACTS_BATCH name of `table` in `out`: a new one each fill, so no fill writes over another's rows."""
    pre = f"{KIND_CODE[table]}_" if table in ROW_KINDS else ""
    used = [int(m.group(1)) for f in out.glob(f"{PREFIX}{stored_table(table)}__{pre}{FACTS_BATCH}*.csv")
            for m in [re.match(rf"{re.escape(PREFIX + stored_table(table))}__{pre}{FACTS_BATCH}(\d+)", f.name)] if m]
    return f"{FACTS_BATCH}{max(used, default=0) + 1}"


def written_count(out: pathlib.Path) -> int:
    """How many batches R has written in `out` (WRITTEN): grows with every write."""
    try:
        return len((out / WRITTEN).read_text().splitlines())
    except OSError:
        return 0


def write_facts(a) -> None:
    """Write the facts the rows a command just stored changed, each on the row that owns it, by its owner's
    rule (boxes/facts.py; fill_facts). Every R command that stores a row calls this before it returns (main),
    so a fact is written when its owner decides it: a candidate's status when R decide stores the decision,
    a check's questions when R check stores it, a step's reading when the step ends. A page read while the
    run goes reads them; it is not left for `R end`. The same for a local record and a hosted one: on a
    hosted one each batch written again is printed as a load, as any batch is. A record stored before this
    is filled with fill_facts.py.

    What the facts are worked out from is the rows this out folder holds. A local record's folder holds the
    target's record; when two runs wrote to two folders, the push to their one store works the facts out
    again over the whole store (local_load). A hosted one's holds this run's rows only: what this computer
    wrote, and the rows a resume fetched (into the folder, or the folder `--rows` named). A row of this run
    that a resume fetched is written again, in a batch of its own, when a fact of it changes (fill_facts).
    No row of another run is ever written. So on a hosted record the facts that span runs (facts.CROSS_RUN:
    the kept changes numbered across a target, the current search check, the recently asked window, ...)
    are not written: they keep what the row holds, its `fact_rules` says pending, and the run's row says
    `facts_pending`, which its page shows. fill_facts.py over the whole record fills them.

    A fill that fails leaves the command's own rows stored and every fact as it was. The open run's row is
    then written again saying `facts_pending`, so a reader can tell a fact not filled from a fact the rules
    gave; the next fill that succeeds writes it false again."""
    out = pathlib.Path(a.out)
    if not any(out.glob(f"{PREFIX}*.csv")):
        return
    local = False
    try:
        local = holds_whole_record(out)
        if local:
            # A local record's batches are loaded by nobody: their load lines are not printed.
            with contextlib.redirect_stdout(io.StringIO()):
                fill_facts(out, whole=True)
        else:
            fill_hosted_facts(out)
    except (KeyError, ValueError, TypeError, OSError) as exc:
        print(f"# The stored facts were not filled ({type(exc).__name__}: {exc}). Fix: python3 "
              f"{HERE / 'fill_facts.py'} {shlex.quote(str(out))}" + ("" if local else " --run-only"),
              file=sys.stderr)
        try:
            st = State.load(out)
            if st.get("workflow"):
                with contextlib.redirect_stdout(io.StringIO()) if local else contextlib.nullcontext():
                    write_workflow_row(a, st, {"facts_pending": True})
                st.save()
        except (KeyError, ValueError, TypeError, OSError) as again:
            print(f"# The run's row could not say its facts are pending ({type(again).__name__}: {again}).",
                  file=sys.stderr)


def fill_hosted_facts(out: pathlib.Path) -> None:
    """write_facts on a hosted record: this run's rows, and the rows a resume read from a folder outside `out`
    (`R begin --resume --rows`). The facts that span runs stay pending (whole=False)."""
    st = State.load(out)
    fetched = pathlib.Path(st["rows_dir"]) if st.get("rows_dir") else None
    if fetched and (not fetched.is_dir() or fetched.resolve().is_relative_to(out.resolve())):
        fetched = None  # gone, or inside `out`, where fill_facts reads it already
    fill_facts(out, whole=False, stored=(lambda t: read_rows(fetched, t)) if fetched else None,
               run=st.get("workflow") or None)


def holds_whole_record(out: pathlib.Path) -> bool:
    """Whether the out folder holds the target's whole record, so every fact can be worked out from it. A local
    record's does. A hosted run's holds its own rows only (write_facts)."""
    return (read_rows(out, "workflow") or [{}])[-1].get("origin") == "local" and not (out / BATCHING).exists()


def need_dir(path: pathlib.Path, what: str) -> pathlib.Path:
    if not (path / "run.json").is_file():
        raise Refused(f"{what} {path.name} is not here ({path}): it was on another machine, or "
                      f"did not finish.", "measure the baseline again (R measure), then go on")
    return path


# ---------------------------------------------------------------- steps

def write_step(a, st: State, seq: int, event: str, task: str, command: bool = False,
               status: str = "", reason: str = "", run_id: str = "", label: str = "", why: str = "") -> None:
    write(a.out, "step", step_batch(st.wf, seq, event, task, command), [{
        **base_row(st), "seq": seq, "task": task, "kind": TASK_KIND[task], "event": event,
        "at": now(), "status": status, "reason": reason, "run_id": run_id, "command": command,
        "label": clip("step", "label", label or ("" if command else TASK_LABEL[task]), one_line=True),
        "why": clip("step", "why", why, one_line=True)}])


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
        status, reason = loop_rules.command_status(rc)
        write_step(a, st, seq, "ended", task, command=True, status=status, reason=reason, run_id=run_id, label=label)
    return rc, out, seq


def run_started(wf: str) -> str:
    """When workflow run `wf` started, from its id (UTC, to the second), as a
    Malloy timestamp literal takes it: the start of this run's own asks in
    the logs (`sample-logs`)."""
    m = WORKFLOW_ID.fullmatch(wf)
    if not m:
        return ""
    return datetime.datetime.strptime(m[1], "%y%m%d%H%M%S").strftime("%Y-%m-%d %H:%M:%S")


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
        watched = watched_environment(base)
    except (OSError, ValueError) as exc:
        print(f"# cannot read {base}'s watch mode ({exc}): check that it watches {env} before the "
              f"first edit", file=sys.stderr)
        return
    if watched == env:
        return
    now_ = f"it watches {watched}" if watched else "it is not in watch mode"
    raise Refused(f"the model server at {base} does not watch {env} ({now_}). An improve loop edits the "
                  f"target's files and reloads them; a published version never changes, so a reload "
                  f"answers it unchanged and every candidate would measure the base.",
                  f"stop it, then start it watching: python3 eval.py serve model --set {a.set_dir} "
                  f"--watch-env {env} (on a release before 0.28.0, add --reinit once when the package "
                  f"was first loaded without watching). See reference/optimizing-locally.md")


def watched_environment(base: str) -> str | None:
    """The environment the Publisher at `base` watches, or None when it watches none. `GET /status`
    names it as `watchedEnvironment`; a server older than 0.27.0 leaves that out and answers
    `GET /watch-mode/status` instead, a route 0.27.0 removed. Raises when `/status` cannot be read."""
    status = publisher_rest.get_json(base, "api/v0/status")
    if isinstance(status, dict) and status.get("watchedEnvironment"):
        return status["watchedEnvironment"]
    try:
        old = publisher_rest.get_json(base, "api/v0/watch-mode/status")
    except (OSError, ValueError):  # 0.27.0 or newer: nothing is watched
        return None
    if isinstance(old, dict) and old.get("enabled"):
        return old.get("environmentName") or None
    return None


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


def seal_held_out(a) -> None:
    """Move the set's holdout and test goldens out of its working copy, before
    the conductor reads it (ledger.seal_set): a set imported or built here,
    rather than pulled, still holds them. Says how many it moved, no more."""
    import ledger
    n = ledger.seal_set(a.set_dir)
    if n:
        print(f"# sealed {n} held-out key(s) and record(s) of {a.set_dir} in {a.set_dir / ledger.SEALED}: "
              f"the conductor reads the dev goldens only", file=sys.stderr)


# ---------------------------------------------------------------- what the conductor reads

# The working questions, which the conductor reads one by one: Propose's list.
WORKING_SPLITS = propose_rules.WORKING_SPLITS


def check_lines(a, st: State, n: str, ck: dict, splits: dict[str, str], per_question: bool) -> tuple[list, dict]:
    """One check's scores for each group, and the working questions' verdicts
    in its runs. A holdout or test question is counted, never named."""
    lines, verdicts = [], {}
    for side in ("a", "b"):
        runs = []
        for label in ck.get(side) or []:
            try:
                runs.append(with_summary(a, {"label": label}, st.get("rows_dir")))
            except SystemExit:
                continue
        if runs:
            lines.append(f"  run {side}: {ranges_line(runs)}")
        if per_question:
            for r in runs:
                for q, v in (r.get("verdicts") or {}).items():
                    if splits.get(q, "") in WORKING_SPLITS:
                        verdicts.setdefault(q, []).append(answer_outcome(v))
    return lines, verdicts


def show_report(a, st: State) -> dict:
    """What `R show` prints, as data: everything the conductor needs to
    choose and judge, with no holdout answer, no golden and no answer text."""
    import flip_table  # noqa: F401 -- answer_outcome's reading of a verdict
    splits = case_splits(a.set_dir)
    rep: dict = {"workflow": st.get("workflow"), "target": st.get("target"),
                 "step": (st.get("step") or {}).get("task"),
                 "objective": objective_of(st) if st.get("last_task") == "improve-quality" else None,
                 "checks": [], "working": {}, "clusters": [],
                 "candidates": [], "waiting_for": [], "budget": budget_line(a, st),
                 "spend": [{"step": label, "usd": usd} for label, usd in spend_by_step(a, st)],
                 "spent": spend_words(a, st)}
    base = str(st.get("baseline_check") or "")
    for n, ck in sorted((st.get("checks") or {}).items(), key=lambda x: int(x[0])):
        lines, verdicts = check_lines(a, st, n, ck, splits, per_question=True)
        rep["checks"].append({"n": int(n), "role": ck.get("role"), "candidate": ck.get("cand"),
                              "verdict": ck.get("verdict"), "failed": ck.get("failed") or [],
                              "base": n == base, "lines": lines})
        for q, outs in verdicts.items():
            rep["working"].setdefault(q, {})[f"check {n}"] = outs
    rep["standing"], rep["unstable"] = None, []
    if base:
        # Where the current model stands, every question counted whole, and the unstable ones as failures
        # with their findings (eval-diagnose, "A question unstable across tries").
        n_now, labels_now = current_check(st)
        rep["standing"] = standing_report(a, st, labels_now, n_now)
        rep["awaiting_signoff"] = awaiting_lines(a, st, rep["standing"]["awaiting_signoff"])
        rep["stale_routes"] = stale_route_lines(a, st, labels_now)
        rep["questions"] = question_lines(a, st, labels_now)
        rep["failing_searches"] = failing_searches(a, st, labels_now)
        rep["answer_search"] = answer_search_lines(a, st, labels_now)
        # With what a repair agent that stored nothing found, so R show says it and stops asking for one.
        rep["unstable"] = [{**u, "repair_found": nothing_to_repair(st, u["qid"])}
                           for u in map(unstable_row, unstable_findings(a, st, labels_now))]
    issues: dict[str, dict] = {}
    rep["diagnose"] = base_check(st)[0] if base else None
    # As soon as the reading is stored, before any check (paid run 7, item 13): improve-quality reads the
    # model first.
    rep["model_reading"] = model_reading(a, st) if base or (st.get("step") or {}).get("task") == "improve-quality" \
        else None
    runs = set(base_check(st)[1]) if base else set()
    for r in issue_rows(a):
        if r.get("workflow_run_id") != st.get("workflow") or (runs and r.get("run_id") not in runs):
            continue
        i = issues.setdefault(r.get("issue_id") or "", {"issue": r.get("issue_id"), "code": r.get("code"),
                                                        "owner": r.get("owner"), "working": set(), "held_out": 0})
        if splits.get(r.get("qid"), "") in WORKING_SPLITS:
            i["working"].add(r.get("qid"))
        else:
            i["held_out"] += 1
    said = cluster_words(a, sorted(runs), {q for q, s in splits.items() if s not in WORKING_SPLITS})
    rep["clusters"] = sorted(({**i, "working": sorted(i["working"]), **(said.get(i["issue"]) or {})}
                              for i in issues.values()), key=lambda i: -len(i["working"]))
    for k, c in sorted(st.cands().items(), key=lambda x: int(x[0])):
        r = read_result(a.out / "accept" / f"{c['id']}_{int(c.get('rounds') or 0)}.json") if c.get("kind") == "quality" else {}
        sc = r.get("score") or {}
        rep["candidates"].append({"id": c["id"], "status": c.get("last"), "targets": c.get("targets") or [],
                                  "edit": edit_words(c), "edit_kind": c.get("edit_kind") or "",
                                  "attested_source": c.get("attested_source") or "",
                                  "check": c.get("check"), "gained": sc.get("gained"), "lost": sc.get("lost"),
                                  "net": sc.get("net"), "held_for_repair": r.get("heldForRepair") or [],
                                  "failed_rules": sorted(k for k, v in (r.get("rules") or {}).items()
                                                         if isinstance(v, dict) and v.get("ok") is False),
                                  "reopen": reopen_changes(a, st, c) if c.get("last") in ("dropped", "undecided") else []})
    for c, k in zip(rep["candidates"], sorted(st.cands(), key=int)):
        c["search"] = (st.cands()[k].get("search") or {}).get("result") or (
            "skipped" if st.cands()[k].get("skip_search") else None)
        # The routes the golden agent wrote again on the edit, and those it did not (routes_on_edit).
        c["routes"] = st.cands()[k].get("routes")
        # The search check of the edit before its answer run (reach_check), and a reason it went past.
        c["reach"] = st.cands()[k].get("reach")
        c["reach_why"] = st.cands()[k].get("reach_why") or ""
        # Its own tries, as soon as a run of its check exists, in the base's words (question_lines): why a
        # target failed is read here before deciding. A kept edit's are the base's; a dropped one's stay.
        c["tries_check"], c["tries"] = None, []
        if st.cands()[k].get("kind", "quality") == "quality" and c["status"] != "kept":
            num, labels = candidate_runs(st, int(k), st.cands()[k])
            if labels:
                c["tries_check"], c["tries"] = num, question_lines(a, st, labels)
                c["failing_searches"] = failing_searches(a, st, labels)
    rep["flagged"] = flagged_edits(st)
    ph = loop_phase(a, st)
    rep["search"] = search_show(a, st, splits, ph)
    # The questions the first search did not find, each with its search outcome, causes and state.
    rep["not_found_first"] = [{"qid": x["qid"], "outcome": x["outcome"], "state": x["state"], "why": x["why"],
                               "causes": [{k: c[k] for k in ("cause", "need", "owner", "said")} for c in x["causes"]]}
                              for x in ph.get("not_found") or []]
    rep["headline"] = headline(a, st, ph.get("account"))
    steps = next_steps(a, st, ph)
    rep["phase"] = {"phase": ph["phase"], "why": ph["why"], "next": steps[0] if ph["phase"] and steps else "",
                    "open": [x["qid"] for x in ph["open"]], "waiting": ph["waiting"], "reconfirm": ph["reconfirm"]}
    rep["waiting_for"] = waiting_for(st, steps, ph["phase"])
    void = void_of(a, st)
    if not st.get("step") and last_end(a, st).get("status") == "stopped" and not void:
        rep["waiting_for"] = [w + take_over_words(a, st).replace(". Its check", ". A fresh agent session can go "
                              "on with this run: its check", 1) for w in rep["waiting_for"]]
    if void:
        nxt = void_next(a, st)
        rep["void"] = {**void, "next": nxt,
                       "line": f"VOID: this run is void, and nothing more of it is measured or decided: "
                               f"{void.get('found')}, and {AUDIT_COUNTS}. Next, and only this: {nxt}"}
        rep["phase"] = {**rep["phase"], "next": nxt}
        rep["waiting_for"] = [nxt]
        # The search loop's own "next: go on: try candidate N" is no next step of a void run either.
        rep["search"] = [x for x in rep["search"] if not x.startswith("next:")]
    jc = judge_checks(a, st) if base else []
    rep["judge_check"] = judge_check_words(st, jc[-1]) if jc else ""
    return rep


def box_diagnose_words(a, scorecard_id: str) -> str:
    """The whole command that prints a search check's evidence: the record is R's out folder."""
    return (f"python3 {shlex.quote(str(HERE / 'box.py'))} diagnose --record {shlex.quote(str(a.out))} "
            f"--scorecard {scorecard_id}")


def attested_route_lines(store, routes_id: str, held: set[str]) -> list[str]:
    """The routes of a Routes value that rest on the judges (golden_rules.ATTESTED_BY_JUDGES): taken from a
    right answer, value not checked by a script. Listed so a person can look; a held-out question is
    counted, never named. Nothing when there are none, or the Routes value is not stored."""
    if not routes_id:
        return []
    try:
        items = store.routes(routes_id).items
    except (Refused, SystemExit, KeyError, ValueError):
        return []
    got = [(it["qid"], r) for it in items for r in it.get("routes") or []
           if r.get("attested_by") == golden_rules.ATTESTED_BY_JUDGES]
    if not got:
        return []
    named = [f"{q} ({r.get('source')}: {', '.join(r.get('fields') or [])}"
             + (f"; from {r['from']}" if r.get("from") else "") + ")" for q, r in got if q not in held]
    hidden = len({q for q, _ in got if q in held})
    return [f"{len(got)} route(s) {golden_rules.ATTESTED_LABEL} (the judges called the answer right, and no script "
            f"could find the golden's value in its query's rows, so a person may want to look): "
            + "; ".join(named) + (f"{'; and ' if named else ''}{hidden} held-out question(s)" if hidden else "")]


def search_show(a, st: State, splits: dict[str, str], phase: dict | None = None) -> list[str]:
    """The search loop for R show: where it stands, each working question's status on its current
    Scorecard, and that Scorecard's findings over working questions (a held-out one is counted), each
    with where it stands: still open, with how many questions are left, what moves it and which is next;
    or one a search edit cannot fix. A finding on the latest check is never "closed": the ones an edit
    kept at search closed are listed after, each with the edit (closed_search_findings)."""
    acc = search_account(a, st)
    if acc is None:
        return []
    from boxes import diagnose_rules, search_loop, store as box_store
    store = box_store.Store(a.out, st["target"], workflow_run_id=st.wf)
    out = list(search_loop.account_lines(acc))
    # The search measure on the loop's current Scorecard: the one sentence per stored try, then the
    # questions that needed a listing, never got a field, or needed a second search, and those with no
    # field to search for (score_search.report_lines). A held-out question is counted, never named.
    from boxes import score_search
    held = {q for q, sp in splits.items() if sp not in WORKING_SPLITS}
    out.append(f"search on {acc['current_scorecard_id']}, each stored try's calls sent again as they were:")
    current = store.scorecard(acc["current_scorecard_id"])
    out.append(f"  what it cost: {measure_rules.cost_line(current.totals)}")
    out += [f"  {x}" for x in score_search.report_lines(current, held)]
    out += [f"  {x}" for x in attested_route_lines(store, current.routes_id, held)]
    # The search phase's work: each working question the first search did not find, with its cause and state.
    ph = phase if phase is not None else loop_phase(a, st)
    out += not_found_first_lines(a, st, acc, ph.get("not_found") or [], ph)
    found = store.findings(acc["current_scorecard_id"])
    still = [f.id for f in actionable_search_findings(a, st, acc)]
    facts = need_facts(a, store, acc["current_scorecard_id"])
    # The next to aim an edit at is one a description can move; with none left, the first is named as
    # what a structure edit could move, and the phase may end with --why.
    movable = {f.id for f in found if f.id in still and diagnose_rules.description_moves(f.cause, *facts(f.need))}
    kept = [(s["candidate_id"], set(s["aims"])) for s in acc["steps"] if s["result"] == "kept"]
    out.append(f"search findings on {acc['current_scorecard_id']} ({len(found)}, {len(still)} still open; "
               f"{box_diagnose_words(a, acc['current_scorecard_id'])} prints the evidence):")
    for f in found:
        work = [i["qid"] for i in f.items if splits.get(i["qid"], "") in WORKING_SPLITS]
        heldf = len(f.items) - len(work)
        cannot = diagnose_rules.search_fixable(f.cause, f.owner)
        by_edit = sorted(cid for cid, aims in kept if aims & set(work))
        left = len(set(work))
        where = (f"search cannot fix this: {cannot}" if cannot else
                 (f"still open, {left} question{'s' if left != 1 else ''} left"
                  + (f" after {', '.join(by_edit)}, kept at search, aimed at it" if by_edit else "")
                  + ("; the next to aim an edit at" if f.id == still[0] and f.id in movable else
                     # The kinds are the rule's (search_edit_kinds), the ones the next step names.
                     "; no open finding is moved by describing its field: this one first, by a "
                     f"{' or '.join(diagnose_rules.search_edit_kinds(f.cause, *facts(f.need)))} edit, or "
                     "end the search phase with --why" if f.id == still[0] else "")
                  + f": {diagnose_rules.search_edit_words(f.cause, *facts(f.need))}")
                 if f.id in still else "not open: it names no working question")
        out.append(f"  {f.id}: {f.cause}: {f.need} "
                   f"({f.code or 'no code'}, owner {f.owner}"
                   + (f", {f.failure_group}" if f.failure_group else "") + "): "
                   f"{', '.join(work) or 'no working question'}" + (f" and {heldf} held out" if heldf else "")
                   + f"; {where}")
    return out + closed_search_findings(a, st, acc)


def waiting_for(st: State, steps: list[str], phase: str = "") -> list[str]:
    """What R show's "waiting for" lines say: next_steps, or that nothing is."""
    return steps or (["nothing: open a candidate, or R end"] if st.get("step") else ["nothing: the step is ended"])


def cluster_words(a, labels: list[str], held_out: set[str]) -> dict[str, dict]:
    """What diagnose wrote about each failure cluster of these runs: {issue id: {"diagnosis", "evidence"}},
    read from each run's findings.jsonl. R show prints it under the cluster, for a cluster that names a
    working question: the conductor never opens a run's folder, and the stored issue row keeps only the
    cluster's name, code and owner (paid run 9b: the only place to read the cause was the one the workflow
    forbids). A sentence that names a held-out question is left out. Diagnose writes no golden's value in
    it (it writes "[golden]")."""
    import ledger
    out: dict[str, dict] = {}
    for label in labels:
        try:
            events = ledger.read_findings(run_dir(a, label))
        except (OSError, ValueError):
            continue
        for e in events:
            if e.get("kind") == "issue" and e.get("issue_id"):
                out[e["issue_id"]] = {k: without_held_out(str(e.get(k) or ""), held_out)
                                      for k in ("diagnosis", "evidence")}
    return out


def without_held_out(text: str, held_out: set[str]) -> str:
    """`text` without each sentence that names a held-out question, by its id or the id less the set's prefix."""
    names = {n for q in held_out for n in (q, q.split("-", 1)[-1]) if len(n) > 3}
    keep = [s for s in re.split(r"(?<=[.!?])\s+", " ".join(text.split())) if not any(n in s for n in names)]
    return " ".join(keep)


def named_questions(a, qids) -> str:
    """The working questions among `qids` by name, and how many held-out ones there are: a held-out question
    is never named with what happened to it."""
    import golden_routes
    splits = case_splits(a.set_dir)
    return golden_routes.named(qids, {q for q in qids if splits.get(q, "") not in WORKING_SPLITS})


def qid_words(a, qids) -> str:
    """The flags that hand `qids` to golden_routes.py ask or rewrite: `--held-out` for the held-out ones, which it
    finds itself, so no command names one."""
    splits = case_splits(a.set_dir)
    may = [q for q in qids if splits.get(q, "") in WORKING_SPLITS]
    return " ".join([*(f"--qid {q}" for q in may), *(["--held-out"] if len(may) < len(qids) else [])])


def routes_words(a, r: dict | None) -> str:
    """What R show says of the routes the golden agent wrote again on an edit (routes_on_edit): how many,
    and the questions whose routes it did not write, whose route check reads "not checked" until it does."""
    if not r:
        return ""
    out = f"; the golden agent wrote the routes of {len(r.get('written') or {})} aimed question(s) again"
    if r.get("not_written"):
        out += (f", and NOT those of {named_questions(a, r['not_written'])} (route check \"not checked\". R measure asks "
                f"the golden agent again only when the edit's fields change; with the same fields it runs the "
                f"routes it has and asks nobody. To have them written: R exec -- SCRIPT golden_routes.py "
                f"rewrite --set "
                f"{shlex.quote(str(a.set_dir))} " + qid_words(a, r["not_written"]) + ")")
    return out


def cmd_show(a) -> int:
    """R show: the run as the conductor needs it, so it never opens a run
    file. Scores for each group, each working question's verdicts, the
    failure clusters, each candidate, and what the keep rule waits for.
    Holdout and test questions are counted, never named with a result; no
    golden and no answer text is printed."""
    st = State.load(a.out)
    st.wf
    audit_at_show(a, st)
    rep = show_report(a, st)
    if a.json:
        print(json.dumps(rep, indent=1, default=list))
        return 0
    out = [f"workflow {rep['workflow']} on {rep['target']}; step: {rep['step'] or 'none open'}"]
    if rep.get("void"):
        out.append(rep["void"]["line"])
    if rep["objective"]:
        out.append(objective_words(st))
    if rep["budget"]:
        out.append(f"budget: {rep['budget']}")
    if rep.get("spent"):
        out.append(f"spent: {rep['spent']}")
    if rep["judge_check"]:
        out.append(f"judge check: {rep['judge_check']}")
    if (st.get("index") or {}).get("line"):
        # The search index as R last read it for a measurement attempt (index_whole). An attempt refused after
        # that read never ran, so this is not said as the index a measurement ran on, and --index-as-is is said
        # as the reason given, not as a measurement made.
        out.append(f"latest index read for a measurement attempt: {st['index']['line']}"
                   + (f" (reason given to measure the index as it is: {st['index']['as_is']})"
                      if st["index"].get("as_is") else ""))
    out += [f"headline: {x}" for x in headline_lines(rep.get("headline"))]
    for ck in rep["checks"]:
        who = ck["role"] + (f" c{ck['candidate']}" if ck["candidate"] else "")
        out.append(f"check {ck['n']} ({who}{', the base' if ck['base'] else ''}): {ck['verdict']}"
                   + (f" ({', '.join(ck['failed'])})" if ck["failed"] else ""))
        out += ck["lines"]
    if rep["working"]:
        out.append("working questions that did not pass every run (pass/fail/unsure/none per run):")
        for q, by in sorted(rep["working"].items()):
            if any(o != "pass" for outs in by.values() for o in outs):
                out.append(f"  {q}: " + "; ".join(f"{k} {' '.join(v)}" for k, v in by.items()))
    if rep.get("model_reading"):
        mr = rep["model_reading"]
        out.append("the model reader, once per run on the model it started from"
                   + (f" ({mr['subject']}): {len(mr['findings'])} finding(s)"
                      + ("" if mr.get("cost_usd") is None else f", ${mr['cost_usd']:.2f}") if mr["read"] else
                      f": not read yet ({mr['how']}: one agent call)" if mr["ask"] else
                      ": not read in this run. It is not read after a kept edit: the next run reads the kept "
                      "model as its base"))
        out += [f"  {x}" for x in mr["findings"]]
    if rep["standing"]:
        sd = rep["standing"]
        out.append(f"where the base model stands, {standing_of(sd)}: {sd['line']}")
        out += [f"  {x}" for x in rep.get("awaiting_signoff") or []]
        out += [f"  {x}" for x in rep.get("stale_routes") or []]
        for u in rep["unstable"]:
            out.append(f"  unstable, a failure to fix: {u['qid']}: {tries_words(u)}; "
                       f"{u['cause']} (finding {u['finding']}, {u['code']}, owner {u['owner']})"
                       + (f"; the repair agent found nothing to repair in its golden ({u['repair_found']}), so the "
                          f"judge is not the flaky half and no repair is asked for again"
                          if u.get("repair_found") else "") + f"; fix: {u['fix']}")
        for q, x in sd["questions"].items():
            if x["reading"] == "no_try":
                out.append(f"  right on no try: {q}: 0 of {x['tries']} tries right")
            elif x["reading"] in ("steady_other_route", "changing_routes"):
                out.append(f"  {compare_rules.SERIES_READINGS[x['reading']]['words'].lower()}: {q}: right on "
                           f"{x['right']} of {x['tries']} tries")
        if rep.get("questions"):
            out.append(f"each working question on check {sd['check']}: its reading, then each try (outcome and a "
                       f"wrong answer's tag, route check, search). {TRY_SEARCH_WORDS}:")
            out += [f"  {x}" for x in rep["questions"]]
        if rep.get("answer_search"):
            out.append(f"search on check {sd['check']}, read from each try's own calls (one measure, the search "
                       f"check's too: score_rules, \"the search outcome\"):")
            out += [f"  {x}" for x in rep["answer_search"]]
        if rep.get("failing_searches"):
            out.append(f"the searches each answer that was not right sent, on check {sd['check']} (describe a field "
                       f"in these words: eval-improve):")
            out += [f"  {x}" for x in rep["failing_searches"]]
    if rep["diagnose"] and not rep["clusters"] and undiagnosed_check(a, st):
        out.append(f"failure clusters of check {rep['diagnose']}, the newest valid check of the base model: none "
                   f"stored; its runs were not diagnosed through R ({diagnose_words(a, st, rep['diagnose'])})")
    if rep["clusters"]:
        out.append(f"failure clusters of check {rep['diagnose']}, the newest valid check of the base model (diagnose):")
        for i in rep["clusters"]:
            group = diagnose_rules.group_of(i["code"] or "")
            out.append(f"  {i['issue']} {i['code']}" + (f" ({group})" if group else "")
                       + f" owner {i['owner']}: {', '.join(i['working']) or 'no working question'}"
                       + (f" and {i['held_out']} held out" if i["held_out"] else ""))
            # What diagnose wrote, for a cluster with a working question: the cause, then the evidence.
            if i["working"]:
                out += [f"    {name}: {i[k]}" for name, k in (("cause", "diagnosis"), ("evidence", "evidence"))
                        if i.get(k)]
    for c in rep["candidates"]:
        out.append(f"{c['id']}: {c['status']}" + (f", {c['edit']}" if c.get("edit") else "")
                   + f", targets {', '.join(c['targets'])}"
                   + (f"; gained {len(c['gained'] or [])}, lost {len(c['lost'] or [])}, net {c['net']:+d}"
                      if c["net"] is not None else "")
                   + (f"; search check {c['search']}" if c.get("search") else "")
                   + routes_words(a, c.get("routes"))
                   + (f"; search before its answer run"
                      + ("" if not c["reach"].get("ran") or any(q.get("new_route") for q in c["reach"].get("questions") or [])
                         else ", asked for by hand, which stops nothing") + f": {reach_words(c['reach'])}"
                      + (f" (went past with a reason: {c['reach_why']})" if c.get("reach_why") else "")
                      if c.get("reach") else "")
                   + (f"; failed {', '.join(c['failed_rules'])}" if c["failed_rules"] else "")
                   + "".join(f"; held for repair {q}: {repair_words(st, q)}" for q in c["held_for_repair"])
                   + (f"; can be decided again ({'; '.join(c['reopen'])}): R candidate --reopen {c['id']}"
                      if c["reopen"] else ""))
        if c.get("tries"):
            out.append(f"  each working question on check {c['tries_check']}, with {c['id']}'s edit served ("
                       f"{c['status']}): its reading, then each try (outcome and a wrong answer's tag, route check, "
                       f"search):")
            out += [f"    {x}" for x in c["tries"]]
            if c.get("failing_searches"):
                out.append(f"  the searches each answer that was not right sent, with {c['id']}'s edit served:")
                out += [f"    {x}" for x in c["failing_searches"]]
    out += [f"flagged for a person: {x}" for x in rep.get("flagged") or []]
    out += rep["search"]
    ph = rep["phase"]
    if rep.get("void"):
        # A void run has one next step, and no candidate to try (paid run 9, item 2: after the refusal R show
        # still printed "next: go on: try candidate 1").
        out.append(rep["void"]["line"])
    else:
        if ph["phase"]:
            out.append(f"phase: {ph['phase']}" + (f" ({ph['why']})" if ph["why"] else "") + f"; next: {ph['next']}")
        out += [f"waiting for: {w}" for w in rep["waiting_for"]]
    print("\n".join(out))
    return 0


def audit_at_show(a, st: State) -> None:
    """R show audits too, free, while a step of a quality run is open: the conductor reads R show before
    each step, some of which it starts itself (the repair agent), so a hit is said here before more is
    spent. R show is never refused: a void run is shown as void (show_report), and an audit that cannot
    find the conductor's transcript says how to fix that."""
    if (not st.get("step") or st.get("void") or TASK_KIND.get(st["step"]["task"]) not in QUALITY_TASK_KINDS
            or not st.get("audit_marks") and conductor_agent_files(a, st) is None):
        return
    try:
        golden_audit_gate(a, st)
    except AuditUnavailable as exc:
        print(f"# golden audit: could not run: {exc} Every step that costs money is refused until it can. "
              f"Fix: {exc.fix}", file=sys.stderr)


def cmd_publish_recording(a) -> int:
    """R publish-recording: build the history app over this run's rows, in a
    subprocess, once the run is over. Refused while a step is open, so it
    never runs inside a decision: the app reads every split's keys."""
    st = State.load(a.out)
    if st.get("step"):
        raise Refused(f"step {st['step'].get('seq')} ({st['step'].get('task')}) is still open; the app reads "
                      f"every split's keys, so it is built only after the run ends.", "R end, R push, then this")
    try:
        store = storage(a)
    except Refused:
        store = {}
    # Local rows sit inside the history package, so its server reads them: that package is the default.
    pkg = a.package or held_package(a)
    if not pkg:
        raise Refused("no history package to build into: --package names none, and [storage] dir is not inside "
                      "one.", "R publish-recording --package <an editable copy of the history package, the one "
                      "set.json's truthPackage names>; with [storage] kind = \"local\", its dir inside that "
                      "copy (<copy>/rows) lets R find it")
    refuse_dangling(a, st, store.get("kind") == "local")
    # history_model.py lays down the record file the set's [storage] kind reads, and says which.
    words = ["SCRIPT", "history_model.py", "--package", str(pkg), "--set", str(a.set_dir)]
    if st.get("workflow"):
        words += ["--run", st["workflow"]]
    if a.recording:
        words.append("--recording")
    rc, _ = call(words, a.env_file)
    print(f"# history app {'built' if rc == 0 else f'not built (exit {rc})'} in {pkg}", file=sys.stderr)
    return rc


def refuse_dangling(a, st: State, local: bool) -> None:
    """Refuse to build the app over a record whose set members
    name a case or golden row no stored row has (set_store.dangling_hashes):
    the app would show those questions as missing from the set. R reads its
    out folder and a local store. With other storage it reads only the out
    folder, so it checks this workflow run's references, which the run
    stores whole, except a row of a set pulled from that storage, which R
    cannot read back: it says those were not checked here. The history
    build checks the rest."""
    import set_store
    rows = {t: stored_rows(a, t) for t in ("case", "golden", "set_member")}
    if not local:
        wf = st.get("workflow")
        rows["set_member"] = [r for r in rows["set_member"] if wf and r.get("workflow_run_id") == wf]
    missing = set_store.dangling_hashes(rows)
    if not local:
        elsewhere = {tuple(x) for x in st.get("stored_elsewhere") or []}
        unchecked = [m for m in missing if (m["target"], m["qid"], m["sha"]) in elsewhere]
        missing = [m for m in missing if (m["target"], m["qid"], m["sha"]) not in elsewhere]
        if unchecked:
            print(f"# {len({(m['target'], m['qid']) for m in unchecked})} question(s) name a row of the set "
                  f"pulled from storage, which R cannot read back: not checked here; the history build "
                  f"reads storage", file=sys.stderr)
    if missing:
        lines = set_store.dangling_lines(missing)
        raise Refused(f"the record is incomplete: {len(lines)} question(s) name a case or golden row that is "
                      f"not stored, so the app would lose them:\n  " + "\n  ".join(lines),
                      "store the rows of the set those runs measured (R set-rows --from <that set>), or "
                      "load the batches that hold them, then build again")


# ---------------------------------------------------------------- the lock
# One conductor at a time. `R begin` takes a lock in R's out folder, in the
# eval repo (the git repository that holds the set, and the model repo when
# eval.toml names another), and in the skills worktree R runs from. Every
# verb that changes the run checks it, so a second conductor is refused and
# told who holds it. `R end` gives it back. A lock no R command has touched
# for LOCK_TTL_S is stale: the next conductor takes it over and says so.
# `R unlock` clears this conductor's; `R unlock --force` clears anyone's.
LOCK_NAME = "eval-loop.lock"
LOCK_TTL_S = 2 * 3600
# The verbs that leave the run as it was: any conductor may run them.
LOCK_FREE = ("show", "unlock", "push", "flush", "parquet", "target", "publish-recording", "set-rows",
             "review", "override", "redact", "backfill", "candidate-status", "pr")


def holder_name() -> str:
    """Who conducts: $R_HOLDER (set it to the agent's name when several
    agents share one session), else this Claude Code session, else the user
    on this machine."""
    import getpass
    import socket
    if os.environ.get("R_HOLDER"):
        return os.environ["R_HOLDER"]
    if os.environ.get("CLAUDE_CODE_SESSION_ID"):
        return f"session {os.environ['CLAUDE_CODE_SESSION_ID']}"
    try:
        user = getpass.getuser()
    except Exception:  # noqa: BLE001
        user = "someone"
    return f"{user}@{socket.gethostname()}"


def git_dir(path: pathlib.Path | None) -> pathlib.Path | None:
    """The git directory of the repository (or worktree) holding `path`: the
    lock lives there, so it never shows as a change in the working tree."""
    if not path or not pathlib.Path(path).exists():
        return None
    d = (git(pathlib.Path(path), "rev-parse", "--absolute-git-dir") or "").strip()
    return pathlib.Path(d) if d else None


def lock_places(a) -> list[pathlib.Path]:
    """Where the lock goes: R's out folder, then the eval repo, the model repo
    and the skills worktree. R_LOCK_PLACES=out keeps it to the out folder (the
    tests, which must never lock the checkout they run from)."""
    places = [pathlib.Path(a.out)]
    if os.environ.get("R_LOCK_PLACES") == "out":
        return places
    repo = None
    try:
        import config
        cfg = config.load(a.set_dir)
        repo = cfg.get("model", "repo") if cfg.path else None
    except Exception:  # noqa: BLE001 -- no eval.toml: the set's repository only
        pass
    for p in (a.set_dir, pathlib.Path(repo) if repo else None, HERE):
        d = git_dir(p)
        if d and d not in places:
            places.append(d)
    return places


def read_lock(place: pathlib.Path, name: str = LOCK_NAME) -> dict | None:
    try:
        got = json.loads((place / name).read_text())
    except (OSError, ValueError):
        return None
    return got if isinstance(got, dict) else None


# How long a holder that took over a stale lock waits before it reads the lock
# back: two that take one over in the same moment both write it, and the one
# whose name it no longer holds lets go.
LOCK_SETTLE_S = 0.1


def take_lock_file(place: pathlib.Path, name: str, body: dict, ttl_s: float, gone=None) -> tuple[str, dict | None]:
    """Take the lock file `name` in `place` for body["holder"]: the one way a
    lock file is taken, for the run's lock (take_lock) and a local store's
    (store_lock). Returns what happened and the lock it concerns:

      ("created", None)     no lock was there; it is this holder's now
      ("refreshed", None)   this holder held it already
      ("took_over", lock)   another holder's stale lock, taken over: the caller says so
      ("held", lock)        another holder's live lock: not taken

    A lock is stale when no command touched it for `ttl_s`, or when `gone(lock)`
    says its holder is gone. A new lock is created whole, by a link, so two
    holders cannot both create it and none reads a half-written one. A stale
    one is replaced whole, then read back after LOCK_SETTLE_S. A file that is
    there and is no lock is written over. An OSError is the caller's."""
    me, path, text = body["holder"], place / name, json.dumps(body)
    place.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{name}.{os.getpid()}.tmp")
    try:
        tmp.write_text(text)
        old = read_lock(place, name)
        if old is None:
            try:
                os.link(tmp, path)
                return "created", None
            except FileExistsError:
                old = read_lock(place, name)
        if old is None or old.get("holder") == me:
            os.replace(tmp, path)
            return "refreshed" if old else "created", None
        if not (lock_age(old) >= ttl_s or (gone is not None and gone(old))):
            return "held", old
        if read_lock(place, name) != old:  # another holder took it over first
            return "held", read_lock(place, name) or old
        os.replace(tmp, path)
        time.sleep(LOCK_SETTLE_S)
        now_ = read_lock(place, name)
        return ("took_over", old) if (now_ or {}).get("holder") == me else ("held", now_ or old)
    finally:
        tmp.unlink(missing_ok=True)


def lock_age(lock: dict) -> float:
    t = parse_at(lock.get("at"))
    return (utcnow() - t).total_seconds() if t else float("inf")


def lock_holders(a) -> list[tuple[pathlib.Path, dict]]:
    """The live locks another conductor holds, with where each is."""
    me = holder_name()
    out = []
    for place in lock_places(a):
        lk = read_lock(place)
        if lk and lk.get("holder") != me and lock_age(lk) < LOCK_TTL_S:
            out.append((place, lk))
    return out


def lock_refusal(held: list[tuple[pathlib.Path, dict]], verb: str = "") -> Refused:
    place, lk = held[0]
    mins = int(lock_age(lk) // 60)
    # A repair agent the conductor started writes for that conductor, so it
    # runs R under the conductor's holder name (repair-agent.md, step 4).
    agent = (f"if you are a repair agent the conductor started, run it as the conductor: "
             f"R_HOLDER={shlex.quote(str(lk.get('holder')))} R repair ...; otherwise "
             if verb == "repair" else "")
    return Refused(f"another conductor holds this run's lock: {lk.get('holder')} (workflow "
                   f"{lk.get('workflow') or 'not begun'}, out folder {lk.get('out')}, last active {mins} min ago; "
                   f"lock in {place}). Two conductors in one run or worktree build the same thing twice.",
                   f"{agent}let it finish; if it is gone, R unlock --force (the lock also expires after "
                   f"{LOCK_TTL_S // 3600} hours without an R command)", reason="lock_held")


def take_lock(a, wf: str | None) -> None:
    """Take or refresh the lock in every place, or refuse naming its holder.
    A stale lock is taken over, and said."""
    held = lock_holders(a)
    if held:
        raise lock_refusal(held)
    me = holder_name()
    taken = []  # the places this call took: given back if a later one is refused
    try:
        for place in lock_places(a):
            body = {"holder": me, "workflow": wf, "out": str(a.out), "at": now(), "pid": os.getpid()}
            try:
                got, lock = take_lock_file(place, LOCK_NAME, body, LOCK_TTL_S)
            except OSError as exc:
                if place == pathlib.Path(a.out):
                    # The out folder's lock is the one every R command checks.
                    raise Refused(f"could not write the run's lock in {place}: {exc}.",
                                  "make the out folder writable, then run the command again",
                                  reason="lock_unwritable") from exc
                print(f"# could not write the lock in {place}: {exc}", file=sys.stderr)
                continue
            if got == "held":
                # Another conductor created it since this one looked: two begins cannot both win.
                raise lock_refusal([(place, lock)])
            if got == "took_over":
                print(f"# took over a stale lock of {lock.get('holder')} in {place} (no R command for "
                      f"{int(lock_age(lock) // 60)} min)", file=sys.stderr)
            if got != "refreshed":
                taken.append(place)
    except Refused:
        # Refused part way: give back what this call took, so a conductor that
        # lost the race blocks no one. A lock this conductor held before stays.
        for place in taken:
            if (read_lock(place) or {}).get("holder") == me:
                (place / LOCK_NAME).unlink(missing_ok=True)
        raise


# ---------------------------------------------------------------- a local store's lock
# A local store is read, merged and replaced whole (local_load), so two
# writers at once would each merge into the file as it was, and the second
# replace would drop the first one's rows: two conductors, or two runs, that
# push to one store. Every writer takes the store's lock first. It is the
# run's lock file again (take_lock_file), under another name in the store's
# folder, with three differences: its holder is one process, so two commands
# of one conductor wait for each other; a writer waits for it, up to
# STORE_LOCK_WAIT_S, since a merge takes seconds; and it is stale as soon as
# its process is gone (on this machine) or after STORE_LOCK_TTL_S.
STORE_LOCK = ".writer.lock"
STORE_LOCK_TTL_S = 10 * 60
STORE_LOCK_WAIT_S = 5 * 60


def process_gone(lock: dict) -> bool:
    """Whether the process that holds a store's lock is gone: only said of one on this machine."""
    import socket
    if lock.get("host") != socket.gethostname() or not str(lock.get("pid") or "").isdigit():
        return False
    try:
        os.kill(int(lock["pid"]), 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


@contextlib.contextmanager
def store_lock(store: pathlib.Path):
    """Hold the lock of a local store while its files are read, merged and
    replaced. Waits for another writer up to STORE_LOCK_WAIT_S, then refuses
    with its name. A lock whose writer is gone is taken over, and said."""
    import socket
    me = f"{holder_name()}, {socket.gethostname()} pid {os.getpid()}"
    deadline = time.monotonic() + STORE_LOCK_WAIT_S
    said = False
    while True:
        body = {"holder": me, "store": str(store), "at": now(), "host": socket.gethostname(), "pid": os.getpid()}
        try:
            got, lock = take_lock_file(store, STORE_LOCK, body, STORE_LOCK_TTL_S, gone=process_gone)
        except OSError as exc:
            raise Refused(f"could not write the lock of the local store {store}: {exc}.",
                          "make the store's folder writable, then run the command again") from exc
        if got != "held":
            break
        if time.monotonic() >= deadline:
            raise Refused(f"another writer holds the lock of the local store {store}: {lock.get('holder')}, for "
                          f"{int(lock_age(lock))} s. Nothing was stored, and nothing is marked stored.",
                          f"run the command again once that writer is done; if it is gone, the lock expires "
                          f"{STORE_LOCK_TTL_S // 60} minutes after it was taken, or remove "
                          f"{store / STORE_LOCK}")
        if not said:
            said = True
            print(f"# waiting for another writer of {store}: {lock.get('holder')}", file=sys.stderr)
        time.sleep(0.2)
    if got == "took_over":
        why = (f"pid {lock.get('pid')} is not running" if process_gone(lock)
               else f"held for {int(lock_age(lock) // 60)} min, over the limit of {STORE_LOCK_TTL_S // 60}")
        print(f"# took over the store's lock of {lock.get('holder')} in {store}: its writer is gone ({why})",
              file=sys.stderr)
    try:
        yield
    finally:
        if (read_lock(store, STORE_LOCK) or {}).get("holder") == me:
            (store / STORE_LOCK).unlink(missing_ok=True)


def check_lock(a) -> None:
    """Refuse a verb that changes the run while another conductor holds the
    lock; refresh this conductor's own."""
    held = lock_holders(a)
    if held:
        raise lock_refusal(held, a.command)
    st = State.load(a.out)
    if st.get("workflow") and st.get("step"):
        take_lock(a, st.get("workflow"))


def release_lock(a) -> None:
    """Give the lock back: every place this conductor holds it."""
    me = holder_name()
    for place in lock_places(a):
        lk = read_lock(place)
        if lk and lk.get("holder") == me:
            (place / LOCK_NAME).unlink(missing_ok=True)


def cmd_unlock(a) -> int:
    """R unlock: clear this conductor's lock; --force clears anyone's, for a
    conductor that is gone."""
    me, cleared = holder_name(), []
    for place in lock_places(a):
        lk = read_lock(place)
        if lk and (a.force or lk.get("holder") == me):
            (place / LOCK_NAME).unlink(missing_ok=True)
            cleared.append(f"{place} ({lk.get('holder')})")
    print("# lock cleared: " + ("; ".join(cleared) if cleared else "none held"), file=sys.stderr)
    return 0


def cmd_begin(a) -> int:
    if a.resume and getattr(a, "print_queries", False):
        # Only prints what to fetch: it changes nothing, so it takes no lock.
        return print_resume_queries(a.resume.strip())
    seal_held_out(a)
    me = holder_name()
    held_before = any((lk or {}).get("holder") == me for lk in map(read_lock, lock_places(a)))
    step_before = State.load(a.out).get("step")
    take_lock(a, State.load(a.out).get("workflow") if (a.mark or not a.new) else None)
    try:
        return begin(a)
    except Refused:
        # A begin refused before it opened a step gives back the lock it took,
        # so another conductor is not blocked by a run that never started.
        if not held_before and State.load(a.out).get("step") == step_before:
            release_lock(a)
        raise


def objective_of(st: State) -> str:
    """What the run works for (loop_rules.RUN_OBJECTIVES); a run that stored none has the default."""
    return st.get("objective") or loop_rules.DEFAULT_OBJECTIVE


def objective_guard(a, wf: str, stored: str) -> None:
    """A run keeps the objective it began with: going on with it under another name is refused."""
    asked = getattr(a, "objective", None)
    stored = stored or loop_rules.DEFAULT_OBJECTIVE
    if asked and asked != stored:
        raise Refused(f"workflow run {wf} began with the objective {stored}, not {asked}, and a run's objective "
                      f"never changes.", f"leave --objective out, or begin another run: R begin --task <task> "
                      f"--target <target> --new --objective {asked}")


def begin(a) -> int:
    if a.mark:
        st = State.load(a.out)
        st.wf
        audit_at_begin(a, st)
        issue_mark(st)
        return 0
    if getattr(a, "take_over", False):
        return take_over(a)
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
        if void_of(a, st):
            raise void_refusal(a, st, "No step of it goes on.")
        objective_guard(a, st.wf, objective_of(st))
        open_step = st.get("step")
        if open_step:
            # The workflow moved on to its next step: the one it leaves ended.
            # Left open, it read as running in the app, then lost.
            write_step(a, st, open_step["seq"], "ended", open_step["task"], status="done")
            print(f"# step {open_step['seq']} {open_step['task']} ended: the next step began", file=sys.stderr)
        seq = st.next_seq()
        st["step"] = {"seq": seq, "task": a.task}
        st["last_task"] = a.task
        if a.task == "improve-quality":
            pin_goldens(a, st)
        st.save()
        write_step(a, st, seq, "started", a.task)
        print(f"# workflow {st.wf}: step {seq} {a.task} started", file=sys.stderr)
        audit_at_begin(a, st)
        issue_mark(st)
        return 0
    if not a.target:
        raise Refused("no workflow run to continue.", "R begin --task <task> --target <target>")
    quality = TASK_KIND.get(a.task) in QUALITY_TASK_KINDS
    if getattr(a, "objective", None) and not quality:
        raise Refused(f"--objective is for a quality run, not {a.task}.", "leave --objective out")
    audit = run_set_audit(a) if quality else None
    if quality:
        set_behind_check(a)
    wf = workflow_id(utcnow())
    known = {**st.get("known", {}), **{c["id"]: candidate_pin(c, st.get("target"))
                                       for c in st.get("candidates", {}).values()}}
    st = State()
    st.path = a.out / "state.json"
    st.update(workflow=wf, target=a.target, base_version=a.base_version, seq=1, last_task=a.task,
              started_at=now(),
              checks={}, candidates={}, check_n=0, replay_n=0, option_n=0, known=known)
    if a.task == "improve-latency":
        # The model this run starts from, which every base replay measures
        # until a candidate is kept (kept_tree).
        st["start_tree"] = snapshot_tree(a)
    import ledger
    harness = ledger.skills_git_sha(HERE.parent.parent) or ""
    # Who signs off, as the run begins: an edit is refused once it changes (signoff_guard). It is on the
    # run's workflow row, so a resume reads it back. A setting that cannot be read is the strictest.
    st["signoff"] = signoff_now(a) or dict(STRICTEST_SIGNOFF)
    # How the model server searches, as a quality run begins: every measurement of the run is in this mode.
    mode = live_search_mode(a) if quality else None
    if mode:
        st["pinned_search_mode"] = mode
        print(f"# search mode pinned: {measure_rules.mode_words(mode)}. A measurement on a server in another "
              f"mode is refused before it starts.", file=sys.stderr)
    row = {"workflow_run_id": wf, "target": a.target, "origin": a.origin,
           "started_at": now(), "base_version": a.base_version,
           "request": a.request, "agents_version": a.agents_version,
           "harness_commit": harness.removesuffix("-dirty") or None,
           "harness_dirty": harness.endswith("-dirty") if harness else None, "caveat": a.caveat or None,
           "signoff_by": st["signoff"]["by"], "signoff_turned_on_by": st["signoff"].get("turnedOnBy") or None,
           "search_mode": mode or None,
           "start_tree": st.get("start_tree") or None,
           "budget_usd": getattr(a, "budget_usd", None), "conductor": getattr(a, "conductor", None) or None,
           "objective": (getattr(a, "objective", None) or loop_rules.DEFAULT_OBJECTIVE) if quality else None,
           "record_shape": RECORD_SCHEMA_VERSION,
           # The set audit is the run's own: its columns on the run's row.
           **({**audit, "set_audit_at": now()} if audit is not None else {})}
    if getattr(a, "budget_usd", None) is not None:
        st["budget_usd"] = float(a.budget_usd)
    if row["objective"]:
        st["objective"] = row["objective"]
    if getattr(a, "conductor", None) == "optimize":
        st["optimize"] = True
    write(a.out, "workflow", wf, [row])
    st["workflow_row"] = row  # `R caveat` writes it again, with its caveat
    if a.task == "improve-quality":
        pin_goldens(a, st)
    seq = st.next_seq()
    st["step"] = {"seq": seq, "task": a.task}
    st.save()
    write_step(a, st, seq, "started", a.task)
    take_lock(a, wf)
    print(f"# workflow {wf}: step {seq} {a.task} started; this run's own asks in the logs are "
          f"those since @{run_started(wf)} (UTC)", file=sys.stderr)
    storage_note(a)
    audit_at_begin(a, st)
    issue_mark(st)
    return 0


QUALITY_TASK_KINDS = ("measure_quality", "improve_quality")


def run_set_audit(a) -> dict | None:
    """The set audit before a new quality run (set_audit.py): its row, or a
    refusal naming every gap and its fix. A person may run anyway with
    `--skip-set-audit "<why>"`; the reason is stored on the row, as the keep
    rule stores an --explain. Also reads which search mode the model server
    is set up for, and warns when it differs from the previous run's."""
    import set_audit
    from boxes import pin_rules
    from boxes.collect_rules import GAPS_GROWING_FIXES, RECORDED_ONLY, gap_line
    growing = a.task == "sample-logs"
    if growing and not (a.set_dir / "cases.jsonl").is_file():
        return None  # a set grown from nothing: there is nothing to audit yet
    rows_dir = local_rows_dir(a)
    target = a.target or set_target(a.set_dir)
    try:
        # Pin says whether this set may be measured.
        r, stop = pin_rules.set_audit(a.set_dir, baseline=stored_baseline(rows_dir, target) if rows_dir else None,
                                      declared=model_entities(a), growing=growing)
    except (OSError, ValueError) as e:
        # Never skipped: a run on a set the audit cannot read is a run nobody checked.
        raise Refused(f"the set audit cannot read {a.set_dir / 'cases.jsonl'}: {e}.",
                      "fix the file (check_set.py names each bad line), then R begin again")
    mode, previous = configured_retrieval(a), previous_retrieval(rows_dir, target) if rows_dir else None
    for line in set_audit.lines(r):
        print(f"# set audit: {line}", file=sys.stderr)
    if mode and previous and mode != previous:
        print(f"# search mode: the model server is set up for {mode} search; the previous run searched "
              f"{previous}. Scores from the two are not comparable.", file=sys.stderr)
    skip = (getattr(a, "skip_set_audit", "") or "").strip()
    # A run that grows the set is not refused for the gaps more questions close.
    if growing and len(stop) < len(r["gaps"]):
        print(f"# set audit: this run grows the set, so it goes ahead with {len(r['gaps']) - len(stop)} gap(s) "
              f"that more questions close ({', '.join(GAPS_GROWING_FIXES)})", file=sys.stderr)
    if stop and not skip:
        raise Refused("the set audit found gaps:\n" + "\n".join(f"  {gap_line(g)}" for g in stop)
                      + f"\n(eval.py check lists the same gaps; {RECORDED_ONLY}.)",
                      f"fix each gap ({set_audit.GUIDE}), or run anyway with "
                      f"R begin ... --skip-set-audit \"<why this run goes ahead>\"")
    return {"questions": r["questions"], **r["counts"], "tier": r["tier"], "ok": r["ok"],
            "skip_reason": clip("workflow", "skip_reason", skip) if not r["ok"] else None,
            "label": clip("workflow", "label", r["label"]), "gaps_json": json.dumps(r["gaps"]),
            "checks_json": json.dumps({k: c["status"] for k, c in r["checks"].items()}),
            "patterns_json": json.dumps(r["patterns"]), "no_working_json": json.dumps(r["no_working_pattern"]),
            "retrieval_configured": mode, "retrieval_previous": previous}


def set_behind_check(a) -> None:
    """Refuse a new quality run on a set directory that is behind the newest
    stored case or golden rows (set_store.set_behind): it would score
    against a golden a person or a repair has since replaced. The conductor
    may go on with `--stale-set "<why>"`. It reads what R can read (its out
    folder and a local store); other storage is not read here, and it says so."""
    import set_store
    try:
        cases = set_store.read_cases(a.set_dir)
    except OSError:
        return
    if not cases:
        return
    target = a.target or set_target(a.set_dir)
    if local_rows_dir(a) is None:
        try:
            st_ = storage(a)
        except Refused:
            st_ = {}
        where = (f"the local store {st_['dir']} holds no rows yet (R push makes it)" if st_.get("kind") == "local"
                 else "storage is not a local folder")
        print(f"# set check: {where}, so the set was compared with this out folder's rows only", file=sys.stderr)
    late = set_store.set_behind(a.set_dir, target, {t: stored_rows(a, t) for t in ("case", "golden")})
    if not late:
        return
    said = [f"{m['qid']} ({m['table']}: " + ("stored as selected, not in the set" if m["why"] == "missing" else
            f"storage has revision {m['stored_revision']}, the set file {m['file_revision']}") + ")"
            for m in late]
    why = " ".join((getattr(a, "stale_set", "") or "").split())
    if why:
        print(f"# set check: going on with a set behind storage for {', '.join(m['qid'] for m in late)}; "
              f"the reason given: {why}", file=sys.stderr)
        return
    raise Refused(f"the set at {a.set_dir} is behind the stored rows for {len(late)} question(s): "
                  f"{'; '.join(said)}. A run on it scores against keys storage has replaced.",
                  f"pull the set again (python3 pull_set.py --target {target} --out {a.set_dir} --csv <the "
                  f"stored rows> or --publisher <url> --environment <env>), or run anyway with "
                  f"R begin ... --stale-set \"<why this run uses the older set>\"")


def local_rows_dir(a) -> pathlib.Path | None:
    """The local store's rows folder, when storage is local; else None."""
    try:
        s = storage(a)
    except (Refused, SystemExit, Exception):
        return None
    d = s.get("dir") if s.get("kind") == "local" else None
    return pathlib.Path(d) if d and pathlib.Path(d).is_dir() else None


def stored_baseline(rows_dir: pathlib.Path, target: str) -> list[dict[str, dict]] | None:
    """The newest VALID baseline check's runs, as verdict maps (run a, then
    run b), from stored rows: what the audit's parity check compares."""
    checks = [c for c in read_rows(rows_dir, "check", target=target)
              if c.get("role") == "baseline" and c.get("result") == "valid"]
    if not checks:
        return None
    c = max(checks, key=lambda r: r.get("at") or "")
    runs = json.loads(c.get("runs_json") or "{}")
    out = []
    for run_id in [*runs.get("a", []), *runs.get("b", [])]:
        out.append({x["qid"]: {"verdict": x["verdict"], "passed": x["passed"]}
                    for x in stored_answers(rows_dir, run_id)})
    return out or None


def answer_search_lines(a, st: State, labels: list[str], detail: bool = True) -> list[str]:
    """What search did for each of these answer runs, read from the calls its own answerer made
    (boxes/score_search.report_lines over the run's Scorecard): the one sentence per run, the first-call and stored-value counts, and with
    `detail` the questions that needed a listing or never got a field, each with the search that fell
    short. The same measure the search check reads from those calls sent again. A held-out question is
    counted, never named. A run the record holds no Scorecard of is left out."""
    from boxes import score_search, store as box_store
    held = {q for q, sp in case_splits(a.set_dir).items() if sp not in WORKING_SPLITS}
    dirs = [pathlib.Path(d) for d in ([st.get("rows_dir")] if st.get("rows_dir") else [])] + [pathlib.Path(a.out)]
    out = []
    for label in labels:
        sc = next((got for d in dirs if d.is_dir()
                   for got in [box_store.Store(d, "").run_scorecard(label)] if got is not None), None)
        if sc is None:
            continue
        lines = score_search.report_lines(sc, held)
        if not lines:
            continue
        first = score_search.first_call_lines(sc) + score_search.value_lines(sc)
        out += [f"{label}: {x}" for x in (lines[0], *first)]
        if detail:
            keep, on = [], False
            for x in lines[1:]:
                if not x.startswith("  "):
                    on = x.startswith((score_rules.SEARCH_OUTCOME_WORDS["listing"]["label"],
                                       score_rules.SEARCH_OUTCOME_WORDS["never"]["label"]))
                if on:
                    keep.append(f"  {x}")
            out += keep
    return out


def stored_answers(rows_dir: pathlib.Path, run_id: str) -> list[dict]:
    """A run's answers as the record holds them: each verdict of the
    Scorecard the workflow made of the run (boxes/store.run_scorecard), with
    what the answerer did, from its Measurement's item. Empty when the
    record holds no such run."""
    from boxes import store as box_store
    st = box_store.Store(rows_dir, "")
    sc = st.run_scorecard(run_id)
    if sc is None:
        return []
    items = {r["qid"]: json.loads(r["event_json"] or "null") or {} for r in st.rows("measurement_item", run_id=run_id)}
    return [{"run_id": run_id, "qid": v["qid"], "split": v.get("split") or "", "verdict": v.get("verdict"),
             "outcome": v.get("outcome"), "try_outcome": v.get("try_outcome"), "wrong_tag": v.get("wrong_tag"),
             "route_check": (v.get("route") or {}).get("check"),
             "route_note": (v.get("route") or {}).get("note") or "",
             "needed": (v.get("search") or {}).get("retrieval_needed"),
             "found": (v.get("search") or {}).get("retrieval_found"),
             "search": (v.get("search") or {}).get("retrieval"),
             # How this try got its fields from search (score_rules.SEARCH_OUTCOMES), read off its own calls.
             "search_outcome": (v.get("search") or {}).get("search_outcome"),
             "passed": {"pass": True, "fail": False}.get(v.get("outcome")) if v.get("counts", True) else None,
             "doubted": score_rules.golden_doubted({**(v.get("judge") or {}), "judge_doubt": v.get("judge_doubt")}),
             "no_golden": bool(v.get("no_golden")), "judge_reason": v.get("reason"), "model_gap": "; ".join((v.get("judge") or {}).get("model_gap") or []),
             "answer_text": items.get(v["qid"], {}).get("answer_text"),
             "final_query": items.get(v["qid"], {}).get("final_query"),
             # Each vote the judge took, comma-joined: one vote, or several when it asked again.
             "judge_votes": (v.get("judge") or {}).get("judge_votes"),
             "rows": items.get(v["qid"], {}).get("rows")} for v in sc.items]


def model_entities(a) -> dict[str, set[str]] | None:
    """The compiled model's entities by source, for the audit's needs check,
    read as set_audit.py --publisher reads them (check_findable.current_entities)
    from the model server eval.toml's [model] names. R begin may run before
    that server is up, so this is best effort: no [model] section, or a server
    that does not answer, gives None, and the audit then checks only that each
    value golden lists its needs. A warning (a stale model, say) is printed."""
    try:
        import config
        cfg = config.load(a.set_dir)
        env, pkg = cfg.get("model", "environment"), cfg.get("model", "package")
        if not (env and pkg and (cfg.get("model", "publisher") or cfg.get("model", "port"))):
            return None
        import check_findable
        declared, warning = check_findable.current_entities(cfg.model_publisher(), env, pkg)
    except Exception:  # noqa: BLE001
        return None
    if warning:
        print(f"# set audit: needs: {warning}", file=sys.stderr)
    return declared


# What the model server's embedding index says, as the search mode it gives.
INDEX_MODE = {"ready": "semantic", "indexing": "semantic", "lexical": "lexical", "error": "error"}


def configured_retrieval(a) -> str | None:
    """The search mode the model server is set up for, from its embedding
    index (serve.read_index): semantic, lexical or error. None when the
    server is not reachable here, or is named by address."""
    try:
        import config
        import serve
        cfg = config.load(a.set_dir)
        if cfg.get("model", "publisher"):
            return None
        index = serve.read_index(int(cfg.get("model", "port")), cfg.get("model", "environment"),
                                 cfg.get("model", "package"))
    except Exception:
        return None
    return INDEX_MODE.get((index or {}).get("status") or "lexical")


def previous_retrieval(rows_dir: pathlib.Path, target: str) -> str | None:
    """The search mode of the target's newest quality measurement that
    recorded one."""
    ms = [m for m in read_rows(rows_dir, "measurement", target=target)
          if m.get("kind") == "quality" and m.get("retrieval_mode")]
    return max(ms, key=lambda m: m.get("started_at") or "")["retrieval_mode"] if ms else None


# What the audit counts, said where a run begins (paid run 9: the conductor learned it from a refusal).
AUDIT_AT_BEGIN = ("it is free and reads this agent's own tool calls from here on: a shell command, a file read "
                  "or a search that names a place a held-out golden is kept voids the run, whatever it was for. "
                  "It runs again before every step that costs money and at R show. Write notes with a file "
                  "tool, never with a shell command")


def audit_at_begin(a, st: State) -> None:
    """The golden audit as a step begins, before its mark is printed. The mark this command prints is in no
    transcript until the command returns, so what can be audited now is what the run's earlier marks reach:
    the same agent's calls in an earlier step, or an earlier session's when its transcript is among those
    searched. A hit refuses, with the one refusal of a void run. A new run has nothing to read yet, and
    says what the audit will count and whether it has a transcript to read at all."""
    if TASK_KIND.get(st.get("last_task") or "") not in QUALITY_TASK_KINDS or not (a.set_dir / "cases.jsonl").is_file():
        return
    if void_of(a, st):
        raise void_refusal(a, st, "No step of it goes on.")
    if conductor_agent_files(a, st) is None and not audit_transcripts(a):
        print("# golden audit: there is NO transcript to read (not run inside Claude Code, and neither --transcript "
              "nor R_TRANSCRIPT names one), so this run will be recorded as not audited: nothing will show it "
              "left the held-out goldens alone. (eval.py optimize audits each agent call's own transcript "
              "instead.)", file=sys.stderr)
        return
    if st.get("audit_marks"):
        try:
            if golden_audit_gate(a, st):
                raise void_refusal(a, st, "No step of it goes on.")
        except AuditUnavailable:
            print("# golden audit: the transcript of the agent that conducted this run before is not among those "
                  "searched, so its calls are not audited here.", file=sys.stderr)
    print(f"# golden audit: on. {AUDIT_AT_BEGIN}.", file=sys.stderr)


def take_over_refusal(st: State) -> str:
    """Why a fresh session cannot take this run over ("" when it can): R begin --take-over keeps what the
    scripts measured and nothing an agent chose, so the run must have stopped with a VALID check of the
    base model and before its first candidate."""
    if TASK_KIND.get(st.get("last_task") or "") not in QUALITY_TASK_KINDS:
        return "it is not a quality run"
    if st.get("step"):
        return f"its step {st['step']['seq']} is still open, so it did not stop"
    if st.cands():
        return (f"it opened {len(st.cands())} candidate(s), and an edit the stopped session chose is not "
                f"taken over")
    bck = (st.get("checks") or {}).get(str(st.get("baseline_check") or "")) or {}
    if bck.get("verdict") != "VALID":
        return "it has no VALID check of the base model to keep"
    return ""


def take_over_words(a, st: State) -> str:
    """How a fresh session keeps this run's paid base check, for the refusal and R show of a void or
    stopped run; "" when it cannot (take_over_refusal)."""
    if take_over_refusal(st):
        return ""
    return (f". Its check {st['baseline_check']} of the base model is paid for and can be kept: in the fresh "
            f"session, with this set and out folder and the same model served, R begin --take-over (it "
            f"refuses unless the model and every golden are what the check measured)")


def take_over(a) -> int:
    """R begin --take-over: a fresh agent session goes on with a quality run that stopped before its first
    candidate, and keeps the checks it paid for (paid run 9: $25.47 of base check ended with the session).
    The run keeps its id; a new step begins. It is honest only while the checks measured what would be
    measured now, so it refuses unless all of this holds:

    - the run has a VALID check of the base model, no open step and no candidate (take_over_refusal);
    - the model the server serves now has the content hash each run of its checks measured;
    - the set's goldens are the ones those runs were scored on (its dataset hash, held-out goldens
      included).

    What an agent of the stopped session chose is not kept, because there is none: no candidate. Its
    audit marks are set aside, so the audit reads this session's transcript alone, from the run's start:
    a hit in the stopped session voided that session, and the checks are the scripts' work, not its.
    The paid checks, the judge check and the model reading stand. The search check of the base is
    measured again (R measure --search), so it is read by the scripts as they are now."""
    import ledger
    from boxes import pin
    st = State.load(a.out)
    wf = st.wf
    why = take_over_refusal(st)
    fresh = f"start a new run: R begin --task {st.get('last_task') or '<task>'} --target {st.get('target')} --new"
    if why:
        raise Refused(f"workflow run {wf} cannot be taken over: {why}.", fresh)
    objective_guard(a, wf, objective_of(st))
    task = st["last_task"]
    if a.task and a.task != task:
        raise Refused(f"--take-over goes on with the run's own task, {task}, not {a.task}.", "R begin --take-over")
    a.task = task
    repo_guard(a)
    watch_guard(a)
    labels = list(dict.fromkeys(lab for ck in st["checks"].values() if ck.get("verdict") == "VALID"
                                for lab in [*(ck.get("a") or []), *(ck.get("b") or [])]))
    rows = {r["run_id"]: r for r in stored_rows(a, "measurement") if r.get("run_id") in labels}
    try:
        served = pin.served_hash(pin.server_of(a.set_dir))
    except (SystemExit, OSError, ValueError) as exc:
        raise Refused(f"cannot read what the model server serves ({str(exc).splitlines()[0]}), so nothing shows "
                      f"it is the model the checks measured.", "serve the model the run measured, then R begin "
                      "--take-over") from None
    set_now = ledger.dataset_sha(a.set_dir)
    for lab in labels:
        meta = {}
        if (run_dir(a, lab) / "run.json").is_file():
            meta = json.loads((run_dir(a, lab) / "run.json").read_text())
        try:
            measured = pin.subject_of_run(meta).content_hash if meta else (rows.get(lab) or {}).get("content_hash")
        except pin.PinRefused:
            measured = (rows.get(lab) or {}).get("content_hash")
        scored_on = meta.get("datasetSha") or (rows.get(lab) or {}).get("set_sha")
        if not measured or not scored_on:
            raise Refused(f"what run {lab} measured is not known here (no run folder and no stored row of it), so "
                          f"nothing shows its check still stands.", fresh)
        if not served or measured != served:
            raise Refused(f"the model server serves content {(served or 'unknown')[:12]}, and run {lab} measured "
                          f"{measured[:12]}: the model changed since the check ran, so the check is not of it.",
                          f"serve the model the run measured (undo any edit and reload) and R begin --take-over "
                          f"again; or {fresh}")
        if not ledger.same_hashing(scored_on, set_now):
            raise Refused(f"run {lab} was scored before {ledger.HASHING_CHANGED}, so nothing shows its check is of "
                          f"this set.", fresh)
        if scored_on != set_now:
            raise Refused(f"the set changed since run {lab} was scored (its goldens and questions hashed "
                          f"{scored_on[:12]} then, {(set_now or 'unknown')[:12]} now), so the check is not of "
                          f"this set.", fresh)
    # What the run pinned when it began comes back from its own rows, never from the set as it is now.
    restore_pins(st, [r for r in stored_rows(a, "golden_pin") if r.get("workflow_run_id") == wf],
                 ([r for r in stored_rows(a, "workflow") if r.get("workflow_run_id") == wf] or [{}])[-1],
                 improving=task == "improve-quality")
    seq = st.next_seq()
    before = void_of(a, st)   # read before the new step opens: what stopped the session before, if the audit did
    st.pop("void", None)
    st["taken_over"] = [*st.get("taken_over", []), {"at": now(), "seq": seq, "void": before,
                                                     "marks": st.get("audit_marks") or []}]
    st["audit_marks"] = []
    st["step"] = {"seq": seq, "task": task}
    st["after_end"] = []
    st.pop("ended", None)
    # The stopped session's audit file is kept under another name: the next audit writes this session's.
    was = a.out / "audit" / f"{wf}.json"
    if was.is_file():
        was.replace(was.with_name(f"{wf}.before-step-{seq}.json"))
    # The search check is measured again: it costs nothing, and it is read by today's scripts.
    again = bool((st.get("search") or {}).get("base"))
    if again:
        st["search"], st["search_again"] = None, "taken over"
    st.save()
    said = (f"taken over by a fresh session; {len(labels)} run(s) of its VALID checks stand: the model served is "
            f"the one they measured ({served[:12]}) and the set is the one they were scored on ({set_now[:12]})")
    write_step(a, st, seq, "started", task, why=said)
    take_lock(a, wf)
    print(f"# workflow {wf}: step {seq} {task} started, {said}. No answer is paid for again"
          + (", and the search check of the base is measured again (R measure --search)" if again else "")
          + ": R show says what comes next."
          + (f" The session before stopped because {before['found']}; its transcript is not this session's, and "
             f"the audit reads this one's from the run's start." if before else ""), file=sys.stderr)
    audit_at_begin(a, st)
    issue_mark(st)
    return 0


def issue_mark(st: State) -> None:
    """Print a new golden-audit mark and keep its digest and the time it was
    printed, never the mark. The audit finds the conductor's own transcript
    as the one where a shell command started by then got this mark back
    (golden_audit.conductor_files), so it is printed last, where a truncated
    output still shows it."""
    import golden_audit
    m = golden_audit.new_mark()
    st["audit_marks"] = [*st.get("audit_marks", []), {**golden_audit.mark_record(m, utcnow()), "at": now()}]
    st.save()
    print(f"# golden audit mark {m}: the golden audit reads the transcript of the agent that sees this line",
          file=sys.stderr)


def storage_note(a) -> None:
    """Say at the start of a run when the set does not say where rows go,
    so the conductor asks before the first R push instead of at the end."""
    try:
        storage(a)
    except Refused as exc:
        print("# " + str(exc).replace("\n", "\n# "), file=sys.stderr)


# ---------------------------------------------------------------- reading stored rows
# `R begin --resume` and a check whose run folders are gone read the run's
# own rows, never table names: the facts are columns. A folder of rows is any
# of: R's out folder (`opt_<table>__<batch>.csv`), a local store
# (`<table>.parquet`, read with DuckDB), or files the conductor saved from the
# history package, one per table (`<table>.jsonl`, or `<table>.json` holding a
# list), which `R begin --resume <W> --print-queries` says how to fetch.

class OlderRecord(SystemExit):
    """A record (a folder of batches, or a store) written by a loop of an older record shape."""


def table_of(f: pathlib.Path) -> str | None:
    """The stored table a batch or a store's file holds; None for a file that is not one. A file of a table an
    older record shape had, which is now a kind of a shared table (ROW_KINDS), is refused: an older loop wrote it,
    and its rows would be read by no one."""
    stem = f.stem
    if stem.startswith(PREFIX) and "__" in stem:
        t = stem[len(PREFIX):].split("__", 1)[0]
    elif f.suffix in (".jsonl", ".json", ".parquet"):
        t = stem
    else:
        return None
    if t in MERGED_AWAY:
        raise OlderRecord(f"Invalid record: {f} holds `{t}` rows as a table of its own, which an older loop wrote. "
                          f"This loop stores them as columns of {MERGED_AWAY[t]} (record shape "
                          f"{RECORD_SCHEMA_VERSION}) and never reads that file. Fix: start a new record (a new local "
                          f"store, or the hosted tables loaded empty), and run the loop again.")
    if t in ROW_KINDS and t not in SCHEMA:
        raise OlderRecord(f"Invalid record: {f} holds `{t}` rows as a table of its own, which an older loop wrote "
                          f"(an older record shape). This loop stores them in {MERGED_INTO[t]} "
                          f"(record shape {RECORD_SCHEMA_VERSION}) and never reads that file. Fix: start a new record "
                          f"(a new local store, or the hosted tables loaded empty), and run the loop again.")
    return t if t in SCHEMA else None


def name_order(f: pathlib.Path) -> list:
    """A file's place in name order, with each run of digits compared as a
    number: a batch's tenth rewrite (`_row10`, `_w10`) comes after its
    ninth, where plain text order put it before."""
    return [int(x) if x.isdigit() else x for x in re.split(r"(\d+)", str(f))]


def read_rows(rows_dir: pathlib.Path, table: str, **where: str) -> list[dict]:
    """One table's rows in a folder of rows, one per key (the last read
    wins: a stored table first, then a nested folder's files, then the
    folder's own batches, each in name order, and a later batch holds the
    later row), kept where every `where` column equals its value.
    A Parquet file is a local store's table, or batches R flush merged for a
    load (`load/opt_<table>__<batch>.parquet`). A kind (ROW_KINDS) is read from
    the table it is stored in, as its kind holds it."""
    if table in ROW_KINDS:
        return [as_kind(table, r) for r in stored_rows_of(rows_dir, MERGED_INTO[table], from_table=table)
                if all(as_kind(table, r).get(c) == v for c, v in where.items())]
    return stored_rows_of(rows_dir, table, **where)


def stored_rows_of(rows_dir: pathlib.Path, table: str, **where: str) -> list[dict]:
    """read_rows of a stored table, as the table holds them (a shared table's rows of every kind)."""
    keys = SCHEMA[table][0]
    out: dict[tuple, dict] = {}
    files = sorted((f for f in rows_dir.rglob("*") if f.is_file() and f.suffix in (".csv", ".jsonl", ".json", ".parquet")
                    and table_of(f) == table and not f.name.startswith(".")),
                   # A stored table first; then a nested folder's files (a fetched snapshot, a flush's merge)
                   # before the folder's own batches, which are newer; name order within each.
                   key=lambda f: (f.stem != table, f.parent == rows_dir, name_order(f)))
    for f in files:
        if f.suffix == ".parquet":
            rows = parquet_rows(f)
        elif f.suffix == ".csv":
            with f.open(newline="") as fh:
                rows = list(csv.DictReader(fh))
        elif f.suffix == ".jsonl":
            rows = [json.loads(l) for l in f.read_text().splitlines() if l.strip()]
        else:
            data = json.loads(f.read_text())
            rows = data if isinstance(data, list) else data.get("rows") or []
        stamps = {c for c, t, _ in SCHEMA[table][1] if t == "timestamp"} if f.suffix in (".jsonl", ".json") else ()
        for r in rows:
            r = {k: ("" if v is None else ("true" if v is True else "false" if v is False else str(v)))
                 for k, v in r.items()}
            for c in stamps:
                # A row fetched through the history model says a timestamp as "2026-12-14T15:07:23.000Z"; the
                # store says the same instant as "2026-12-14T15:07:23+00:00" (parquet_rows). One form.
                if r.get(c):
                    try:
                        r[c] = datetime.datetime.fromisoformat(r[c].replace("Z", "+00:00")).astimezone(
                            datetime.timezone.utc).isoformat()
                    except ValueError:
                        pass
            if all(r.get(c) == v for c, v in where.items()):
                k = tuple(r.get(c) for c in keys) + ((r.get("revision"),) if "revision" in r else ())
                out.pop(k, None)
                out[k] = r
    return list(out.values())


cand_n = loop_rules.cand_n


def truthy(v) -> bool:
    return str(v).lower() == "true"


# A stored table's own source in the history model: the record file's source for the table (one source a
# table, its rows as stored: record.local.malloy, record.hosted.malloy), which history.malloy exports under
# this name (history_model.MALLOY). A reader that rebuilds state in Python from rows (a resume, pull_set.py)
# reads these and nothing else. A derived source of the model filters, groups or renames: `steps` is one row
# a step with no `event`, `measurements` leaves the search measurements out, `decisions` leaves out the
# confirm check's, `goldens` keeps a question's newest revision only.
STORED_SOURCE = "stored_{}"


def stored_source(table: str) -> str:
    """The history model's source for the stored table `table`, rows as stored."""
    if table not in SCHEMA:
        raise ValueError(f"Invalid table {table!r}: expected a table record.py stores (record.SCHEMA). A kind of a "
                         f"shared table (record.ROW_KINDS) is read from its table, by from_table.")
    return STORED_SOURCE.format(table)


# The tables resume reads: R's own, and the boxes' values the search phase is rebuilt from (the search
# check's Scorecard row, each search decision's Comparison, the Workload the searches came from, and the
# Subject a search probe pinned).
# Each is read from its stored source (stored_source), never from a derived one. A test resumes a run from
# these queries alone, through a Publisher, and fails when the resume reads a table that is not here.
#
# No verdict is read: a verdict holds the judge's reason, which quotes the golden, and the rows of these
# queries land in a folder the conductor's session reads. A verb that needs a run's verdicts on another
# machine gets them from a script (pull_set.py --answers), into files the golden audit counts.
RESUME_TABLES = ("workflow", "workflow_event", "measurement", "check", "candidate", "decision", "golden",
                 "log_sample", "option", "candidate_target", "scorecard", "comparison", "workload", "workload_item",
                 "subject")
# The kinds of row a resume reads out of those tables (record.MERGED_INTO), each split off by its from_table.
RESUME_KINDS = ("golden_pin", "run_copy", "spend", "step", "candidate_run", "candidate_event", "measurement_void")
# A table a resume reads that also holds a golden's content (golden_audit.CONTENT_COLUMNS): the columns the
# resume reads of it, and nothing else of it is fetched. A golden: which question, which revision, its
# status (what the run repaired, what it holds for a person), and the run that stored the row.
RESUME_COLUMNS = {"golden": ("workflow_run_id", "target", "qid", "revision", "status")}
# The history model's source for those columns of the table, each row as stored (history_model.MALLOY).
RESUME_SOURCES = {"golden": "golden_statuses"}


def resume_source(table: str) -> str:
    """The history model's source a resume reads `table` from: the stored table's own, or, for a table
    that holds a golden's content, the one that leaves the content out (RESUME_SOURCES)."""
    return RESUME_SOURCES.get(table) or stored_source(table)


# The limit each printed query sets. With none, Publisher cuts a query at its default (1,000 rows) and says so
# only in the response. This is Publisher's default row cap (`query.maxRows`), and a server with a lower cap
# answers a longer result with HTTP 413, not with part of it. No table of one run comes near it, and a file
# that holds this many rows was cut, so the resume refuses it.
RESUME_ROW_LIMIT = 100_000


def print_resume_queries(wf: str) -> int:
    print(f"# Save each query's rows as <folder>/<table>.jsonl, one row a line, from the {HISTORY_PACKAGE} "
          f"package's history model, then: R begin --resume {wf} --rows <folder>. Each query reads a stored "
          f"table as stored and sets its own limit ({RESUME_ROW_LIMIT:,} rows): a response that says it was cut "
          f"is not the table, and the resume refuses a file that long. No query returns a golden's value, "
          f"query or rows, or a judge's reason: run them as printed.", file=sys.stderr)
    for table in RESUME_TABLES:
        print(json.dumps({"table": table, "file": f"{table}.jsonl",
                          "query": f"run: {resume_source(table)} -> {{ where: workflow_run_id = '{wf}'; select: *; "
                                   f"limit: {RESUME_ROW_LIMIT} }}"}))
    return 0


def rebuild_opened(st: State, R: dict[str, list[dict]]) -> dict[str, dict[str, dict]]:
    """Rebuild each candidate of one workflow run from its rows: what `R candidate` stored when it opened
    (its targets, its option, where its edit starts and its own files, its kind of edit) and its last event.
    Returns each candidate's events (candidate id -> event -> its newest row). A resume calls this, and so
    does the reader of a candidate no state knows (stored_pin): one function, so both read the same."""
    for r in R["candidate"]:
        n = cand_n(r["candidate_id"])
        if n is None:
            continue
        targets = [t["qid"] for t in R["candidate_target"] if t.get("candidate_id") == r["candidate_id"]]
        gates = [g for g in str(r.get("gates") or "").split(",") if g]
        st.cands()[str(n)] = {"id": r["candidate_id"], "last": "open", "kind": r.get("kind") or "",
                              **({"targets": sorted(targets)} if targets else {}),
                              # A latency candidate's option and its simulation; where the edit starts and
                              # its own files, as R recorded them (cmd_candidate, record_tree).
                              **({"option": r["option_id"], "simulation": r.get("simulation_id") or ""}
                                 if r.get("option_id") else {}),
                              **{k: r[col] for k, col in (("base_commit", "base_commit"), ("base_tree", "base_tree"),
                                                          ("cand_tree", "tree"), ("base_candidate", "base_candidate_id"))
                                 if r.get(col)},
                              # The edit's kind and source, and the checks of its kind it went past: R show
                              # and R end name them, and a check passed with a reason is not asked again.
                              **({"edit_kind": r["edit_kind"], "attested_source": r.get("attested_source") or ""}
                                 if r.get("edit_kind") else {}),
                              **({"kind_gates": sorted(g for g in gates if g in propose_rules.KIND_CHECKS)}
                                 if any(g in propose_rules.KIND_CHECKS for g in gates) else {}),
                              **({"unattested_why": r.get("why") or ""}
                                 if propose_rules.unattested(r.get("edit_kind"), r.get("attested_source")) else {})}
    events: dict[str, dict[str, dict]] = {}  # candidate id -> event -> its newest row
    for r in sorted(R["candidate_event"], key=decide_rules.event_order):
        n = cand_n(r["candidate_id"])
        events.setdefault(r["candidate_id"], {})[r["event"]] = r
        c = st.cands().setdefault(str(n), {"id": r["candidate_id"], "last": "open", "kind": ""})
        # Where the candidate stands after this event (an outcome is read by time: the latest is its).
        c["last"] = decide_rules.standing_after(c.get("last", "open"), r["event"])
    return events


def resume(a) -> int:
    """Rebuild a workflow run's state from its stored rows: the next step,
    the open step, the checks and their runs, the baseline, the candidates
    and their last event, the reruns, what was repaired or held. A resume
    that finds no row of the run refuses, rather than starting over and
    writing over the run's own rows."""
    wf = a.resume.strip()
    if getattr(a, "print_queries", False):
        return print_resume_queries(wf)
    if not a.rows or not pathlib.Path(a.rows).is_dir():
        raise Refused("--resume needs --rows: a folder of the run's stored rows.",
                      f"R begin --resume {wf} --print-queries says what to fetch; or pass the out folder "
                      f"or the local store's rows folder")
    rows_dir = pathlib.Path(a.rows).resolve()
    R = {t: read_rows(rows_dir, t, workflow_run_id=wf) for t in (*RESUME_TABLES, *RESUME_KINDS)}
    cut = [t for t in RESUME_TABLES if len(R[t]) >= RESUME_ROW_LIMIT]
    if cut:
        raise Refused(f"{cut[0]} holds {len(R[cut[0]]):,} rows, the limit of its query, so rows may be missing"
                      + (f" (and {len(cut) - 1} more table(s) the same)" if len(cut) > 1 else "") + ".",
                      f"read the table in pages (order_by its key, a limit a page) into the same file, or "
                      f"resume from the stored rows themselves (--rows <the local store's rows folder>)")
    if not any(R[t] for t in ("workflow", "step", "measurement")):
        raise Refused(f"no stored row of workflow run {wf} in {rows_dir}.",
                      "check the id (R ends every reply with it), and fetch its rows (--print-queries)")
    if not R["workflow"]:
        # The run's own row says which record shape began it, and holds what a rewrite of it keeps (its caveat,
        # budget, origin): a resume without it would neither check the shape nor keep the row whole.
        raise Refused(f"no workflow row of workflow run {wf} in {rows_dir}: it says which record shape began the "
                      f"run, and a resume keeps it whole.",
                      f"fetch it with the run's other rows (R begin --resume {wf} --print-queries), or begin a new run")
    # Any shape but this loop's is refused, a newer one too: a later loop may move rows to tables this one never
    # reads, and a resume that read only what it knows would rebuild the run without them.
    other = [r for r in R["workflow"] if str(r.get("record_shape") or "") != str(RECORD_SCHEMA_VERSION)]
    if len(other) == len(R["workflow"]):
        shape = str(other[0].get("record_shape") or "")
        newer = shape.isdigit() and int(shape) > RECORD_SCHEMA_VERSION
        raise Refused(f"workflow run {wf} was begun by {'a newer' if newer else 'an older'} loop that stores record "
                      f"shape {shape or 'older than 2'}; this loop stores and reads shape {RECORD_SCHEMA_VERSION}, so "
                      f"the run's rows " + ("this loop does not know are not read." if newer
                                            else "of the tables merged since are not read."),
                      "resume it with the loop that began it" if newer else
                      "begin a new run (R begin) on a record of this shape: nothing of an older record migrates")
    target = a.target or next((r["target"] for t in R.values() for r in t if r.get("target")), "") \
        or set_target(a.set_dir)
    if not target:
        raise Refused(f"cannot tell the target of {wf}.", "pass --target <target>")
    # Every decision is written by one function now (boxes/store.Store.write_decision), and a resume reads
    # what that writer stores: the rule that decided, its version, the round, an undecided confirm check.
    # An older record is never converted: start a new one.
    old = [d for d in R.get("decision") or [] if not d.get("decision_id") or not d.get("lost_json")]
    if old:
        raise Refused(f"{len(old)} decision row(s) of {wf} in {rows_dir} were written before every decision had "
                      f"one writer: they hold no decision id, or no rule version, words and lost items of their own.",
                      "start a new record (a new local store, or the hosted tables loaded empty) and begin a "
                      "new run: nothing of an older record migrates")
    wfrow = R["workflow"][-1]
    objective_guard(a, wf, wfrow.get("objective") or "")
    # The row as stored, and how many times it was written again (`<wf>_row<n>`): a rewrite after the resume
    # (write_workflow_row) starts from the whole row and sorts after every rewrite before it.
    row_n = max((int(m.group(1)) for d in {pathlib.Path(a.out), rows_dir} if d.is_dir() for f in d.iterdir()
                 for m in [re.match(rf"{PREFIX}workflow__{re.escape(wf)}_row(\d+)", f.name)] if m), default=0)
    st = State()
    st.path = a.out / "state.json"
    st.update(workflow=wf, target=target, base_version=wfrow.get("base_version") or "", checks={}, candidates={},
              workflow_row={k: (v if v != "" else None) for k, v in wfrow.items() if k != "key"}, workflow_n=row_n,
              check_n=0, replay_n=0, option_n=0, resumed=True, tag=random_hex()[:4],
              started_at=wfrow.get("started_at") or "", rows_dir=str(rows_dir),
              # The model an improve-latency run started from (kept_tree).
              **({"start_tree": wfrow["start_tree"]} if wfrow.get("start_tree") else {}),
              # What the run may spend, and whether eval.py optimize conducts it (the golden audit then
              # reads its conductor calls, golden_audit_gate).
              **({"budget_usd": float(wfrow["budget_usd"])} if wfrow.get("budget_usd") else {}),
              **({"objective": wfrow["objective"]} if wfrow.get("objective") else {}),
              **({"optimize": True} if wfrow.get("conductor") == "optimize" else {}))
    # Steps: the highest number used, the workflow steps begun, those ended.
    seq_max, started, ended = 0, {}, set()
    for r in R["step"]:
        seq = int(r["seq"])
        seq_max = max(seq_max, seq)
        if r["event"] == "started" and not truthy(r.get("command")):
            started[seq] = r["task"]
        elif r["event"] == "ended":
            ended.add(seq)
    st["seq"] = seq_max + 1
    if started:
        st["last_task"] = started[max(started)]
    open_steps = [s for s in started if s not in ended]
    if open_steps:
        st["step"] = {"seq": max(open_steps), "task": started[max(open_steps)]}
    # Candidates, their targets and their last event.
    events = rebuild_opened(st, R)
    kind = "latency" if any("latency" in TASK_KIND.get(t, "") for t in [*started.values(), st.get("last_task") or ""]) \
        else "quality"
    for c in st.cands().values():
        c["kind"] = c.get("kind") or kind
    # What the run pinned when it began: each golden's hash and who signs off, from its own rows.
    if kind == "quality":
        restore_pins(st, R["golden_pin"], wfrow, improving="improve-quality" in started.values())
    confirm_runs = {r["run_id"] for r in R["candidate_run"] if r.get("role") == "confirm"}
    meas = {r["run_id"]: r for r in R["measurement"]}
    def params_of(run: str) -> dict:
        try:
            v = json.loads(meas.get(run, {}).get("selection_params") or "{}")
        except ValueError:
            v = {}
        return v if isinstance(v, dict) else {}
    def mark_of(runs: list[str]) -> str:
        if any(x in confirm_runs or params_of(x).get("confirm") for x in runs):
            return "confirm"
        return "focus" if any(meas.get(x, {}).get("selection") == "focus" for x in runs) else ""
    # Checks, from their rows; a check measured and not yet compared is pending.
    for r in R["check"]:
        n = int(r["check_n"])
        # A stored Check names its runs (runs_json); the history model's
        # `checks` source lists them comma-joined (run_a, run_b).
        runs = json.loads(r["runs_json"]) if r.get("runs_json") else \
            {s: [x for x in (r.get(f"run_{s}") or "").split(",") if x] for s in ("a", "b")}
        a_runs, b_runs = runs.get("a") or [], runs.get("b") or []
        verdict = r.get("verdict") or {"valid": "VALID", "invalid": "INVALID"}.get(r.get("result") or "", r.get("result") or "")
        st["checks"][str(n)] = {"role": r.get("role") or "", "cand": cand_n(r.get("candidate_id") or ""),
                                "verdict": verdict, "a": a_runs, "b": b_runs,
                                "mark": mark_of(a_runs + b_runs)}
        st["check_n"] = max(st["check_n"], n)
    # A voided measurement is no run of its check or round. Not in
    # RESUME_TABLES until the history model has a source for it, so only a
    # folder of rows that holds the table says so.
    voided = measure_rules.voided_measurements(read_rows(rows_dir, "measurement_void", workflow_run_id=wf))
    confirm_reruns: dict[int, dict] = {}  # confirm check -> the reruns it paid for, and their rounds
    for r in sorted(R["measurement"], key=lambda r: (r.get("started_at") or "", r["run_id"])):
        if r.get("kind") == "latency":
            # A voided replay still holds its number: counting it keeps the
            # next replay from taking that run id again.
            st["replay_n"] += 1
        if r["run_id"] in voided:
            continue
        if r.get("kind") == "latency":
            # Only a replay that finished is the base (measure_latency); one that did not is named.
            if r.get("role") == "baseline" and (r.get("status") or "complete") == "complete":
                st["baseline_replay"] = r["run_id"]
            elif r.get("role") == "baseline":
                st["incomplete_replays"] = [*(st.get("incomplete_replays") or []), r["run_id"]]
            continue
        n = cand_n(r.get("candidate_id") or "")
        # A rerun that did not finish does not count (measure_rerun): it is no try of its round.
        counts = (r.get("status") or "complete") == "complete"
        if r.get("selection") == "rerun" and n is not None:
            c = st.cands().setdefault(str(n), {"id": r["candidate_id"], "last": "open", "kind": "quality"})
            c["rounds"] = max(int(c.get("rounds") or 0), int(r.get("rerun") or 0))
            side = "candidate" if r.get("role") == "candidate" else "baseline"
            reruns = c.setdefault("reruns", {"baseline": [], "candidate": []})
            if counts:
                reruns[side].append(r["run_id"])
            continue
        if r.get("selection") == "rerun" and params_of(r["run_id"]).get("confirm_check"):
            # A rerun a confirm check asked for, on its base: it names the check, not a candidate.
            x = confirm_reruns.setdefault(int(params_of(r["run_id"])["confirm_check"]), {"reruns": [], "rounds": 0})
            if counts:
                x["reruns"].append(r["run_id"])
                x["rounds"] = max(x["rounds"], int(r.get("rerun") or 0))
            continue
        if not r.get("check_n") or r["check_n"] in st["checks"]:
            continue
        p = st.setdefault("pending", {"n": int(r["check_n"]), "role": r.get("role") or "",
                                      "cand": n, "a": [], "b": []})
        side = r.get("side") if r.get("side") in ("a", "b") else "a"
        p[side].append({"label": r["run_id"], "slice": r.get("slice") or None})
        p["mark"] = mark_of([r["run_id"]]) or p.get("mark", "")
        st["check_n"] = max(st["check_n"], int(r["check_n"]))
    for n, ck in sorted(st["checks"].items(), key=lambda x: int(x[0])):
        if ck["role"] == "baseline" and ck["verdict"] == "VALID":
            st["baseline_check"] = int(n)
            st.setdefault("origin", {"check": int(n), "a": ck["a"], "b": ck["b"]})
        if ck.get("mark") == "confirm":
            continue  # the confirm check is rebuilt below, once the candidates' states are known
        if ck["role"] == "candidate" and str(ck["cand"]) in st.cands():
            c = st.cands()[str(ck["cand"])]
            c["check"] = int(n)
            c["selection"] = "focus" if ck.get("mark") == "focus" else "all"
            st["focus_used"] = st.get("focus_used") or c["selection"] == "focus"
            covers = params_of(next(iter(ck["a"] + ck["b"]), "")).get("covers") or []
            if covers and ck["verdict"] == "VALID":
                c["covers"] = list(covers)
    def started(ck: dict) -> datetime.datetime | None:
        return min((t for t in (parse_at(meas.get(x, {}).get("started_at")) for x in ck["a"] + ck["b"]) if t),
                   default=None)
    # A confirm check names the edits it measured; so does an answer-phase candidate's check that covered the
    # edits kept at search beneath it.
    confirms = {
        int(n): (params_of(next(iter(ck["a"] + ck["b"]), "")).get("confirm") or [], started(ck))
        for n, ck in st["checks"].items() if ck.get("mark") == "confirm" and ck["verdict"] == "VALID"}
    covering = {c["check"]: c for c in st.cands().values() if c.get("covers")}
    confirms.update({n: (list(c["covers"]), started(st["checks"][str(n)])) for n, c in covering.items()})
    confirm_decided, reopened_since = rebuild_confirm_drops(st, events, confirms)
    for n, c in covering.items():
        dp = events.get(c["id"], {}).get("dropped")
        if c.get("last") == "dropped" and (dp or {}).get("reason") == "lost_with_search_edits":
            c["confirm_dropped"] = {"check": n, "with": list(c["covers"]), "lost": []}
    # The newest kept candidate is the base of the next one.
    kept = [(int(k), c) for k, c in st.cands().items() if c.get("check")
            and c.get("last") in KEPT_STATES]
    if kind == "quality" and kept:
        _, c = max(kept, key=lambda x: x[0])
        st["baseline_check"], st["base_candidate"] = c["check"], c["id"]
        # Its runs, reruns included, are the next candidate's base (cmd_decide, on a keep).
        ck = st["checks"].get(str(c["check"])) or {}
        st["base_labels"] = [*(ck.get("a") or []), *(ck.get("b") or []), *(c.get("reruns") or {}).get("candidate", [])]
    # A confirm check that kept the edits of a search run is the base from then on (decide_confirm): the
    # next candidate is compared with its runs, not with the first baseline check, which would credit it
    # with what those edits gained. A candidate kept on its own check after it is the base instead.
    searched = any(r.get("instrument") == "search" for r in R["measurement"])
    held = [n for n, r in confirm_decided.items() if r == "kept" and st["checks"].get(str(n), {}).get("mark") == "confirm"
            and n > int((st.get("baseline_check") if kept else 0) or 0)]
    if kind == "quality" and searched and held:
        n = max(held)
        ck = st["checks"][str(n)]
        top = max((c for c in st.cands().values() if c["id"] in confirms[n][0] and c.get("last") in KEPT_STATES),
                  key=lambda c: cand_n(c["id"]) or 0, default={})
        st["origin"] = {"check": n, "a": list(ck["a"]), "b": list(ck["b"]), "candidate": top.get("id", "")}
        st["baseline_check"], st["base_labels"] = n, list(ck["a"]) + list(ck["b"])
    rebuild_candidates(st, R, events)
    restore_copies(a, st, R["run_copy"])
    restore_spend(st, R["spend"], R["candidate"])
    if kind == "latency":
        rebuild_replays(st, R, events, voided)
    # A confirm check measured before a later candidate's check confirms
    # nothing now: R candidate after it starts one again (cmd_candidate).
    last_cand = max((int(c.get("check") or 0) for c in st.cands().values()), default=0)
    for n, ck in st["checks"].items():
        if ck.get("mark") == "confirm" and int(n) > last_cand:
            decided = confirm_decided.get(int(n))
            # A decided check names the edits it measured; an edit reopened since it dropped them clears it.
            ids = confirms[int(n)][0] if decided else [c["id"] for _, c in kept_quality(st)]
            st["confirm"] = None if int(n) in reopened_since else {
                "check": int(n), "verdict": ck["verdict"], "cids": ids, "a": ck["a"], "b": ck["b"],
                "decided": decided or (None if ids or ck["verdict"] != "VALID" else "dropped"),
                # The reruns it already paid for (confirm_reruns), so no round is paid for twice.
                **({k: v for k, v in confirm_reruns[int(n)].items() if v} if int(n) in confirm_reruns else {})}
            # A confirm check R decide left undecided is a stored decision (decide_confirm): R show says
            # "not confirmed" at once, without R decide running again.
            left = undecided_confirm(R.get("decision") or [], ids, started(ck))
            if st["confirm"] and not st["confirm"].get("decided") and left:
                st["confirm"]["undecided"] = {**left, "rounds": int(st["confirm"].get("rounds") or 0)}
    # What this run repaired (a hold or a retirement is not a repair) and
    # what it holds for a person: each question's newest key row of the run.
    newest: dict[str, dict] = {}
    for r in sorted(R["golden"], key=lambda r: int(r.get("revision") or 0)):
        newest[r["qid"]] = r
    repaired = sorted({r["qid"] for r in R["golden"] if r.get("status") == "repaired"})
    if repaired:
        st.update(repaired=repaired, repair_n=len(repaired))
    held = sorted(q for q, r in newest.items() if r.get("status") == "needs_review")
    if held:
        st["held"] = held
    if R["log_sample"]:
        st["sample_id"] = max(R["log_sample"], key=lambda r: (r.get("window_end") or "", r["sample_id"]))["sample_id"]
    if R["option"]:
        st["option_n"] = len({r.get("simulation_id") for r in R["option"]})
    # The search loop (R measure --search), from its stored values: each candidate's search decision,
    # and the loop on the newest base search check, unless a confirm check was measured after it.
    base_runs = sorted((r for r in R["measurement"] if r.get("instrument") == "search"
                        and re.fullmatch(rf"s-{re.escape(wf)}-base\d+", r["run_id"])),
                       key=lambda r: r.get("started_at") or "")
    if base_runs:
        from boxes import store as box_store
        bs = box_store.Store(rows_dir, target, workflow_run_id=wf)
        # Times compared to the second: a measurement's end in Z, a decision's in +00:00.
        st["search_n"], since = len(base_runs), (base_runs[-1].get("started_at") or "")[:19]
        # The check's Scorecard by its row: its id, its Workload and its Subject. Its verdicts are not read
        # (RESUME_TABLES).
        sc = bs.run_scorecard_row(base_runs[-1]["run_id"])
        done = sorted((d for d in bs.rows("decision", workflow_run_id=wf) if d.get("instrument") == "search"),
                      key=lambda d: ((d.get("at") or "")[:19], cand_n(d["candidate_id"]) or 0))
        for d in done:
            c = st.cands().get(str(cand_n(d["candidate_id"])))
            if c is not None:
                cmp = bs.one("comparison", "comparison", comparison_id=d["comparison_id"])
                c["search"] = {"result": d["result"], "decision": d["decision_id"], "comparison": d["comparison_id"],
                               "scorecard": cmp["candidate_scorecard_id"]}
                if d["result"] == "kept":
                    c["selection"] = "search"
                    st["search_screened"], st["base_candidate"] = True, d["candidate_id"]
        # A check that covered the edits kept at search comes after the search phase by its making.
        confirmed_after = bool(covering) or any(
            (meas.get(x, {}).get("started_at") or "")[:19] > since for ck in st["checks"].values()
            if ck.get("mark") == "confirm" for x in ck["a"] + ck["b"])
        if sc:
            items = bs.workload(sc["workload_id"]).items
            # The runs whose tries the check sent, as its Workload names them: the base's answer runs, or the
            # search probe's run. A Workload of the set's own searches names none.
            sent = list(dict.fromkeys(t.get("run") for i in items for t in i.get("tries") or [] if t.get("run")))
            if len(sent) == 1 and re.fullmatch(rf"p-{re.escape(wf)}-\d+", sent[0]):
                sub = bs.subject(sc["subject_id"])
                st["search_probe"] = {"label": sent[0], "content": sub.content_hash, "mode": sub.search_mode}
                st["probe_n"] = int(sent[0].rsplit("-", 1)[1])
            loop = {"base": sc["scorecard_id"], "workload": sc["workload_id"], "subject": sc["subject_id"],
                    "runs": sent or search_runs(st), "decisions": [[d["decision_id"], d["comparison_id"]]
                                                           for d in done if (d.get("at") or "")[:19] >= since],
                    "from": {i["qid"]: i.get("searchesFrom") or ("set" if i.get("searchTargets") else "none")
                             for i in items}}
            # A loop an answer check has covered is closed: kept only for the run's headline (close_search_loop).
            st["search_closed" if confirmed_after else "search"] = loop
    if st.get("pending"):
        rebuild_selection(a, st, st["pending"], rows_dir)
    if kind == "quality" and kept_quality(st):
        # The next candidate is built on the newest kept edit, whichever check kept it (cmd_decide,
        # measure_search): R serves that one as its base.
        st["base_candidate"] = kept_quality(st)[-1][1]["id"]
    resume_owed_serve(st, R["candidate_event"])
    if not wfrow.get("signoff_by"):
        # Every workflow row written since these were stored says who signs off: this one is older.
        print(f"# the record of workflow run {wf} was written before a run's budget, its spend outside the run "
              f"folders and the model's git trees were stored. So this run has no budget here; what its judge "
              f"check, the golden agent's routes and any agent call cost is not in its spend; and R cannot tell "
              f"which model's files it keeps (a latency run's kept-model guard says nothing).", file=sys.stderr)
    st.save()
    summary = {"workflow": wf, "target": target, "next_seq": st["seq"], "open_step": st.get("step"),
               "baseline_check": st.get("baseline_check"), "baseline_replay": st.get("baseline_replay"),
               "checks": {n: c["verdict"] for n, c in st["checks"].items()},
               "pending_check": (st.get("pending") or {}).get("n"),
               "candidates": {c["id"]: c["last"] for c in st.cands().values()},
               **({"held": held} if held else {})}
    print("# rebuilt: " + json.dumps(summary), file=sys.stderr)
    print("# local run folders are not rebuilt: a verb that needs one that is gone says so.",
          file=sys.stderr)
    audit_at_begin(a, st)
    issue_mark(st)
    return 0


def resume_owed_serve(st: State, rows: list[dict]) -> None:
    """On resume: the model R owed and had not served yet (owe_model), from the newest serve_owed row, so
    the next command that serves or measures serves it first, or refuses, as it would have. R owes one
    model at a time, and an owed_served row names the debt it paid (both carry its id in `reason`). The
    server's content hashes are not stored, so the first serve of it asks the server to read the files
    (unconfirmed_write) rather than take files that match as served."""
    owed = [r for r in rows if r.get("event") == "serve_owed"]
    if not owed:
        return
    o = max(owed, key=lambda r: r.get("reason") or "")
    debt, cid = o.get("reason") or "", o["candidate_id"]
    if any(r.get("event") == "owed_served" and (r.get("reason") or "") == debt for r in rows):
        return
    st["owed"] = {"side": o.get("side") or "candidate", "id": cid, "tree": o.get("tree"), "files": o.get("files"),
                  "what": f"the model R owed for {cid} when the record was written", "debt": debt}
    if o.get("tree"):
        st["unconfirmed_write"] = {"tree": o["tree"]}
    print(f"# {cid}: R owed a model the run goes on from when the record was written, and had not served it: "
          f"the next command that serves or measures serves it first, or refuses", file=sys.stderr)


def undecided_confirm(decisions: list[dict], ids: list[str], since) -> dict | None:
    """What the newest decision of the confirm check's rule (decide.CONFIRM_RULE_NAME) says of the edits
    `ids`, when it left them undecided: its reason code and its words. None when the newest one kept or
    dropped them, or there is none since the check's runs started (`since`)."""
    from boxes import decide as decide_box
    mine = [d for d in decisions if d.get("rule") == decide_box.CONFIRM_RULE_NAME and d.get("candidate_id") in ids
            and (since is None or (parse_at(d.get("at")) or since) >= since)]
    if not mine:
        return None
    last = max(mine, key=lambda d: (parse_at(d.get("at")) or datetime.datetime.min.replace(
        tzinfo=datetime.timezone.utc), int(d.get("round") or 0)))
    if last.get("result") != "undecided":
        return None
    try:
        said = "; ".join(x.get("detail") or "" for x in json.loads(last.get("conditions_json") or "[]")
                         if x.get("held") is None)
    except ValueError:
        said = ""
    return {"reason": last.get("reason") or "", "detail": said or last.get("detail") or ""}


def rebuild_candidates(st: State, R: dict[str, list[dict]], events: dict[str, dict[str, dict]]) -> None:
    """Rebuild, on resume, what R decide reads of each candidate and nothing else holds: the runs it is
    compared with, and the round its next decision is. From the record:

    - its base runs are its `candidate_run` rows of role baseline, in the order written (cmd_candidate):
      `base_labels`, the first as `baseline`, and the check they are of as `baseline_check`. Without them
      a candidate reopened after a later keep was compared with that later edit's runs.
    - its round is its newest answer decision's, plus one when that decision asked for reruns or the
      candidate was reopened since (cmd_decide, reopen_candidate). Without it the next decision wrote
      over the one before.
    - `max_rounds`, for a reopened candidate: the round it was reopened into and the usual rerun rounds
      after it.
    - an open round of reruns, from the decision that asked for it (`rerun_plan_json`) and the reruns of
      that round that finished: R measure --rerun goes on with the ones left.
    - the version of the keep rule that decided it (`rule_version` on its newest decision)."""
    checks = st.get("checks") or {}
    # A candidate's own reruns on its base are `candidate_run` rows of role baseline too: they are its
    # reruns (c["reruns"]), read beside its base, never part of it.
    own = {(r.get("candidate_id"), r["run_id"]) for r in R.get("measurement") or [] if r.get("selection") == "rerun"}
    base_of: dict[str, list[str]] = {}
    for r in R.get("candidate_run") or []:
        if r.get("role") == "baseline" and (r["candidate_id"], r["run_id"]) not in own:
            base_of.setdefault(r["candidate_id"], []).append(r["run_id"])
    from boxes import decide as decide_box
    decided: dict[str, list[dict]] = {}
    for d in R.get("decision") or []:
        # The keep rule's own decisions: the confirm check and the covered edits store theirs under their rule.
        if d.get("rule") == decide_box.ANSWER_RULE_NAME and str(d.get("round") or "").lstrip("-").isdigit():
            decided.setdefault(d["candidate_id"], []).append(d)
    done: dict[tuple[str, int, str], int] = {}
    for c in st.cands().values():
        for side, runs in (c.get("reruns") or {}).items():
            for run in runs:
                rnd = re.search(r"r(\d+)[bc]\d+(?:-\d+)?$", run)
                if rnd:
                    done[(c["id"], int(rnd[1]), side)] = done.get((c["id"], int(rnd[1]), side), 0) + 1
    for c in st.cands().values():
        base = base_of.get(c["id"]) or []
        if base:
            c["baseline"] = base[0]
            c["base_labels"] = base
            n = next((int(n) for n, ck in sorted(checks.items(), key=lambda x: int(x[0]))
                      if base[0] in [*(ck.get("a") or []), *(ck.get("b") or [])]), None)
            if n is not None and c.get("kind") == "quality":
                c["baseline_check"] = n
        ds = sorted(decided.get(c["id"]) or [], key=lambda d: int(d["round"]))
        if not ds:
            continue
        last = ds[-1]
        # The version of the keep rule that decided it, from the decision itself: R candidate --reopen
        # says "the keep rule changed" only when it did.
        if str(last.get("rule_version") or "").isdigit():
            c["rule_version"] = int(last["rule_version"])
        ro = parse_at((events.get(c["id"], {}).get("reopened") or {}).get("at"))
        at = parse_at(last.get("at"))
        reopened = ro is not None and (at is None or ro >= at)
        asked = last.get("reason") == "more_runs"
        c["rounds"] = max(int(c.get("rounds") or 0), int(last["round"]) + (1 if asked or reopened else 0))
        if ro is not None:
            before = [int(d["round"]) for d in ds if (parse_at(d.get("at")) or ro) <= ro]
            if before:
                c["max_rounds"] = max(before) + 1 + MAX_RERUN_ROUNDS
        if c.get("last") == "open" and asked and not reopened and last.get("rerun_plan_json"):
            try:
                plan = json.loads(last["rerun_plan_json"])
            except ValueError:
                continue
            if isinstance(plan, dict) and plan.get("round"):
                c["plan"] = {**plan, "done": {side: done.get((c["id"], int(plan["round"]), side), 0)
                                              for side in ("baseline", "candidate")}}


def rebuild_replays(st: State, R: dict[str, list[dict]], events: dict[str, dict[str, dict]], voided: set[str]) -> None:
    """Rebuild, on resume, what a latency decision reads, from the record: the replays of the model the
    run keeps (measure_latency: each complete baseline replay, and a kept candidate's confirm replay
    starts the list again), in the order R numbered them; for each candidate, the replays that measure
    its noise (the ones before its base, base_pair); its confirm replay; and what its events say of its
    dry run and pull request; and the workload file each replay ran (`workload_path`), so a confirm
    replays the workload its base replayed. A baseline replayed beside a confirm is no base."""
    beside = {r["run_id"] for r in R["candidate_run"] if r.get("role") == "beside_confirm"}
    number = lambda run: int(run.rsplit("-", 1)[1]) if run.rsplit("-", 1)[-1].isdigit() else 0  # noqa: E731
    by_id = {c["id"]: c for c in st.cands().values()}
    lat = sorted((r for r in R["measurement"] if r.get("kind") == "latency" and r["run_id"] not in voided
                  and number(r["run_id"])), key=lambda r: number(r["run_id"]))
    last_confirm = {r["candidate_id"]: r["run_id"] for r in lat if r.get("role") == "confirm"
                    and (r.get("status") or "complete") == "complete"}
    base: list[str] = []
    stood: dict[str, list[str]] = {}  # a base replay -> the replays of the kept model up to it
    base_n = confirm_n = 0
    for r in lat:
        run, done = r["run_id"], (r.get("status") or "complete") == "complete"
        if r.get("role") == "baseline" and done and run not in beside:
            base.append(run)
            base_n = number(run)
            stood[run] = list(base)
        elif r.get("role") == "confirm":
            confirm_n = number(run)
            c = by_id.get(r.get("candidate_id") or "")
            if c is not None:
                c["confirm_replay"] = run
                if c.get("last") in KEPT_STATES and last_confirm.get(c["id"]) == run:
                    base, base_n = [run], number(run)  # the kept model is the base now
                    stood[run] = list(base)
    if base:
        st.update(base_replays=base, baseline_replay=base[-1], base_n=base_n)
    # The workload file each replay ran: a confirm replays the one its base replayed (measure_latency).
    ran = {r["run_id"]: r["workload_path"] for r in lat if r.get("workload_path")}
    if ran:
        st["replay_workloads"] = {**(st.get("replay_workloads") or {}), **ran}
    if confirm_n:
        st["confirm_n"] = confirm_n
    if R.get("option"):
        st["simulation_id"] = R["option"][-1].get("simulation_id") or ""
        st["options_at"] = base_n
    for c in st.cands().values():
        if c.get("kind") != "latency":
            continue
        if c.get("baseline") in stood:
            c["noise_runs"] = stood[c["baseline"]][:-1]
        if ran.get(c.get("baseline") or ""):
            c["workload"] = ran[c["baseline"]]
        ev = events.get(c["id"], {})
        if (ev.get("predicted") or {}).get("dry_run"):
            c["dry_run"] = ev["predicted"]["dry_run"]
        if (ev.get("pr_opened") or {}).get("pr_url"):
            c["pr_url"] = ev["pr_opened"]["pr_url"]


def rerun_plan_of(r: dict, round_: int) -> dict | None:
    """The round of reruns the keep rule asked for (accept.py's `rerun` and `rerunTries`), as the candidate
    holds it while the round is open and as its decision stores it: the round's number, the questions to
    try again on each side, and which of them each rerun answers (decide_rules.rerun_plan)."""
    want = r.get("rerun")
    if want is None:
        return None
    tries = r.get("rerunTries") or {}
    return {"round": round_, "baseline": want.get("baseline") or [], "candidate": want.get("candidate") or [],
            "done": {"baseline": 0, "candidate": 0},
            "tries": {side: decide_rules.rerun_plan(tries.get(side) or {q: RERUNS for q in want.get(side) or []})
                      for side in ("baseline", "candidate")}}


def rebuild_confirm_drops(st: State, events: dict[str, dict[str, dict]],
                          confirms: dict[int, tuple[list[str], datetime.datetime | None]]
                          ) -> tuple[dict[int, str], set[int]]:
    """Rebuild, on resume, what the confirm checks decided about the edits
    they measured (decide_confirm, reopen_to_confirm), from the record: each
    valid confirm check's runs name the edits it measured and when it started
    (`confirms`: check -> (ids, start)), and each candidate's newest events
    say what was decided since. An edit a confirm check dropped holds
    c["confirm_dropped"] (the question it lost is not stored, so `lost` is
    empty); an edit reopened after that drop is kept and waits for its own
    confirm check (`reconfirm`), or holds what that one decided. Returns each
    confirm check's result where the events tell it (kept or dropped) and the
    checks whose drop an edit was reopened from since, and sets
    st["confirmed"] and st["reconfirms"] from them."""
    def after(r: dict | None, t: datetime.datetime | None) -> bool:
        at = parse_at((r or {}).get("at"))
        return bool(r) and (t is None or (at is not None and at >= t))
    def dropped_by(cid: str, n: int) -> bool:
        dp = events.get(cid, {}).get("dropped")
        return after(dp, confirms[n][1]) and (dp or {}).get("reason") in decide_rules.CONFIRM_DROPS
    reconfirms: list[int] = []
    reopened_since: set[int] = set()
    for c in st.cands().values():
        cid, ev = c["id"], events.get(c["id"], {})
        mine = sorted(n for n, (ids, _) in confirms.items() if cid in ids)
        if not mine:
            continue
        ro = parse_at((ev.get("reopened") or {}).get("at"))
        first = mine[0]
        if ro is not None and (confirms[first][1] is None or confirms[first][1] <= ro):
            # Reopened after its confirm check dropped it with others: confirmed again on its own.
            c.update(reconfirm=True, last="kept")
            reopened_since.add(first)
            c["confirm_dropped"] = {"check": first, "with": [x for x in confirms[first][0] if x != cid], "lost": []}
            if len(mine) > 1:
                # Its own confirm check: what it decided is written after the reopen.
                again = mine[1]
                since = [e for e in ("dropped", "kept") if (parse_at((ev.get(e) or {}).get("at")) or ro) > ro]
                if "dropped" in since and dropped_by(cid, again):
                    c["last"] = "dropped"
                    c["confirm_dropped"] = {"check": again, "with": [x for x in confirms[again][0] if x != cid],
                                            "lost": []}
                if since:
                    reconfirms.append(again)
        elif dropped_by(cid, mine[-1]):
            # Nothing keeps an edit after a confirm check dropped it but a confirm check of it again.
            c["last"] = "dropped"
            c["confirm_dropped"] = {"check": mine[-1], "with": [x for x in confirms[mine[-1]][0] if x != cid],
                                    "lost": []}
    decided: dict[int, str] = {}
    for n, (ids, t) in confirms.items():
        cs = [c for c in st.cands().values() if c["id"] in ids]
        if cs and all((c.get("confirm_dropped") or {}).get("check") == n for c in cs):
            decided[n] = "dropped"
        elif cs and all(c.get("last") == "kept" and after(events.get(c["id"], {}).get("kept"), t)
                        and (not c.get("reconfirm") or n in reconfirms) for c in cs):
            decided[n] = "kept"
    if reconfirms:
        st["reconfirms"] = sorted(set(reconfirms))
    confirmed = sorted({cid for n, r in decided.items() if r == "kept" for cid in confirms[n][0]})
    if confirmed:
        st["confirmed"] = confirmed
    return decided, reopened_since


def rebuild_selection(a, st: State, p: dict, rows: pathlib.Path | None) -> None:
    """A half-measured check's selection, from its measurement rows: run b
    answers run a's questions, which come back from run a's folder or its
    stored answer rows."""
    mark = p.pop("mark", "")
    stored = {}
    for lab in [r["label"] for r in p["a"]][:1]:
        found = read_rows(rows, "measurement", run_id=lab) if rows else []
        stored = found[-1] if found else {}
    try:
        params = json.loads(stored.get("selection_params") or "{}") or {}
    except ValueError:
        params = {}
    if mark == "confirm":
        ids = [c["id"] for _, c in kept_quality(st)]
        n = max((int(k) for k, c in st.cands().items() if c["id"] in ids), default=p.get("cand"))
        p.update(selection="all", requested="all", members=None, confirm=ids or None,
                 cid=st.cands().get(str(n), {}).get("id", ""),
                 params={"requested": "all", "members": count_lines(a.set_dir / "cases.jsonl"), "confirm": ids})
        return
    if mark == "focus":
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


def cmd_caveat(a) -> int:
    """Set the open workflow run's caveat: its workflow row, written again
    with the caveat. The later row wins when the rows are read."""
    st = State.load(a.out)
    wf = st.get("workflow")
    if not wf:
        raise Refused("no workflow run is open.", "R begin --task <task> --target <target> --caveat \"...\"")
    if not st.get("workflow_row") and not read_rows(a.out, "workflow", workflow_run_id=wf):
        raise Refused(f"the workflow row of {wf} is not in {a.out}: it was loaded before begin kept a copy.",
                      "begin the next run with R begin --caveat \"...\"")
    row = write_workflow_row(a, st, {"caveat": a.text.strip() or None})
    st.save()
    print(f"# caveat {'set' if row['caveat'] else 'cleared'} on workflow {wf}", file=sys.stderr)
    return 0


def settle_open_change(a, st: State) -> None:
    """Before a run ends: a change still open is not left with no decision and no diff (paid run 10: c3
    ended "open" because its check could not be compared). Its edit is put back first, so the model served
    after the run is one the run decided; then its diff is stored and it is recorded undecided for
    `run_ended` (leave_undecided, so it can be decided again). When the edit cannot be put back where R
    serves models, R end refuses and records nothing: the step stays open and R end, run again, puts the
    edit back before it records. Files changed after the edit was measured are not written over. A run
    that was found void has already recorded its changes undecided."""
    oc = st.open_candidate()
    if not oc:
        return
    c = oc[1]
    try:
        on_disk = snapshot_tree(a)
    except (Refused, OSError):
        on_disk = None
    if c.get("kind") == "quality" and not c.get("cand_tree") and on_disk:
        # The edit as the conductor left it, before anything is written back over it.
        try:
            record_tree(a, st, c)
        except (Refused, OSError):
            pass
    put_back_before_recording(a, st, c, on_disk)
    leave_undecided(a, st, c, "run_ended")


def put_back_before_recording(a, st: State, c: dict, on_disk: str | None) -> None:
    """Put an open change's edit back before R end records it undecided (settle_open_change)."""
    # Its edit is put back only while it is the model served: the files hold it, or R served it. A caller
    # that already put a model back (eval.py optimize serves the model before every unconfirmed edit) is
    # left as it is.
    # A put-back that failed is tried again whatever the files hold: R may have written them and the server
    # not taken them up.
    served = c.get("serving") in ("candidate", "unknown") or c.get("put_back_pending") or bool(
        on_disk and on_disk == c.get("cand_tree") and on_disk != c.get("base_tree"))
    if not served:
        return
    # R served the edit, and the files have been changed since: they hold no model this run recorded (no
    # change's edit and no model a change started from). Writing the model before the edit over them would
    # lose work that no tree and no stored diff of this run holds, so they are left, and R says where they
    # stand. With a serve command the files are not what is served, and the command is asked as before.
    recorded = {t for x in st.cands().values() for t in (x.get("cand_tree"), x.get("base_tree")) if t}
    if on_disk and on_disk not in recorded and not serve_command(a) and c.get("put_back_pending"):
        # R's own put-back stopped part way (a file written, the next not), or the files were changed after
        # it: either way they hold no model this run recorded, and the edit may still be served. The step
        # stays open rather than record a change whose edit nobody has put back.
        repo = model_repo(a)
        want = (st.get("unconfirmed_write") or {}).get("tree") or c.get("base_tree") or ""
        raise Refused(f"{c['id']}'s edit was being put back, and the model's files now hold neither its edit nor a "
                      f"model this run recorded (git tree {on_disk[:12]}): the put-back stopped part way, or they "
                      f"were changed since. R will not write over them, so the run is not ended: nothing is "
                      f"recorded and the step stays open.",
                      f"make the model's files the model before the edit again"
                      + (f" (git -C {repo} restore --source={want} -- {' '.join(map(shlex.quote, model_paths(a, repo)))}, after "
                         f"putting aside any work of your own in them)" if repo and want else "")
                      + ", then R end again: it serves that model and records the change undecided")
    if on_disk and on_disk not in recorded and not serve_command(a):
        print(f"# {c['id']}: the model's files hold neither its recorded edit nor a model this run recorded: "
              f"they were changed after the edit was measured. They are left as they are, and nothing is put "
              f"back. They stand at git tree {on_disk[:12]} of the model's repository; the change's stored "
              f"diff is of the edit that was measured. Put the model back by hand before the next run, or "
              f"open what the files hold as a new change", file=sys.stderr)
        return
    c["put_back_pending"] = True
    st.save()
    try:
        back = serve_before(a, st, c)
    except (Refused, OSError) as exc:
        print(f"# {c['id']}: putting its edit back stopped: {exc}", file=sys.stderr)
        back = False
    if back:
        c.pop("put_back_pending", None)
        st.save()
        print(f"# {c['id']}: its edit is put back: the model served is the one before it", file=sys.stderr)
        return
    if serve_command(a) or model_repo(a):
        raise Refused(f"{c['id']}'s edit could not be put back (the line above says why), so the run is not "
                      f"ended: nothing is recorded, the step stays open, and the edit may still be served.",
                      "fix what the line above names (the serve command, git in the model's repository, or the "
                      "model server), then R end again: it puts the edit back first, then records the change "
                      "undecided")
    c.pop("put_back_pending", None)
    print(f"# {c['id']}: its edit could not be put back from here (no [model] repo and no serve command): undo it "
          f"by hand; its diff is stored with the change", file=sys.stderr)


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
    # Audited before the step is written, so a golden read is recorded on the
    # step itself: a run with no candidate has no candidate event to carry it,
    # and the audit file alone let `R end` exit 0 on a void run.
    try:
        # A run already found void stays void, whatever transcript this command is given.
        strong = golden_audit_gate(a, st) or ([st["void"]] if st.get("void") else [])
        unaudited = None
    except AuditUnavailable as exc:
        strong, unaudited = ([st["void"]] if st.get("void") else []), exc
        unaudited = None if strong else exc
    # The model the run leaves served is one it decided: a model R owes (a decision's, or kept edits R could
    # not serve again) is served before anything is recorded, or R end refuses and the step stays open.
    pay_owed(a, st, "R end")
    settle_open_change(a, st)
    status, reason = loop_rules.step_end(a.status, a.reason or "", bool(held), bool(strong), bool(unaudited),
                                         bool(st.get("golden_audit_skipped")))
    # What the audit found goes on the step, so the app says that and not only "golden_read".
    write_step(a, st, step["seq"], "ended", step["task"], status=status, reason=reason,
               why=(st.get("void") or {}).get("found", "") if strong else "")
    st["step"] = None
    st["after_end"] = []
    st["ended"] = {"status": status, "reason": reason, "why": (st.get("void") or {}).get("found", "") if strong else ""}
    st.save()
    # The run's facts as it ends (write_facts): before the lock is released, so the next run reads them.
    write_facts(a)
    record_commits(a, st)
    release_lock(a)
    if held:
        print(f"# Incomplete: needs a person: {', '.join(held)}. The repair agent could not settle "
              f"{'it' if len(held) == 1 else 'them'}. A person decides each (the review-set workflow), or "
              f"lets an agent decide (R repair --qid <qid> --decide).", file=sys.stderr)
    if strong:
        raise void_refusal(a, st, "The step is ended as stopped, golden_read.")
    if unaudited:
        raise audit_refusal(unaudited, "nothing shows this run left the held-out goldens alone",
                            "The step is ended as stopped, golden_audit_failed.")
    if step["task"] == "improve-quality":
        store_overfit(a, st)
        store_unstable(a, st)
    print(end_words(st, step["task"], status, reason, standing_words(a, st), after_end_words(a, st)), file=sys.stderr)
    # The numbers the run is read by, at its start and at its end: right answers, and search.
    if step["task"] == "improve-quality":
        print(f"# {objective_words(st)}", file=sys.stderr)
        try:
            for line in headline_lines(headline(a, st)):
                print(f"# headline: {line}", file=sys.stderr)
        except (Refused, OSError, ValueError, KeyError):
            pass
    # What search did on the newest check of the current model, in the one sentence, per try.
    try:
        for line in answer_search_lines(a, st, current_check(st)[1], detail=False) if st.get("baseline_check") else []:
            print(f"# search, read from each try's own calls: {line}", file=sys.stderr)
    except (Refused, OSError, ValueError, KeyError):
        pass
    return 0


def standing_now(a, st: State) -> dict | None:
    """Where the current model stands on its newest check (current_check):
    the line that counts each question whole (standing_report), whether every
    working question was right on every try, and each unstable one with its
    finding. None before a valid check of every question, or when a run of
    that check is no longer here."""
    if not st.get("baseline_check"):
        return None
    try:
        n, labels = current_check(st)
        sd = standing_report(a, st, labels, n)
        un = [unstable_row(f) for f in unstable_findings(a, st, labels)]
    except Refused:
        return None
    return {"check": n, "reruns": sd["reruns"], "tries": sd["tries"], "line": sd["line"], "all_right": sd["all_right"],
            "unstable": [{"qid": u["qid"], "finding": u["finding"], "right": u["right"], "tries": u["tries"],
                          "code": u["code"], "owner": u["owner"]} for u in un]}


def model_reading(a, st: State) -> dict | None:
    """What the model reader (read_model.py, DI2) found. The rule, said once here and in
    improve-quality.md step 1: the model is read once per workflow run, on the model the run starts
    from, before the base check; after a kept edit it is not read again in that run (the next run reads
    the kept model as its base). So this reads the note of this workflow run, whatever the base is now,
    and its Findings, whose parent is the Subject that was read. With no note, `ask` says whether R show
    still asks for the reading: only until an edit is kept."""
    import read_model
    from boxes import store as box_store
    notes = read_model.read_in(a.out, st.get("workflow"))
    how = f"R exec -- SCRIPT read_model.py ask --set {a.set_dir} --record {a.out}"
    if not notes:
        return {"subject": "", "read": False, "findings": [], "how": how, "ask": not kept_quality(st),
                "cost_usd": None}
    subject = notes[-1].get("subject") or ""
    fs = box_store.Store(a.out, st["target"]).model_findings(subject) if pathlib.Path(a.out).is_dir() else []
    return {"subject": subject, "read": True, "findings": read_model.lines(fs), "how": how, "ask": False,
            "cost_usd": round(sum(float(n.get("cost_usd") or 0) for n in notes), 4) or None}


def own_searches(a, st: State, labels: list[str]) -> dict | None:
    """What the answers of one check did in their own searches, one reading per working question over all its
    tries: `first_call` (was the very first get_context call a complete search, score_rules.question_first_call)
    and beside it `first_search` (did the first RANKED search find it, a listing made before it or not), each
    {"passed", "of", "unknown"}: `of` counts the known ones, `unknown` those whose record does not say. A
    question with no route is in neither. None when the record holds no such reading."""
    from boxes import score_search, search_loop, store as box_store
    store, calls, outcomes = box_store.Store(a.out, st["target"]), {}, {}
    for label in labels:
        sc = store.run_scorecard(label)
        for r in score_search.try_readings(sc) if sc is not None else []:
            if search_loop.is_working(r):
                calls.setdefault(r["qid"], []).append(r.get("first_call_complete") or None)
                outcomes.setdefault(r["qid"], []).append(r["search_outcome"])
    first = [score_rules.question_first_call(x) for x in calls.values()]
    ranked = [score_rules.question_search_outcome(x) for x in outcomes.values()]
    if not any(first):
        return None
    return {"first_call": {"passed": first.count("passed"), "of": first.count("passed") + first.count("failed"),
                           "unknown": first.count("unknown")},
            "first_search": {"passed": sum(1 for x in ranked if x in score_rules.SEARCH_FOUND),
                             "of": sum(1 for x in ranked if x in score_rules.SEARCH_OUTCOMES),
                             "unknown": ranked.count(score_rules.SEARCH_UNDECIDED)}}


def headline(a, st: State, acc: dict | None = None) -> dict | None:
    """The numbers an improve-quality run is read by, each at the start of the run and now. `answers`:
    the working questions right on every try, on the run's first valid check of the base and on the
    newest check of the current model (standing_report), with what those answers' own searches did
    (`searches`, own_searches). `search`: the working questions that have a route the first search found on
    every stored try when the search phase sent the stored searches again, on its base and on its last
    kept change (search_account), each with the `model` it was sent to: an edit made in the answer phase
    is not in it. None when the run has no search check. `answers` holds
    nothing before the run's first valid check (search may be measured first, with the probe). None for
    a run that measured neither."""
    def right(n: int, labels: list[str]) -> dict | None:
        try:
            qs = standing_report(a, st, labels, n)["questions"]
        except Refused:
            return None
        return {"check": n, "right": sum(1 for x in qs.values() if compare_rules.right_every_try(x["reading"])),
                "of": len(qs), "searches": own_searches(a, st, labels)}
    first = min((int(n) for n, ck in (st.get("checks") or {}).items()
                 if ck.get("role") == "baseline" and ck.get("verdict") == "VALID"), default=None)
    start = None
    if first is not None:
        ck = st["checks"][str(first)]
        start = right(first, list(ck["a"]) + list(ck["b"]))
    now = right(*current_check(st)) if st.get("baseline_check") else None
    if acc is None:
        acc = search_account(a, st, closed=True)
    from boxes import store as box_store
    store = box_store.Store(a.out, st["target"])
    model = lambda sc: store.subject(store.scorecard(sc).subject_id).content_hash  # noqa: E731
    search = None if not acc else {
        k: {"found": acc[side]["found"], "of": acc[side]["items"], "scorecard": acc[sc], "model": model(acc[sc])}
        for k, side, sc in (("start", "before", "base_scorecard_id"), ("now", "after", "current_scorecard_id"))}
    if not (start or now or search):
        return None
    return {"answers": {"start": start, "now": now}, "search": search}


def headline_lines(h: dict | None) -> list[str]:
    """The headline's lines: the count of right answers; what those answers' own searches did, the first call
    and beside it the first ranked search, with the unknown apart; and the search phase's last replay, by the
    model it was sent to. Each at the start of the run and now; a number counted on one check is said once."""
    if not h:
        return []
    def said(start: str | None, now: str | None) -> str:
        if start and now and start != now:
            return f"{start} at the start of the run, {now} now"
        return f"{now or start} (the start of the run, and now)"
    out = []
    a0, a1 = (h.get("answers") or {}).get("start"), (h.get("answers") or {}).get("now")
    if a0 or a1:
        w = lambda x: x and f"{x['right']} of {x['of']} (check {x['check']})"  # noqa: E731
        out.append(f"answers right on every try, working questions: {said(w(a0), w(a1))}")
        for key, words in (("first_call", "the first get_context call was a complete search"),
                           ("first_search", "the first ranked search was complete, a listing before it or not")):
            w = lambda x: (x or {}).get("searches") and (  # noqa: E731
                "{passed} of {of} known, {unknown} unknown".format(**x["searches"][key]) + f" (check {x['check']})")
            if w(a0) or w(a1):
                out.append(f"{words}, on every try of those answers: {said(w(a0), w(a1))}")
    sr = h.get("search")
    if sr:
        w = lambda x: f"{x['found']} of {x['of']} ({x['scorecard']}, model {x['model'][:12]})"  # noqa: E731
        out.append(f"the search phase's last replay of stored searches: found by the first search on every stored "
                   f"try, working questions that have a route: "
                   f"{said(w(sr['start']), w(sr['now']))}")
    return out


def standing_of(sd: dict) -> str:
    """'check 3 (2 tries)', or 'check 3 and 1 rerun (up to 3 tries)': what a standing was counted over."""
    reruns = sd.get("reruns") or 0
    return (f"check {sd['check']}" + (f" and {reruns} rerun{'s' if reruns != 1 else ''} (up to {sd['tries']} tries)"
                                      if reruns else f" ({sd['tries']} tries)"))


def standing_words(a, st: State) -> str:
    """'Where the model stands, check 3 (3 tries): 12 of 15 right on every try;
    1 unstable; 2 right on no try. Unstable, each a failure with a finding: q
    (finding fd-...).' (standing_now); empty when there is nothing to count."""
    sd = standing_now(a, st)
    if sd is None:
        return ""
    return (f"Where the model stands, {standing_of(sd)}: {sd['line']}."
            + (" Unstable, each a failure with a finding: "
               + ", ".join(f"{u['qid']} (finding {u['finding']}, {u['code']}, owner {u['owner']})"
                           for u in sd["unstable"]) + "."
               if sd["unstable"] else "") + overfit_words(a, st))


def overfit_notes(a, st: State) -> list[dict]:
    """The overfit note (O6, compare_rules.overfit_note) for each quality edit this run kept: {"id", "kind",
    "note" (a compare_rules.OVERFIT_WORDS key), "siblings", "touched" (what the edit changed, in words)}.
    A define or structure edit, or one whose kind is not stated, is checked: a sibling question shares a
    pattern with a target, sits in another family, and rests on what the edit changed, which is a field it
    added to the model or a convention of the set the edit itself attests (--attested-by) and a target
    rests on (compare_rules.edit_touched, rests_on_edit); the note says
    what the siblings asked at the final check showed, or "not checked for overfit" with none. Another
    kind gets no check, and the note says so. A note, never a rule: no run is invalid without a sibling.
    Empty when the final check cannot be read."""
    import set_store
    kept = [c for _, c in kept_quality(st)]
    if not kept:
        return []
    try:
        n, labels = current_check(st)
        readings = {q: compare_rules.series_reading(o) for q, o in tries_of(a, st, labels).items()}
        cases = set_store.read_cases(a.set_dir)
    except (Refused, OSError, ValueError, KeyError):
        return []
    try:
        conventions = json.loads((a.set_dir / "set.json").read_text()).get("conventions") or []
    except (OSError, ValueError, AttributeError):
        conventions = []
    store = record_store(a, st)
    final = next((sc for sc in (store.run_scorecard(lab) for lab in reversed(labels)) if sc is not None), None)
    routes = store.routes_of(None, final.subject_id) if final is not None else None
    by_q = {i["qid"]: i for i in routes.items} if routes is not None else {}
    key = lambda fs: {(str(f.get("source")), str(f.get("name"))) for f in fs or []}  # noqa: E731
    out = []
    for c in kept:
        added = set()
        if c.get("subject") and c.get("stands_on"):
            # With no fields stored for the version it stands on, nothing says what it added: none, not all.
            on = version_fields(store, c["stands_on"])
            added = key(version_fields(store, c["subject"])) - key(on) if on is not None else set()
        # Only the conventions the edit itself attests (--attested-by), never every one its targets rest on.
        touched = compare_rules.edit_touched(added, c.get("targets") or [], cases, propose_rules.attested_conventions(
            c.get("attested_source"), conventions))
        # Kept at search: the search rule kept it, and its answer check only showed it lost no question.
        # Kept at an answer check: aimed at a question's answer and kept by the keep rule.
        kept_at = "search" if c.get("selection") == "search" or (c.get("search") or {}).get("result") == "kept" \
            else "answer"
        note, qs = compare_rules.overfit_note(c.get("edit_kind") or "", c.get("targets") or [], cases, readings,
                                              touched, by_q, kept_at=kept_at)
        # A field added to a source is added to every source built on it: named once.
        words = [*(f"the field {n}" for n in sorted({n for _, n in touched["fields"]})),
                 *(f"the definition {x}" for x in sorted(touched["conventions"]))]
        out.append({"id": c["id"], "kind": c.get("edit_kind") or "", "note": note, "siblings": qs,
                    "touched": words, "kept_at": kept_at,
                    "why": compare_rules.overfit_reason(note, c.get("edit_kind") or "", kept_at, words)})
    return out


# How many sibling questions an overfit note names before it counts the rest.
OVERFIT_NAMED = 6


def overfit_words(a, st: State) -> str:
    """The overfit note of each kept quality edit (overfit_notes), as `R end` closes with it. A held-out
    sibling is counted, never named."""
    splits = case_splits(a.set_dir)
    out = []
    for x in overfit_notes(a, st):
        work = [q for q in x["siblings"] if splits.get(q, "") in WORKING_SPLITS]
        held = len(x["siblings"]) - len(work)
        # A definition most of the set rests on makes most of the set a sibling (paid run 9b: 51 named): a few
        # are named, the rest counted, and what they rest on is said.
        shown = work[:OVERFIT_NAMED]
        named = ", ".join([*shown, *([f"{len(work) - len(shown)} more working"] if len(work) > len(shown) else []),
                           *([f"{held} held out"] if held else [])])
        if len(work) > len(shown) and x.get("touched"):
            named += f"; they rest on {', '.join(x['touched'])}"
        said = compare_rules.OVERFIT_WORDS[x["note"]]
        if x["note"] == "not_checked":
            said += f": {x['why']}"
        out.append(f"{x['id']}" + (f" ({x['kind']} edit, kept at {'the search check' if x['kept_at'] == 'search' else 'an answer check'})"
                                  if x["kind"] else "") + f": {said}"
                   + (f" ({named})" if named else ""))
    return " Overfit: " + "; ".join(out) + "." if out else ""


def store_unstable(a, st: State) -> None:
    """Store the Finding of each question unstable where the model stands at R end, when the record
    does not hold it yet. R check stores those its two runs disagree on. A question that became
    unstable through a rerun after its check had a finding R show and R end named and no row held
    (paid run 8: summer sales, right twice and then left for a person on the keep rule's rerun)."""
    if not st.get("baseline_check"):
        return
    try:
        found = unstable_findings(a, st, current_check(st)[1])
    except (Refused, SystemExit, KeyError, OSError, ValueError):
        return
    store = record_store(a, st)
    have = {r.get("finding_id") for r in store.rows("finding")}
    new = [f for f in found if f.id not in have]
    if new:
        store.write_findings("", new, batch=f"{st.wf}_end_un")


def store_overfit(a, st: State) -> None:
    """Keep each kept edit's overfit note on its candidate row (`overfit`, `overfit_siblings`), so the
    app's pages say what `R end` said."""
    for x in overfit_notes(a, st):
        candidate_update(a, x["id"], overfit=x["note"], overfit_siblings=",".join(x["siblings"]),
                         overfit_why=clip("candidate", "overfit_why", x["why"], one_line=True) if x["why"] else "")


def flagged_edits(st: State) -> list[str]:
    """A line for each quality edit of this workflow run that a person must
    look at before anyone relies on it: a define edit that names no attested
    source (propose_rules.unattested), with the reason it went ahead. A
    dropped edit changed nothing, so it is not listed. `R show` and `R end`
    print them; the change's page reads the same from the candidate's row."""
    out = []
    for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])):
        if c.get("kind", "quality") != "quality" or c.get("last") == "dropped":
            continue
        if propose_rules.unattested(c.get("edit_kind"), c.get("attested_source")):
            out.append(f"{c['id']} ({c.get('last') or 'open'}): a {c['edit_kind']} edit that names no attested "
                       f"source. It went ahead because: {c.get('unattested_why') or 'no reason stored'}. A person "
                       f"confirms the definition before anyone relies on it")
    return out


def edit_words(c: dict) -> str:
    """A quality candidate's kind of edit and its attested source, as `R show` and `R end` name them for
    a person to confirm (paid run 7, item 8): 'a define edit, attested by: ...', or that a define edit
    names none and is flagged. Empty for a candidate that states no kind (a latency one)."""
    kind = c.get("edit_kind") or ""
    if not kind:
        return ""
    src = (c.get("attested_source") or "").strip()
    return (f"a {kind} edit" + (f", attested by: {src}" if src else "")
            + (f", {propose_rules.UNATTESTED_WORDS.lower()}" if propose_rules.unattested(kind, src) else ""))


def confirm_undecided_words(st: State) -> str:
    """One sentence when the confirm check of the kept edits is undecided (confirm_undecided): the kept
    edits are not confirmed, why, and that no pull request carries them. "" otherwise."""
    cf = st.get("confirm") or {}
    u = cf.get("undecided")
    if not u or cf.get("decided"):
        return ""
    return (f"The kept edits ({', '.join(cf.get('cids') or [])}) are not confirmed: confirm check {cf.get('check')} "
            f"is undecided ({decide_rules.REASON_WORDS.get(u.get('reason') or '', u.get('reason') or '')}: "
            f"{u.get('detail') or ''}). No pull request carries them until a confirm check keeps them")


def end_words(st: State, task: str, status: str, reason: str, standing: str = "",
              after: str = "R push, then R publish-recording, then your reply") -> str:
    """What `R end` says: how the step ended, where the model stands (standing_words),
    what its candidates came to, and what to do next."""
    by: dict[str, list[str]] = {}
    for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])):
        by.setdefault(c.get("last") or "open", []).append(c["id"] + (f": {edit_words(c)}" if edit_words(c) else ""))
    came = "; ".join(f"{k} {len(v)} ({'; '.join(v)})" for k, v in by.items()) or "no candidate"
    kept_pr = [c for c in st.cands().values() if c.get("last") == "kept" and c.get("pr_url")]
    pr = "" if not by.get("kept") or kept_pr else f" {confirm_undecided_words(st)}: report them as not confirmed." \
        if confirm_undecided_words(st) else (
        " A kept edit has no pull request recorded: open one and run R pr --url <url>, or report where the edits are.")
    flagged = flagged_edits(st)
    return (f"# {task} ended {status}" + (f" ({STEP_REASON_LABEL.get(reason, reason.replace('_', ' '))})" if reason else "")
            + f".{' ' + standing if standing else ''} Candidates: {came}.{pr}"
            + (f" Flagged for a person: {'; '.join(flagged)}." if flagged else "") + f" Next: {after}.")


# Where a golden read is in the conductor's own transcript, a new run in the same
# agent is void too: the read is still in the transcript it audits.
FRESH_SESSION = ("start the run again from a fresh agent session that has never read a held-out golden (not a new "
                 "run in this one, which reads the same transcript), and keep every agent but the "
                 "scripts' own and the repair agent away from keys")


# Propose's: the golden-read check cannot run (boxes/propose_rules.py).
AuditUnavailable = propose_rules.AuditUnavailable


def audit_transcripts(a) -> list[str]:
    """The transcripts the golden audit reads: --transcript, else $R_TRANSCRIPT
    (paths split by the path separator), else this Claude Code session's."""
    if getattr(a, "transcript", None):
        return list(a.transcript)
    if os.environ.get("R_TRANSCRIPT"):
        return [p for p in os.environ["R_TRANSCRIPT"].split(os.pathsep) if p]
    import golden_audit
    p = golden_audit.session_transcript()
    return [str(p)] if p else []


AGENT_DIR = "agents"  # in <out>: each agent call's request, response and transcript (`eval.py optimize`)


def conductor_agent_files(a, st: State) -> list[pathlib.Path] | None:
    """The conductor's transcripts when `eval.py optimize` conducts: one file
    per judgement call, <out>/agents/conductor-*.jsonl. None when an agent
    session conducts (its transcript is found by its mark). The repair
    agent's calls are its own files and are never audited: it reads keys by
    design."""
    if not st.get("optimize"):
        return None
    d = a.out / AGENT_DIR
    return sorted(d.glob("conductor-*.jsonl")) if d.is_dir() else []


def golden_audit_gate(a, st: State) -> list[dict]:
    """Audit the run's transcripts since it began for reads of a held-out golden
    (concepts.md, "Who reads which golden"). A strong hit voids every candidate of the
    run that is not void yet: a `golden_read` event naming the agent and call.
    The report goes to <out>/audit/<workflow>.json. Returns the strong hits."""
    if not st.get("workflow"):
        return []
    if not (a.set_dir / "cases.jsonl").is_file():
        # A latency-only set has no cases, so no golden exists to read.
        print(f"# golden audit: {a.set_dir} holds no cases.jsonl, so it has no golden to read; nothing "
              f"to audit.", file=sys.stderr)
        return []
    agents = conductor_agent_files(a, st)
    paths = audit_transcripts(a) if agents is None else [str(f) for f in agents]
    if not paths and agents is None:
        # A conductor with no transcript on this machine (another agent CLI,
        # a hosted conductor) is not refused: the skip is recorded, on the
        # step `R end` writes and in the audit file, and said.
        why = ("no transcript to read: not run inside Claude Code, and neither --transcript nor "
               "R_TRANSCRIPT names one")
        st["golden_audit_skipped"] = why
        st.save()
        d = a.out / "audit"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{st.wf}.json").write_text(json.dumps({"skipped": True, "why": why}, indent=1))
        print(f"# golden audit: SKIPPED, not audited: {why}. Nothing shows this run left the held-out goldens "
              f"alone. Fix: pass --transcript (or set R_TRANSCRIPT) on a host that keeps it elsewhere.",
              file=sys.stderr)
        return []
    st["golden_audit_skipped"] = None
    import golden_audit
    since = golden_audit.parse_time(st.get("started_at") or run_started(st.wf))
    marks = [m for m in st.get("audit_marks") or [] if m.get("sha256") or m.get("mark")]
    # Under `eval.py optimize` the conductor is called once per judgement,
    # and each call's transcript is its own file: those are audited whole.
    # Propose's check: who read a sealed golden (propose_rules.golden_reads).
    hits = propose_rules.golden_reads(
        a.set_dir, since=since, transcripts=paths, agent_files=agents, marks=marks,
        on_files=lambda own: print("# golden audit reads the conductor's own transcript: "
                                   + (", ".join(f.name for f in own if "tool-results" not in f.parts)
                                      or "none yet"), file=sys.stderr))
    d = a.out / "audit"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{st.wf}.json").write_text(json.dumps(hits, indent=1))
    print("# " + golden_audit.summary(hits).replace("\n", "\n# "), file=sys.stderr)
    strong = [h for h in hits if h["strength"] == "strong"]
    if strong:
        h = strong[0]
        call = f", call {h['tool']} {h['tool_use_id']}" if h["tool"] else ""
        why = audit_found(h)
        for n, c in st.cands().items():
            if c.get("voided"):
                continue
            # The event's reason is the code; why (which agent, which file) goes in the notes.
            state_decision(a, st, {**c, "id": c.get("id") or f"{st.wf}_c{n}"}, "undecided", "golden_read")
            event(a, st, c.get("id") or f"{st.wf}_c{n}", "undecided", reason="golden_read")
            notes(a, c.get("id") or f"{st.wf}_c{n}", f"Undecided: {decide_rules.REASON_WORDS['golden_read']}: {why}.")
            c["last"], c["voided"] = "undecided", True
        # Kept, so R show and every later command say the run is void without auditing again.
        st["void"] = {"reason": "golden_read", "found": why, "at": (st.get("void") or {}).get("at") or now()}
        st.save()
        print(f"# golden audit: this run is void: {why}", file=sys.stderr)
    return strong


def audit_found(h: dict) -> str:
    """What the audit found, as it is: a tool call that names a place a held-out golden is kept. It cannot
    tell whether the call opened one, so it does not say "read" (paid run 9, item 10: the app said an agent
    read a golden when a command had only named the sealed folder). Never a golden: the place, the
    transcript's file and line, and the call."""
    call = f", call {h['tool_use_id']}" if h.get("tool") else ""
    return (f"a {h.get('tool') or 'tool'} call of the {h['agent']} named {', '.join(h['what'])}"
            + (f" of {h['qid']}" if h.get("qid") else "")
            + f" ({pathlib.Path(h['file']).name} line {h['line']}{call})")[:300]


# What the audit counts, in one sentence, wherever a refusal says the run is void.
AUDIT_COUNTS = ("the golden audit counts a tool call that names a place a held-out golden is kept as having read a "
                "held-out golden, whether or not it opened one")


def last_end(a, st: State) -> dict:
    """How the run's last workflow step ended: {"status", "reason", "why"}, from the state, else from its
    stored step rows (a state written before R end kept it). Empty while a step is open or none ended."""
    if st.get("step"):
        return {}
    if st.get("ended"):
        return dict(st["ended"])
    ended = [r for r in stored_rows(a, "step") if r.get("workflow_run_id") == st.get("workflow")
             and r.get("event") == "ended" and not truthy(r.get("command"))]
    if not ended:
        return {}
    r = max(ended, key=lambda r: int(r.get("seq") or 0))
    return {"status": r.get("status") or "", "reason": r.get("reason") or "", "why": r.get("why") or ""}


def void_of(a, st: State) -> dict | None:
    """Why the run is void, or None: what the audit found (the state's `void`), or, for a run whose last
    step a script ended as golden_read before the state kept that, what its step row or its audit file
    says. A run taken over (take_over) has an open step and is not void."""
    if st.get("void"):
        return st["void"]
    end = last_end(a, st)
    if end.get("reason") != "golden_read":
        return None
    found = end.get("why") or ""
    if not found:
        try:
            hits = json.loads((a.out / "audit" / f"{st.wf}.json").read_text())
            strong = [h for h in hits if isinstance(h, dict) and h.get("strength") == "strong"] \
                if isinstance(hits, list) else []
            found = audit_found(strong[0]) if strong else ""
        except (OSError, ValueError, KeyError):
            found = ""
    return {"reason": "golden_read", "found": found or "its last step ended as golden_read"}


def void_refusal(a, st: State, then: str) -> Refused:
    """The one refusal of a void run, from every command that audits first: what the audit found, that
    the run is void, and what does not happen (`then`). Its fix is the one thing to do next."""
    v = void_of(a, st) or {}
    return Refused(f"this run is void: {v.get('found') or 'the golden audit found a hit'}, and {AUDIT_COUNTS}. "
                   f"{then}", void_next(a, st), reason="golden_read")


def audit_refusal(exc: Exception, so: str, then: str = "") -> Refused:
    """The one refusal when the golden audit cannot run (AuditUnavailable), from every command that audits:
    what does not happen (`so`), why the audit could not run, and its fix."""
    return Refused(f"the golden audit could not run, so {so}: {exc}" + (f" {then}" if then else ""),
                   getattr(exc, "fix", ""), reason="golden_audit_failed")


def void_next(a, st: State) -> str:
    """The one thing to do in a void run: end it, then start again from a fresh session, which may keep a
    paid base check (take_over)."""
    end = ("R end (it refuses, as it should, and ends the step as stopped, golden_read); then " if st.get("step")
           else "")
    return (f"{end}report the call the audit named ({a.out / 'audit' / (st.wf + '.json')}) and {FRESH_SESSION}"
            + take_over_words(a, st))


# The verbs of a quality run that can cost money, and what does not happen when the audit stops one. The
# golden audit runs first, free (paid run 9: it first ran at R candidate, after the base check was paid
# for). R measure covers the answer runs and the golden agent's routes; R check the flip classifier; R exec
# diagnose, the model reader and the golden agent by hand. R candidate, R decide and R end audit
# themselves, and R show audits so a hit is said before the conductor starts a repair agent of its own.
AUDIT_FIRST = {"measure": "Nothing is measured.", "check": "No check runs.",
               "judge-check": "No answer is judged again.", "exec": "The command is not run."}


def audit_first(a) -> None:
    """Before a verb of AUDIT_FIRST, in a quality run: the golden audit, and the one refusal when the run
    is void or the audit cannot find the conductor's transcript. A run with no transcript at all is not
    refused (golden_audit_gate records the skip)."""
    st = State.load(a.out)
    if not st.get("workflow") or TASK_KIND.get(st.get("last_task") or "") not in QUALITY_TASK_KINDS:
        return
    then = AUDIT_FIRST[a.command]
    if st.get("void"):
        raise void_refusal(a, st, then)
    try:
        strong = golden_audit_gate(a, st)
    except AuditUnavailable as exc:
        raise audit_refusal(exc, "nothing that costs money starts", then) from exc
    if strong:
        raise void_refusal(a, st, then)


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
        write_issues(a, st, diagnosed, f"{diagnosed.name}_d")
    return rc


# ---------------------------------------------------------------- what is served

# Only the history package's model may name a stored table: in any other model it
# would publish the key to that model's users. What a stored table's name looks
# like is defined once, beside the answerer's own check.
from check_contamination import STORED_TABLE  # noqa: E402
import publisher_rest  # noqa: E402


def owe_model(a, st: State, side: str, who: str, tree: str | None, what: str) -> None:
    """R could not serve a model the run goes on from (the line before says why): the model after a
    decision, or the kept edits after R answered questions on the model before them. Kept as one record,
    in the state and as a serve_owed row, with exactly what to serve: the serve command's `side` of
    candidate `who`, and the git `tree` written back without one. The tree the files hold now (what the
    failed serve left) is kept too: R writes the owed model over those files, never over an edit made
    since. Every command that serves or measures serves it first (pay_owed), or refuses."""
    try:
        files = snapshot_tree(a)
    except (Refused, OSError):
        files = None
    debt = utcnow().isoformat(timespec="microseconds")
    st["owed"] = {"side": side, "id": who, "tree": tree, "files": files, "what": what, "debt": debt}
    st.save()
    event(a, st, who, "serve_owed", reason=debt, tree=tree or None, side=side, files=files or None)
    print(f"# {what} could not be served: R measures nothing until it is (the next command that serves or "
          f"measures serves it first, or refuses)", file=sys.stderr)


def pay_owed(a, st: State, then: str) -> None:
    """At the start of a command that serves or measures, before it serves the model it wants: serve the
    model R owes (owe_model), or refuse. `then` names the command the refusal says to run again. The files
    are written only over what the failed serve left, the owed model itself, or a model this run recorded;
    anything else is an edit made since, which no tree of this run holds. With a serve command the files
    are not what is served. Files that hold the owed model already are not taken as served: the server is
    asked to read them (unconfirmed_write)."""
    old = {k: st[k] for k in ("kept_unserved", "serve_owed") if st.get(k)}
    if old:
        # Written by an older loop, which kept a debt under these keys; this loop does not read them.
        key, val = next(iter(old.items()))
        who = val if isinstance(val, str) else (val.get("id") if isinstance(val, dict) else val)
        what = f"the kept edits of {who}" if key == "kept_unserved" else f"the model the run goes on from after {who}"
        raise Refused(f"this run's state was written by an older loop and owes a serve ({key}: {json.dumps(val)}) "
                      f"that this loop does not read, so {then} would run on another model.",
                      f"serve {what} by hand and remove the {key} key from {st.path}; or R check --abandon, "
                      f"or start a new run")
    owed = st.get("owed")
    if not owed:
        return
    what, tree = owed.get("what") or f"the model of {owed['id']}", owed.get("tree")
    now_tree = snapshot_tree(a)
    recorded = {t for x in st.cands().values() for t in (x.get("cand_tree"), x.get("base_tree")) if t}
    left = {owed.get("files"), tree, (st.get("unconfirmed_write") or {}).get("tree")} - {None}
    if now_tree and not serve_command(a) and now_tree not in recorded | left:
        raise Refused(f"{what} is not served, and the model's files have changed since (git tree "
                      f"{now_tree[:12]}), so R will not write it over them.",
                      f"put aside the edit made since, so the files hold what R left, then {then} again: R serves "
                      f"that model first")
    if now_tree and tree and now_tree == tree:
        st["unconfirmed_write"] = {"tree": tree}
        st.save()
    if not serve_as(a, st, owed["side"], owed["id"], tree):
        raise Refused(f"{what} is not served (the line above says why), so "
                      + ("the run would end on another model." if then == "R end" else
                         "a measurement now would measure another model."),
                      f"fix what the line above names (the serve command, git in the model's repository, or the "
                      f"model server), then {then} again: R serves it first")
    st.pop("owed")
    st.save()
    event(a, st, owed["id"], "owed_served", reason=owed.get("debt") or "")
    print(f"# {what} is served now", file=sys.stderr)


def owed_guard(st: State) -> None:
    """Before a measurement: nothing is measured while R owes a model. The command paid what it owed when
    it started (pay_owed), so a debt here is a serve that failed inside this command."""
    owed = st.get("owed")
    if owed:
        raise Refused(f"{owed.get('what') or 'a model the run goes on from'} is not served (a serve failed in this "
                      f"command: the line above says why), so a measurement now would measure another model.",
                      "fix what the line above names, then run the command again: it serves that model first")


def serve_kept_edits(a, st: State, kept: dict) -> bool:
    """Serve the kept edits (`kept`, the newest of them) again after R served the model before them to
    answer questions on it, or owe them (owe_model). True when served."""
    if serve_model(a, st, kept, "candidate"):
        return True
    owe_model(a, st, "candidate", kept["id"], kept.get("cand_tree"), f"the model with the kept edits ({kept['id']})")
    return False


def served_guards(a, st: State, role: str) -> None:
    """Before every measurement, from what the model server serves:

    1. no package with models but the target (the history package, or another
       package in the chat's scope, would put the golden or other answers within
       the answerer's reach);
    2. no model of the target names a stored table (an edit that did would
       publish the key to the target's users);
    3. for a baseline or confirm run, when the set's eval.toml has a
       [published] section, the served models equal the published version's.
       A host may hand a run an open draft of the package, so an unmerged
       edit can be on the draft before this run made one.

    Skipped, with a note, when the set has no eval.toml (no server named).
    First of all, nothing is measured while R owes a model (owed_guard): the
    command served it when it started (pay_owed), so a debt here is a serve
    that failed inside it."""
    owed_guard(st)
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
                      f"could reach them.", f"serve only {target} on the model server ({HISTORY_PACKAGE} belongs on the truth "
                      f"server, never here), then measure")
    named = {path: sorted(set(STORED_TABLE.findall(text))) for path, text in models.items()}
    named = {k: v for k, v in named.items() if v}
    if named:
        raise Refused("the target's model names stored tables: " + "; ".join(
            f"{k}: {', '.join(v)}" for k, v in sorted(named.items())) + f". Only {HISTORY_PACKAGE} may read them.",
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
            raise Refused("a latency candidate is measured only over its built tables, by a confirm replay.",
                          "dry-run it (R exec -- EVAL simulate ... --candidate <copy>), then R predict or R "
                          "reject; on a direct connection, build its tables (malloy-pub materialize ... --wait) "
                          "and R measure --confirm <candidate>")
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
    if improve and kind == "latency":
        # With no candidate open, an improve-latency replay is of the model as
        # it is now: a base replay. Two give each query's noise (base_pair).
        return "baseline", None, ""
    return "", None, ""


kept_quality = loop_rules.kept_quality
SCREENS = loop_rules.SCREENS
base_check = loop_rules.base_check
# The verdicts one diagnose call covers: a wrong answer. With --both-arms a
# question wrong in either run of the check is covered, so an unstable one is too.
DIAGNOSE_VERDICTS = ("no_match",)


def diagnose_plan(a, st: State, n: int) -> dict:
    """The one diagnose call of check `n` (improve-quality.md, step 2.1):
    every working question not right on every try of its runs,
    less those an edit kept at search and not yet answer-checked aimed at
    (that edit may already explain them). For the base's check its runs are
    the base's (base_check): the check's two and every rerun of that model,
    as R show counts where the model stands. {"argv": EVAL's words, "qids",
    "left": the questions left to the search edits, "usd": its estimate};
    argv is None when nothing is left to diagnose. Its --run is the check's
    run a; a --compare-run is each other run that adds a question wrong only
    there, run b always (diagnose.py, --both-arms)."""
    ck = st["checks"][str(n)]
    a_runs, b_runs = list(ck.get("a") or []), list(ck.get("b") or [])
    base_n, base_labels = base_check(st)
    labels = list(dict.fromkeys(a_runs + b_runs + (base_labels if base_n == n else [])))
    splits = case_splits(a.set_dir)
    try:
        by_run = {lab: side_verdicts(a, [lab], st.get("rows_dir")) for lab in labels}
    except SystemExit:
        by_run = {}
    bad = {lab: {q for q, x in v.items() if x in DIAGNOSE_VERDICTS and splits.get(q, "") in WORKING_SPLITS}
           for lab, v in by_run.items()}
    wrong = sorted(set().union(*bad.values()) if bad else set(), key=lambda q: (len(q), q))
    due = set(confirm_due(st))
    aimed = {t for _, c in kept_quality(st) if c["id"] in due and c.get("selection") == "search"
             for t in c.get("targets") or []}
    qids = [q for q in wrong if q not in aimed]
    left = [q for q in wrong if q in aimed]
    first = a_runs[0] if a_runs else None
    # run b, then each other run that holds a question no run before it did.
    arms, covered = [], set(bad.get(first) or set())
    for lab in [*b_runs[:1], *(x for x in labels if x != first and x not in b_runs[:1])]:
        new = (bad.get(lab) or set()) & set(qids)
        if lab in b_runs[:1] or new - covered:
            arms.append(lab)
            covered |= new
    run_a = run_dir(a, first) if first else None
    per = None
    if run_a is not None and (run_a / "events.jsonl").is_file():
        from ledger import read_jsonl
        costs = [float(e.get("cost_usd") or 0) for e in read_jsonl(run_a / "events.jsonl")
                 if e.get("kind") == "attempt"]
        costs = [x for x in costs if x > 0]
        per = sum(costs) / len(costs) if costs else None
    usd = measure_rules.diagnose_cost(len(qids), per)[0] if qids else 0.0
    argv = None if not qids or run_a is None or not b_runs else [
        "EVAL", "diagnose", "--set", str(a.set_dir), "--run", str(run_a),
        *(w for lab in arms for w in ("--compare-run", str(run_dir(a, lab)))), "--both-arms",
        "--verdicts", ",".join(DIAGNOSE_VERDICTS), "--only", ",".join(qids)]
    return {"argv": argv, "qids": qids, "left": left, "usd": usd}


def diagnose_words(a, st: State, n: int) -> str:
    """The one command that diagnoses check `n`, with what it covers and costs."""
    plan = diagnose_plan(a, st, n)
    if plan["argv"] is None:
        return ("nothing to diagnose: every question not right on every try is a search edit's target"
                if plan["left"] else "nothing to diagnose: every working question was right on every try")
    left = (f" ({', '.join(plan['left'])} {'is' if len(plan['left']) == 1 else 'are'} left to the search edit "
            f"aimed at {'it' if len(plan['left']) == 1 else 'them'})" if plan["left"] else "")
    return (f"R exec -- {' '.join(plan['argv'])}; {len(plan['qids'])} questions not right on every try{left}: "
            f"about ${plan['usd']:.2f}")


confirm_due = loop_rules.confirm_due
covered_edits = loop_rules.covered_edits
base_is_origin = loop_rules.base_is_origin
origin_candidate = loop_rules.origin_candidate
base_candidate_of = loop_rules.base_candidate_of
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
    # An answer-phase candidate stacked on edits kept at search: its check of
    # every question is their answer check too (decide_covered).
    covers = covered_edits(st, cand) if role == "candidate" and st.open_candidate() else []

    def every(reason: str = "") -> dict:
        params = {"requested": requested, "members": set_size, **({"reason": reason} if reason else {}),
                  **({"confirm": confirm} if confirm else {}), **({"covers": covers} if covers else {})}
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
                          "R begin --resume <W> --rows <dir>, a folder holding the baseline check's rows; "
                          "or R measure --select all")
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
    # The guard: questions that passed both runs of the baseline check. Two
    # tries, so not the keep rule's stable pass (compare_rules.stable_pass).
    passed_both = {q for q in set(va) & set(vb)
                   if flip_table.outcome(va[q]) == "pass" and flip_table.outcome(vb[q]) == "pass"}
    split = case_splits(a.set_dir)
    if "holdout" not in split.values():
        return every("no_holdout")
    holdout = sorted(q for q in passed_both if split.get(q) == "holdout")
    if not holdout:
        return every("no_holdout_stable_pass")
    # As many dev questions that passed both runs as holdout ones, drawn by a hash seeded with
    # the workflow run: every candidate of this run gets the same guard, and
    # only its targets differ.
    seed = st.wf
    dev = sorted((q for q in passed_both if split.get(q) == "dev"),
                 key=lambda q: hashlib.sha256(f"{seed}|{q}".encode()).hexdigest())[:len(holdout)]
    members = sorted(set(targets) | set(holdout) | set(dev))
    params = {"requested": "focus", "seed": seed, "members": len(members), "targets": len(targets),
              "holdout": len(holdout), "dev_sample": len(dev), "baseline_check": origin["check"]}
    return {"selection": "focus", "requested": "focus", "params": params, "members": members, "confirm": None}


wilson = score_rules.wilson


split_counts = score_rules.split_counts


def quality_summary(run: pathlib.Path, set_dir: pathlib.Path) -> dict:
    """One quality run's answer rows and the numbers a check needs, from its
    folder: for a run the record does not hold (a judged copy, or improve
    mode's runs). R reads a stored run from the record (with_summary)."""
    import export_run as ex
    from ledger import read_jsonl
    events = read_jsonl(run / "events.jsonl") if (run / "events.jsonl").is_file() else []
    import set_store
    cases = {c["qid"]: c for c in set_store.read_cases(set_dir)}
    from boxes import score_rules
    rows = ex.rows_attempts(run, events, cases)
    # Whether each answer counts (score_rules.counts) is read off its score
    # event; one that does not is in no total, so it is not passed either.
    scores = {(e.get("qid"), e.get("sample")): e for e in events if e.get("kind") == "score"}
    for r in rows:
        s = scores.get((r.get("qid"), r.get("sample"))) or {}
        r["counts"] = score_rules.counts(s)
        if not r["counts"]:
            r["passed"] = None
    # A case whose golden is missing or not established gets no verdict by
    # design: that is the set's gap, not the run's, so it is counted apart.
    no_golden = sorted({e.get("qid") for e in events if e.get("kind") == "score"
                        and e.get("verdict") is None and str(e.get("reason") or "").startswith("golden_")})
    return {"rows": rows, "verdicts": {r["qid"]: r.get("verdict") for r in rows},
            # A run folder the record does not hold has no route check: a right answer is read as right.
            "outcomes": {r["qid"]: compare_rules.series_try(
                score_rules.try_outcome(r.get("verdict"), counts=r["counts"])[0],
                score_rules.answer_outcome(r.get("verdict"), r["counts"])) for r in rows},
            "no_golden": no_golden,
            # Scored here means has a verdict (any outcome but `none`): what
            # the check's unscored test counts. The pass rate's denominator is
            # `splits` (passed plus failed).
            "scored": sum(answer_outcome(r.get("verdict")) != "none" for r in rows),
            "passed": sum(r.get("passed") is True for r in rows),
            "splits": split_counts(rows),
            "doubted": sorted({e.get("qid") for e in events if e.get("kind") == "score"
                               and score_rules.golden_doubted(e)})}


def run_answers(a, label: str, rows_dir: str | None = None) -> list[dict]:
    """A run's stored answers (stored_answers): in the rows a resume read
    (`rows_dir`), else in this workflow's own record (`a.out`). Empty when
    neither holds the run: a judged copy (R repair) is never stored."""
    for d in [pathlib.Path(rows_dir)] if rows_dir else []:
        rows = stored_answers(d, label)
        if rows:
            return rows
    return stored_answers(a.out, label) if pathlib.Path(a.out).is_dir() else []


def unpicked_in(totals: dict, held: set[str]) -> dict | None:
    """What a Scorecard's totals say of its tries served unpicked (Score's `unpicked_tries`, `unpicked`,
    `try_count`): {"n", "tries", "qids" (the working questions), "held" (how many held-out ones), "too_many"}.
    None with none, or for a Scorecard made before the count was kept."""
    n, tries = totals.get("unpicked_tries"), totals.get("try_count")
    if not isinstance(n, int) or not n or not isinstance(tries, int):
        return None
    qids = list(totals.get("unpicked") or [])
    return {"n": n, "tries": tries, "qids": [q for q in qids if q not in held],
            "held": sum(1 for q in qids if q in held), "too_many": measure_rules.too_unpicked(n, tries)}


def search_ordered_words(label: str, totals: dict) -> str:
    """One line when tries of a measurement had an answer whose sources came back in search's order, or ""."""
    n, tries = totals.get("search_ordered_tries"), totals.get("try_count")
    if not n:
        return ""
    return (f"{label}: {n} of {tries} tries had an answer whose sources came back in search's order: the server's "
            f"model picked the fields and its call that orders the sources did not answer. They are judged and "
            f"compared like any other try; only the order of their sources is search's.")


def unpicked_words(label: str, got: dict, repair: str) -> str:
    """One line on a measurement's tries served unpicked: how many, which questions (a held-out one is
    counted, never named), what becomes of them, and the cheap repair when there is one."""
    named = ", ".join(got["qids"]) + (f"{' and ' if got['qids'] else ''}{got['held']} held out" if got["held"] else "")
    return (f"{label}: the server's picking step did not answer for {got['n']} of {got['tries']} tries, so their "
            f"fields were served unpicked ({named or 'no question named'}). Each such try was measured another "
            f"way than the rest: its question is set aside from every comparison of this run (never read as a "
            f"wrong answer or a worse search outcome), and the rest is compared. {repair}")


# What can still make a run whole, by the kind of measurement.
UNPICKED_REPAIR = {
    "answer": "The run already answered each of them once more (its recovery pass, once per question), so no "
              "cheaper repair is left: go on, and the pair is compared without those questions.",
    "search": "No answer run is paid for a search check: R measure --search again judges them when the step "
              "answers."}


def run_totals(a, st: State, label: str) -> dict:
    """The totals of the Scorecard the record made of run `label`; {} when it holds none."""
    row = record_store(a, st).run_scorecard_row(label)
    try:
        return json.loads((row or {}).get("totals_json") or "{}")
    except ValueError:
        return {}


def unpicked_of_run(a, st: State, label: str) -> dict | None:
    """unpicked_in for the Scorecard the record made of run `label`."""
    held = {q for q, sp in case_splits(a.set_dir).items() if sp not in WORKING_SPLITS}
    return unpicked_in(run_totals(a, st, label), held)


def unpicked_qids(a, st: State, label: str) -> set[str]:
    """The questions of run `label` whose try had its fields served unpicked (Score's mark)."""
    return set(run_totals(a, st, label).get("unpicked") or [])


def unpicked_gate(a, st: State, labels: list[str]) -> None:
    """Before the next run of a check is paid for: refuse when a run it already measured holds too many
    tries served unpicked (measure_rules.too_unpicked). That run is no measurement under the run's search
    mode, Compare would refuse the pair, and the next run's answers would be paid for nothing."""
    for label in labels:
        got = unpicked_of_run(a, st, label)
        if got and got["too_many"]:
            raise Refused(f"{label} is no measurement under this run's search mode: the server's picking step did "
                          f"not answer for {got['n']} of its {got['tries']} tries (more than "
                          f"{measure_rules.UNPICKED_SHARE_LIMIT:.0%} and more than "
                          f"{measure_rules.UNPICKED_ALWAYS_ALLOWED}), so no run is compared with it, and the next "
                          f"run is not paid for.",
                          "check the model's key and the server's log (serve.py prints the search mode it reads), "
                          "then R check --abandon and measure the check again")


def record_search_line(a, label: str) -> str:
    """One line on what search did for an answer run, as the record reads it: the one sentence of the
    search measure (score_rules, "the search outcome"), in questions, read from the calls the run's own
    answerer made and each golden's routes on the model version measured. R show, the search check and
    the history app say the same sentence. The run folder's own "search" line, printed by the run as it
    ends, counts the needs each case carries in the set: another count, of things, which this replaces."""
    lines = answer_search_lines(a, _NoRows(), [label], detail=False)
    if not lines:
        return ""
    # The first-call count is a line of its own, before the sentence.
    return ("".join(f"{x}\n# " for x in lines[1:]) +
            f"search, as the record reads {lines[0]} R show and the history app say this sentence; the run's own "
            f"\"search\" line above counts the needs the set's cases carry, in things, so the two differ")


class _NoRows(dict):
    """A state that names no rows folder: answer_search_lines then reads the out folder."""


def with_summary(a, r: dict, rows_dir: str | None = None) -> dict:
    """A run entry of a check, with its numbers read again when state was
    rebuilt: from the run's stored verdicts (the record, or the rows of `R
    begin --resume ... --rows DIR`), else, for a judged copy the record never
    holds, from its run folder."""
    if "outcomes" not in r:
        rows = run_answers(a, r["label"], rows_dir)
        run = run_dir(a, r["label"])
        if not rows and not (run / "run.json").is_file():
            raise Refused(f"run {r['label']} is in neither the stored rows{' in ' + rows_dir if rows_dir else ''} "
                          f"nor its run folder.", "fetch its stored answers (pull_set.py --answers <W>), or "
                          "R check --abandon and measure again")
        q = stored_summary(rows) if rows else quality_summary(run, a.set_dir)
        r.update({k: v for k, v in q.items() if k != "rows"})
    return r


stored_summary = compare_rules.stored_summary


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


def search_tables(base: dict, rid: str, run: pathlib.Path, cases: dict[str, dict]) -> dict[str, list[dict]]:
    """A quality run's tool_call, search_target and search_hit rows
    (search_rows.py), text cut to STORED_TEXT, and its
    transcripts' message rows (message_rows.py), in pieces, never cut."""
    from ledger import read_jsonl
    events = read_jsonl(run / "events.jsonl")
    got = search_rows.rows(events, cases)
    got["message"] = message_rows.run_rows(run, events)
    for r in got["tool_call"]:
        r["arguments"] = clip("tool_call", "arguments", r["arguments"])
        r["error"] = clip("tool_call", "error", r["error"])
    for r in got["search_target"]:
        r["search_text"] = clip("search_target", "search_text", r["search_text"])
    return {t: [{**base, "run_id": rid, **r} for r in rows] for t, rows in got.items()}


def write_searches(out: pathlib.Path, base: dict, rid: str, run: pathlib.Path, cases: dict[str, dict],
                   batch: str | None = None, blank: set[tuple[str, str]] = frozenset()) -> int:
    """Write a quality run's search tables; returns the tool_call rows written.
    The (run, qid) pairs in `blank` were redacted (`R redact`): their text
    columns (REDACTED) are written blank again, never from the run folder."""
    tables = search_tables(base, rid, run, cases)
    cols = dict(REDACTED)
    for t, rows in tables.items():
        if blank and t in cols:
            rows = [{**r, **{c: "" for c in cols[t]}} if (r.get("run_id"), r.get("qid")) in blank else r
                    for r in rows]
        write(out, t, batch or rid, rows)
    return len(tables["tool_call"])


def write_issues(a, st: State, run: pathlib.Path, batch: str) -> None:
    """The run's findings (its findings.jsonl): one `issue` row a finding (a kind of `finding`), and a
    `finding_item` row for each question it names, in the order it names them."""
    import ledger
    events = ledger.read_findings(run)
    status = propose_rules.statuses(events)
    issues = [e for e in events if e.get("kind") == "issue" and e.get("qids")]
    write(a.out, "issue", batch, [{
        **base_row(st), "run_id": run.name, "finding_id": stored_issue_id(run.name, e.get("issue_id")),
        "code": diagnose_rules.stored_code(e.get("primary_code")),
        "owner": e.get("owner") if e.get("owner") in diagnose_rules.OWNERS else "",
        "component": e.get("component"), "issue_key": issue_key(st["target"], e),
        "subject": diagnose_rules.subject_of(e), "kind": diagnose_rules.kind_of(e),
        "status": status.get(e.get("issue_id")) or "open",
        "failure_group": diagnose_rules.finding_group(diagnose_rules.stored_code(e.get("primary_code")))}
        for e in issues])
    write(a.out, "finding_item", f"{batch}_is", [
        {**base_row(st), "finding_id": stored_issue_id(run.name, e.get("issue_id")), "qid": q, "seq": n}
        for e in issues for n, q in enumerate(dict.fromkeys(e["qids"]), 1)])


def stored_issue_id(run_id: str, issue_id: str | None) -> str:
    """An issue's `finding_id`: its run, then the diagnosis's own id. A script names its issue the same in every
    run (`perf-items`, `review-<check>-<owner>`), and `finding` is keyed on the id alone, so the run is part of it
    (issue_rows takes it off again). The app says an id by its last part (words.js issueWords)."""
    return f"{run_id}:{issue_id or ''}"


def issue_rows(a) -> list[dict]:
    """Each stored issue with each question it names, one row a question (run_id, workflow_run_id, issue_id,
    qid and the issue's columns): its `issue` row joined to its `finding_item` rows. `issue_id` is the
    diagnosis's own id, as its findings.jsonl names it."""
    items: dict[str, list[str]] = {}
    for r in sorted(stored_rows(a, "finding_item"), key=lambda r: int(r.get("seq") or 0)):
        items.setdefault(r.get("finding_id") or "", []).append(r.get("qid"))
    return [{**i, "issue_id": (i.get("finding_id") or "").removeprefix(f"{i.get('run_id')}:"), "qid": q}
            for i in stored_rows(a, "issue") for q in items.get(i.get("finding_id") or "", [])]


def issue_key(target: str, issue: dict) -> str:
    """The same finding's name from run to run: its target, its cause and
    what it is about (diagnose_rules.finding_key)."""
    return diagnose_rules.finding_key(target, issue.get("primary_code"), issue.get("component"),
                                      diagnose_rules.subject_of(issue))


def host_of(url: str | None) -> str | None:
    """The host a run's Publisher answered on, `localhost:4000` or a hostname."""
    import urllib.parse
    return urllib.parse.urlparse(url).netloc or None if url else None


# The one definition of a full measurement (measurement.full) is Measure's (boxes/measure_rules.py).
full_measurement = measure_rules.full_measurement


def record_measurement(a, st: State, run: pathlib.Path, seq: int, kind: str, role: str,
                       cand: int | None, cid: str, check_n: int | None = None, side: str = "",
                       slice_: str | None = None, rerun: int | None = None, selection: str = "",
                       params: dict | None = None, link_role: str | None = None,
                       base: str | None = None, workload: str | None = None) -> dict:
    """The measurement's rows. `link_role` is the role its candidate_run row
    takes when it differs from the measurement's: `confirm` for the confirm
    check of the kept edits, a draft measured as the newest kept candidate.
    `base` is the name of the replay a latency replay was compared with; its
    row then carries the band and floor it was compared by (replay_bounds).
    A replay's `scorecard` is in what it returns."""
    import export_run as ex
    meta = json.loads((run / "run.json").read_text())
    pv = meta.get("packageVersion") or {}
    rid = run.name
    row = {
        **base_row(st), "run_id": rid, "seq": seq, "kind": kind, "role": role, "candidate_id": cid,
        "check_n": check_n, "side": side, "slice": slice_ or "",
        "base_version": pv.get("id") or pv.get("baseVersion") or st.get("base_version"),
        "draft": role == "candidate", "content_hash": pv.get("contentHash") or meta.get("packageSha"),
        "set_sha": meta.get("datasetSha") if kind == "quality" else None,
        "workload_sha": meta.get("workloadSha") if kind == "latency" else None,
        "workload_path": workload if kind == "latency" else None,
        "retrieval_mode": meta.get("retrievalMode"),
        "started_at": meta.get("started"), "status": meta.get("status"), "rerun": rerun,
        "selection": selection if kind == "quality" else "",
        "selection_params": json.dumps(params, sort_keys=True) if kind == "quality" and params else None,
        "selection_requested": (params or {}).get("requested") or "" if kind == "quality" else "",
        "selection_reason": (params or {}).get("reason") if kind == "quality" else None,
        "selection_members": (params or {}).get("members") if kind == "quality" else None,
        "answerer_model": meta.get("answererModel"), "judge_model": meta.get("judgeModel"),
        "max_turns": meta.get("maxTurns"), "ended_at": meta.get("ended") or file_time(run / "run.json"),
        "package": meta.get("package"), "host": host_of(meta.get("publisher")),
        "environment": meta.get("environment"),
        "published": bool(pv.get("id")) if isinstance(meta.get("packageVersion"), dict) else None,
        "full": full_measurement(meta.get("status"), rerun, selection if kind == "quality" else ""),
        "model_sha": meta.get("modelSha"),
        **dict(zip(("latency_band", "min_delta_ms"), replay_bounds(a, meta) if base else (None, None)))}
    out: dict = {"label": rid, "slice": slice_, "status": meta.get("status")}
    from boxes import store as box_store
    # A label measured again: the first run's rows are copied under their own name before any of this run's are
    # written, as the search rows below are written over before the Measurement is.
    box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf).keep_replaced(rid, "", meta.get("started"))
    if kind == "quality":
        st["last_quality_run"] = rid
        import set_store
        sc = {c["qid"]: c for c in set_store.read_cases(a.set_dir)} \
            if (a.set_dir / "cases.jsonl").is_file() else {}
        measured_set(a, st, meta.get("datasetSha"))
        if (run / "events.jsonl").is_file():
            write_searches(a.out, base_row(st), rid, run, sc)
        write_issues(a, st, run, rid)
        # The run as values (boxes/chain.py): its Measurement carries this row.
        from boxes import chain, pin, store as box_store
        bst = box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf)
        if role == "candidate":
            routes_on_answer_path(a, st, bst, meta, cand)
        else:
            # The set's routes files may hold lines written since the record last kept this version's.
            try:
                keep_routes(a, bst, pin.subject_of_run(meta))
            except (pin.PinRefused, OSError, ValueError) as exc:
                print(f"# the set's routes were not kept in the record: {clip_line(str(exc))}", file=sys.stderr)
        # A right answer's source and fields become a route of its question before the run is scored,
        # so the run's own search reading counts them (routes_from_right_answers).
        routes_from_right_answers(a, st, bst, run, meta)
        chain.answer_run(bst, a.set_dir, run, bookkeeping=row, batch=measurement_batch(rid, role, cand))
        out.update({k: v for k, v in stored_summary(stored_answers(a.out, rid)).items() if k != "rows"})
    else:
        # The replay as values (boxes/chain.py): each query's row whole in its
        # Measurement, which carries this row, and each checked against the
        # base replay's rows in its Scorecard.
        from boxes import chain, store as box_store
        _, out["scorecard"] = chain.replay_run(
            box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf), run, base, bookkeeping=row,
            batch=measurement_batch(rid, role, cand))
        write(a.out, "build", rid, build_rows(st, rid, cid, meta.get("materialization") or {}))
        write_host_builds(a.out, base_row(st), rid, run, meta)
        write(a.out, "source_size", rid, replay_sizes(st, run, meta))
    if cid and (role in ("candidate", "confirm") or rerun):
        write(a.out, "candidate_run", f"{rid}_{role_code(link_role or role, cand)}", [{
            **base_row(st), "candidate_id": cid, "run_id": rid, "role": link_role or role}])
    return out


def write_host_builds(out: pathlib.Path, base: dict, rid: str, run: pathlib.Path, meta: dict,
                      batch: str | None = None) -> int:
    """A replay's host_build and host_build_unit rows, from its folder's
    host_builds.json (host_build_rows.py). None written without the file."""
    builds, units = host_build_rows.run_rows(run, meta.get("started"),
                                             meta.get("ended") or file_time(run / "run.json"))
    if builds:
        write(out, "host_build", batch or rid, [{**base, "run_id": rid, **b,
                                                 "error": clip("host_build", "error", b.get("error"), one_line=True)}
                                                for b in builds])
        write(out, "host_build_unit", batch or rid,
              [{**base, "run_id": rid, **u, "message": clip("host_build_unit", "message", u.get("message"))}
               for u in units])
    return len(builds)


def replay_sizes(st: State, run: pathlib.Path, meta: dict) -> list[dict]:
    """A `source_size` row per source the replay counted (its summary's
    `source_rows`). A count that failed is null rows, and says so. Each row
    carries when its count ran and the --as-of cutoff it counted to, so a
    stored copy and a live source are compared at the same cutoff."""
    try:
        summary = json.loads((run / "summary.json").read_text())
        counted = summary.get("source_rows") or {}
        calls = summary.get("source_rows_calls") or {}
    except (OSError, ValueError, AttributeError):
        return []
    at = meta.get("started") or file_time(run / "run.json") or now()
    return [{**base_row(st), "run_id": run.name, "source": src, "kind": "source", "grain": ALL_ROWS,
             "measured_at": at, "rows": n, "method": "replay_count",
             "error": None if n is not None else "the replay's count() of this source failed",
             "counted_at": (calls.get(src) or {}).get("start"), "as_of": (calls.get(src) or {}).get("as_of")}
            for src, n in sorted(counted.items())]


def simulation_sizes(a, st: State) -> list[dict]:
    """`source_size` rows from what a simulation measured or was told: the
    simulations folder's `row-counts.json` (`simulate --count-rows`, keyed
    `package|kind|source|grain...`, when the file was written) and the set's
    `[performance] source_bytes`."""
    out = []
    counts = a.simulation.parent / "row-counts.json"
    try:
        known = json.loads(counts.read_text()) if counts.is_file() else {}
    except ValueError:
        known = {}
    at = file_time(counts)
    for k, n in sorted(known.items()) if isinstance(known, dict) else []:
        parts = str(k).split("|")
        if len(parts) < 3:
            continue
        out.append({**base_row(st), "simulation_id": a.simulation.name, "source": parts[2], "kind": parts[1],
                    "grain": ",".join(parts[3:]) or ALL_ROWS, "measured_at": at,
                    "rows": int(n) if isinstance(n, (int, float)) else None, "method": "simulate_count",
                    "error": None if isinstance(n, (int, float)) else "the count failed"})
    try:
        import config
        given = config.load(a.set_dir).get("performance", "source_bytes") or {}
    except Exception:  # noqa: BLE001 -- no eval.toml: nothing was given
        given = {}
    when = now()
    out += [{**base_row(st), "simulation_id": a.simulation.name, "source": src, "kind": "source",
             "grain": ALL_ROWS, "measured_at": when, "bytes": int(b), "method": "eval_toml"}
            for src, b in sorted(given.items()) if isinstance(b, (int, float))]
    return out


def priced_with(a):
    """What a simulation priced with, one key at a time: its own objective
    (options.json, with any calibration a check measured), else the set's
    `[performance]`. None for a key neither sets."""
    try:
        used = json.loads((a.simulation / "options.json").read_text()).get("objective") or {}
    except (OSError, ValueError, AttributeError):
        used = {}
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception:  # noqa: BLE001 -- no eval.toml: nothing was set
        cfg = None

    def get(k: str):
        if used.get(k) is not None:
            return used[k]
        try:
            return cfg.get("performance", k) if cfg else None
        except KeyError:  # a calibrated value (build_factor) is no eval.toml key
            return None
    return get


def build_rows(st: State, rid: str, cid: str, mat: dict) -> list[dict]:
    """One `build` row per table the replayed package had built, from its
    newest materialization (publisher_rest.materialization_state), with its
    rows and stored bytes when the build or a stats read of the table gave
    them. A table that reported no build time is `unknown`, never `built`."""
    verdicts: dict[str, list[str]] = {}
    for v in mat.get("serveVerdicts") or []:
        verdicts.setdefault(str(v.get("source")), []).append(v.get("verdict"))
    out, seen = [], set()
    for b in mat.get("builds") or []:
        name = b.get("table") or b.get("tableId") or b.get("source") or "table"
        bid, n = f"{rid}:{name}", 2
        while bid in seen:
            bid, n = f"{rid}:{name}#{n}", n + 1
        seen.add(bid)
        said = verdicts.get(str(b.get("source"))) or []
        out.append({
            **base_row(st), "build_id": bid, "recorded_from": "replay", "run_id": rid,
            "candidate_id": cid or None, "source": b.get("source"), "kind": b.get("origin"),
            "table_id": b.get("tableId"), "physical_table": b.get("table"),
            "storage_destination": b.get("storage"), "ended_at": b.get("builtAt"),
            # Rows and bytes stored: the build's own report, else the stats
            # route's read of the built table (publisher_rest.table_size).
            "build_ms": b.get("buildMs"), "rows": b.get("rows"), "scanned_bytes": b.get("scannedBytes"),
            "stored_bytes": b.get("storedBytes"),
            "status": "failed" if b.get("error") else "built" if b.get("buildMs") is not None else "unknown",
            "error": clip("build", "error", b.get("error"), one_line=True),
            # A verdict is per source: one only when the source has one table.
            "serving_state": said[0] if len(said) == 1 and said[0] in SERVING_STATES else None,
            "data_as_of": b.get("dataAsOf")})
    return out


def measured_set(a, st: State, sha: str | None) -> dict[str, dict]:
    """qid -> the set_member row of the set a quality run measured. The
    first time this workflow run sees a set hash it stores that version: a
    `set_version` row, a `set_member` row per question, and every member's
    `case` and `golden` row, so each run's rows resolve their own hashes.
    Nothing is stored when the set on disk is not the one the run scored."""
    import ledger
    import set_store
    if not sha:
        return {}
    if ledger.dataset_sha(a.set_dir) != sha:
        print(f"# the set at {a.set_dir} "
              + ("is not the one this run scored" if ledger.same_hashing(sha, ledger.dataset_sha(a.set_dir)) else
                 f"cannot be told from the one this run scored: the run is from before {ledger.HASHING_CHANGED}")
              + "; its version is not stored",
              file=sys.stderr)
        return {}
    target, at = st["target"], now()
    rows = set_store.rows_from_set(a.set_dir, target, st.wf, at, meta=False)
    cases = {c["qid"]: c for c in set_store.read_cases(a.set_dir)}
    # A set pulled from storage names the stored rows' hashes; a set written
    # here has its hashes computed as check_row will.
    members: dict[str, dict] = {}
    for r in rows["case"]:
        c = cases.get(r["qid"]) or {}
        members[r["qid"]] = {**base_row(st), "set_sha": sha, "qid": r["qid"], "split": r.get("split") or "",
                             "state": r.get("state") or "selected",
                             "case_sha": c.get("caseSha") or content_sha(r), "golden_sha": ""}
    for g in rows["golden"]:
        c = cases.get(g["qid"]) or {}
        members[g["qid"]]["golden_sha"] = c.get("goldenSha") or content_sha(g)
    seen = list(st.get("sets_seen") or [])
    if sha in seen:
        return members
    seen.append(sha)
    batch = f"{st.wf}_s{len(seen)}{resumed_tag(st)}"
    splits = [m["split"] for m in members.values()]
    write(a.out, "set_version", batch, [{
        **base_row(st), "set_sha": sha, "at": at, "questions": len(members),
        **{s: splits.count(s) for s in ("dev", "holdout", "test")}}])
    write(a.out, "set_member", batch, list(members.values()))
    # Every member's case and golden row goes in this run's batch, so its
    # rows alone resolve every hash its members and answers name. A row
    # storage holds is written again as stored (same key, same revision): a
    # repeat is harmless. A pulled set's file is not that row (it carries a
    # reviewed golden's effective status), so a pulled row R cannot read here (a
    # command loader's storage) is named, not rebuilt from the file.
    unread: list[str] = []
    elsewhere: list[list[str]] = []  # (target, qid, sha) of each: R publish-recording cannot check them
    for t, col, pulled in (("case", "case_sha", "caseSha"), ("golden", "golden_sha", "goldenSha")):
        stored = stored_rows(a, t)
        by_sha = {(str(r.get("qid") or ""), r.get("content_sha")): r for r in stored
                  if str(r.get("target") or "") == target}
        again, fresh = [], []
        for r in rows[t]:
            had = by_sha.get((r["qid"], members[r["qid"]][col]))
            if had:
                again.append({c: had.get(c) for c in columns(t) if c not in ("key", "content_sha")})
            # A stamp naming the row the file itself makes (a repair stamps the
            # set this way) is stored from the file, so a set alone seeds a store.
            elif (cases.get(r["qid"]) or {}).get(pulled) and members[r["qid"]][col] != content_sha(r):
                unread.append(f"{t} {r['qid']}")
                elsewhere.append([target, r["qid"], members[r["qid"]][col]])
            else:
                fresh.append(r)
        # Numbered from storage, never from the set file (new_revisions).
        write(a.out, t, batch, again + new_revisions(t, fresh, stored, keep_stored=True)[0])
    if unread:
        print(f"# {len(unread)} row(s) the set was pulled from are not readable here, so this run's files do "
              f"not hold them (storage does): {', '.join(unread[:10])}{' ...' if len(unread) > 10 else ''}",
              file=sys.stderr)
    # Marked stored only once every row is written: a run killed part way
    # writes them all again (the same batch names) the next time.
    if elsewhere:
        st["stored_elsewhere"] = sorted({tuple(x) for x in map(tuple, st.get("stored_elsewhere") or [])}
                                        | {tuple(x) for x in elsewhere})
    st["sets_seen"] = seen
    st.save()
    return members


def side_complete(side: list[dict], slices: dict[str, str]) -> bool:
    if any(not r.get("slice") for r in side):
        return True
    return bool(slices) and {r["slice"] for r in side} >= set(slices.values())


# How long R measure waits for the target's retrieval index after a reload,
# and how often it asks. run_baseline's own gate waits two minutes, which a
# large package can outlast.
def index_state(base: str, env: str, target: str) -> dict | None:
    """The target's embedding-index object (pin_rules.index_state)."""
    from boxes import pin_rules
    return pin_rules.index_state(base, env, target)


def live_search_mode(a) -> str | None:
    """How the model server the set's eval.toml names searches now (pin.search_mode), or None: no
    eval.toml, the server is not there, or it ranked nothing yet."""
    from boxes import pin
    try:
        import config
        if not config.load(a.set_dir).path:
            return None
        return pin.search_mode(pin.server_of(a.set_dir))
    except (Exception, SystemExit):  # noqa: BLE001 -- not readable here: the measurement's own gate reads it
        return None


def write_workflow_row(a, st: State, cols: dict) -> dict:
    """The run's workflow row written again whole with `cols` changed (`R caveat`, a pinned search mode, `R
    options`' price card): a keyed load keeps a key's last row whole, so a row with only some columns would blank
    the rest. The row is the one the state keeps, else the newest stored in --out. Each rewrite is a batch of its
    own, numbered in one sequence (`<wf>_row<n>`), so the newest sorts last whichever command wrote it: the run's
    first batch may be loaded already, and a loaded batch never changes."""
    row = st.get("workflow_row")
    if not row:
        got = read_rows(a.out, "workflow", workflow_run_id=st.wf)
        row = {k: (v if v != "" else None) for k, v in got[-1].items() if k != "key"} if got else \
            {"workflow_run_id": st.wf, "target": st.get("target")}
    row = {**row, **cols}
    n = int(st.get("workflow_n") or 0) + 1
    write(a.out, "workflow", f"{st.wf}_row{n}{resumed_tag(st)}", [row])
    st["workflow_row"], st["workflow_n"] = row, n
    return row


def pin_search_mode(a, st: State, mode: str) -> None:
    """The run's search mode, pinned by its first measurement when R begin could not read it: in the state
    and on the run's workflow row, so a resume reads it back."""
    st["pinned_search_mode"] = mode
    write_workflow_row(a, st, {"search_mode": mode})
    st.save()
    print(f"# search mode pinned: {measure_rules.mode_words(mode)}. A measurement on a server in another mode "
          f"is refused before it starts.", file=sys.stderr)


def search_mode_guard(a, st: State) -> None:
    """Before a measurement is started or paid for: the model server searches as the run pinned. A
    measurement in another mode is never compared with the run's (Compare refuses two search modes), so an
    answer run in one would be paid for and then refused. A mode that cannot be read here is not refused:
    the measurement's own gate reads it."""
    live = live_search_mode(a)
    if not live:
        return
    pinned = st.get("pinned_search_mode")
    if not pinned:
        pin_search_mode(a, st, live)
        return
    if live != pinned:
        raise Refused(f"the model server now searches as {measure_rules.mode_words(live)}, and this run pinned "
                      f"{measure_rules.mode_words(pinned)} when it began. A measurement in another mode is never "
                      f"compared with the run's, so nothing was started and nothing was paid for.",
                      "start the model server as the run began (the same embedding key and the same model "
                      "settings, PUBLISHER_RETRIEVAL_LLM_*), then run this again. To measure in the new mode, "
                      "begin a new run")


def identity_or_none(base, env, target) -> dict | None:
    """publisher_rest.package_identity, or None when the server does not say (or eval.toml names no
    environment to ask in)."""
    try:
        return publisher_rest.package_identity(base, env, target) or None
    except Exception:  # noqa: BLE001
        return None


# How many times R reads the index again when the server loaded the target while R read it.
INDEX_READ_TRIES = 3


def search_ready(a, st: State) -> None:
    """Before every measurement of the served model: its index is built (wait_for_index), and it searches as
    the run pinned (search_mode_guard), and the index R keeps for it was read on one load (index_whole). A
    load between the reads starts a new build, so R waits for it and reads again."""
    for _ in range(INDEX_READ_TRIES):
        if not wait_for_index(a, st):
            return
        search_mode_guard(a, st)
        if index_whole(a, st):
            return
        print("# the server loaded the target again while R read its index: R waits for it and reads again",
              file=sys.stderr)
    raise Refused(f"the server loaded {st.get('target')} again each of the {INDEX_READ_TRIES} times R read its "
                  f"index, so no index R read belongs to one load of it. Nothing was measured and nothing was "
                  f"paid for.",
                  "stop whatever is saving the model's files or reloading the server, then run this again")


def index_whole(a, st: State) -> bool:
    """Before every measurement of the served model, once its index has finished building: the index is
    whole (pin_rules.index_not_whole, read against the run's search mode), and its state is kept for the
    measurement that follows: in the state (R show says the line) and in <out>/search_index.json, which the
    answer runner copies into run.json and the search check stores as the Measurement's `index` setting.
    A server whose index cannot be read is not refused here, and what an earlier measurement kept is taken
    out: it is not this measurement's, and the runner then reads the index itself.

    The load the server serves is read on both sides of the index (`index_load`, which moved_during compares
    after the run), whether or not the index could be read. False, with nothing kept, when the two differ:
    the index may be the load before's, so the caller waits and reads again."""
    from boxes import pin_rules
    f = pathlib.Path(a.out) / pin_rules.INDEX_FILE

    def none_kept(load: dict | None = None) -> bool:
        st.pop("index", None)
        if load:
            st["index_load"] = load
        else:
            st.pop("index_load", None)
        f.unlink(missing_ok=True)
        st.save()
        return True
    try:
        import config
        cfg = config.load(a.set_dir)
        base, env = cfg.model_publisher(), cfg.get("model", "environment")
        target = st.get("target") or cfg.get("model", "package")
    except Exception:  # noqa: BLE001 -- wait_for_index said what it could not read
        return none_kept()
    before = identity_or_none(base, env, target)
    try:
        index = index_state(base, env, target)
    except Exception:  # noqa: BLE001 -- wait_for_index said what it could not read
        index = None
    load = identity_or_none(base, env, target)
    if before != load:
        none_kept()
        return False
    kept = pin_rules.index_record(index) if index is not None else None
    if kept is None:
        return none_kept(load)
    as_is = (getattr(a, "index_as_is", "") or "").strip()
    mode = st.get("pinned_search_mode")
    why = pin_rules.index_not_whole(index, mode, reason_given=bool(as_is))
    if why:
        by_setting = pin_rules.index_faults(index, mode)["skipped"] and not pin_rules.index_faults(index, mode)["broken"]
        raise Refused(f"{target}'s search index is not whole: {why}. Nothing was measured and nothing was paid "
                      f"for. What it holds: {kept['line']}.",
                      f"wait for its build or fix what it names (the server's log has the build's own line), then "
                      f"run this again; GET {base.rstrip('/')}/api/v0/environments/{env}/packages/{target}"
                      f"/embedding-index shows it"
                      + ('; or, when the server is set to skip that step, R measure --index-as-is "<the reason>"'
                         if by_setting else ""))
    if as_is and pin_rules.index_faults(index, mode)["skipped"]:
        kept = {**kept, "as_is": as_is}
        print(f"# measured on the index as it is: {as_is}", file=sys.stderr)
    st["index"] = kept
    # The load the index was read on, so moved_during can tell whether the server loaded again while the
    # measurement ran (a watching server rebuilds its index on every save).
    if load:
        st["index_load"] = load
    else:
        st.pop("index_load", None)
    f.write_text(json.dumps(kept))
    st.save()
    print(f"# {target}: {kept['line']}", file=sys.stderr)
    return True


def moved_during(a, st: State, mark: dict | None = None) -> str | None:
    """After a measurement ran: why the model it was recorded with is not the one it ran on, or None. The
    index R read before it (index_whole) is tied to the load it was read on; a server that loaded again
    since, or whose index now reads otherwise, served some of the answers from another model or index.
    None as well when nothing was kept to compare, or the server cannot be read now (said). `mark` is the
    load and index line kept for one run before it started (answer_run); without it, the state's."""
    from boxes import pin_rules
    was, then = ((mark.get("load"), mark.get("line")) if mark is not None
                 else (st.get("index_load"), (st.get("index") or {}).get("line")))
    if not was:
        return None
    try:
        import config
        cfg = config.load(a.set_dir)
        base, env = cfg.model_publisher(), cfg.get("model", "environment")
        target = st.get("target") or cfg.get("model", "package")
    except Exception as exc:  # noqa: BLE001
        print(f"# what the server serves could not be read after the measurement ({exc}): not compared",
              file=sys.stderr)
        return None
    # The load first, and whether or not the index can be read: it is what says the server loaded again.
    now = identity_or_none(base, env, target)
    if not now:
        print("# what the server serves could not be read after the measurement: not compared", file=sys.stderr)
    if now and now != was:
        what = ("another model" if now.get("sourceContentSha") != was.get("sourceContentSha")
                else "the same model, loaded again, which rebuilt its index")
        return (f"the server loaded {target} again while it ran ({what}: load {str(was.get('servedRevision'))[:12]} "
                f"became {str(now.get('servedRevision'))[:12]})")
    try:
        index = pin_rules.index_record(index_state(base, env, target)) if then else None
    except Exception as exc:  # noqa: BLE001
        print(f"# the search index could not be read after the measurement ({exc}): its line is not compared",
              file=sys.stderr)
        index = None
    if then and index and index.get("line") != then:
        return f"{target}'s search index changed while it ran: it read \"{then}\" before, and \"{index['line']}\" now"
    return None


def answer_run(a, st: State, words: list[str], run: pathlib.Path, seq: int, task: str, label: str,
               words_: str, again: str) -> int:
    """Run one answer run R measures with (`EVAL run`), and take it only when the server held one model
    through it: a run moved_during finds the server moved under is set aside and refused
    (set_aside_moved). Every measurement R runs goes through here: a candidate's check, its reruns, and
    the reruns a confirm check runs on its own. A run is shared to the set's [store] only after that check
    passes, as `eval.py run` would have shared it (a record, or `--share` among the words), and never when
    the caller said `--no-share`: the runner is told not to share it itself, because a run it shared before
    R refused it holds its label in the store. The runner's exit code; the caller handles a run that wrote
    no run.json."""
    share, hold = "--share" in words, "--no-share" in words
    words = [w for w in words if w not in ("--share", "--no-share")] + ["--no-share"]
    # Kept before the runner starts, with the load and index read before it: a run.json R finds later
    # without this check passed is checked then (moved_run_guard), not taken as it is. A run the runner
    # stopped for the turn (its folder, no run.json) keeps the mark of its first turn, so the check covers
    # every turn: a reload between turns sets the run aside.
    marks = st.setdefault("run_marks", {})
    first = marks.get(run.name)
    first = first if first and not first.get("checked") and run_part_done(run) else None
    from boxes import pin_rules
    now, line = st.get("index_load"), (st.get("index") or {}).get("line")
    ident = pin_rules.index_identity((st.get("index") or {}).get("counts") or {})
    if first and same_content_served_by_r(st, first, now, ident):
        # Between turns the only change is a load R's own serve made, of the content and index the run began
        # on (a confirm check serves the kept edits back between its reruns, then the base again): it has not
        # moved. This turn is checked against the load and full index line it begins on.
        first = {**first, "load": now, "line": line}
    marks[run.name] = {
        "load": now, "line": line, "ident": ident,
        **({"load": first.get("load"), "line": first.get("line"), "ident": first.get("ident")} if first else {}),
        "seq": seq, "task": task, "label": words_, "share": None if hold else share}
    st.save()
    rc, _ = call(words, a.env_file)
    if not (run / "run.json").is_file():
        # Stopped for the turn: checked now, so a load during this turn is never hidden by a serve of R's
        # between turns; then the load it ended on is kept for the next turn.
        mark = marks[run.name]
        moved = moved_during(a, st, mark)
        if moved:
            marks.pop(run.name, None)
            st.save()
            set_aside_moved(a, st, run, seq, task, label, words_, moved, again)
        mark["turn_end"] = served_load(a, st)
        st.save()
        return rc
    take_checked(a, st, run, label, again, share_it=rc == 0)
    return rc


def same_content_served_by_r(st: State, first: dict, now: dict | None, ident: dict) -> bool:
    """Whether a run stopped for the turn (its first turn's mark `first`) may go on from load `now`: the
    server loaded again since that turn ended, and the load it serves now is one R's own serve made, of the
    same content (sourceContentSha) and an index that holds what the run began on (pin_rules.index_identity:
    a rebuild changes its time and its written/reused split, never what it holds). A server that reports
    no index on either turn holds the same (none); one that reports it on one turn only does not. A load R
    did not make, other content, or another index is not: the run's end check then sets it aside."""
    end, was = first.get("turn_end"), first.get("load") or {}
    return bool(end and now and now != end and now == st.get("r_served_load")
                and now.get("sourceContentSha") and now.get("sourceContentSha") == was.get("sourceContentSha")
                and ident == (first.get("ident") or {}))


# A rerun set aside this many times (the server moved under it) is refused rather than paid for again.
MAX_SET_ASIDE = 2


# The file archive_moved writes into a run it set aside because the server moved under it.
MOVED_MARK = "set-aside-why.txt"


def set_aside_bound(a, label: str, again: str) -> None:
    """Refuse a run whose label the server moved under MAX_SET_ASIDE times already (archive_moved's mark; a
    run set aside because it stopped incomplete is not counted): each time its answers were paid for and
    not counted, and a run the server keeps moving under would be paid for without end."""
    aside = workdir(a) / "set-aside"
    n = len([p for p in aside.glob(f"{label}-*") if re.fullmatch(rf"{re.escape(label)}-\d+", p.name)
             and (p / MOVED_MARK).is_file()]) if aside.is_dir() else 0
    if n >= MAX_SET_ASIDE:
        raise Refused(f"{label} was set aside {n} times: the model server loaded again while it ran each time, "
                      f"so its answers were paid for and not counted. R will not pay for it again.",
                      f"find what reloads the model server during a run (a watcher, a deploy, another session), "
                      f"stop it, move {aside}/{label}-* out of {aside}, then {again}")


def take_checked(a, st: State, run: pathlib.Path, label: str, again: str, share_it: bool = True) -> None:
    """The movement check of a run the runner finished (answer_run): a run the server moved under is set
    aside and R refuses (set_aside_moved); otherwise its mark says it was checked, so a run R stops before
    recording is taken next time, and it is shared as asked."""
    mark = (st.get("run_marks") or {}).get(run.name)
    if mark is None or mark.get("checked"):
        return
    moved = moved_during(a, st, mark)
    if moved:
        st["run_marks"].pop(run.name, None)
    else:
        mark["checked"] = True
    if moved:
        set_aside_moved(a, st, run, mark.get("seq"), mark.get("task"), label, mark.get("label") or "", moved,
                        again)
    st.save()
    if share_it and mark.get("share") is not None:
        share_run(a, run, mark["share"])


def share_run(a, run: pathlib.Path, share: bool) -> None:
    """Share a run R took to the set's [store], by the store's own rule (run_store.after_run). Its words go to
    stderr: stdout holds only the rows R writes. A store that refuses it is said, not fatal: the run is
    taken here, and `eval.py push` shares it later."""
    try:
        import config
        import run_store
        with contextlib.redirect_stdout(sys.stderr):
            run_store.after_run(config.load(a.set_dir), run, share)
    except (SystemExit, Exception) as exc:  # noqa: BLE001
        print(f"# {run.name} was not shared ({exc}). Share it with: eval.py push --set {a.set_dir} "
              f"--label {run.name}", file=sys.stderr)


def set_aside_moved(a, st: State, run: pathlib.Path, seq: int, task: str, label: str, words_: str,
                    why: str, again: str) -> None:
    """A measurement the server moved under (moved_during): its step is stopped, its run set aside in
    <workdir>/set-aside/ (so the next R measure runs it again under the same label, and nothing of it is
    recorded or compared), and R refuses with why. A run that could not be moved aside is still never
    recorded: it has no measurement row and no mark, so moved_run_guard sets it aside next time."""
    if task:  # a repair after the run ended answers with no step open
        write_step(a, st, seq, "ended", task, command=True, status="stopped", reason="served_model_moved",
                   run_id=label, label=words_)
    archive_moved(a, st, run, label, why, again)


def archive_moved(a, st: State, run: pathlib.Path, label: str, why: str, again: str) -> None:
    """Move a run the server moved under to <workdir>/set-aside/, then refuse. Refuses either way."""
    aside = workdir(a) / "set-aside"
    try:
        aside.mkdir(parents=True, exist_ok=True)
        k = 1
        while (aside / f"{run.name}-{k}").exists():
            k += 1
        run.rename(aside / f"{run.name}-{k}")
        # Says why, and marks it as a run the server moved under, which set_aside_bound counts.
        (aside / f"{run.name}-{k}" / MOVED_MARK).write_text(why + "\n")
    except OSError as exc:
        raise Refused(f"{label} is not recorded: {why}. R could not move its run out of the runs folder ({exc}), "
                      f"so it stays in {run}, and R will not record it.",
                      f"make {aside} a folder R can write (or move {run} out of the runs folder yourself), then "
                      f"{again}: R moves the run aside first, then runs it again") from None
    raise Refused(f"{label} is not recorded: {why}. Its answers were paid for but came from more than one model "
                  f"or index, so they are not counted; the run is kept in {aside / f'{run.name}-{k}'}.",
                  f"stop whatever saved the model's files or reloaded the server during the run, then {again}: "
                  f"it runs again on the model served then")


def run_part_done(run: pathlib.Path) -> bool:
    """Whether the runner left anything in `run` (a run stopped for the turn, which --recover continues)."""
    return run.is_dir() and any(run.iterdir())


def moved_run_guard(a, st: State, run: pathlib.Path, label: str, again: str) -> None:
    """Before a measurement reads or runs `run`, a run.json R finds there is taken only when R checked that
    the server held one model through it. Its mark (answer_run's, in the state) says whether R checked it:
    one R stopped before checking is checked now, against the load read before it ran. One with no mark
    and no measurement row is one R cannot check: the server moved under it and R could not move it aside,
    or R stopped and the state that held the mark is gone (a resume from rows). It is set aside, and R
    refuses: the next measurement runs it again."""
    mark = (st.get("run_marks") or {}).get(run.name)
    marked = mark is not None
    if not (run / "run.json").is_file():
        if run_part_done(run) and not (mark and not mark.get("checked")):
            # The runner stopped for a turn, and R has no mark from before the run began (a resume from
            # rows): the answers it has may come from another model, so the run starts again.
            aside = workdir(a) / "set-aside"
            k = 1
            while (aside / f"{run.name}-{k}").exists():
                k += 1
            try:
                aside.mkdir(parents=True, exist_ok=True)
                run.rename(aside / f"{run.name}-{k}")
            except OSError as exc:
                raise Refused(f"{label} stopped part way, and R has no record of the load it began on, so its "
                              f"answers so far cannot be used. R could not move it out of the runs folder ({exc}).",
                              f"move {run} to {aside / f'{run.name}-{k}'} yourself (or make {aside} a folder R "
                              f"can write), then {again}: the run starts again") from None
            print(f"# {label}: the runner stopped part way, and R has no record of the load it began on: "
                  f"its answers so far are moved to {aside / f'{run.name}-{k}'} and the run starts again",
                  file=sys.stderr)
        elif run_part_done(run):
            return  # its first turn's mark stays: answer_run checks the whole run against it
        if marked:
            st["run_marks"].pop(run.name)
            st.save()
        return
    if marked:
        take_checked(a, st, run, label, again)
        return
    if any(r.get("run_id") == run.name for r in read_rows(a.out, "measurement", workflow_run_id=st.wf)):
        return
    archive_moved(a, st, run, label, "R has no check that the model server held one model through it (R "
                  "stopped before checking it, or could not move it aside when the server moved under it)", again)


def wait_for_index(a, st: State) -> bool:
    """Whether the set's eval.toml names a model server, after waiting for its index. A
    reload starts the build again, and get_context answers "indexing" with
    no results until it ends, so a run started then measures empty answers.
    The wait and what it accepts are Pin's one readiness check
    (boxes/pin_rules.ready), reading the index's status: refused on an index
    error, on a golden withheld, and when the build stops moving. A server whose
    index cannot be read at all is left to run_baseline's own gate."""
    from boxes import pin_rules
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception:  # noqa: BLE001 -- served_guards has already refused an unreadable file
        return False
    if not cfg.path:
        return False
    base, env = cfg.model_publisher(), cfg.get("model", "environment")
    target = st.get("target") or cfg.get("model", "package")
    try:
        first = pin_rules.index_reading(index_state(base, env, target))
    except (OSError, ValueError) as exc:
        print(f"# cannot read {target}'s retrieval index ({exc}); the run's own gate checks it",
              file=sys.stderr)
        return True
    if first[0] == pin_rules.RETRY_MODE:
        print(f"# waiting for {target}'s retrieval index (a reload rebuilds it)"
              + (f": {first[1]} rows" if first[1] else ""), file=sys.stderr)
    ok, said, _ = pin_rules.ready(lambda: pin_rules.index_reading(index_state(base, env, target)),
                                  seen=[first])
    if not ok:
        raise Refused(f"{target}'s retrieval index is not ready: {said}.",
                      f"fix what it names (publisher.log has more), reload the target if it needs it, then "
                      f"R measure again; GET {base.rstrip('/')}/api/v0/environments/{env}/packages/{target}"
                      f"/embedding-index shows its progress")
    if first[0] == pin_rules.RETRY_MODE:
        print(f"# {target}'s retrieval index: {said}", file=sys.stderr)
    return True


# Runner flags that answer fewer questions than the set (run_baseline.py and
# slices.add_arguments). R measure chooses the questions itself.
NARROWING_FLAGS = {"--only", "--limit", "--slice", "--tag"}


def cmd_measure(a) -> int:
    started = time.monotonic()
    st = State.load(a.out)
    st.wf
    kind = {"measure_quality": "quality", "improve_quality": "quality", "measure_latency": "latency",
            "improve_latency": "latency"}.get(TASK_KIND[st.task()]) if st.task() != "sample-logs" else None
    if kind is None:
        raise Refused(f"R measure has nothing to measure in the {st.task()} task.",
                      "R begin --task measure-quality (or measure-latency) first")
    pay_owed(a, st, "R measure")
    extra = a.extra[1:] if a.extra[:1] == ["--"] else a.extra
    open_ = st.open_candidate() if kind == "quality" else None
    if open_ and open_[1].get("kind", "quality") == "quality" and not a.rerun and not a.confirm:
        edit_checks(a, st, open_[1], BEFORE_MEASURED)
    if getattr(a, "probe", False) and not getattr(a, "search", False):
        raise Refused("--probe makes the searches of the search check again, so it goes with --search.",
                      "R measure --search --probe")
    if getattr(a, "search", False):
        if kind != "quality" or a.select or a.quick or a.rerun or a.confirm or a.slice or a.workload or extra:
            raise Refused("--search is the search check, alone: it answers nothing, so it takes no "
                          "selection, slice, rerun or runner flag.", "R measure --search")
        return measure_search(a, st)
    narrow = [w for w in extra if w.split("=", 1)[0] in NARROWING_FLAGS]
    if kind == "quality" and narrow:
        # The row records the selection R chose; a runner flag that answers
        # fewer questions would be recorded as a measurement of all of them.
        raise Refused(f"{narrow[0].split('=', 1)[0]} after -- narrows the questions the run answers, and the "
                      f"measurement would still be recorded as the selection R chose.",
                      "R measure --select focus, or --slice <name>, to measure fewer questions")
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
        search_ready(a, st)
        return measure_rerun(a, st, extra)
    if getattr(a, "rewritten", None) and (kind != "latency" or not a.confirm or not a.workload):
        raise Refused("--rewritten names the queries a latency candidate's rewritten workload changed on "
                      "purpose; it goes with --confirm and that workload.",
                      "R measure --confirm <candidate> --workload <rewritten workload> --rewritten <qids>")
    role, cand, cid = role_for(st, kind, a.confirm)
    oc = st.open_candidate() if kind == "quality" else None
    if oc and role == "candidate" and not oc[1].get("skip_search") and not oc[1].get("search") \
            and loop_phase(a, st)["phase"] == "search":
        raise Refused(f"{cid} has had no search check, and this run checks search first, before any "
                      f"answer run is paid for.", f"R measure --search; or, for an edit that changes only a guide or a "
                                      f"convention, which search cannot see, R reject it and open it again "
                                      f"with --skip-search \"<why>\"")
    p = st.get("pending")
    if kind == "quality" and role == "candidate" and not oc and not p and confirm_due(st):
        confirm_gate(a, st, cid)
    served_guards(a, st, p["role"] if p and not a.confirm and role != "candidate" else role)
    if kind == "latency":
        return measure_latency(a, st, role, cand, cid, extra)
    # Run a of a baseline check, in either quality workflow: with no check begun and no baseline yet. An
    # edit's routes are routes_on_edit's.
    if not p and role in ("baseline", "") and not st.get("baseline_check") and not a.workload:
        if not routes_before_baseline(a, st, started):
            return 3
    search_ready(a, st)
    return measure_quality(a, st, role, cand, cid, extra)


# The cost cap's numbers and arithmetic are Measure's (boxes/measure_rules.py:
# DEFAULT_ANSWER_USD, CAP_MARGIN, CAP_FLOOR_USD, cost_cap).
from boxes.measure_rules import DEFAULT_ANSWER_USD, cost_cap  # noqa: E402
RUN_LABEL = re.compile(r"^q-(?P<wf>\d{12}_[0-9a-f]{6})-")
# A run folder that is a copy of another, and the run it copies: `<run>-cl<k>` (a doubt cleared, R repair
# --clear), `<run>-rp<k>` and `<run>-ro<k>` (judged again on some questions), `<run>-rq<k>` (a reworded
# question's new answer spliced in). The answer that splice holds was paid for in a run of its own,
# `<run>-rq<k>a`, which is no copy.
COPY_OF = re.compile(r"^(?P<src>.+?)(?:-(?:cl|rp|ro|rq)\d+)+$")


def charged_calls(run: pathlib.Path) -> list[tuple[str, tuple, float, float]]:
    """Each paid call a run's events hold: ("answer" or "judge", what tells it from every other call, its
    dollars, how many of them are an estimate). An answer is told by its question, try, cost, tokens, turns and seconds; a judgement by its
    question, try, cost and the judge's own words. A copy of a run holds the same events, so its calls
    have the same marks, whatever else the copy changed (a cleared doubt, fields derived again)."""
    from ledger import read_jsonl
    f = run / "events.jsonl"
    if not f.is_file():
        return []
    out = []
    for e in read_jsonl(f):
        if e.get("kind") == "attempt":
            first = e.get("recovered_from") or {}
            usd = float(e.get("cost_usd") or 0) + float(first.get("cost_usd") or 0)
            guess = float(e.get("cost_estimated_usd") or 0) + float(first.get("cost_estimated_usd") or 0)
            out.append(("answer", (e.get("qid"), e.get("sample"), usd, *(e.get(k) for k in (
                "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "num_turns",
                "wall_seconds"))), usd, guess))
        elif e.get("kind") == "score":
            usd = float(e.get("judge_cost_usd") or 0)
            said = hashlib.sha256(str(e.get("reason") or "").encode()).hexdigest()[:16]
            out.append(("judge", (e.get("qid"), e.get("sample"), usd, said), usd,
                        float(e.get("judge_cost_estimated_usd") or 0)))
    return out


def run_costs(run: pathlib.Path, counted: dict | None = None, guessed: list[float] | None = None
              ) -> tuple[float, float, int]:
    """(answerer dollars, judge dollars, answers) a run paid for, from its own events.

    `counted` makes a sum over several runs count each paid call once (paid run 9, item 5: a run copied
    by R repair --clear was added to the spend again, $12.69 of $39.41). It holds the calls already
    charged, each with the runs it was charged to: a call is charged once to a run and its copies
    (COPY_OF), and a copy is never charged a call any run was charged before. So a copy adds only what
    was paid to make it: nothing for a cleared doubt, the new judgements of a run judged again. Give the
    runs that are not copies first. With no `counted`, the run's own events are summed as they are.
    `guessed` is given, for each call charged, how many of its dollars are an estimate."""
    m = COPY_OF.match(run.name)
    root = m["src"] if m else run.name
    ans = judge = 0.0
    n = 0
    for kind, mark, usd, guess in charged_calls(run):
        if counted is not None:
            by = counted.setdefault((kind, mark), set())
            if root in by or (m and by):
                continue
            by.add(root)
        if guessed is not None:
            guessed.append(guess)
        if kind == "answer":
            ans, n = ans + usd, n + 1
        else:
            judge += usd
    return ans, judge, n


def answer_cost(a) -> float:
    """The measured answerer cost of one answer: the mean over this set's
    runs in the workdir, else DEFAULT_ANSWER_USD."""
    runs = workdir(a) / "runs"
    spent = n = 0.0
    if runs.is_dir():
        for d in runs.iterdir():
            if d.is_dir() and not COPY_OF.match(d.name):
                x, _, k = run_costs(d)
                if x:
                    spent, n = spent + x, n + k
    return spent / n if n else DEFAULT_ANSWER_USD


def run_cap(a, questions: int) -> float:
    """A run's cost cap: its questions times the measured cost of one
    answer, plus a margin."""
    return cost_cap(questions, answer_cost(a))


def flips_spent(run: pathlib.Path) -> float:
    """What classifying a check's flips cost: flip_triage.py keeps it in the check's run b
    (flips_cost.json). A copy of that run holds the same file and paid nothing more, so only a run that
    is no copy is read."""
    import flip_triage
    if COPY_OF.match(run.name):
        return 0.0
    return float((flip_triage.read_cost(run) or {}).get("cost_usd") or 0)


def diagnose_spent(run: pathlib.Path) -> float:
    """What diagnosing a run cost: diagnose.py appends one `diagnoser` event,
    with its spend, to the run's findings each time it is called."""
    import ledger
    try:
        return sum(float(e.get("cost_usd") or 0) for e in ledger.read_findings(run) if e.get("kind") == "diagnoser")
    except (OSError, ValueError):
        return 0.0


def spend_by_step(a, st: State, guessed: list[float] | None = None) -> list[tuple[str, float]]:
    """What this workflow run has spent, by step, in the order the steps come,
    from what the scripts stored (paid run 7, item 11: the conductor kept the
    tally by hand). The model reading (read_model.py's note); each check's
    runs, answers and judge (the run folders' own events) and its flip
    classifier (flip_triage.py's flips_cost.json); the judge check;
    diagnosing a check's runs (the `diagnoser` events in their findings); the
    golden agent's routes on an edit; a candidate's reruns; the agent calls
    `eval.py optimize` made; and any other run of this workflow (one judged
    again for a repair, or abandoned); and each run set aside unfinished and
    run again. Each paid call is counted once: a run
    R copied (R repair --clear, a run judged again) adds only what was paid
    to make the copy (run_costs). spent_usd is the sum, so the budget and
    this list cannot disagree. A step that cost nothing is left out. `guessed` is run_costs'."""
    import read_model
    out: list[tuple[str, float]] = []
    add = lambda label, usd: out.append((label, round(float(usd), 4))) if usd and usd > 0 else None  # noqa: E731
    add("the model reading", sum(float(n.get("cost_usd") or 0)
                                 for n in read_model.read_in(a.out, st.get("workflow"))))
    runs = workdir(a) / "runs"
    mine = {}
    if runs.is_dir() and st.get("workflow"):
        mine = {d.name: d for d in runs.iterdir()
                if d.is_dir() and (RUN_LABEL.match(d.name) or {"wf": ""})["wf"] == st["workflow"]}
    seen: set[str] = set()
    counted: dict = {}  # each paid call, charged once (run_costs)

    flips = [0.0]  # what the flip classifier cost for the runs last summed (flips_spent)

    def cost(labels: list[str]) -> tuple[float, float, float]:
        ans = judge = diag = 0.0
        flips[0] = 0.0
        for lab in labels:
            if lab in mine and lab not in seen:
                seen.add(lab)
                x, j, _ = run_costs(mine[lab], counted, guessed)
                ans, judge, diag = ans + x, judge + j, diag + diagnose_spent(mine[lab])
                flips[0] += flips_spent(mine[lab])
        return ans, judge, diag
    cands = {int(k): c for k, c in st.cands().items()}
    routes = {n: float((c.get("routes") or {}).get("cost_usd") or 0) for n, c in cands.items()}
    for n, ck in sorted((st.get("checks") or {}).items(), key=lambda x: int(x[0])):
        who = f"c{ck['cand']}" if ck.get("cand") else "the base"
        if ck.get("cand") and routes.get(int(ck["cand"])):
            add(f"the golden agent's routes on c{ck['cand']}", routes.pop(int(ck["cand"])))
        ans, judge, diag = cost([*(ck.get("a") or []), *(ck.get("b") or [])])
        add(f"check {n} ({who}): answers ${ans:.2f}, judge ${judge:.2f}", ans + judge)
        add(f"the flip classifier of check {n}", flips[0])
        if int(n) == 1:
            # The judge check comes after the base check: what no run and no candidate holds of extra_usd.
            add("the judge check", float(st.get("extra_usd") or 0) - sum(
                float((c.get("routes") or {}).get("cost_usd") or 0) for c in cands.values()))
        add(f"diagnose of check {n}'s runs", diag)
        c = cands.get(int(ck["cand"])) if ck.get("cand") else None
        if c and c.get("reruns"):
            ans, judge, diag = cost([*c["reruns"].get("baseline", []), *c["reruns"].get("candidate", [])])
            add(f"reruns for c{ck['cand']}: answers ${ans:.2f}, judge ${judge:.2f}", ans + judge)
            add(f"diagnose of c{ck['cand']}'s reruns", diag)
    for n, usd in sorted(routes.items()):
        add(f"the golden agent's routes on c{n}", usd)
    if not st.get("checks"):
        add("the judge check", float(st.get("extra_usd") or 0) - sum(
            float((c.get("routes") or {}).get("cost_usd") or 0) for c in cands.values()))
    p = st.get("pending") or {}
    ans, judge, diag = cost([r["label"] for r in [*(p.get("a") or []), *(p.get("b") or [])]])
    add(f"check {p.get('n')}, half measured: answers ${ans:.2f}, judge ${judge:.2f}", ans + judge)
    # Every other run folder of this workflow: the runs that are not copies first, so a copy is charged
    # only what was paid to make it. A copy that cost nothing adds no line.
    ans, judge, diag = cost(sorted(mine, key=lambda lab: (bool(COPY_OF.match(lab)), lab)))
    add(f"other runs of this workflow (judged or answered again, or abandoned; a copy counts only what was "
        f"paid to make it): answers ${ans:.2f}, judge ${judge:.2f}", ans + judge)
    add("the flip classifier of those runs", flips[0])
    add("diagnose of those runs", diag)
    # A run that ended unfinished was moved out of runs/ and run again (set_aside_unfinished). What its answers
    # and verdicts cost was paid all the same (paid run 10: an aborted run's $0.81 left the spend).
    aside = workdir(a) / "set-aside"
    if aside.is_dir() and st.get("workflow"):
        gone = [d for d in sorted(aside.iterdir())
                if d.is_dir() and (RUN_LABEL.match(d.name) or {"wf": ""})["wf"] == st["workflow"]]
        paid = [run_costs(d, guessed=guessed) for d in gone]
        add(f"runs set aside unfinished and run again ({len(gone)}): answers ${sum(x for x, _, _ in paid):.2f}, "
            f"judge ${sum(j for _, j, _ in paid):.2f}", sum(x + j for x, j, _ in paid))
    add("the agent calls of eval.py optimize", float(st.get("agent_usd") or 0))
    add("the search probe", float(st.get("probe_usd") or 0))
    add("the golden agent's routes, for no one candidate", float(st.get("routes_usd") or 0))
    add("deriving the sampled questions' goldens", float(st.get("derived_usd") or 0))
    return out


def spend_words(a, st: State) -> str:
    """'$23.65 so far: the model reading $0.48; check 1 (the base): ... $6.64; ...' (spend_by_step)."""
    guessed: list[float] = []
    steps = spend_by_step(a, st, guessed)
    if not steps:
        return ""
    estimated = float(st.get("estimated_usd") or 0) + sum(guessed)
    return (f"${sum(u for _, u in steps):.2f} so far, by step, from what the scripts stored: "
            + "; ".join(f"{label} ${usd:.2f}" for label, usd in steps)
            + (f". ${estimated:.2f} of it is an estimate, for agent calls that reported no cost and "
               f"may have been billed" if round(estimated, 2) else ""))


def spent_usd(a, st: State) -> float:
    """What this workflow run has spent: the sum of spend_by_step, which names each part."""
    return round(sum(usd for _, usd in spend_by_step(a, st)), 2)


def budget_line(a, st: State) -> str:
    b = st.get("budget_usd")
    if not b:
        return ""
    sp = spent_usd(a, st)
    return f"${sp:.2f} spent of ${float(b):.2f}, ${max(float(b) - sp, 0):.2f} left"


def spend(a, st: State, what: str, usd, cid: str = "", estimated=0.0) -> None:
    """Charge the run for something it paid for that no run folder holds (SPEND_KINDS): added to the
    state's total (spend_key: `routes_usd` for the golden agent's routes on no candidate, `agent_usd` for an agent call of eval.py optimize, `probe_usd` for the search
    probe, else `extra_usd`), which
    spend_by_step reads, and written as a `spend` row, which is all a resume has of it. `estimated` is how
    much of `usd` is an estimate. A `usd` of None means nobody knows what the call cost, which is not
    nothing: it is counted at agent_harness.CUT_OFF_USD, all of it an estimate."""
    if usd is None:
        import agent_harness
        usd = estimated = agent_harness.CUT_OFF_USD
        print(f"# {what.replace('_', ' ')}: no cost was reported, and it may have been billed, so ${usd:.2f} is "
              f"counted for it, as an estimate.", file=sys.stderr)
    usd, estimated = float(usd), float(estimated or 0)
    if usd <= 0:
        return
    key = spend_key(what, cid)
    st[key] = round(float(st.get(key) or 0) + usd, 4)
    if estimated:
        st["estimated_usd"] = round(float(st.get("estimated_usd") or 0) + estimated, 4)
    if st.get("workflow"):
        n = int(st.get("spend_n") or 0) + 1
        st["spend_n"] = n
        write(a.out, "spend", f"{st.wf}_sp{n}{resumed_tag(st)}", [{
            **base_row(st), "n": n, "what": what, "candidate_id": cid or None, "usd": round(usd, 4),
            "estimated_usd": round(estimated, 4), "at": now()}])
    st.save()


def restore_spend(st: State, rows: list[dict], candidates: list[dict]) -> None:
    """Add up again, on resume, what the run paid for that no run folder holds (its `spend` rows), and
    give each candidate back the routes the golden agent wrote for it and what they cost."""
    by_id = {c["id"]: c for c in st.cands().values()}
    routes: dict[str, float] = {}
    for r in rows:
        try:
            usd = float(r.get("usd") or 0)
        except ValueError:
            continue
        key = spend_key(r.get("what") or "", r.get("candidate_id"))
        st[key] = round(float(st.get(key) or 0) + usd, 4)
        if float(r.get("estimated_usd") or 0):
            st["estimated_usd"] = round(float(st.get("estimated_usd") or 0) + float(r["estimated_usd"]), 4)
        st["spend_n"] = max(int(st.get("spend_n") or 0), int(r.get("n") or 0))
        if r.get("what") == "golden_routes" and r.get("candidate_id"):
            routes[r["candidate_id"]] = routes.get(r["candidate_id"], 0.0) + usd
    for r in candidates:
        c = by_id.get(r.get("candidate_id") or "")
        written = [q for q in str(r.get("routes_written") or "").split(",") if q]
        if c is not None and (written or routes.get(c["id"])):
            c["routes"] = {"asked": written, "written": dict.fromkeys(written, True), "not_written": [],
                           "cost_usd": round(routes.get(c["id"], 0.0), 4)}


def budget_refusal(a, st: State, need: float, what: str) -> None:
    """Refuse a step whose estimate would pass the run's budget. The
    conductor ends the run as stopped, budget_reached."""
    b = st.get("budget_usd")
    if not b:
        return
    left = float(b) - spent_usd(a, st)
    if need > left:
        raise Refused(f"{what} would cost about ${need:.2f}, and the run's budget has ${max(left, 0):.2f} left "
                      f"(${float(b):.2f} in all).", "R end --status stopped --reason budget_reached",
                      reason="budget_reached")


def with_cap(a, words: list[str], questions: int) -> list[str]:
    """The run's command with its cost cap, unless the caller set one."""
    if "--max-cost-usd" in words:
        return words
    return [*words, "--max-cost-usd", f"{run_cap(a, questions):g}"]


def recover_affordable(a, st: State, answers: int) -> bool:
    """Whether the run's budget has room to answer this many voided answers again."""
    b = st.get("budget_usd")
    return not b or answers * answer_cost(a) <= float(b) - spent_usd(a, st)


def auto_recover(a, st: State, labels: list[str]) -> None:
    """Answer each voided answer of these runs once more, in place, before
    anyone checks them (`R check --recover`'s answering, run by R measure
    itself). A run with no voided answer is left alone; one with more than
    half voided is left for R check, which says the harness is broken, and
    so is one the run's budget cannot pay to answer again."""
    for label in labels:
        run = run_dir(a, label)
        if not (run / "run.json").is_file():
            continue
        voided, recovered = voided_attempts(run)
        todo = sorted(q for q in voided if q not in recovered)
        if not todo or 2 * len(voided) > max(len(answered_in(run)), 1):
            continue
        if not recover_affordable(a, st, len(todo)):
            print(f"# {label}: {len(todo)} voided answer(s) not answered again: it would cost about "
                  f"${len(todo) * answer_cost(a):.2f}, more than the run's budget has left ({budget_line(a, st)}). "
                  f"R check says they are voided.", file=sys.stderr)
            continue
        meta = json.loads((run / "run.json").read_text())
        print(f"# {label}: answering {len(todo)} voided answer(s) once more before the check: "
              + ", ".join(f"{q} ({voided[q]})" for q in todo), file=sys.stderr)
        call([*eval_run(a, label), "--rebuild", "--recover",
              "--skip-golden-check", "--no-coverage", "--parallel", "5",
              "--max-turns", str(meta.get("maxTurns") or 30)], a.env_file)
        # As R check --recover: answers given on another model make the run mixed.
        after = json.loads((run / "run.json").read_text())
        if (after.get("packageSha") or meta.get("packageSha")) != meta.get("packageSha"):
            raise Refused(f"{label} was measured on one model and its voided answers were answered on another "
                          f"(packageSha {meta.get('packageSha')} then {after.get('packageSha')}).",
                          "R check --abandon, serve the model to measure, and measure again")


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
    if p:
        unpicked_gate(a, st, [r["label"] for r in [*p["a"], *p["b"]]])
    early = not p and role == "candidate" and not a.confirm
    if early:
        # Before the candidate's check opens: the golden's routes on its edit (GO7), then the search
        # check of an edit that changed the model's fields (propose_rules.search_reach). A stop here
        # leaves no half-measured check behind and has paid for no answer.
        routes_before_answers(a, st, cand)
        search_before_answers(a, st, cand)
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
                      "R begin --resume <W> --rows <dir> with its answer rows, or R check --abandon")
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
    size = len(p["members"]) if p.get("selection") == "focus" and p.get("members") else (
        len((json.loads(a.set_dir.joinpath("slices.json").read_text()).get(a.slice) or {}).get("qids") or [])
        if a.slice and (a.set_dir / "slices.json").is_file() else count_lines(a.set_dir / "cases.jsonl"))
    budget_refusal(a, st, size * answer_cost(a), f"run {side} of check {p['n']}")
    if role == "candidate" and not early and not (run / "run.json").is_file():
        # Run b, or a run after the check opened: the golden's routes on the edit as served now, written
        # again where it changed the model's fields (GO7), before its answers are paid for and scored;
        # and the search check of an edit served since the check opened.
        routes_before_answers(a, st, cand)
        search_before_answers(a, st, cand)
    words = with_cap(a, [*eval_run(a, label), "--skip-golden-check",
                         "--no-coverage", "--parallel", "5", "--recover",
                         *(["--slice", a.slice] if a.slice else []),
                         *(["--only", ",".join(p["members"])] if p.get("selection") == "focus" else []), *extra],
                     size)
    rc = 0
    set_aside_bound(a, label, "R measure again")
    moved_run_guard(a, st, run, label, "R measure again")
    set_aside_unfinished(a, run, size)
    if not (run / "run.json").is_file():
        task = st.task()
        seq = st.next_seq()
        st.save()
        words_ = measure_label(role, cand, p["n"], side, a.slice, confirm=bool(p.get("confirm")),
                               selection=p.get("selection") or "all")
        write_step(a, st, seq, "started", task, command=True, run_id=label, label=words_)
        rc = answer_run(a, st, words, run, seq, task, label, words_, "R measure again")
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
        paid = stopped_after_paying(a, run, size)
        print(f"# {label} is {s['status']!r}, not complete: it does not count toward the check. "
              + (f"{paid[0]} Do not run R measure yet. Fix: {paid[1]}." if paid else
                 "R measure runs it again, or R check --abandon drops the check."), file=sys.stderr)
        return rc or 1
    p[side].append(s)
    said = record_search_line(a, label)
    if said:
        print(f"# {said}.", file=sys.stderr)
    ordered = search_ordered_words(label, run_totals(a, st, label))
    if ordered:
        print(f"# {ordered}", file=sys.stderr)
    off = unpicked_of_run(a, st, label)
    if off:
        print(f"# {unpicked_words(label, off, UNPICKED_REPAIR['answer'])}"
              + (" It holds too many of them to be compared at all: R measure refuses the next run of this check "
                 "(R check --abandon, then measure again)." if off["too_many"] else ""), file=sys.stderr)
    if a.quick:
        finish_check(a, st, p, "unverified", ["quick"], {})
    elif side == "b" and side_complete(p["b"], slices):
        # Voided answers are answered again here, so R check finds none it
        # could have recovered (R check --recover, run by R measure itself).
        labels = [r["label"] for r in p["a"] + p["b"]]
        if any(voided_attempts(run_dir(a, lab))[0] for lab in labels):
            st.save()
            auto_recover(a, st, labels)
            for s_ in ("a", "b"):
                p[s_] = [rerecord(a, st, r["label"], p["role"], p.get("cand"), p.get("cid") or "", p["n"], s_,
                                  None, p.get("selection") or "all", p.get("params")) for r in p[s_]]
        print(f"# check {p['n']}: run a and run b measured. Next: R check", file=sys.stderr)
    else:
        print(f"# check {p['n']}: run {side} measured" + ("" if side_complete(p[side], slices)
              else " (part)") + ". Next: R measure", file=sys.stderr)
    st.save()
    return 0


# ---------------------------------------------------------------- the search check

def search_runs(st: State) -> list[str]:
    """The runs whose searches the search check sends: the base's runs, then
    the base check's, run a first (chain.searched_workload takes each
    question's from the first that searched for it)."""
    ck = st["checks"][str(st["baseline_check"])]
    origin = st.get("origin") or {}
    return list(dict.fromkeys([*(st.get("base_labels") or []), *ck["a"], *ck["b"],
                               *origin.get("a", []), *origin.get("b", [])]))


def search_account(a, st: State, new: tuple | None = None, closed: bool = False) -> dict | None:
    """Where this run's search loop stands (boxes/search_loop.account), from
    the decisions R measure --search made on its base, and `new` (a
    Decision, its Comparison and the candidate's Scorecard) not stored yet;
    None with no base. With `closed`, the loop an answer check has since
    covered is read where it stood then (`search_closed`), for the run's
    headline: its base and its newest kept check are still what search found
    at the start of the run and at its end. An edit its answer check dropped
    is not in the model, so its check is left out of that reading."""
    sr = st.get("search") or (st.get("search_closed") if closed else None) or {}
    if not sr.get("base"):
        return None
    from boxes import search_loop, store as box_store
    store = box_store.Store(a.out, st["target"], workflow_run_id=st.wf)
    steps = [(store.decision(d), store.comparison(c)) for d, c in sr.get("decisions") or []]
    if not st.get("search"):
        gone = {c["id"] for c in st.cands().values() if c.get("last") == "dropped"}
        steps = [(d, c) for d, c in steps if not (d.result == "kept" and d.candidate_id in gone)]
    made = {new[2].id: new[2]} if new else {}
    steps += [new[:2]] if new else []
    cards = {c.candidate_scorecard_id: made.get(c.candidate_scorecard_id) or store.scorecard(c.candidate_scorecard_id)
             for d, c in steps if d.result == "kept"}
    base = store.scorecard(sr["base"])
    return search_loop.account(base, steps, cards, search_loop.working(store.workload(base.workload_id)))


def actionable_search_findings(a, st: State, acc: dict) -> list:
    """The findings of the search loop's current Scorecard, the latest search check of the model in use,
    that a search edit can act on (diagnose_rules.search_fixable) and that name a working question, for
    R show's list of findings. A finding is closed only when that check no longer raises it for any
    question (paid run 7, item 4). The first is the next to aim an edit at: one a description can move
    before one it cannot (diagnose_rules.search_edit_order), else as Diagnose listed them, largest
    first. What holds the search phase open is not this list: it is the questions (questions_not_found_first)."""
    from boxes import diagnose_rules, store as box_store
    store = box_store.Store(a.out, st["target"], workflow_run_id=st.wf)
    splits = case_splits(a.set_dir)
    out = []
    for f in store.findings(acc["current_scorecard_id"]):
        work = {i["qid"] for i in f.items if splits.get(i["qid"], "") in WORKING_SPLITS}
        if not diagnose_rules.search_fixable(f.cause, f.owner) and work:
            out.append(f)
    facts = need_facts(a, store, acc["current_scorecard_id"])
    return sorted(out, key=lambda f: diagnose_rules.search_edit_order(f.cause, *facts(f.need)))


def close_search_loop(st: State) -> None:
    """An answer check covered the edits kept at search: the search loop is over. Where it stood is kept
    (`search_closed`), so the run's headline can still say what the first search found at the start of
    the run and at its end."""
    if st.get("search"):
        st["search_closed"] = st["search"]
    st["search"] = None


def search_ended(a, st: State) -> str:
    """The written reason the search phase was ended with, "" while it was not: the `--why` a candidate
    or the answer check of the kept edits went past the search gate with, stored on that candidate's row."""
    ended = "; ".join(r.get("why") or "" for r in stored_rows(a, "candidate") if r.get("workflow_run_id") == st.wf
                      and {"search_first", "search_open"} & set(str(r.get("gates") or "").split(",")))
    if not ended and (st.get("confirm") or (st.get("pending") or {}).get("confirm")):
        ended = "the answer check of the kept edits started"
    return ended


def aimed_at(st: State) -> dict[str, list[str]]:
    """qid -> the quality changes of this run that aim at it and are not decided yet, oldest first. A
    change that was decided is not one, whatever was decided: a kept change that gave another question a
    better search outcome did not settle this one, so a question still not found after it is open again
    (loop_rules.NOT_FOUND_FIRST_STATES)."""
    out: dict[str, list[str]] = {}
    for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])):
        if c.get("kind") == "quality" and (c.get("last") or "open") == "open":
            for q in c.get("targets") or []:
                out.setdefault(q, []).append(c["id"])
    return out


def questions_not_found_first(a, st: State, acc: dict, ended: str = "") -> list[dict]:
    """The search phase's work (loop_rules.not_found_first): every working question that has a route and
    whose worst search outcome over its stored tries is not found by the first search, on the search
    loop's current Scorecard, the newest search check of the model as it stands. Each entry: `qid`, its
    `outcome`, the `causes` Diagnose named for the fields its first search lacked (each with its
    finding, field, owner, the evidence in one line, and why no search change acts on it, "" when one
    can), and where it stands (`state`, `why`: loop_rules.not_found_first_state). `ended` is the written
    reason the search phase was ended with."""
    from boxes import diagnose_rules, loop_rules, store as box_store
    store = box_store.Store(a.out, st["target"], workflow_run_id=st.wf)
    sc = store.scorecard(acc["current_scorecard_id"])
    working = {q for q, sp in case_splits(a.set_dir).items() if sp in WORKING_SPLITS}
    causes: dict[str, list[dict]] = {}
    for f in store.findings(sc.id):
        cannot = diagnose_rules.search_fixable(f.cause, f.owner)
        for i in f.items:
            causes.setdefault(i["qid"], []).append({"finding": f.id, "need": f.need, "cause": f.cause,
                                                    "owner": f.owner, "said": i.get("said") or "", "cannot": cannot})
    aimed = aimed_at(st)
    out = []
    for v in loop_rules.not_found_first(sc.items, working):
        mine = causes.get(v["qid"], [])
        state, why = loop_rules.not_found_first_state(aimed_by=aimed.get(v["qid"], []),
                                                      cannot=[c["cannot"] for c in mine], reason=ended)
        out.append({"qid": v["qid"], "outcome": v["status"], "causes": mine, "state": state, "why": why})
    return out


def not_found_first_lines(a, st: State, acc: dict, listed: list[dict], phase: dict | None = None) -> list[str]:
    """R show's list of the questions the first search did not find: the count by state, then each
    question with its search outcome, each cause with its evidence, its state, and what moves it. When
    the search phase is stalled it says so, with what is left by cause."""
    from boxes import diagnose_rules, loop_rules, store as box_store
    if not listed:
        return [f"the questions the first search did not find, on {acc['current_scorecard_id']}: none. The first "
                f"search finds every working question that has a route"]
    facts = need_facts(a, box_store.Store(a.out, st["target"], workflow_run_id=st.wf), acc["current_scorecard_id"])
    n = {k: sum(1 for x in listed if x["state"] == k) for k in loop_rules.NOT_FOUND_FIRST_STATES}
    out = [f"the questions the first search did not find, on {acc['current_scorecard_id']} ({len(listed)}: "
           f"{n['open']} open, {n['aimed']} aimed at by a change not decided yet, {n['left']} left). The search "
           f"phase goes on "
           f"while one is not left:"]
    for x in listed:
        label = score_rules.SEARCH_OUTCOME_WORDS[x["outcome"]]["label"]
        state = x["state"] + (f" ({x['why']})" if x["why"] else "")
        out.append(f"  {x['qid']}: {label}; {state}")
        for c in x["causes"]:
            words = (diagnose_rules.SEARCH_CAUSES.get(c["cause"]) or {}).get("words") or ""
            field = c["need"].split(":", 1)[-1].replace(":", ".")
            out.append(f"    {field}: {c['cause']}" + (f" ({words})" if words else "")
                       + (f": {c['said']}" if c["said"] else "")
                       + (f". No search change acts on it: {c['cannot']}" if c["cannot"] and x["state"] != "left" else
                          "" if c["cannot"] else
                          f". What moves it: {diagnose_rules.search_edit_words(c['cause'], *facts(c['need']))}"))
        if not x["causes"]:
            out.append("    no cause is named for it: the check holds no finding for this question")
    why = (phase or {}).get("why") or ""
    if (phase or {}).get("phase") != "search" and why.startswith("stalled"):
        by: dict[str, list[str]] = {}
        for x in listed:
            for cause in dict.fromkeys(c["cause"] for c in x["causes"]) or ["no cause named"]:
                by.setdefault(cause, []).append(x["qid"])
        out.append(f"  the search phase is {why}. What is left, by cause: "
                   + "; ".join(f"{k} {len(v)} ({', '.join(v)})" for k, v in by.items()))
    return out


# A field's declaration in a Malloy file: its name, then `is`. A comment is not read.
MALLOY_COMMENT = re.compile(r"(//|--).*")


def declared_in_model(repo: pathlib.Path | None, name: str) -> bool | None:
    """Whether a file of the model declares a field of this name (`<name> is ...` in some .malloy file
    under `repo`); None with no model files to read. It reads text, not the compiled model: a name
    declared on any source, or given to a column of a view, counts as declared, so "no" is certain
    and "yes" says only that some file declares the name."""
    if repo is None:
        return None
    files = [f for f in sorted(pathlib.Path(repo).rglob("*.malloy")) if "node_modules" not in f.parts]
    if not files:
        return None
    pattern = re.compile(rf"(?<![\w.`]){re.escape(name)}`?\s+is\b")
    for f in files:
        try:
            if pattern.search(MALLOY_COMMENT.sub("", f.read_text())):
                return True
        except (OSError, UnicodeDecodeError):
            continue
    return False


def need_facts(a, store, scorecard_id: str):
    """need -> (described, declared, joined) for a search finding's needed field, as
    diagnose_rules.search_edit_words reads them. `described`: the field carries its own #(doc), from the
    fields Pin stored for the Scorecard's Subject (None when it stored none, or the field is not among
    them). `declared`: for a dimension with no #(doc), whether the model's files declare it
    (declared_in_model; None with no model repository). A measure or a view is always declared. A need
    that names several fields is described when one is. `joined`: the need is a field reached through a
    join (its name is a dotted path)."""
    from boxes import diagnose_search
    try:
        fields = store.subject_fields(store.scorecard(scorecard_id).subject_id)
    except (SystemExit, KeyError, ValueError, OSError):
        fields = None
    repo = model_repo(a)

    def facts(need: str) -> tuple[bool | None, bool | None, bool]:
        ids = [x.strip() for part in diagnose_search.members(need) for x in part.split(",") if ":" in x]
        joined = any("." in x.rsplit(":", 1)[-1] for x in ids)
        found = [f for f in (diagnose_search.field_of(x, fields or []) for x in ids) if f]
        if not found:
            return None, None, joined
        if any(f["described"] for f in found):
            return True, True, joined
        if any(f["kind"] != "dimension" for f in found):
            return False, True, joined
        known = [declared_in_model(repo, str(f["name"]).rsplit(".", 1)[-1]) for f in found]
        return False, (None if None in known else any(known)), joined
    return facts


def closed_search_findings(a, st: State, acc: dict) -> list[str]:
    """A line for each finding an edit kept at search closed: the search check before that edit raised
    it for a working question, and the check with the edit raises it for none. What closed it is the
    edit named; nothing else closes a finding."""
    from boxes import store as box_store
    store = box_store.Store(a.out, st["target"], workflow_run_id=st.wf)
    splits = case_splits(a.set_dir)

    def raised(scorecard_id: str) -> dict[tuple, list[str]]:
        return {(f.cause, f.need): work for f in store.findings(scorecard_id)
                for work in [sorted({i["qid"] for i in f.items if splits.get(i["qid"], "") in WORKING_SPLITS})] if work}
    out, before = [], raised(acc["base_scorecard_id"])
    for s in acc["steps"]:
        if s["result"] != "kept":
            continue
        after = raised(s["candidate_scorecard_id"])
        out += [f"  closed by {s['candidate_id']}, kept at search: {cause}: {need}: {', '.join(qs)}: the search check "
                f"with that edit raises it for no question" for (cause, need), qs in before.items()
                if (cause, need) not in after]
        before = after
    return out


def objective_words(st: State) -> str:
    """'objective: first_search (right answers, and ...)', for R show and R end."""
    name = objective_of(st)
    return f"objective: {name} ({loop_rules.RUN_OBJECTIVES[name]})"


def first_search_left(a, st: State) -> str:
    """For a run whose objective is `first_search`, once right answers end it: '; the first search still does
    not find: q1 (server_cut, owner retrieval), ...', each working question on the newest search check with
    its cause and owner. A held-out question is counted, never named. "" for another objective."""
    if objective_of(st) != "first_search":
        return ""
    from boxes import store as box_store
    acc = search_account(a, st, closed=True)
    if not acc:
        return "; the run has no search check, so nothing says what the first search finds"
    named = [f"{x['qid']} (" + (", ".join(dict.fromkeys(f"{c['cause']}, owner {c['owner']}" for c in x["causes"]))
                                or "no cause named") + ")" for x in questions_not_found_first(a, st, acc)]
    sc = box_store.Store(a.out, st["target"], workflow_run_id=st.wf).scorecard(acc["current_scorecard_id"])
    held = len(loop_rules.not_found_first(sc.items, {q for q, s in case_splits(a.set_dir).items()
                                                     if s not in WORKING_SPLITS}))
    return ("; the first search still does not find: " + ", ".join(named) if named else
            "; the first search finds every working question that has a route") + (
        f"; and it does not find {held} held-out question(s)" if held else "")


def loop_phase(a, st: State) -> dict:
    """The phase of an improve-quality run with a search check
    (loop_rules.search_phase), from the record: the search loop's stored
    decisions, the questions the first search did not find on its newest
    check (`not_found`, each with its causes and state; `open` are those in
    the state open), the answer check that covered its kept edits, an
    edit reopened to be confirmed again, and a candidate that went past the
    search_first gate. Never stored: R begin --resume rebuilds what it reads.
    phase "" when the run has no search check. `waiting` are the edits kept
    at search that no answer check covered yet; `reconfirm` the edits
    reopened after a check dropped them with others."""
    from boxes import loop_rules
    sr = st.get("search") or {}
    # No search check yet, or one to be measured again (a run taken over: take_over).
    if not sr.get("base") and (not st.get("search_n") or st.get("search_again")):
        return {"phase": "", "why": "", "open": [], "not_found": [], "waiting": [], "reconfirm": [], "account": None}
    acc = search_account(a, st) if sr.get("base") else None
    due = set(confirm_due(st))
    waiting = [c["id"] for _, c in kept_quality(st) if c["id"] in due and c.get("selection") == "search"]
    reconfirm = [c["id"] for _, c in kept_quality(st) if c["id"] in due and c.get("reconfirm")]
    ended = search_ended(a, st)
    listed = questions_not_found_first(a, st, acc, ended) if acc else []
    phase, why = loop_rules.search_phase(open_loop=bool(acc), next_step=(acc or {}).get("next", ""),
                                         next_why=(acc or {}).get("why", ""), not_found=len(listed),
                                         not_left=sum(1 for x in listed if x["state"] != "left"),
                                         ended=ended, reconfirm=len(reconfirm))
    # The answer phase diagnoses the base's newest valid check once, until an edit is kept.
    undiagnosed = undiagnosed_check(a, st) if phase == "answer" else None
    return {"phase": phase, "why": why, "open": [x for x in listed if x["state"] == "open"], "not_found": listed,
            "waiting": waiting, "reconfirm": reconfirm, "account": acc,
            "diagnose": undiagnosed, "diagnose_words": diagnose_words(a, st, undiagnosed) if undiagnosed else ""}


def undiagnosed_check(a, st: State) -> int | None:
    """The newest valid check of the base model when no run of it was
    diagnosed yet, else None: diagnosed once, it stays good until an edit is
    kept (improve-quality.md, step 2.1)."""
    if not st.get("baseline_check"):
        return None
    n, runs = base_check(st)
    return n if base_findings(a, runs) is None and diagnose_plan(a, st, n)["argv"] else None


def stacked_words(ids: list[str]) -> str:
    """How an answer-phase candidate stands on the edits kept at search, in words."""
    return f", stacked on the edits kept at search ({', '.join(ids)}), whose answer check it is too" if ids else ""


def open_step(a, st: State, phase: str) -> list[str]:
    """The next command of a half-measured check or an open candidate; empty
    with neither."""
    p = st.get("pending")
    if p:
        missing = [s for s in ("a", "b") if not p.get(s)]
        return [f"check {p['n']}: " + (f"run {missing[0]} (R measure)" if missing else "R check")]
    oc = st.open_candidate()
    if not oc:
        return []
    n, c = oc
    nxt = next_rerun(c)
    if nxt:
        return [f"{c['id']}: rerun {nxt[1]} of {rerun_count(c['plan'], nxt[0])} on the "
                f"{'candidate' if nxt[0] == 'candidate' else 'base'}, "
                f"round {c['plan']['round']} (R decide runs them itself when it can serve each model)"]
    if phase == "search" and not c.get("skip_search") and not c.get("search"):
        return [f"{c['id']}: its search check, no answer run paid for (R measure --search)"]
    if not c.get("check"):
        return [f"{c['id']}: its check (R measure, R measure, R check)"]
    return [f"{c['id']}: R decide"]


# What comes after R end, and the commands that do each: R show stops naming one once it ran.
AFTER_END_VERBS = {"push": "pushed", "flush": "pushed", "publish-recording": "published"}


def done_after_end(a, what: str) -> None:
    """Note that a step after R end ran (AFTER_END_VERBS), so R show stops saying it waits. Only once the
    step is ended: a push in the middle of a run leaves later rows to push."""
    st = State.load(a.out)
    if st.get("workflow") and not st.get("step"):
        st["after_end"] = sorted({*(st.get("after_end") or []), what})
        st.save()


def after_end_words(a, st: State) -> str:
    """What comes after R end, each command as it works typed and only while it has not run since: R
    push, then the history app, then the reply."""
    done = set(st.get("after_end") or [])
    left = [*([] if "pushed" in done else ["R push (R flush where your host loads once a turn)"]),
            *([] if "published" in done else [publish_words(a)])]
    return ", then ".join([*left, "your reply"]) if left else (
        "its rows are pushed and the history app is built: your reply")


def publish_words(a) -> str:
    """The R publish-recording command that builds into the right package:
    no flag when the rows sit inside a history package, else --package."""
    return "R publish-recording" if held_package(a) else ("R publish-recording --package <an editable copy of the "
                                                         "history package>")


def held_package(a) -> pathlib.Path | None:
    """The history package that holds the set's local rows ([storage] dir
    inside it), which R publish-recording builds into with no flag."""
    try:
        store = storage(a)
    except Refused:
        return None
    held = pathlib.Path(store["dir"]).parent if store.get("kind") == "local" and store.get("dir") else None
    return held if held and (held / "publisher.json").is_file() else None


def nothing_to_repair(st: State, qid: str) -> str:
    """What the repair agent said when it found nothing to repair in a question's golden (R repair --clear
    on a question no judge doubted); "" when no repair of this run said so."""
    last = next((r for r in reversed(st.get("repairs") or []) if r.get("qid") == qid), None)
    return str(last.get("reason") or "nothing to repair") if last and last.get("changed") == "nothing" else ""


def settled_repairs(st: State) -> set[str]:
    """The questions a repair of this run settled: repaired, held for a
    person, or the doubt cleared."""
    return ({*(st.get("repaired") or []), *(st.get("held") or [])}
            | {r.get("qid") for r in st.get("repairs") or [] if r.get("qid")})


def doubted_unsettled(a, st: State) -> tuple[list[str], int]:
    """(working questions, held-out count) whose golden the judge doubted in
    the baseline check, counted as R check counts them (split_doubts: a doubt
    is not counted where a run of the check matched that golden), and that
    no repair of this run settled yet."""
    from boxes import score_rules
    o = st.get("origin") or {}
    labels = rejudged(st, list(o.get("a") or []) + list(o.get("b") or []))
    if not labels:
        return [], 0
    try:
        doubted = doubted_in(a, labels, st.get("rows_dir"))
        runs = [side_verdicts(a, [lab], st.get("rows_dir")) for lab in labels]
    except (Refused, SystemExit):
        return [], 0
    matched = {q for r in runs for q, v in r.items() if score_rules.outcome(v) == "pass"}
    left = sorted(doubted - matched - settled_repairs(st))
    splits = case_splits(a.set_dir)
    work = [q for q in left if splits.get(q, "") in WORKING_SPLITS]
    return work, len(left) - len(work)


REPAIR_CHANGED = {"key": "its golden changed", "rubric": "its rubric changed", "question": "the question was reworded"}
REVIEW_WAITS = "waiting for a person's review (R review --accept or --reject, in a review-set run)"


def repair_words(st: State, qid: str) -> str:
    """What this run's repair of one held golden decided, and what waits
    now: a person's review when the golden changed, a person's decision
    when it was held, nothing when the doubt was cleared, or the repair
    agent while nothing is stored."""
    last = next((r for r in reversed(st.get("repairs") or []) if r.get("qid") == qid), None)
    if qid in (st.get("held") or []):
        return "held for a person, not scored until a person decides it (the run ends incomplete)"
    if last and last.get("changed") == "cleared":
        return "the doubt was cleared: the golden stands, and nothing waits"
    if last and last.get("changed") == "nothing":
        return "the repair agent found nothing to repair: the golden stands, and nothing waits"
    if last and last.get("changed") in REPAIR_CHANGED:
        return f"repaired ({REPAIR_CHANGED[last['changed']]}): {REVIEW_WAITS}"
    if qid in (st.get("repaired") or []):
        return f"repaired: {REVIEW_WAITS}"
    return "waiting for the repair agent"


def held_unsettled(a, st: State) -> dict[str, str]:
    """qid -> the candidate whose last decision held its golden for repair,
    for each one no repair of this run settled yet."""
    out: dict[str, str] = {}
    done = settled_repairs(st)
    for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])):
        if c.get("kind") != "quality" or c.get("last") == "open" or not c.get("rounds") and not c.get("check"):
            continue
        r = read_result(a.out / "accept" / f"{c['id']}_{int(c.get('rounds') or 0)}.json")
        for q in held_goldens(r):
            if q not in done:
                out.setdefault(q, c["id"])
    return out


def repair_dir(a, qid: str) -> pathlib.Path:
    """Where the repair agent for one question writes its files (the new
    golden, the derivation record): inside R's out folder, one per question."""
    return a.out / "repair" / slug(qid)


def repair_request(a, qids: list[str]) -> str:
    """What the conductor hands the repair agent for each question: its id
    and the folder for its files (reference/repair-agent.md)."""
    return "; ".join(f"{q}, files in {repair_dir(a, q)}" for q in qids)


def judging_unsettled(a, st: State) -> list[str]:
    """The working questions unstable on the current model's newest check whose judging is the flaky
    half (UNSTABLE-JUDGE: the tries gave the same answer and were not judged alike), that no repair of
    this run settled yet. Their fix is a rubric repair, never a model edit (diagnose_rules.UNSTABLE_FIX)."""
    try:
        rows = [unstable_row(f) for f in unstable_findings(a, st, current_check(st)[1])]
    except (Refused, SystemExit, KeyError, OSError, ValueError):
        return []
    return sorted(u["qid"] for u in rows if u["half"] == "judge" and u["qid"] not in settled_repairs(st))


def repair_steps(a, st: State) -> list[str]:
    """The repair agent for each golden the judge doubted in the baseline
    check, a decision held for repair, or a question whose judging is the
    flaky half, that no repair settled yet. Started, it runs while the
    conductor carries on with the next step."""
    out = []
    work, held_out = doubted_unsettled(a, st)
    if work or held_out:
        out.append(f"the repair agent for each golden the judge doubted in the baseline check, not settled yet ("
                   + ", ".join(work + ([f"{held_out} held out, named by R check"] if held_out else []))
                   + f"): start it if it is not running (reference/repair-agent.md), handing it "
                   + (repair_request(a, work) if work else "each question's id and its folder under "
                      f"{a.out / 'repair'}") + ", then carry on")
    held = held_unsettled(a, st)
    for c in dict.fromkeys(held.values()):
        qs = [q for q, x in held.items() if x == c]
        out.append(f"the repair agent for each golden {c}'s decision held for repair ({', '.join(qs)}): start it if "
                   f"R decide did not (reference/repair-agent.md), handing it {repair_request(a, qs)}, then carry on")
    seen = {*work, *held}
    flaky = [q for q in judging_unsettled(a, st) if q not in seen] if st.get("baseline_check") else []
    if flaky:
        out.append(f"the repair agent for each question whose judging is the flaky half ({', '.join(flaky)}: its "
                   f"tries gave the same answer and were not judged alike): start it (reference/repair-agent.md), "
                   f"handing it {repair_request(a, flaky)}. It repairs the rubric, never the model, and a person "
                   f"signs the repair off, so the question is then set aside for the rest of the run. Then carry "
                   f"on; where no repair is wanted in this run, report the question with its finding")
    return out


def baseline_steps(a, st: State) -> list[str]:
    """Before the base has a VALID check: the baseline check, or what to do
    after an INVALID one (improve-quality.md, step 1)."""
    tried = [(int(n), ck) for n, ck in (st.get("checks") or {}).items() if ck.get("role") == "baseline"]
    if not tried:
        check = "the baseline check of the published model: R measure, R measure, R check (no --select)"
        # The model is read before any paid step (DI2): one agent call, noted beside the record's rows.
        import read_model
        if not read_model.read_in(a.out, st.get("workflow")):
            return [f"read the model before any answer run (one agent call): R exec -- SCRIPT read_model.py ask "
                    f"--set {a.set_dir} --record {a.out}", f"then {check}"]
        return [check]
    n, ck = max(tried, key=lambda x: x[0])
    failed = ck.get("failed") or []
    why = ", ".join(TEST_LABEL.get(f, f) for f in failed) or "INVALID"
    if failed and set(failed) <= set(RECOVERABLE_TESTS) and "voided" in failed:
        return [f"check {n} is INVALID ({why}): R check --recover answers the voided answers again and checks again"]
    return [f"check {n} is INVALID ({why}): find and clear the cause (concepts.md, \"When something is stuck\"), then "
            f"R measure, R measure, R check again; after a second INVALID with no cause you know, R end --status "
            f"stopped --reason check_invalid"]


def end_steps(a, st: State, why: str) -> list[str]:
    """The way to R end once nothing is left to fix (improve-quality.md,
    steps 4 and 5): a pull request of the kept edits first, when one is
    kept and none is recorded."""
    kept = [c["id"] for _, c in kept_quality(st)]
    if kept and not any(c.get("pr_url") for _, c in kept_quality(st)):
        return [f"{why}: a pull request of the kept edits ({', '.join(kept)}), opened from the copy, then R pr --url "
                f"<url>; where none is allowed, report where the edits are and skip R pr. Then R end"]
    return [f"{why}: R end"]


LATENCY_TASKS = ("improve-latency", "measure-latency")
IL = "improve-latency.md"


def model_setting_or(a, key: str, placeholder: str) -> str:
    """A [model] value of the set's eval.toml, or `placeholder` when none is set."""
    return model_setting(a.set_dir, key) or placeholder


def build_words(a, st: State) -> str:
    """The build command of improve-latency.md step 3.7, whole: malloy-pub, or
    its npx form when malloy-pub is not installed."""
    import shutil
    tool = "malloy-pub" if shutil.which("malloy-pub") else "npx @malloy-publisher/cli@latest"
    try:
        import config
        cfg = config.load(a.set_dir)
        url = cfg.model_publisher() if cfg.path else "<model server>"
    except Exception:  # noqa: BLE001 -- no readable eval.toml: the placeholder
        url = "<model server>"
    return (f"{tool} materialize --url {url} --environment {model_setting_or(a, 'environment', '<environment>')} "
            f"--package {model_setting_or(a, 'package', st.get('target') or '<target>')} --wait")


def fastest_unchanged(a, st: State) -> bool:
    """Whether the stored simulation's `fastest` is the model as it is: its
    row stores no table (kind none)."""
    rows = [o for o in stored_rows(a, "option") if o.get("workflow_run_id") == st.wf
            and o.get("simulation_id") == st.get("simulation_id")]
    fastest = [o for o in rows if o.get("option") == "fastest"]
    return bool(fastest) and all((o.get("kind") or "none") == "none" for o in fastest)


def has_fastest(a, st: State) -> bool:
    """Whether the stored simulation names an option `fastest` (objective = "latency")."""
    return any(o.get("option") == "fastest" for o in stored_rows(a, "option")
               if o.get("workflow_run_id") == st.wf and o.get("simulation_id") == st.get("simulation_id"))


def calibrated(a, c: dict) -> bool:
    """Whether simulate --check wrote its file for this candidate's confirm replay."""
    label = c.get("confirm_replay")
    return bool(label) and any((workdir(a) / "simulations").glob(f"*/check-{label}.json"))


def latency_steps(a, st: State) -> list[str]:
    """What comes next in a latency workflow, in the order improve-latency.md
    (or measure-latency.md) gives, each command whole: the first is the one
    to do, each after it the way on when the first does not apply. A kept
    candidate ends the loop: calibrate, propose it (step 4), then R end with
    no reason. `R end --reason nothing_to_do` is for a run whose fastest
    option is the model as it is."""
    # The newest replay did not finish: it is no base and no number to report.
    undone = (st.get("incomplete_replays") or [None])[-1]
    undone = undone if undone and undone == latency_label(st.wf, int(st.get("replay_n") or 0)) else None
    retry = (f"{undone} is incomplete and is not the base: fix what its first error names, then R measure again"
             if undone else "")
    if st.task() == "measure-latency":
        if not st.get("replay_n"):
            return ["the workload, then its replay (measure-latency.md, steps 2 and 3): R measure --workload <file>, "
                    "or R measure alone for the set's workload.jsonl"]
        return [retry] if retry else ["R end (measure-latency.md, step 5)"]
    cands = [c for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])) if c.get("kind") == "latency"]
    last = cands[-1] if cands else None
    end = f"R end, with no --reason ({IL}, step 5)"
    kept = next((c for c in reversed(cands) if c.get("last") in KEPT_STATES), None)
    if kept:
        if kept.get("pr_url"):
            return [end]
        propose = (f"propose it ({IL}, step 4): a pull request of {kept['id']} opened from the copy, then R pr --url "
                   f"<url>; where sending the edit publishes it, put the write-up in the reply and skip R pr. Then "
                   f"R end, with no --reason")
        if kept.get("last") == "kept" and kept.get("confirm_replay") and not calibrated(a, kept):
            return [f"calibrate ({IL}, step 3.7): R exec -- EVAL simulate --set {a.set_dir} --check "
                    f"{kept.get('simulation') or '<the simulation>'} --against {kept['confirm_replay']} --option "
                    f"{kept.get('option') or '<option>'}; then propose it (step 4)", propose]
        return [propose]
    base = st.get("base_replays") or []
    if retry:
        return [retry]
    if len(base) < 2 and not st.get("baseline_replay"):
        return [f"the baseline, two replays of the unchanged model ({IL}, step 1): R measure, then R measure again; "
                f"the second is the base"]
    if len(base) < 2:
        return [f"the second replay of the unchanged model ({IL}, step 1): R measure; it is the base"]
    base_dir = run_dir(a, st["baseline_replay"])
    if last and last.get("last") == "open":
        copy = model_repo(a) or "<copy dir>"
        return [f"edit the copy ({IL}, step 3.4), then its dry run (step 3.5): R exec -- EVAL simulate --set "
                f"{a.set_dir} --from {base_dir} --candidate {copy} --count-rows; then R predict --metric p95_ms "
                f"--before <x> --after <y> --basis predicted --dry-run serves (step 3.6), or R reject --reason <why>"]
    if last and last.get("last") == "predicted":
        propose = (f"propose it instead ({IL}, step 4): a pull request of {last['id']}, then R pr --url <url>; then "
                   f"R end")
        hosted = (st.get("workflow_row") or {}).get("origin") == "hosted"
        if hosted or last.get("dry_run") in ("not_checkable", "load_fails"):
            return [propose.replace("propose it instead", "propose it")]
        workload = f" --workload {last['workload']}" if last.get("workload") else ""
        return [f"build and confirm ({IL}, step 3.7): {build_words(a, st)}, then R measure --confirm "
                f"{last['id']}{workload}", f"on a proxy to a host: {propose}"]
    if last and int(st.get("confirm_n") or 0) > int(st.get("base_n") or 0):
        again = [f"or, once what R measure --confirm printed is fixed, confirm it again: R measure --confirm "
                 f"{last['id']}" + (f" --workload {last['workload']}" if last.get("workload") else "")] \
            if last.get("last") == "undecided" else []
        return [f"put the model back (R measure prints the command while the edit of {last['id']} is in the watched "
                f"package), then R measure: the unchanged model again, so the next candidate's base is beside it "
                f"({IL}, steps 3.7 and 3.3)", *again]
    if int(st.get("options_at") or -1) < int(st.get("base_n") or 0):
        return [f"the options ({IL}, steps 2 and 3.1): the goal and limits in eval.toml [performance], then R exec -- "
                f"EVAL simulate --set {a.set_dir} --from {base_dir} --count-rows, then R options --simulation "
                f"{workdir(a) / 'simulations' / ('sim-' + st['baseline_replay'])}"]
    if fastest_unchanged(a, st):
        return [f"fastest is the model as it is ({IL}, step 3.2): say why for each table (the simulate report does) "
                f"and what would change it, then R end --reason nothing_to_do"]
    if not has_fastest(a, st):
        return [f'choose the lead option ({IL}, step 3.2): R candidate --option <name> --title "<what the edit does>" '
                f'--what "<why this option>"; no option is named fastest, so set objective = "latency" in '
                f'[performance] (step 2) and simulate again']
    return [f'choose fastest ({IL}, step 3.2): R candidate --option fastest --title "<what the edit does>" --what '
            f'"<why this option>"']


LATENCY_NEXT_VERBS = ("begin", "measure", "candidate", "predict", "reject", "options", "exec", "pr")


def print_latency_next(a) -> None:
    """After a latency command: the step improve-latency.md (or
    measure-latency.md) takes next, as R show names it."""
    try:
        st = State.load(a.out)
    except (OSError, ValueError, Refused, SystemExit):
        return
    if not st.get("step") or st.get("step", {}).get("task") not in LATENCY_TASKS:
        return
    steps = latency_steps(a, st)
    if steps:
        print(f"# Next: {steps[0]}" + "".join(f"\n#   or: {s}" for s in steps[1:]), file=sys.stderr)


def next_steps(a, st: State, ph: dict) -> list[str]:
    """What comes next, in the order improve-quality.md gives, each command
    whole: the first is the one to do; each after it is the way on when the
    one before is not wanted, or the step after one that runs on its own (a
    repair agent). A half-measured check or an open candidate first. Before
    the base has a VALID check, the baseline check. Then the repair agent for
    each golden the judge doubted or a decision held, R judge-check, the
    search check of the base, and the phases: a search edit while a search
    finding a search edit can act on is open; else the one diagnose; else one
    answer candidate, a target per failing question, stacked on the edits
    kept at search; their answer check alone only when no question is left
    to fix. Once right answers end the run (loop_rules.right_answers_next),
    the pull request and R end; after R end, R push and the history app."""
    phase = ph["phase"]
    if not st.get("step"):
        return [f"the step is ended: {after_end_words(a, st)}"] if st.get("workflow") else []
    task = st.task()
    if task in LATENCY_TASKS:
        return latency_steps(a, st)
    first = open_step(a, st, phase)
    if first:
        return first
    if task != "improve-quality":
        return []
    if not st.get("baseline_check"):
        return baseline_steps(a, st)
    out = repair_steps(a, st)
    if confirm_undecided_words(st):
        # An undecided confirm check first: nothing else says the kept edits are not confirmed.
        out = [f"{confirm_undecided_words(st)}: R decide again once what it lacks is there (it reruns the held-out "
               f"questions it is short of itself), or measure the confirm check again (R measure, R measure, "
               f"R check, R decide), or R end and report the kept edits as not confirmed", *out]
    if not st.cands() and judge_check_refusal(a, st):
        gate, said, fix = judge_check_refusal(a, st)
        if gate == "no_judge_check":
            return out + [f"R judge-check: about ${measure_rules.JUDGE_CHECK_USD:.0f}, the judge check of this set "
                          f"version and judge"]
        return out + [f"{said} Fix: {fix}; or go ahead with R candidate --why \"<the reason>\", which leaves those "
                      f"questions out of its targets"]
    if not phase and not st.cands() and not st.get("search_none") and not (st.get("search") or {}).get("base"):
        return out + ["the search check of the base: R measure --search"]
    return out + phase_steps(a, st, ph)


# The kinds of edit, as a next step names the choice (propose_rules.KINDS_OF_EDIT).
KIND_WORDS = "<" + "|".join(k["name"] for k in propose_rules.KINDS_OF_EDIT.values()) + ">"


def tried_words(tried: list[dict]) -> str:
    """'. Already tried and dropped at the search check: c2 (a describe edit) ...': what the next search
    step adds when a change aimed at the same questions was dropped, so the step does not read as new."""
    if not tried:
        return ""
    named = ", ".join(f"{t['candidate']}" + (f" (a {t['kind']} edit)" if t["kind"] else "") for t in tried)
    return (f". Already tried for {'it' if len(tried) == 1 else 'them'} and dropped at the search check: {named}. "
            f"Its notes say what it changed: try another way, or end the search phase with --why when none is left")


def phase_steps(a, st: State, ph: dict) -> list[str]:
    """The search, answer and confirm phases' next steps (improve-quality.md,
    step 2 and 3), and the way to R end once nothing is left to fix."""
    phase = ph["phase"]
    if phase == "confirm":
        return [f"the answer check of the edits reopened to be confirmed again ({', '.join(ph['reconfirm'])}): "
                f"R measure, R measure, R check, R decide"]
    n_now, labels_now = current_check(st)
    right = standing_report(a, st, labels_now, n_now)["all_right"]
    out, ended = [], ""
    if phase == "search":
        nxt = next_search_aim(a, st, ph)
        if nxt:
            out.append(f"a search change for the questions the first search did not find, by cause: "
                       f"{nxt['cause']} ({nxt['words']}), {len(nxt['qids'])} question(s)"
                       f": R candidate --targets {','.join(nxt['qids'])} --title \"<what the edit does>\" "
                         f"--edit-kind {nxt['kinds']} (what moves it: {nxt['moves']}), edit, R measure --search"
                       + tried_words(nxt.get("tried") or []))
        ended = ' --why "<why the search phase ends with questions the first search did not find>"' \
            if ph["open"] else ""
    lead = "or, to end the search phase now, " if out else ""
    reopen = [f"{lead}{c['id']} can be decided again ({'; '.join(reopen_changes(a, st, c))}): R candidate --reopen "
              f"{c['id']} --why \"<why>\", serve its edit, R decide"
              for _, c in sorted(st.cands().items(), key=lambda x: int(x[0])) if reopen_changes(a, st, c)]
    if reopen:
        out += reopen
        lead = "or " if out else ""
    after = loop_rules.right_answers_next(all_right=right, phase=phase, objective=objective_of(st),
                                          waiting=ph.get("waiting") or [])
    if after == "end":
        why = (f"{lead}every working question is right on every try of check {n_now}, the newest of the current "
               f"model{first_search_left(a, st)}")
        return out + end_steps(a, st, why)
    if right and after == "go_on" and not ph.get("waiting"):
        return out + end_steps(a, st, f"{lead}only when no search change is worth trying, with why in your reply")
    due = [c["id"] for _, c in kept_quality(st) if c["id"] in set(confirm_due(st))]
    searched = phase in ("search", "answer")
    if not searched and due and not st.get("confirm"):
        # A run with no search check: edits kept on focus get their confirm check.
        return out + [f"the confirm check of the kept edits ({', '.join(due)}): R measure, R measure, R check, "
                      f"R decide"]
    n = base_check(st)[0]
    targets = [] if right else diagnose_plan(a, st, n)["qids"]
    if targets:
        diag = undiagnosed_check(a, st)
        if diag:
            out.append(f"{lead}diagnose check {diag}, once: {diagnose_words(a, st, diag)}")
            lead = "then "
        # No --skip-search by default: the script decides whether search can see the edit, from its kind
        # and whether the model's fields changed (propose_rules.search_reach). Only a describe, index or
        # curate edit opened while the search phase is open has to say that search cannot see it.
        guide = (" (an edit that changes only a guide or a convention: --skip-search \"<why search cannot see "
                 "it>\")" if phase == "search" else "")
        out.append(f"{lead}one answer candidate, a target per failing question{stacked_words(ph.get('waiting') or [])}"
                   f": R candidate{ended if searched else ''} --targets {','.join(targets)} --title \"<what the "
                   f"edits do>\" --edit-kind {KIND_WORDS} (a define edit: --attested-by \"<who or what says "
                   f"so>\"){guide}, edit, R measure (an edit that changed the model's fields is first sent the "
                   f"searches already sent, with no answer run paid for), R measure, R check, R decide")
    elif ph.get("waiting"):
        out.append(f"{lead}no question is left to fix: the answer check of the edits kept at search alone "
                   f"({', '.join(ph['waiting'])}): R measure{ended}, R measure, R check, R decide")
    elif not out:
        # Not right on every try, and no wrong answer to diagnose: a try the judges left for a person. Its
        # finding and fix are listed with where the model stands; no model edit is due for it.
        out += end_steps(a, st, f"no wrong answer of check {n_now} is left for a model edit (a question not right "
                                f"on every try is listed with its finding and its fix)")
    return out


def phase_next(a, st: State, ph: dict) -> str:
    """What the conductor does next in this phase: next_steps' first."""
    steps = next_steps(a, st, ph)
    return steps[0] if steps else "nothing is due: open a candidate, or R end"


# How many of a list a refusal names before it says how many it left out.
LIST_SHOWN = 5


def cut_list(items: list[str], shown: int = LIST_SHOWN) -> str:
    """'a, b, c, d, e, and 2 more: R show lists every one': a list cut to `shown`, which says it was cut
    (paid run 8, item 12: "7 search finding(s)" was followed by five, with no word that two were left out)."""
    left = len(items) - shown
    return ", ".join(items[:shown]) + (f", and {left} more: R show lists every one" if left > 0 else "")


def next_search_aim(a, st: State, ph: dict) -> dict | None:
    """The next search change to try, by cause: of the open questions the first search did not find,
    the cause a search change can act on that stands first in the order to aim at
    (diagnose_rules.search_edit_order), with every open question that shares the cause and the kinds of
    edit that move it. {"cause", "words", "qids", "kinds", "moves"}, or None when no open question has
    such a cause (each is aimed at by the change not decided yet, or none is left to aim at)."""
    from boxes import store as box_store
    pool = [x for x in ph.get("not_found") or [] if x["state"] == "open"]
    if not pool or not ph.get("account"):
        return None
    facts = need_facts(a, box_store.Store(a.out, st["target"], workflow_run_id=st.wf),
                       ph["account"]["current_scorecard_id"])
    key = lambda c: (c["cause"], diagnose_rules.search_edit_kinds(c["cause"], *facts(c["need"])))  # noqa: E731
    able = [(diagnose_rules.search_edit_order(c["cause"], *facts(c["need"])), c) for x in pool for c in x["causes"]
            if not c["cannot"]]
    if not able:
        return None
    first = min(able, key=lambda oc: oc[0])[1]
    qids = [x["qid"] for x in pool if any(key(c) == key(first) and not c["cannot"] for c in x["causes"])]
    # The changes already aimed at these questions and dropped at the search check, oldest first, each with
    # its kind of edit: the same line must not read as a way nobody tried.
    kinds = {c["id"]: c.get("edit_kind") or "" for c in st.cands().values()}
    tried = [{"candidate": s["candidate_id"], "kind": kinds.get(s["candidate_id"], ""),
              "qids": sorted(set(s["aims"]) & set(qids))}
             for s in ph["account"].get("steps") or [] if s["result"] == "dropped" and set(s["aims"]) & set(qids)]
    return {"cause": first["cause"], "words": diagnose_rules.SEARCH_CAUSES[first["cause"]]["words"], "qids": qids,
            "kinds": "|".join(key(first)[1]),
            "moves": diagnose_rules.search_edit_words(first["cause"], *facts(first["need"])),
            **({"tried": tried} if tried else {})}


def open_words(ph: dict) -> str:
    """'3 question(s) the first search did not find are open (q1 (never_asked), q2 (sibling_won), ...)'."""
    named = [f"{x['qid']} ({', '.join(dict.fromkeys(c['cause'] for c in x['causes'])) or 'no cause named'})"
             for x in ph["open"]]
    return f"{len(named)} question(s) the first search did not find are open ({cut_list(named)})"


def leave_search_phase(a, gate: str, ph: dict, said: str, fix: str) -> None:
    """Leaving the search phase while it is open: refused while a question the first search did not find
    is open, unless `--why`, which is stored on the row (past_gate). The phase is open only while such a
    question is open or aimed at by a change not decided yet, and nothing leaves it while a change is
    open, so a question is open whenever this is asked."""
    past_gate(a, gate, f"{said} {open_words(ph)}.", fix)


def phase_gate(a, st: State, ph: dict) -> bool:
    """A candidate search cannot test, opened while the search phase is
    open, or while edits reopened to be confirmed again wait for their own
    answer check: refused, or past the search_first gate with a reason,
    which is stored on its row and ends the search phase. The one gate of
    the search phase (leave_search_phase): it is on the questions the first
    search did not find, never on a list of findings."""
    if ph["phase"] == "search":
        leave_search_phase(a, "search_first", ph, "the search phase is open, and this candidate ends it.",
                           "try them first: R candidate aimed at them, without --skip-search, edit, R measure "
                           "--search")
        return True
    if ph["phase"] != "confirm":
        return False
    past_gate(a, "search_first", f"the edits reopened to be confirmed again ({', '.join(ph['reconfirm'])}) wait "
                                 f"for their own answer check ({ph['why']}).",
              "their answer check first: R measure, R measure, R check, R decide")
    return True


def confirm_gate(a, st: State, cid: str) -> None:
    """The answer check of the kept edits, started while the search phase
    is open, ends it: refused while a question the first search did not find
    is open, or past the search_open gate with a reason, stored on the row
    of the candidate it confirms, where loop_phase reads it back."""
    ph = loop_phase(a, st)
    if ph["phase"] != "search":
        return
    leave_search_phase(a, "search_open", ph, f"the answer check of the kept edits ({', '.join(confirm_due(st))}) "
                                             f"ends the search phase.",
                       "try them first: R candidate aimed at them, edit, R measure --search")
    candidate_gate(a, cid, "search_open")


def search_refusal(ph: dict) -> tuple[str, str] | None:
    """Why a new candidate for the search check is refused now: edits
    reopened to be confirmed again wait for their own answer check. (said,
    fix), or None. In the answer phase a candidate is an answer candidate."""
    if ph["phase"] != "confirm":
        return None
    return (f"{ph['why']} ({', '.join(ph['reconfirm'])}).",
            "their answer check: R measure, R measure, R check, R decide")


def measure_search(a, st: State) -> int:
    """R measure --search: the search check (reference/boxes.md, "The
    search check"). With no open candidate it measures the base: each
    question's searches come from the base check's runs. With one open it
    measures the served edit with the same searches, compares it with the
    search loop's current Scorecard and decides it by the search rule. A
    candidate dropped here costs nothing: no answer run is started for it."""
    from boxes import chain, compare as compare_box, decide as decide_box, diagnose_search, measure_rules
    from boxes import measure_search as measure_search_box, pin, score_search as score_search_box
    from boxes import search_loop, store as box_store
    import run_baseline as rb
    if st.task() != "improve-quality":
        raise Refused(f"the search check belongs to an improve-quality run, not {st.task()}.",
                      "R begin --task improve-quality")
    probing = bool(getattr(a, "probe", False))
    bck = st["checks"].get(str(st.get("baseline_check") or ""))
    # With the probe the searches need no answer run, so search can be measured before the base check.
    before_base = probing and not bck and not st["checks"] and not st.cands()
    if (not bck or bck["verdict"] != "VALID") and not before_base:
        raise Refused("the search check sends the searches of a VALID base check, and there is none.",
                      "R measure, R measure, R check on the base first; or, to measure search before any answer "
                      "is paid for, R measure --search --probe (one small agent call a question)")
    if st.get("pending"):
        raise Refused(f"check {st['pending']['n']} is half measured.", "R measure until it has run a and run b, "
                      "then R check")
    oc = st.open_candidate()
    sr = st.get("search") or {}
    if probing and oc:
        raise Refused(f"the search probe makes the base's searches again, and {oc[1]['id']} is open: a change is "
                      f"checked with the searches its base was checked with.",
                      "R measure --search, without --probe, on the edit")
    if probing and sr.get("decisions"):
        raise Refused(f"{len(sr['decisions'])} change(s) were already decided against the base's search check "
                      f"(scorecard {sr['base']}), with the searches it sent.",
                      "probe before the first search change: begin a new run, R measure --search --probe on its base")
    if oc and not oc[1].get("search") and loop_phase(a, st)["phase"] == "answer":
        return search_of_answer_candidate(a, st, oc)
    if oc and oc[1].get("skip_search"):
        raise Refused(f"{oc[1]['id']} was opened with --skip-search ({oc[1]['skip_search']}).",
                      "R measure for its answer check")
    if oc and not sr.get("base"):
        raise Refused(f"there is no search check of the base to compare {oc[1]['id']} with.",
                      "put the base back and reload it, R measure --search, then serve the edit again and R "
                      "measure --search (the candidate stays open)")
    if not oc and sr.get("base") and not probing:
        raise Refused(f"the base's search check is measured (scorecard {sr['base']}).",
                      "R candidate, edit, then R measure --search on the edit")
    ph = {"phase": "", "why": ""} if before_base else loop_phase(a, st)
    if ph["phase"] == "answer":
        raise Refused(f"the search phase of this run ended ({ph['why']}), and one search phase is run.",
                      ("this candidate's answer check: R measure, R measure, R check, R decide" if oc
                       else phase_next(a, st, ph)))
    served_guards(a, st, "candidate" if oc else "baseline")
    search_ready(a, st)
    try:
        server = pin.server_of(a.set_dir)
        s = pin.subject(server)
    except SystemExit as exc:
        raise Refused(f"the search check could not pin the served model: {str(exc).splitlines()[0]}",
                      "serve the model and wait for its index, then R measure --search") from None
    s = pin.with_model(s, pathlib.Path(server.model_repo) if server.model_repo else None, a.set_dir)
    store = box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf)
    if oc:
        pinned = store.subject(sr["subject"])
        if s.search_mode != pinned.search_mode:
            # The base's search check pinned how the server searched. Compare refuses two search modes, and
            # with a model picking each call is paid for, so this is refused before anything is sent.
            raise Refused(f"the model server now searches as {measure_rules.mode_words(s.search_mode)}, and this "
                          f"run's base search check was pinned as {measure_rules.mode_words(pinned.search_mode)}. "
                          f"The two checks would not be compared.",
                          "start the model server as the run began (the same embedding key and the same model "
                          "settings, PUBLISHER_RETRIEVAL_LLM_*), then R measure --search. To measure in the new "
                          "mode, begin a new run")
        if s.content_hash == pinned.content_hash:
            raise Refused(f"the model server serves the base's content ({s.content_hash[:12]}), not "
                          f"{oc[1]['id']}'s edit.", "save the edit and reload the target, then R measure --search")
        # The same searches as the base's: made again from the same runs and set.
        runs = sr["runs"]
        w, k, where = chain.searched_workload(a.set_dir, [run_dir(a, lab) for lab in runs])
        if w.id != sr["workload"]:
            raise Refused(f"the set or the base's runs changed since the base's search check (workload "
                          f"{sr['workload']}, now {w.id}), so the two would not send the same searches.",
                          "undo the edit, R measure --search on the base again, then the edit")
        who, cid = f"c{oc[0]}", oc[1]["id"]
    else:
        runs = [] if before_base else search_runs(st)
        # The base's searches are measured on the model its check measured. Before the base check there
        # is no such run: the probe's tries are made on the model served now.
        measured = s if before_base else pin.subject_of_run(
            json.loads((need_dir(run_dir(a, runs[0]), "Run") / "run.json").read_text()))
        if measured.content_hash != s.content_hash:
            raise Refused(f"the model server serves content {s.content_hash[:12]}, and the base check's run "
                          f"{runs[0]} measured {measured.content_hash[:12]}.",
                          "serve the base's model (undo any edit and reload), then R measure --search")
        # Whose tries the check sends. The stored tries' later calls were chosen by an agent that saw the
        # results of the server as it searched then, so when the server searches another way now, the
        # search probe's tries are sent in their place: made by `--probe`, or made earlier on this model
        # and this mode (probe_for). The line below says which.
        stored_mode = measured.search_mode
        probe = run_search_probe(a, st, server, s, runs[0] if runs else "") if probing else probe_for(st, s)
        differs = stored_mode != s.search_mode
        if probe and (probing or differs):
            runs = [probe["label"]]
        w, k, where = chain.searched_workload(a.set_dir, [run_dir(a, lab) for lab in runs])
        st["search_n"] = int(st.get("search_n") or 0) + 1
        who, cid = f"base{st['search_n']}", ""
        n = {x: sum(1 for v in where.values() if v == x) for x in (chain.FROM_RUN, chain.FROM_SET, chain.FROM_NONE)}
        if runs == [(probe or {}).get("label")]:
            print(f"# searches: the search probe's tries ({probe['label']}), made on this model as the server "
                  f"searches now ({measure_rules.mode_words(s.search_mode)}): {n['run']} question(s); {n['set']} "
                  f"from the set's own searchTargets (the probe made no search for them); {n['none']} with none "
                  f"(skipped)", file=sys.stderr)
        else:
            print(f"# searches: {n['run']} question(s) from what the answerer sent in {', '.join(runs[:2])}"
                  + (f" and {len(runs) - 2} more run(s)" if len(runs) > 2 else "")
                  + f"; {n['set']} from the set's own searchTargets (the runs held no search for them); {n['none']} "
                    f"with none (skipped)", file=sys.stderr)
            if differs:
                est = search_probe_estimate(a)
                print(f"# the stored tries were made on a server that searched as {measure_rules.mode_words(stored_mode)}, "
                      f"and the server now searches as {measure_rules.mode_words(s.search_mode)}. Their later "
                      f"searches and listings answered what the first search returned then, so only each try's "
                      f"first search is like for like. For fresh searches on this server: R measure --search "
                      f"--probe (one small agent call a question, about ${est:.2f}; it replaces this check)",
                      file=sys.stderr)
        if not n["run"] and not n["set"]:
            # Stored, so R show stops offering a search check this run cannot make.
            st["search_n"] -= 1
            st["search_none"] = True
            st.save()
            raise Refused("no question has a search to send: the base check's runs hold no get_context call, "
                          "and the set has no searchTargets.", "measure as before (R candidate, edit, R measure)")
    label = f"s-{st.wf}-{who}"
    fields, _ = pin.fields(server)
    if oc:
        # Score reads the edit's routes (SC2), so they are run on the edit before it is scored (GO7).
        golden_routes_after_edit(a, st, store, store.subject(sr["subject"]), s, fields, oc[1])
    # A field that came back only on a copy of a route's source is read by what the route gives there.
    route_copies(a, store, s)
    timeout = measure_rules.SEARCH_TIMEOUT_S
    m, sc, found = search_check_or_refuse(
        store, w, k, s, lambda args: rb.mcp_call(server.mcp_url, "get_context", args, timeout=timeout,
                                                       headers=measure_rules.TRACE_HEADERS), label,
        fields=fields, bookkeeping={**base_row(st), "run_id": label, "seq": st.next_seq(), "candidate_id": cid,
                                    "role": ""},
        batch=label, timeout=timeout, index=st.get("index"))
    print(f"# {label}: {measure_search_box.said(m.items)}; {len(found)} finding(s) (R show, or "
          f"{box_diagnose_words(a, sc.id)})", file=sys.stderr)
    held_out = {q for q, sp in case_splits(a.set_dir).items() if sp not in WORKING_SPLITS}
    for line in score_search_box.report_lines(sc, held_out):
        print(f"#   {line}", file=sys.stderr)
    print(f"#   what it cost: {measure_rules.cost_line(sc.totals)}", file=sys.stderr)
    off = unpicked_in(sc.totals, held_out)
    if off:
        print(f"# {unpicked_words(label, off, UNPICKED_REPAIR['search'])}", file=sys.stderr)
    if search_ordered_words(label, sc.totals):
        print(f"# {search_ordered_words(label, sc.totals)}", file=sys.stderr)
    for f in found[:8]:
        print(f"#   {diagnose_search.lines(f)[0]}", file=sys.stderr)
    ranked_calls = [e for i in m.items for e in measure_search_box.events_of(i)
                    if e.get("rankedSummary") is not None and (e.get("search_targets") or e.get("targets"))]
    if ranked_calls and not any(e.get("trace") for e in ranked_calls):
        print("# the model server sent no trace of its ranking (an older or a hosted server), so the record holds "
              "no candidates for this check: the question pages cannot show what search ranked and cut.",
              file=sys.stderr)
    if sc.totals.get("picked_by") == "none":
        # Said by the answers, not by a setting: no chat model picked the fields. A flag, never a refusal.
        print("# get_context is serving each target's top 3 measures and top 5 dimensions: no model picks. Set "
              "PUBLISHER_RETRIEVAL_LLM_PROVIDER, _MODEL and _API_KEY to turn the picker on.", file=sys.stderr)
    errored = [i for i in m.items if i.get("error") and not measure_rules.skipped(i)]
    if errored:
        # An errored call returned nothing that can be read: the question is not judged, never "never
        # returned". A check with one is not the loop's base and is not compared, so it decides nothing.
        raise Refused(f"{len(errored)} question(s) of {label} had a call that errored (the first: "
                      f"{str(errored[0]['error'])[:200]}). They are not judged, and a check with an errored "
                      f"call is not compared and decides nothing.",
                      "see the error (the model server's log has more), then R measure --search again: no answer run is paid "
                      "for it, and it replaces this check")
    if off and off["too_many"]:
        # Too many tries served unpicked: no measurement under its mode. Like a check with an errored call,
        # it is not the loop's base and is not compared, so it decides nothing.
        raise Refused(f"{label} is no measurement under {sc.search_mode}: the server's picking step did not answer "
                      f"for {off['n']} of its {off['tries']} tries (more than "
                      f"{measure_rules.UNPICKED_SHARE_LIMIT:.0%} and more than "
                      f"{measure_rules.UNPICKED_ALWAYS_ALLOWED}). It is not compared and decides nothing.",
                      "check the model's key and the server's log, then R measure --search again: no answer run is "
                      "paid for it, and it replaces this check")
    if not oc:
        st["search"] = {"base": sc.id, "workload": w.id, "subject": s.id, "runs": runs, "from": where,
                        "decisions": []}
        st.pop("search_again", None)
        st.save()
        if before_base:
            print("# search was measured before any answer run. Next: the base check (R measure, R measure, R "
                  "check); a search change is then checked with these searches.", file=sys.stderr)
            return 0
        ph = loop_phase(a, st)
        print(f"# phase: {ph['phase']}" + (f" ({ph['why']})" if ph["why"] else "") + f". Next: {phase_next(a, st, ph)}",
              file=sys.stderr)
        return 0
    acc0 = search_account(a, st)
    current = store.scorecard(acc0["current_scorecard_id"])
    c = compare_box.compare(current, sc)
    store.write_comparison(c)
    cand = oc[1]
    # A held-out question that moved is counted in the decision's reason and never named in it: R prints the
    # reason, and the agent running the loop reads it.
    held_out = {q for q, split in case_splits(a.set_dir).items() if split not in WORKING_SPLITS}
    d = decide_box.decide(c, decide_box.SEARCH_RULE, cand.get("targets") or [], cid, at=now(), hidden=held_out)
    store.write_decision(d, c, loop=search_loop.bar(search_account(a, st, (d, c, sc)), d.result == "kept"))
    sr["decisions"].append([d.id, c.id])
    cand["search"] = {"result": d.result, "decision": d.id, "comparison": c.id, "scorecard": sc.id}
    moved = search_moves_words(a, c)
    if d.result == "dropped":
        event(a, st, cid, "dropped", reason=box_store.decision_reason(d))
        cand["last"] = "dropped"
        notes(a, cid, f"Dropped at the search check, with no answer run paid for ({moved}): {d.reason}")
        record_change(a, st, cand)
    elif d.result == "kept":
        event(a, st, cid, "kept", reason=box_store.decision_reason(d))
        cand.update(last="kept", selection="search")
        notes(a, cid, f"Kept at the search check ({moved}): {d.reason}. The answer check confirms it.")
        record_change(a, st, cand)
        st["search_screened"] = True
        st["base_candidate"] = cid
    else:
        # The reason is the Decision's own (decide.reason_code), as the row holds it.
        event(a, st, cid, "undecided", reason=box_store.decision_reason(d))
        cand["last"] = "undecided"
        notes(a, cid, f"Undecided at the search check ({moved}): {d.reason}")
    st.save()
    acc = search_account(a, st)
    print(f"# {cid}: {d.result} at the search check ({moved}): {d.reason}. {MOVES_WORDS}", file=sys.stderr)
    for line in search_loop.account_lines(acc):
        print(f"# {line}", file=sys.stderr)
    ph = loop_phase(a, st)
    print(f"# phase: {ph['phase']}" + (f" ({ph['why']})" if ph["why"] else "") + ". Next: "
          + ("undo the edit, then " if d.result != "kept" else "") + phase_next(a, st, ph)
          + ("" if d.result == "kept" else ". No answer run was started for it."), file=sys.stderr)
    return 0


def search_probe_estimate(a) -> float:
    """What the search probe of this set should cost (search_probe.estimate_usd over every question)."""
    import search_probe
    return search_probe.estimate_usd(count_lines(a.set_dir / "cases.jsonl"), answer_cost(a))


def probe_for(st: State, s) -> dict | None:
    """The search probe this run made of the model version and search mode now served, or None."""
    have = st.get("search_probe") or {}
    return have if have.get("label") and (have.get("content"), have.get("mode")) == (s.content_hash, s.search_mode) \
        else None


def run_search_probe(a, st: State, server, s, base_run: str) -> dict:
    """R measure --search --probe: make the base's searches again on the server as it searches now
    (search_probe.py). One agent a question, given the question and get_context only, with the model
    and the skills of the base's answer runs, so it searches as that answerer would. A paid step:
    refused when its estimate passes the run's budget (the golden audit ran before this verb, as
    before every paid step). Its calls are kept as a run of tries (`p-<workflow>-<n>`), which the
    search check then sends like any stored try; what it cost is charged to the run. Returns
    {"label", "content", "mode"}, kept in the state for the checks that follow."""
    from boxes import pin
    import search_probe
    items = [{"qid": it["qid"], "question": it.get("question") or ""} for it in pin.workload(a.set_dir).items
             if it.get("question")]
    if not items:
        raise Refused("no question of the set has a question text to probe with.", "R measure --search")
    est = search_probe.estimate_usd(len(items), answer_cost(a))
    budget_refusal(a, st, est, f"the search probe of {len(items)} question(s)")
    try:
        ran = json.loads((run_dir(a, base_run) / "run.json").read_text()) if base_run else {}
    except (OSError, ValueError):
        ran = {}
    n = int(st.get("probe_n") or 0) + 1
    label = f"p-{st.wf}-{n}"
    print(f"# search probe {label}: {len(items)} question(s), one agent call each with get_context only, about "
          f"${est:.2f}", file=sys.stderr)
    note = search_probe.probe(items, run_dir(a, label), mcp_url=server.mcp_url, environment=server.environment,
                              package=server.package, model=ran.get("model") or search_probe.MODEL,
                              skills=ran.get("answererSkills") or [])
    spend(a, st, "search_probe", note.get("cost_usd"), estimated=note.get("cost_estimated_usd"))
    for line in search_probe.lines(note):
        print(f"# {line}", file=sys.stderr)
    if not note["searched"]:
        raise Refused(f"the search probe {label} made no search for any question, so it gives the search check "
                      f"no try to send.", "see its transcripts in the run folder, then R measure --search --probe "
                      "again, or R measure --search on the stored tries")
    st["probe_n"] = n
    st["search_probe"] = {"label": label, "content": s.content_hash, "mode": s.search_mode}
    st.save()
    return st["search_probe"]


def search_check_or_refuse(*args, **kw):
    """chain.search_check, refused in R's words when the server never ranked a search before the bound
    (measure_search.NotReady): nothing was sent as a measurement, and nothing is recorded."""
    from boxes import chain, measure_search as measure_search_box
    try:
        return chain.search_check(*args, **kw)
    except measure_search_box.NotReady as exc:
        raise Refused(str(exc), exc.fix) from None


def search_of_answer_candidate(a, st: State, oc: tuple) -> int:
    """R measure --search on an open answer candidate, once the search phase is over: the searches
    answerers already sent, on the served edit, with no answer run paid for (reach_check). It prints each aimed question's
    status against its routes and decides nothing: the candidate is decided by its answer check. R
    measure runs the same check itself, and stops on it, for an edit that changed the model's fields."""
    from boxes import pin
    n, c = oc
    served_guards(a, st, "candidate")
    search_ready(a, st)
    try:
        server = pin.server_of(a.set_dir)
        content = pin.served_hash(server)
    except (SystemExit, OSError, ValueError) as exc:
        raise Refused(f"the search check could not read the served model: {str(exc).splitlines()[0]}",
                      "serve the edit and wait for its index, then R measure --search") from None
    if (c.get("routes_checked") or {}).get("model") != content:
        # The routes of this model version first: run, and written again where the edit asks for it.
        routes_before_answers(a, st, int(n))
    got = reach_check(a, st, int(n), c, server, content, asked=True)
    if "search_reaches" in propose_rules.EDIT_CHECKS.get(c.get("edit_kind") or "", ()):
        print(f"# {reach_line(c, got)}", file=sys.stderr)
    r = propose_rules.reach_refusal([reach_question(q) for q in got.get("questions") or []
                                     if q.get("new_route")]) if got.get("ran") else None
    print(f"# {c['id']}: the search check decides nothing for an answer candidate."
          + (f" R measure will stop on it: {r['fix']}; or R measure --why \"<the reason>\"." if r else
             " Next: its answer check (R measure, R measure, R check, R decide)."), file=sys.stderr)
    return 0


# What the two words of a search decision count: the line says it.
MOVES_WORDS = ("Gained and lost count a question whose search outcome got better or worse. From best to worst: "
               "the first search, a later search, a listing, never. A question has the worst search outcome of its "
               "stored tries, and between two with the same worst one the mean of its tries decides.")


def search_moves_words(a, c) -> str:
    """'gained 1 (q), lost 0' for one search comparison: a question gained is one whose search
    outcome got better with the edit, a question lost one whose got worse (compare.moved: its status first, then the
    mean of its tries), so the words agree with the rule's. A question with no route on one side and never
    returned on the other is neither. A held-out question is counted, never named."""
    from boxes import compare as compare_box
    splits = case_splits(a.set_dir)

    def said(way: str) -> str:
        qs = compare_box.moves(c, way)
        work = [q for q in qs if splits.get(q, "") in WORKING_SPLITS]
        held = len(qs) - len(work)
        return (f"{way} {len(qs)}" + (f" ({', '.join(work)}" + (f" and {held} held out" if held else "") + ")"
                                      if work else f" ({held} held out)" if held else ""))
    return f"{said('gained')}, {said('lost')}"


# ---------------------------------------------------------------- what a run pins when it begins
# Each golden's hash (boxes/pin.workload's golden_sha) when the run's improve-quality step begins, and who
# signs off (the set's [signoff]) when the run begins. Both are written to the record then and never again
# (`golden_pin` rows; the workflow row's signoff_by and signoff_turned_on_by), and a resume or a take-over
# reads them back from those rows (restore_pins). Neither is ever taken from the set as it is now once the
# run has begun: that would hide the very change the pin is there to catch. A run whose record holds none
# (it began before they were stored) says so: its questions are "first pin unknown", and its sign-off
# setting is read as the strictest, a person signs.
STRICTEST_SIGNOFF = golden_rules.STRICTEST_SIGNOFF
FIRST_PIN_UNKNOWN = "first pin unknown"


def pins_known(st: State) -> bool:
    return bool(st.get("first_pin")) and not st.get("first_pin_unknown")


def pins_unknown(st: State, why: str) -> None:
    """This run has no first pin of its goldens, and gets none: say so, once."""
    if st.get("first_pin_unknown"):
        return
    st["first_pin"], st["first_pin_unknown"] = {}, True
    print(f"# {FIRST_PIN_UNKNOWN}: {why}. It is not taken from the set as it is now, so a golden changed "
          f"since the run began cannot be shown or ruled out: no question is set aside for it, and R show "
          f"names the questions. A new run pins them when it begins.", file=sys.stderr)


def pin_goldens(a, st: State) -> None:
    """Pin each golden as the run's improve-quality step begins: in the state, and as `golden_pin` rows,
    written once (pin 1). A run that already holds its pins keeps them."""
    from boxes import pin
    if pins_known(st) or st.get("first_pin_unknown"):
        return
    try:
        shas = {x["qid"]: x["golden_sha"] or "" for x in pin.workload(a.set_dir).shas}
    except (pin.PinRefused, OSError, ValueError) as exc:
        shas = {}
        why = f"the set could not be pinned when this step began ({str(exc).splitlines()[0][:200]})"
    else:
        why = "the set held no question when this step began"
    if not shas:
        pins_unknown(st, why)
        return
    st["first_pin"] = shas
    at = now()
    write(a.out, "golden_pin", st.wf, [{**base_row(st), "qid": q, "pin": 1, "golden_sha": sha, "why": "begin",
                                        "at": at} for q, sha in sorted(shas.items())])
    first_pin(a, st)  # the file the keep rule reads


def restore_pins(st: State, pins: list[dict], wfrow: dict, improving: bool) -> None:
    """Put back what the run pinned when it began, from its own rows (R begin --resume, --take-over): each
    question's highest `golden_pin` row, and the sign-off setting on its workflow row. Where the record
    holds none and the state has none of its own from the begin, the run says so (pins_unknown) and reads
    the sign-off setting as the strictest. Nothing here reads the set."""
    best: dict[str, tuple[int, str]] = {}
    for r in pins:
        n = int(r.get("pin") or 0)
        if r.get("qid") and n > best.get(r["qid"], (0, ""))[0]:
            best[r["qid"]] = (n, r.get("golden_sha") or "")
    if best:
        st["first_pin"] = {q: sha for q, (_, sha) in sorted(best.items())}
        st["pin_n"] = {q: n for q, (n, _) in sorted(best.items()) if n > 1}
        st.pop("first_pin_unknown", None)
    elif improving and not pins_known(st):
        pins_unknown(st, f"the record of workflow run {st.wf} holds no first pin of its goldens (it began "
                         f"before they were stored)")
    if (wfrow or {}).get("search_mode"):
        st["pinned_search_mode"] = wfrow["search_mode"]
    by = (wfrow or {}).get("signoff_by") or ""
    if by:
        st["signoff"] = {"by": by, "turnedOnBy": wfrow.get("signoff_turned_on_by") or ""}
        st.pop("signoff_unknown", None)
    elif not st.get("signoff"):
        signoff_unknown(st)


def signoff_unknown(st: State) -> None:
    """This run's record does not say who signed off when it began: read it as the strictest, and say so."""
    st["signoff"], st["signoff_unknown"] = dict(STRICTEST_SIGNOFF), True
    print(f"# the record of workflow run {st.wf} does not hold the sign-off setting it began with (it began "
          f"before that was stored), so it is read as the strictest for the rest of the run: a person signs "
          f"every change to a golden off, whatever the set's [signoff] says now.", file=sys.stderr)


def first_pin(a, st: State) -> pathlib.Path:
    """The run's pin of each golden (qid -> golden_sha), as the run holds it (pin_goldens, restore_pins),
    written for the keep rule (`eval.py accept --first-pin`). A question whose golden's fixed part changed
    since is set aside for the rest of the run, awaiting sign-off (CO2). A run with no pin gets none here:
    the file is empty, and the run says its first pin is unknown."""
    if not pins_known(st):
        pins_unknown(st, f"workflow run {st.wf} holds no first pin of its goldens")
        st.save()
    f = a.out / "accept" / f"{st.wf}_first_pin.json"
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(json.dumps(st.get("first_pin") or {}, sort_keys=True))
    return f


def awaiting_signoff(a, st: State) -> dict[str, str]:
    """{qid: why} for each question whose golden changed since the run's first pin (compare_rules)."""
    from boxes import pin
    if not pins_known(st):
        return {}
    try:
        now = {x["qid"]: x["golden_sha"] for x in pin.workload(a.set_dir).shas}
    except (pin.PinRefused, OSError, ValueError):
        return {}
    return compare_rules.changed_since_first_pin(st["first_pin"], now)


def first_pin_unknown(a, st: State) -> list[str]:
    """The questions whose golden cannot be shown unchanged since the run began: every question with a
    golden, when the run holds no first pin (pins_unknown). Empty when it holds one."""
    from boxes import pin
    if not st.get("first_pin_unknown"):
        return []
    try:
        return sorted(x["qid"] for x in pin.workload(a.set_dir).shas if x.get("golden_sha"))
    except (pin.PinRefused, OSError, ValueError):
        return []


def routes_before_answers(a, st: State, cand: int | None) -> None:
    """Before a candidate's answer run starts, its served model version has the golden's routes
    (routes_on_edit): the stored ones run on it, and those of the questions an edit that changed the
    model's fields aims at are written again by the golden agent. It is done here, before the answers
    are paid for, so the agent's cost is inside the budget and every try of the edit is scored against
    the same routes. Only the set's routes files are written here; the record keeps them once the run
    names its Subject (routes_on_answer_path). Best effort: a check that cannot run says so."""
    from boxes import golden_rules, pin, store as box_store
    oc = st.cands().get(str(cand)) if cand is not None else None
    if not oc:
        return
    try:
        server = pin.server_of(a.set_dir)
        content = pin.served_hash(server)
        if not content:
            raise ValueError("the model server names no content hash")
        lines = golden_routes_routes_for(a.set_dir, content)
        # Settled for this edit on this version: nothing to run again. A version that holds routes this
        # edit never read (it was served before) is read once more, which asks nothing of the golden agent
        # and says whether the edit changed the model's fields (search_before_answers reads that).
        if lines and not any(x.get("action") == golden_rules.AWAITING_REWRITE for x in lines.values()) \
                and (oc.get("routes_checked") or {}).get("model") == content:
            return
        base = pin.subject_of_run(json.loads((run_dir(a, base_check(st)[1][0]) / "run.json").read_text()))
        fields, _ = pin.fields(server)
    except (Refused, SystemExit, OSError, ValueError, IndexError, KeyError, pin.PinRefused) as exc:
        print(f"# the golden routes were not checked on the edit before its answer run: "
              f"{str(exc).splitlines()[0]}", file=sys.stderr)
        return
    store = box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf)
    routes_on_edit(a, st, store, base, content, server.publisher, fields, oc)


def search_before_answers(a, st: State, cand: int | None) -> None:
    """The search check of an answer candidate's served edit, before any answer of it is paid for
    (paid run 7, item 1). The rule is Propose's and is one rule (propose_rules.search_reach, unreached):
    an edit that changed the model's fields had the routes of its aimed questions written again
    (routes_on_edit), and the searches answerers already sent must return every field of one such
    route on its source. When they do not, R measure stops here, names the field, the question and the
    searches, and says what fixes it; `--why` goes past it, stored on the candidate's row. An edit that
    changed none of the model's fields gets no check, and the line says why: the script decides, no
    flag does. A candidate the search rule already decided (R measure --search in the search phase) was
    checked there. Best effort on a server it cannot read: it says so and stops nothing."""
    from boxes import pin
    c = st.cands().get(str(cand)) if cand is not None else None
    # Only the open candidate's own check: a confirm check of kept edits measures edits already decided.
    if not c or c.get("kind", "quality") != "quality" or c.get("search") or c.get("last") != "open":
        return
    try:
        server = pin.server_of(a.set_dir)
        content = pin.served_hash(server)
        if not content:
            raise ValueError("the model server names no content hash")
    except (Refused, SystemExit, OSError, ValueError, pin.PinRefused) as exc:
        print(f"# the search check before {c['id']}'s answer run did not run: {str(exc).splitlines()[0]}",
              file=sys.stderr)
        return
    got = c.get("reach") or {}
    again = got.get("model") == content
    if not again:
        got = reach_check(a, st, int(cand), c, server, content)
    elif got.get("ran") and not any(q.get("new_route") for q in got.get("questions") or []):
        # Asked for by hand on this edit (R measure --search): it stops nothing, and the line says why.
        print(f"# search before {c['id']}'s answer run was read already ({got.get('run')}) and stops nothing: no "
              f"aimed question's routes were written again on this edit, so there is no new field for the "
              f"searches to reach.", file=sys.stderr)
    if "search_reaches" in propose_rules.EDIT_CHECKS.get(c.get("edit_kind") or "", ()):
        print(f"# {reach_line(c, got, again)}", file=sys.stderr)
    if got.get("ran"):
        reach_gate(a, st, c, got)


def reach_check(a, st: State, n: int, c: dict, server, content: str, asked: bool = False) -> dict:
    """Send the searches answerers already sent to the served edit of candidate `c` and read each aimed
    question's search status against its routes there: the search instrument's own Measure, Score and
    Diagnose (chain.search_check), stored like any search check, under the candidate's id, with no
    Comparison and no Decision. It decides nothing: reach_gate reads it for the questions whose routes
    were written again. With `asked` (R measure --search on an open answer candidate) it runs whatever
    the edit changed. That stored check sends each question the searches of the first run that searched
    for it. For the rule, each stored try is then read on its own (reach_tries): answerers do not all
    search alike. Returns, and keeps on the candidate as `reach`, {"model", "ran", "why", "run",
    "scorecard", "questions": [{"qid", "status", "missing", "searched", "new_route", "tries"}]}."""
    from boxes import chain, measure_rules, pin, store as box_store
    import run_baseline as rb
    checked = c.get("routes_checked") or {}
    written = set((c.get("routes") or {}).get("written") or {})
    got: dict = {"model": content, "ran": False, "why": "", "questions": []}
    if asked:
        pass
    elif checked.get("model") != content:
        got["why"] = "the golden's routes were not checked on this model version, so there is no route to read"
    elif not checked.get("changed"):
        got["why"] = checked.get("why") or "the edit changed none of the model's fields"
    elif not written & set(c.get("targets") or []):
        got["why"] = ("the edit changed the model's fields, and no aimed question's routes were written again "
                      "on it, so there is no new route for the searches to reach")
    if got["why"]:
        c["reach"] = got
        st.save()
        print(f"# no search check before {c['id']}'s answer run: {got['why']}.", file=sys.stderr)
        return got
    try:
        s = pin.with_model(pin.subject(server), pathlib.Path(server.model_repo) if server.model_repo else None,
                           a.set_dir)
        runs = (st.get("search") or {}).get("runs") or search_runs(st)
        w, k, _ = chain.searched_workload(a.set_dir, [run_dir(a, lab) for lab in runs])
        fields, _ = pin.fields(server)
    except (Refused, SystemExit, OSError, ValueError, KeyError, IndexError, pin.PinRefused) as exc:
        got["why"] = f"it could not be measured: {str(exc).splitlines()[0]}"
        c["reach"] = got
        st.save()
        print(f"# the search check before {c['id']}'s answer run did not run: {got['why']}", file=sys.stderr)
        return got
    store = box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf)
    k_ = int(c.get("reach_n") or 0) + 1
    label = f"s-{st.wf}-c{n}" + (f"-{k_}" if k_ > 1 else "")
    timeout = measure_rules.SEARCH_TIMEOUT_S
    m, sc, _ = search_check_or_refuse(
        store, w, k, s, lambda args: rb.mcp_call(server.mcp_url, "get_context", args, timeout=timeout,
                                                       headers=measure_rules.TRACE_HEADERS), label,
        fields=fields, bookkeeping={**base_row(st), "run_id": label, "seq": st.next_seq(), "candidate_id": c["id"],
                                    "role": ""},
        batch=label, timeout=timeout)
    verdicts = {v["qid"]: v for v in sc.items}
    aimed = [q for q in c.get("targets") or [] if q in verdicts]
    tries = reach_tries(a, store, m, sc, aimed)
    got.update(ran=True, run=label, scorecard=sc.id, at=now(), searches_of=list(runs), questions=[
        {"qid": q, "status": verdicts[q]["status"], "missing": list(verdicts[q].get("missed_needs") or []),
         "searched": [x for t in tries.get(q) or [] for x in t["searched"]][:6],
         "why": verdicts[q].get("why") or "", "new_route": q in written, "tries": tries.get(q) or []}
        for q in aimed])
    c["reach"], c["reach_n"] = got, k_
    st.save()
    print(f"# search before {c['id']}'s answer run (no answer run paid for, {label}): the searches each stored try sent "
          f"({', '.join(runs)}), on the edit. {reach_words(got)}", file=sys.stderr)
    return got


def reach_tries(a, store, m, sc, aimed: list[str]) -> dict[str, list[dict]]:
    """Each stored try of the aimed questions, as the search check just read it on the served edit (its
    Measurement `m` and Scorecard `sc`: the check sends every stored try's own calls, so nothing is sent
    again here): qid -> one entry per try, {"run", "status", "missing", "named", "unchanged", "searched"}.
    `status` is how the try got its fields (score_rules.SEARCH_OUTCOMES) and `missing` the fields of its
    closest route no call returned. `named` are the missing needs a description that came back names (the
    events' docTokens, as Diagnose reads them): the answerer sees that name and can ask for the field.
    `unchanged` are the missing needs the edit did not change the reach of (then_out_of_reach): the rule
    holds the edit only to what it changed."""
    from boxes import measure_search as measure_search_box, score_rules as sr_
    import search_rows
    items = {i["qid"]: i for i in m.items}
    before: dict[str, Any] = {}
    out: dict[str, list[dict]] = {}
    for v in sc.items:
        if v["qid"] not in aimed:
            continue
        tried = measure_search_box.tries(items.get(v["qid"]) or {})
        for n, t in enumerate(v.get("tries") or []):
            events = (tried[n].get("calls") or []) if n < len(tried) else []
            docs = {d for e in events for d in ((e.get("rankedSummary") or {}).get("docTokens") or [])}
            missing = list(t.get("missing") or [])
            lab = t.get("run") or ""
            if lab not in before:
                before[lab] = then_out_of_reach(a, store, lab)
            out.setdefault(v["qid"], []).append({
                "run": lab, "status": t["search_outcome"], "missing": missing,
                # A joined field's path is named by its last part (customers.customer_id).
                "named": [x for x in missing if sr_.split_id(x)[2].split(".")[-1] in docs],
                "unchanged": [x for x in missing if before[lab](v["qid"], x)],
                "searched": [x.get("search_text") or "" for e in events for x in search_rows.targets_of(e)
                             if x.get("search_text")]})
    return out


def version_fields(store, subject_id: str, content_hash: str | None = None) -> list[dict] | None:
    """The fields of a Subject's model version (Store.fields_of_version): those Pin stored for it, else
    those stored for another Subject of the same content. An edit that stands directly on the base stands
    on a run's Subject: read by its id alone, its fields were missing, and every field of the edit read
    as one the edit added."""
    return store.fields_of_version(subject_id, content_hash)


def then_out_of_reach(a, store, label: str):
    """(qid, need) -> was this need already out of reach of the searches a stored try sent, on the model
    that try was measured on? Yes when that model had the field (the fields Pin stored for the run's
    Subject) and no search with a target that the try's answerer sent for the question returned it (the
    run's own tool_call events). Then the edit did not change its reach: the answerer found the field
    another way, by listing its source, say. No when the field is new since that model, when a search
    returned it then, or when the run's fields or events cannot be read: the edit is then held to it."""
    from boxes import pin, score_rules as sr_
    sys.path.insert(0, str(HERE.parent.parent / "eval-import" / "scripts"))
    from targets_from_run import first_attempt_calls
    import ledger
    try:
        run = run_dir(a, label)
        subject = pin.subject_of_run(json.loads((run / "run.json").read_text()))
        had = {(f["kind"], f["source"], f["name"])
               for f in version_fields(store, subject.id, subject.content_hash) or []}
        events = ledger.read_jsonl(run / "events.jsonl")
    except (Refused, SystemExit, OSError, ValueError, KeyError, pin.PinRefused):
        return lambda qid, need: False
    returned: dict[str, set[str]] = {}

    def came_back(qid: str) -> set[str]:
        if qid not in returned:
            returned[qid] = {str(e) for c in first_attempt_calls(events, qid)
                             for e in ((c.get("rankedSummary") or {}).get("entityIds") or [])}
        return returned[qid]
    return lambda qid, need: bool(had) and sr_.split_id(need) in had and need not in came_back(qid)


def reach_question(q: dict) -> dict:
    """One aimed question as Propose's rule reads it (propose_rules.unreached): its stored tries, or,
    when no run's own searches were read for it, the one stored check as its only try."""
    return {"qid": q["qid"], "tries": q.get("tries") or [q]}


def reach_words(got: dict | None) -> str:
    """One line on what the search check of an edit read for its aimed questions (reach_check), in
    the search statuses' own words: reached (found or shaky), not reached with the fields that did not
    come back, or what else the status says."""
    if not got:
        return ""
    if not got.get("ran"):
        return f"not run: {got.get('why')}"
    label = lambda k: (score_rules.SEARCH_STATUS_WORDS.get(k) or {}).get("label") or k  # noqa: E731
    quoted = lambda ts: ", ".join(f'"{t}"' for t in ts)  # noqa: E731
    out = []
    for q in got.get("questions") or []:
        tries = q.get("tries") or [q]
        bad = propose_rules.unreached([{"qid": q["qid"], "tries": tries}])
        leads = sorted({n for t in tries for n in t.get("named") or []})
        old = sorted({n for t in tries for n in t.get("unchanged") or [] if n not in (t.get("named") or [])})
        if bad:
            b = bad[0]
            said = (f"NOT reached on {b['tries']} of {b['of']} stored tr{'ies' if b['of'] != 1 else 'y'}: "
                    f"{', '.join(b['missing']) or 'a need of its route'} did not come back, and no description "
                    f"that came back names it" + (f", for {quoted(b['searched'])}" if b["searched"] else ""))
        elif any(t.get("status") in (*propose_rules.REACHED_STATUSES, propose_rules.UNREACHED_STATUS) for t in tries):
            said = (f"reached on every stored try ({len(tries)})"
                    + (f": {', '.join(leads)} did not come back, and a description that came back names it"
                       if leads else "")
                    + (f"{';' if leads else ':'} {', '.join(old)} did not come back, as it did not for these "
                       f"searches before the edit, which the edit is not held to" if old else ""))
        else:
            said = f"{label(q['status'])}" + (f" ({q['why']})" if q.get("why") else "")
        out.append(f"{q['qid']}: {said}" + ("" if q.get("new_route") else " (its routes were not written again)"))
    return "; ".join(out) or "no aimed question was judged"


def reach_gate(a, st: State, c: dict, got: dict) -> None:
    """Stop before an answer run when the searches already sent do not reach a route written again for
    the edit (propose_rules.reach_refusal over reach_check's facts): refused with the field, the
    question, the searches and the fix, or past it with `--why`, once for the candidate, stored on its
    row. Only a question whose routes were written again on this edit is held to it."""
    r = propose_rules.reach_refusal([reach_question(q) for q in got.get("questions") or [] if q.get("new_route")])
    if not r:
        return
    said = f"{c['id']}, before its answer run: {r['said']}"
    if r["check"] in (c.get("kind_gates") or []):
        print(f"# {said} It went past this with a reason, which still holds: "
              f"{(c.get('reach_why') or 'stored on its row')}", file=sys.stderr)
        return
    past_gate(a, r["check"], said, r["fix"],
              kept="The search check it just made is recorded, and the app lists it as a check made before "
                   "the answer run. No answer run was started and nothing was paid.")
    c["kind_gates"] = sorted({*(c.get("kind_gates") or []), r["check"]})
    c["reach_why"] = why_given(a)
    st.save()
    candidate_gate(a, c["id"], r["check"])
    notes(a, c["id"], f"Went past a check of its kind ({GATE_WORDS[r['check']]}): {r['said']} "
                      f"Reason: {why_given(a)}")


def routes_on_answer_path(a, st: State, store, meta: dict, cand: int | None) -> None:
    """Before a candidate's answers are scored, the record holds the golden's routes for the model
    version its run measured (GO7), so Score's route check and search status read them. They were run,
    and written again where the edit asked for it, before the run started (routes_before_answers); a
    version that has none yet, or a question still waiting for the golden agent, is done here. Best
    effort: a check that cannot run says so."""
    from boxes import golden_rules, pin
    s = pin.subject_of_run(meta)
    oc = (st.get("candidates") or {}).get(str(cand)) if cand is not None else None
    lines = golden_routes_routes_for(a.set_dir, s.content_hash)
    waiting = [q for q, x in lines.items() if x.get("action") == golden_rules.AWAITING_REWRITE]
    if store.routes_of(None, s.id) is not None and not lines:
        return
    try:
        base_run = run_dir(a, base_check(st)[1][0])
        base = pin.subject_of_run(json.loads((base_run / "run.json").read_text()))
    except (Refused, SystemExit, OSError, ValueError, IndexError) as exc:
        print(f"# the golden routes were not checked on the edit: {str(exc).splitlines()[0]}", file=sys.stderr)
        return
    try:
        fields, _ = pin.fields(pin.server_of(a.set_dir))
    except (Refused, SystemExit, OSError, ValueError, IndexError, pin.PinRefused) as exc:
        if not lines or waiting:
            print(f"# the golden routes were not checked on the edit: {str(exc).splitlines()[0]}",
                  file=sys.stderr)
            return
        fields = None
    if lines and not waiting:
        keep_edit_routes(a, st, store, base, s, fields, oc)
        return
    golden_routes_after_edit(a, st, store, base, s, fields, oc)


def routes_from_right_answers(a, st: State, store, run: pathlib.Path, meta: dict) -> None:
    """Before a finished answer run is scored: each RIGHT answer whose final query read a source and
    fields that are not a route of its question yet gets that pair kept as a route, when a script finds
    the golden's value in the query's rows on the model the run measured (golden_routes.add_answer_routes).
    Free: one query per new pair, no agent. So the search measure reads every way a right answer was
    reached, not only the one the golden agent wrote (score_rules, "the search outcome"). Which answers
    are right is Score's: the run is scored once here, storing nothing, to read it. Best effort: when the
    model server no longer serves the version the run measured, or cannot be read, nothing is added and
    the line says so. A held-out question is counted, never named."""
    from boxes import chain, golden_rules, measure_rules, pin, score_answer
    import golden_routes
    try:
        s = pin.subject_of_run(meta)
        server = golden_routes.Server(a.set_dir, s.publisher or None)
        if server.content_hash() != s.content_hash:
            print(f"# no route was read from {run.name}'s right answers: the model server no longer serves "
                  f"the version it measured ({s.content_hash[:12]}).", file=sys.stderr)
            return
        w = pin.workload(a.set_dir)
        m, sc, _ = chain.run_scorecard(a.set_dir, run, w, score_answer.goldens(a.set_dir, w.id), s, store)
        have = store.routes_of(None, s.id) or pin.routes(a.set_dir, w, s)
    except (Refused, SystemExit, OSError, ValueError, KeyError, IndexError, AttributeError, pin.PinRefused) as exc:
        print(f"# no route was read from {run.name}'s right answers: {str(exc).splitlines()[0]}", file=sys.stderr)
        return
    lines = {it["qid"]: it for it in have.items}
    items = {it["qid"]: it for it in m.items}
    answers = []
    for v in sc.items:
        if v.get("try_outcome") not in score_rules.RIGHT_OUTCOMES:
            continue
        final = measure_rules.final_record(((items.get(v["qid"]) or {}).get("event") or {}).get("query_records") or [])
        if not final or not final.get("source") or not final.get("query") or not final.get("fields"):
            continue
        known = {golden_rules.route_key(r) for _, r in score_rules.usable_routes(lines.get(v["qid"]))}
        if golden_rules.route_key(final) not in known:
            answers.append({"qid": v["qid"], "query": final["query"], "from": run.name})
    if not answers:
        return
    try:
        res = golden_routes.add_answer_routes(a.set_dir, server, answers)
    except (SystemExit, OSError, ValueError, KeyError) as exc:
        print(f"# no route was read from {run.name}'s right answers: {str(exc).splitlines()[0]}", file=sys.stderr)
        return
    if res["added"]:
        keep_routes(a, store, s)
    working = {q for q, sp in case_splits(a.set_dir).items() if sp in WORKING_SPLITS}
    for line in golden_routes.answers_words(res, working):
        print(f"# routes from {run.name}'s right answers (free): {line}", file=sys.stderr)


def golden_routes_routes_for(set_dir: pathlib.Path, content_hash: str) -> dict:
    """The set's routes lines for one model version (golden_routes.routes_for)."""
    import golden_routes
    return golden_routes.routes_for(set_dir, content_hash)


def route_copies(a, store, s) -> None:
    """Before the routes of a served model version are read: each route's copies, when the package
    publishes a source built on a route's source and the route's line has none yet
    (golden_routes.fill_copies). Free: it runs each such route once on each copy and asks no agent. The
    record then keeps the Routes value again (keep_routes), so Score reads the copies. Best effort: a
    check that cannot run says so, and the copies are then not read (a field on a copy is a miss). A copy
    the server could not be asked about is stored `unchecked` and asked again the next time."""
    import golden_routes
    try:
        server = golden_routes.Server(a.set_dir, s.publisher)
        # Read from the model's files first, which asks no server: with no source built on another,
        # nothing can be a copy.
        if not any(d.get("parent") for d in golden_routes.declared_sources(server).values()):
            return
    except (SystemExit, OSError, ValueError, KeyError):
        return   # no [model] to read: the routes are then read as they are
    try:
        if server.content_hash() != s.content_hash:
            return
        res = golden_routes.fill_copies(a.set_dir, server)
    except (SystemExit, OSError, ValueError, KeyError) as exc:
        print(f"# the routes were not run on the copies of their sources: {str(exc).splitlines()[0]}",
              file=sys.stderr)
        return
    if not res["checked"]:
        return
    keep_routes(a, store, s)
    # What is true of the package, and what the routes gave on those sources (golden_routes.copies_words).
    # Only a working question is named with how its route did there.
    splits = case_splits(a.set_dir)
    working = {q for q, sp in splits.items() if sp in WORKING_SPLITS}
    print("# the package publishes a source built on a route's source, so each such route was run there "
          "(free): a field search returns only on that source is read by what the route gives there.",
          file=sys.stderr)
    for line in golden_routes.copies_words(res, working):
        print(f"#   {line}", file=sys.stderr)


def keep_routes(a, store, s):
    """The Routes value of one model version, built from the set's routes files (pin.routes) and stored
    when the record does not hold that very value yet: the files are where routes are written, so a
    question the golden agent wrote again since is read from there."""
    from boxes import pin
    r = pin.routes(a.set_dir, pin.workload(a.set_dir), s)
    have = store.routes_of(None, s.id)
    if r.items and (have is None or have.id != r.id):
        store.write_routes(r)
    return r


def store_set_routes(a, src: pathlib.Path, target: str, wf: str = "", only: list[str] | None = None) -> int:
    """Store the routes the set folder `src` holds (those of the questions in `only`, when given) that the record
    does not hold yet, and return how many questions had one to store. A route is stored here when it is made or
    when its set is, not first when a run measures its model version: a machine that starts from storage would
    pay the golden agent for it again. No run measured it, so its Routes value names no Workload and no Subject:
    its content hash says which model version it is of. Storing the same set again stores nothing."""
    from boxes import pin, store as box_store, values
    import golden_routes
    as_stored = lambda items: {json.dumps(x, sort_keys=True) for it in items  # noqa: E731
                               for x in box_store.route_items(box_store.route_rows([it], {}))}
    of = {str(r["routes_id"]): r.get("content_hash") for r in stored_rows(a, "routes") if r.get("target") == target}
    rows: dict[str, list[dict]] = {}
    for r in stored_rows(a, "route"):
        if r["routes_id"] in of:
            rows.setdefault(r["routes_id"], []).append(r)
    have: dict[str, set[str]] = {}
    for rid, rs in rows.items():
        have.setdefault(of[rid], set()).update(as_stored(box_store.route_items(rs)))
    w = pin.workload(src)
    done: set[str] = set()
    for model in sorted({x["model"] for x in golden_routes.read_routes(src) if x.get("model")}):
        items = [it for it in pin.route_items(src, w, model)
                 if (only is None or it["qid"] in only) and not as_stored([it]) <= have.get(model, set())]
        if items:
            box_store.Store(a.out, target, quiet=False, workflow_run_id=wf).write_routes(
                values.Routes(workload_id="", subject_id="", content_hash=model, items=items))
            done |= {it["qid"] for it in items}
    return len(done)


edit_stands_on = loop_rules.edit_stands_on
def routes_on_edit(a, st: State, store, base, content_hash: str, publisher: str, fields: list | None,
                   cand: dict | None) -> dict | None:
    """After an edit is served, and before anything is scored on it, the golden's routes for its model
    version, in the set's routes files (GO7). A script runs every stored route on it
    (golden_routes.rerun): one that still gives the value carries over; one that no longer runs, or a
    value that moved, is listed. When the edit changed the model's fields, the routes of the questions it
    aims at are written again by the golden agent and checked by the script (golden_routes.rewrite, one
    paid agent call inside the run's budget): the model may now define a term the old routes said it
    lacked, and a carried route would still say "nothing to find" and call the model's new field "another
    route". A question whose new routes do not give the golden's value keeps none, so its route check
    reads "not checked". No golden changes: routes are not part of its fixed part, so no question is set
    aside. A check that cannot run says so and stops nothing; the budget does stop it."""
    from boxes import golden_rules
    import golden_routes
    key = lambda fs: {(f.get("source"), f.get("name"), f.get("kind")) for f in fs or []}  # noqa: E731
    cand = cand or {}
    on = edit_stands_on(st, base, cand)
    before = version_fields(store, on[0]["subject"], on[0].get("model"))
    # Whether the edit changed the model's fields is read once, here, by Propose's rule
    # (propose_rules.search_reach): it says whether the routes are written again and whether the
    # search check runs before the answer run (search_before_answers).
    known = before is not None and fields is not None
    changed, why = propose_rules.search_reach(
        cand.get("edit_kind") or "", key(before) != key(fields) if known else None,
        # A curate edit that publishes fewer sources takes fields out and adds none: nothing to write again.
        only_removed=known and key(before) != key(fields) and not (key(fields) - key(before)))
    sig = hashlib.sha256(json.dumps(sorted(map(list, key(fields)))).encode()).hexdigest()[:16] if fields else ""
    was = cand.get("routes_checked") or {}
    # An edit served again with the same fields as when its routes were last written (a description
    # changed, say): those routes are run on it and carried, and the golden agent is not paid twice.
    again = bool(changed and sig and was.get("fields") == sig and was.get("model") != content_hash
                 and (cand.get("routes") or {}).get("written"))
    aims = list(cand.get("targets") or [])
    try:
        server = golden_routes.Server(a.set_dir, publisher)
        res = golden_routes.rerun(a.set_dir, server, aims=aims if changed and not again else None,
                                  changed_by="loop",
                                  from_model=[*([was["model"]] if again else []), *(x["model"] for x in on)])
    except (SystemExit, OSError, ValueError) as exc:
        print(f"# the golden routes were not checked on the edit: {str(exc).splitlines()[0]}", file=sys.stderr)
        return None
    res.update(changed=changed, stands_on=on[0]["subject"])
    if cand:
        cand["routes_checked"] = {"model": content_hash, "changed": changed, "why": why, "fields": sig}
        st.save()
    got = None
    if res["ask"]:
        budget_refusal(a, st, golden_rules.ROUTES_REWRITE_USD,
                       f"the golden agent's rewrite of the routes of {len(res['ask'])} question(s) on the edit")
        work = a.out / "golden-agent" / f"{cand.get('id') or 'edit'}_{content_hash[:12]}"
        try:
            got = golden_routes.rewrite(a.set_dir, server, res["ask"], work,
                                        by=f"golden agent, after {cand.get('id') or 'an edit'}")
        except (SystemExit, OSError, ValueError) as exc:
            got = {"asked": res["ask"], "written": {}, "not_written": res["ask"], "flagged": [],
                   "cost_usd": 0.0, "transcript": "", "error": str(exc).splitlines()[0]}
        # No run holds this spend, so the run's total adds it from here (spent_usd).
        spend(a, st, "golden_routes", got.get("cost_usd"), (cand or {}).get("id") or "",
              estimated=got.get("cost_estimated_usd"))
        res["rewrite"] = got
        if cand:
            earlier = (cand.get("routes") or {}).get("cost_usd") or 0
            cand["routes"] = {"asked": got["asked"], "written": got["written"], "model": content_hash,
                              "not_written": got["not_written"], "work": str(work),
                              "cost_usd": round(float(earlier) + float(got.get("cost_usd") or 0), 4)}
            if cand.get("id"):
                candidate_update(a, cand["id"], routes_written=",".join(sorted(got["written"])))
        st.save()
    print(f"# golden routes on the edit: {len(res['carried'])} carried over"
          + (f", {len(res['settled'])} already settled on this model version" if res["settled"] else "")
          + ("; the edit changed the model's fields" if changed else "")
          + ("; its fields are the ones its routes were written for, so those routes were run again and none "
             "was asked of the golden agent" if again else ""), file=sys.stderr)
    splits = case_splits(a.set_dir)
    if got:
        cost = "" if got.get("cost_usd") is None else f" (${float(got['cost_usd']):.2f})"
        may = [q for q in got["written"] if splits.get(q, "") in WORKING_SPLITS]
        print(f"#   the golden agent wrote the routes of {len(got['written'])} of {len(got['asked'])} aimed "
              f"question(s) again{cost}, each checked to give its golden's value: "
              + (", ".join([*(f"{q} ({got['written'][q].replace('_', ' ')})" for q in may),
                            *([f"{len(got['written']) - len(may)} held out"] if len(may) < len(got["written"]) else [])])
                 or "none"),
              file=sys.stderr)
        if got["not_written"]:
            print(f"#   NOT written again: {named_questions(a, got['not_written'])}"
                  + (f" ({got['error']})" if got.get("error") else "")
                  + ". Their route check reads \"not checked\" on this edit. R measure asks the golden agent "
                    "again only when the edit's fields change; with the same fields it runs the routes it has "
                    "and asks nobody. To have them written: "
                    f"R exec -- SCRIPT golden_routes.py rewrite --set {shlex.quote(str(a.set_dir))} "
                    + qid_words(a, got["not_written"]), file=sys.stderr)
    flags = [*(got or {}).get("flagged", []), *res["flagged"]]
    may = [f for f in flags if splits.get(f.split(":", 1)[0], "") in WORKING_SPLITS]
    for f in may:
        print(f"#   {f}", file=sys.stderr)
    if len(may) < len(flags):
        print(f"#   {len(flags) - len(may)} held-out question(s) with something to act on", file=sys.stderr)
    return res


def keep_edit_routes(a, st: State, store, base, s, fields: list | None, cand: dict | None) -> None:
    """The record's copy of an edit's routes: its Subject, the fields it serves, and the Routes value
    built from the set's routes files (keep_routes). The candidate notes where it was measured and what
    it stands on: the next edit's routes start from here, and the overfit note reads which fields the
    edit added."""
    from boxes import pin
    try:
        if not store.rows("subject", subject_id=s.id):
            store.write_subject(s)
        store.keep_subject_fields(s.id, fields)
        keep_routes(a, store, s)
    except (pin.PinRefused, OSError, ValueError) as exc:
        print(f"# the edit's routes were not kept in the record: {str(exc).splitlines()[0]}", file=sys.stderr)
    if cand:
        cand.update(model=s.content_hash, subject=s.id, stands_on=edit_stands_on(st, base, cand)[0]["subject"])
        st.save()


def golden_routes_after_edit(a, st: State, store, base, s, fields: list | None, cand: dict | None) -> dict | None:
    """The golden's routes for an edit's model version, run and written again where the edit asks for it
    (routes_on_edit), then kept in the record for Score (keep_edit_routes)."""
    res = routes_on_edit(a, st, store, base, s.content_hash, s.publisher, fields, cand)
    if res is not None:
        keep_edit_routes(a, st, store, base, s, fields, cand)
    return res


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
        if plan.get(side) and plan["done"][side] < rerun_count(plan, side):
            return side, plan["done"][side] + 1
    return None


def rerun_count(plan: dict, side: str) -> int:
    """How many reruns a round holds on a side: decide_rules.rerun_plan's,
    or RERUNS for a plan made before it was stored."""
    tries = (plan.get("tries") or {}).get(side)
    return len(tries) if tries is not None else RERUNS


def rerun_questions(plan: dict, side: str, i: int) -> list[str]:
    """The questions rerun i of a round reruns on a side."""
    tries = (plan.get("tries") or {}).get(side)
    return list(tries[i - 1]) if tries else list(plan[side])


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
    taken = {r["run_id"] for r in read_rows(a.out, "measurement", workflow_run_id=st.wf)}
    label = rerun_label(st.wf, n, plan["round"], side, i, taken)
    run = run_dir(a, label)
    under = base_candidate_of(st, c) if side == "baseline" else None
    model = ("the candidate: the editable copy with this candidate's edit" if side == "candidate" else
             f"the base: the model with every kept edit, through {under['id']}, without this candidate's edit"
             if under else
             "the base: the published model, without any edit of this workflow run (the keep rule compares "
             "this candidate with the baseline check)" if c.get("base_candidate") and base_is_origin(st, n) else
             "the base: the model this candidate started from, without its edit")
    qs = rerun_questions(plan, side, i)
    print(f"# rerun {i} of {rerun_count(plan, side)}, round {plan['round']}, on {model}. Serve it before this run.",
          file=sys.stderr)
    budget_refusal(a, st, len(qs) * answer_cost(a), f"rerun {i} on the {side}")
    words = with_cap(a, [*eval_run(a, label), "--skip-golden-check",
                         "--no-coverage", "--parallel", "5", "--recover", "--only", ",".join(qs), *extra],
                     len(qs))
    rc = 0
    task = st.task()
    set_aside_bound(a, label, "R measure --rerun again")
    moved_run_guard(a, st, run, label, "R measure --rerun again")
    set_aside_unfinished(a, run, len(qs))
    if not (run / "run.json").is_file():
        seq = st.next_seq()
        st.save()
        words_ = (f"Rerun {i} of {rerun_count(plan, side)} for candidate {n}, round {plan['round']}, on "
                  + ("the candidate" if side == "candidate" else "its base"))
        write_step(a, st, seq, "started", task, command=True, run_id=label, label=words_)
        rc = answer_run(a, st, words, run, seq, task, label, words_, "R measure --rerun again")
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
                           selection="rerun", params={"requested": "rerun", "members": len(qs)})
    if s["status"] != "complete":
        st.save()
        paid = stopped_after_paying(a, run, len(qs))
        print(f"# {label} is {s['status']!r}, not complete: it does not count. "
              + (f"{paid[0]} Do not run R measure --rerun yet. Fix: {paid[1]}." if paid else
                 "R measure --rerun runs it again, or R check --abandon drops the check."), file=sys.stderr)
        return rc or 1
    c.setdefault("reruns", {"baseline": [], "candidate": []})[side].append(label)
    plan["done"][side] += 1
    after = next_rerun(c)
    print("# reruns of round {} done. Next: R decide".format(plan["round"]) if not after else
          f"# next: R measure --rerun ({after[0]} {after[1]} of {rerun_count(plan, after[0])})", file=sys.stderr)
    st.save()
    return 0


def proxy_guard(a, role: str) -> None:
    """A confirm replay on this machine measures tables this machine built. A
    model server whose connections proxy to a host (`type: "publisher"`) holds
    no table of its own: the host builds them, after a person publishes, and
    the confirm runs there. A confirm that names the host's packages
    (--candidate-package, --baseline-package) is that host's, and passes."""
    if role != "confirm" or getattr(a, "candidate_package", None) or getattr(a, "baseline_package", None):
        return
    try:
        import config
        cfg = config.load(a.set_dir)
    except Exception:  # noqa: BLE001 -- no readable eval.toml: served_guards said so
        return
    if not cfg.path:
        return
    base, env = cfg.model_publisher(), cfg.get("model", "environment")
    try:
        conns = publisher_rest.get_json(base, f"api/v0/environments/{env}/connections")
    except (OSError, ValueError):
        return  # unread: the confirm still says whether any stored table answered
    proxies = sorted(str(c.get("name")) for c in conns or [] if isinstance(c, dict) and c.get("type") == "publisher")
    if proxies:
        raise Refused(f"{env} on {base} reaches its data through a proxy to a host ({', '.join(proxies)}), so "
                      f"the candidate's tables are the host's, and a confirm here would measure the model as "
                      f"it was.", "leave it predicted; once a person publishes it, confirm on the host (R measure "
                      "--confirm <candidate> --candidate-package <test package> --baseline-package <target>)")


# What a latency decision reads of a candidate that is not open in this state: its base replay, the other
# replays of the unchanged model its noise is measured over, the workload file its base replayed, and the
# queries it aimed at. `target`, `last` and `kind` are read by R candidate-status and R show.
PIN_FIELDS = ("baseline", "target", "last", "kind", "noise_runs", "workload", "targets")
# The tables that hold them (rebuild_opened, rebuild_candidates, rebuild_replays).
PIN_TABLES = ("candidate", "candidate_target", "candidate_event", "candidate_run", "measurement", "decision",
              "option")


def candidate_pin(c: dict, target: str | None) -> dict:
    """PIN_FIELDS of candidate `c` as a state holds it. The one projection: the next run's `known` (R begin),
    the record's reading (stored_pin) and a test of a resume all make it here."""
    return {"baseline": c.get("baseline"), "target": target, "last": c.get("last"), "kind": c.get("kind"),
            "noise_runs": c.get("noise_runs"), "workload": c.get("workload"),
            # The queries it aimed at: its confirm in a later run is kept only for a gain on them
            # (decide_rules.measured_gain).
            "targets": list(c.get("targets") or [])}


def record_rows(a, table: str, wf: str) -> list[dict]:
    """One workflow run's rows of `table` as R can read them here, one row a key as a resume reads them
    (read_rows): the local store's, then this out folder's, which holds the newer copy of a row."""
    dirs = [a.out]
    try:
        where = storage(a)
        if where["kind"] == "local":
            dirs.insert(0, where["dir"])
    except Refused:
        pass
    keys, out = kind_of(table)[0], {}
    for d in dirs:
        if pathlib.Path(d).is_dir():
            for r in read_rows(pathlib.Path(d), table, workflow_run_id=wf):
                out[tuple(r.get(k) for k in keys)] = r
    return list(out.values())


def stored_pin(a, cid: str) -> dict:
    """What the record holds of a candidate this state does not know (its state.json was lost, or another
    run was resumed since it was opened): PIN_FIELDS, rebuilt from the rows of the workflow run that opened
    it by the functions a resume of that run calls (rebuild_opened, rebuild_candidates, rebuild_replays).
    So a decision made from the record reads the aims, the base and the noise replays a decision made from
    the state reads. {} when the record holds no base replay of it."""
    wf = cid.rsplit("_c", 1)[0]
    R = {t: record_rows(a, t, wf) for t in PIN_TABLES}
    st = State()
    st.update(workflow=wf, candidates={}, checks={})
    events = rebuild_opened(st, R)
    rebuild_candidates(st, R, events)
    rebuild_replays(st, R, events, measure_rules.voided_measurements(record_rows(a, "measurement_void", wf)))
    c = next((c for c in st.cands().values() if c["id"] == cid), None)
    if c is None or not c.get("baseline"):
        return {}
    target = next((r.get("target") for r in R["candidate"] if r.get("candidate_id") == cid and r.get("target")), None)
    return candidate_pin(c, target)


def measure_latency(a, st: State, role: str, cand: int | None, cid: str, extra: list[str]) -> int:
    if a.quick or a.slice:
        raise Refused("--quick and --slice are for quality runs.", "drop them")
    proxy_guard(a, role)
    if (getattr(a, "baseline_package", None) or getattr(a, "baseline_version", None)) and role != "confirm":
        raise Refused("--baseline-package and --baseline-version are the baseline a confirm replay is "
                      "compared with.", "R measure --confirm <candidate> --baseline-package <package>")
    if (getattr(a, "candidate_package", None) or getattr(a, "candidate_version", None)) and role != "confirm":
        raise Refused("--candidate-package and --candidate-version name where a published candidate is "
                      "served, for its confirm replay.",
                      "R measure --confirm <candidate> --candidate-package <test package>")
    mine = st.cands().get(str(cand)) if role == "confirm" and cid.startswith(st.wf + "_c") else None
    pinned = (mine or st.get("known", {}).get(cid) or stored_pin(a, cid)) if role == "confirm" else {}
    # A confirm replays the workload its base replayed, unless one is named. The record holds that file's
    # path on the machine that measured the base: when it is not here, R says so and names the fix.
    was = pinned.get("workload")
    if not a.workload and was and not pathlib.Path(was).is_file():
        raise Refused(f"{cid}'s base replayed the workload {was}, which is not on this machine, so its confirm "
                      f"would replay other queries than its base.",
                      f"R measure --confirm {cid} --workload <that file here>")
    workload = a.workload or was or a.set_dir / "workload.jsonl"
    if not pathlib.Path(workload).is_file():
        raise Refused(f"there is no workload at {workload}, so a latency replay has no query to time.",
                      'write it from the logs (workload_from_logs.py, workflows/measure-latency.md "The workload"), '
                      'or by hand, one query a line: {"qid": "by_category", "count": 1, "query": '
                      '"run: order_items -> by_category", "modelPath": "storefront.malloy"}; then R measure '
                      '--workload <file>')
    if role == "baseline" and st.task() == "improve-latency":
        kept_model_guard(a, st)
    st["replay_n"] = int(st.get("replay_n", 0)) + 1
    label = latency_label(st.wf, st["replay_n"])
    base = None
    if role == "confirm":
        if mine and mine.get("option"):
            # The finished edit: its declared tables are the option's.
            option_checks(a, st, mine["option"], mine.get("base_tree") or mine.get("base_commit"), finished=True)
        base = pinned.get("baseline")
        if getattr(a, "baseline_package", None) or getattr(a, "baseline_version", None):
            # The untouched package (or version) on the same host, replayed
            # now, right before the candidate: the two run side by side on
            # the same data, which an old baseline cannot. A rewritten
            # workload holds the candidate's new query text, which the
            # untouched package cannot run: it replays the set's own.
            base = side_by_side_baseline(a, st, label, a.set_dir / "workload.jsonl"
                                         if getattr(a, "rewritten", None) else workload, extra)
            if base is None:
                return 1
            write(a.out, "candidate_run", f"{base}_{role_code(role, cand)}", [{
                **base_row(st), "candidate_id": cid, "run_id": base, "role": "beside_confirm",
                "paired_with": label}])
    else:
        # A base replay is compared with the one before it, which prints how
        # each query moved with nothing changed: its noise.
        base = st.get("baseline_replay")
    if role == "confirm" and not base:
        # With no baseline the replay compares nothing, and an empty
        # comparison would read as confirmed.
        raise Refused(f"{cid} has no baseline replay known here, so its confirm would compare nothing.",
                      "confirm a candidate this out folder opened, or replay the untouched package beside it "
                      "with --baseline-package <package>")
    # A candidate published as its own package (or a version not made
    # latest) is replayed there. These come after `extra`, because
    # query_replay keeps the last --package it is given.
    served = [*(["--package", a.candidate_package] if getattr(a, "candidate_package", None) else []),
              *(["--target-version", a.candidate_version] if getattr(a, "candidate_version", None) else [])]
    if base and run_dir(a, base).is_dir():
        # The baseline's folder, as the replay below is written to: a bare
        # label is looked up under eval.toml's workdir, not --workdir.
        base = str(run_dir(a, base))
    words = ["EVAL", "query-replay", "--set", str(a.set_dir), "--queries", str(workload), "--label", label,
             "--out", str(run_dir(a, label)),
             # No --repeats: the replay reads [performance] repeats (measure_rules.repeats).
             "--cold", *(["--baseline", base] if base else []),
             # A confirm's one tally is the keep rule's, with each query's
             # noise (decision_line): the replay leaves its own out.
             *(["--no-tally"] if role == "confirm" else []),
             *(["--rewritten", a.rewritten] if getattr(a, "rewritten", None) and base else []),
             *extra, *served]
    st.save()
    rc, _, seq = command_step(a, st, words, run_id=label, label={
        "baseline": "Baseline replay", "confirm": f"After: candidate {cand} built and replayed"}.get(role, "Replay"))
    run = run_dir(a, label)
    if rc == 3:
        return 3
    if not (run / "run.json").is_file():
        st.save()
        return rc or 1
    base_name = pathlib.Path(base).name if base else None
    sc = record_measurement(a, st, run, seq, "latency", role, cand, cid, base=base_name,
                            workload=str(workload))["scorecard"]
    # The confirm's Comparison is stored whatever the run's status: the app
    # shows each query before and with the candidate.
    beside_pkg = bool(getattr(a, "baseline_package", None) or getattr(a, "baseline_version", None))
    # The confirm decided, by the one path (confirm_decision: Compare, then Decide, both stored). Its aims
    # are this run's candidate's, or the ones an earlier run recorded for it (`known`): never another
    # candidate's of the same number. With none known, the workload's typical query decides.
    c_value, cmp_, result, reason, cmp_error = confirm_decision(
        a, st, run, sc, base_name, cid, beside_pkg, None if beside_pkg else pinned.get("noise_runs"),
        pinned.get("targets") or []) if role == "confirm" else (None, None, None, None, None)
    if role == "confirm":
        st["confirm_n"] = st["replay_n"]
        if mine is not None:
            mine["confirm_replay"] = label
    if role == "baseline":
        status = replay_status(run)
        if status != "complete":
            # A replay that did not finish is never the base: the next replay would refuse to compare with it
            # (query_replay.unlike_baseline), and an ordinary retry would be stuck. It stays a run.
            st["incomplete_replays"] = [*(st.get("incomplete_replays") or []), label]
            st.save()
            base_now = st.get("baseline_replay")
            print(f"# replay {label} is {status}: too many of its queries errored, so it timed the harness, not "
                  f"the model. It is kept as a run and is not the base"
                  + (f", which is still {base_now}" if base_now else "")
                  + ". Fix what its first error names, then R measure again.", file=sys.stderr)
            return rc or 1
        st["baseline_replay"] = label
        if st.task() == "improve-latency":
            st["base_replays"] = [*(st.get("base_replays") or []), label]
            st["base_n"] = st["replay_n"]
            st.setdefault("replay_workloads", {})[label] = str(workload)
    if role == "confirm" and reason == "aborted":
        # Too many queries errored (measure_rules.run_status, read by the keep
        # rule from the replay's Scorecard): the host did not answer, so too
        # little was compared. That says nothing about the candidate's
        # answers; it stays undecided. The stored reason keeps its old word,
        # `aborted`.
        print(f"# candidate {cid} is undecided: most queries in its confirm replay errored, so too few "
              f"answers were compared. Fix what the first error names (often the host is not serving the "
              f"package yet) and run R measure --confirm {cid} again.", file=sys.stderr)
        undecided(a, st, cand, cid, "aborted")
        st.save()
        return rc or 1
    if role == "confirm" and reason == "simulated":
        # Under simulated materialization no table exists: every time is live
        # and every answer came from the warehouse, so a same-answers verdict
        # would confirm tables that were never read. The keep rule says so
        # (the Scorecard's `simulated` total, measure_replay.simulated).
        print(f"# candidate {cid} is undecided: its confirm replay {label} ran on a server with "
              f"--materialize-simulate, which builds no table, so it measured nothing of the "
              f"candidate. Restart the model server without --materialize-simulate, build the "
              f"candidate's tables, and run R measure --confirm {cid} again.", file=sys.stderr)
        undecided(a, st, cand, cid, "simulated")
        st.save()
        return 1
    if role == "confirm":
        # The one latency keep rule (boxes/decide_rules.latency_keep), as
        # confirm_decision read it above: kept only when a stored table
        # answered the queries the candidate was aimed at, no answer changed,
        # every answer was checked, no query is slower beyond the band, and a
        # query it was aimed at got measurably faster.
        cmp_ = cmp_ or {}
        if result in ("kept", "dropped") or reason == "no_measured_gain":
            # No measured gain prints its numbers too: the conductor reads which query moved how far.
            line = decision_line(cid, result, reason, cmp_, c_value)
            print(line, file=sys.stderr)
            notes(a, cid, line.removeprefix("# "))
        if result == "kept" and str(cand) in st.cands() and cid.startswith(st.wf):
            # The kept model is the base now: this replay is its first, and the
            # next candidate needs one more beside it (base_pair).
            st["base_replays"], st["baseline_replay"], st["base_n"] = [label], label, st["replay_n"]
            record_tree(a, st, st.cands()[str(cand)])
            st.setdefault("replay_workloads", {})[label] = str(workload)
        if reason == "none_from_storage":
            # The replay ran on the live tables only, so it measured the model
            # as it was: its answers and times say nothing about the candidate.
            try:
                ext = json.loads((run / "summary.json").read_text()).get("as_of_extended") or []
            except (OSError, ValueError):
                ext = []
            print(f"# candidate {cid} is undecided: none of its tables answered a query it was aimed at in its "
                  f"confirm replay {label}, so it measured the model as it was, not the candidate. Likely causes: "
                  f"the build has not finished yet; --as-of extended a query's source, which no stored table "
                  f"can answer (summary.json as_of_extended" + (f" ({', '.join(ext[:8])})" if ext else "")
                  + f"); or the router refused the tables (each row's path in results.jsonl says why). "
                  f"Fix the cause and run R measure --confirm {cid} again.", file=sys.stderr)
            undecided(a, st, cand, cid, "none_from_storage")
            st.save()
            return rc or 1
        if cmp_error:
            # An error carries no evidence, so it is never read as kept.
            print(f"# candidate {cid} is undecided: {cmp_error}. Replay it again (R measure --confirm {cid}).",
                  file=sys.stderr)
            notes(a, cid, f"Undecided: {cmp_error}.")
        if result == "undecided":
            undecided(a, st, cand, cid, reason)
            if reason == "answerer_unknown":
                print(f"# candidate {cid} is undecided: the host reported neither servedFrom nor a path for the "
                      f"queries it was aimed at in confirm replay {label}, so nothing shows a table answered them. "
                      f"Replay on a host that reports what answered.", file=sys.stderr)
            elif reason == "aim_not_measured":
                blind = decide_rules.aims_not_measured(cmp_, pinned.get("targets") or [])
                print(f"# candidate {cid} is undecided: its confirm replay did not measure {', '.join(blind)}, "
                      f"which it was aimed at, so nothing shows how its tables answer "
                      f"{'it' if len(blind) == 1 else 'them'}. Replay every query it aimed at, with no --only or "
                      f"--slice that leaves one out (R measure --confirm {cid}).", file=sys.stderr)
            elif reason == "no_measured_gain":
                print(f"# candidate {cid} stays undecided, not dropped: its answers held and nothing got slower. "
                      f"Replay it again when the machine is quiet (R measure --confirm {cid}), or R reject it when "
                      f"its tables do not make the queries it aimed at faster.", file=sys.stderr)
            elif reason not in ("compare_unreadable", "data_moved"):
                print(f"# candidate {cid} is undecided: {decide_rules.REASON_WORDS[reason]}.", file=sys.stderr)
        else:
            event(a, st, cid, result, target=st.get("target"), **({"reason": reason} if reason else {}))
            if str(cand) in st.cands() and cid.startswith(st.wf):
                st.cands()[str(cand)]["last"] = result
                # The edit as its confirm decided it; record_commits adds the commit later.
                record_change(a, st, st.cands()[str(cand)])
        if cmp_.get("rewritten"):
            print(f"# {len(cmp_['rewritten'])} rewritten callers were compared with the baseline's rows for "
                  f"their old text ({_qids(cmp_['rewritten'])})", file=sys.stderr)
        if cmp_.get("query_changed"):
            print(f"# {len(cmp_['query_changed'])} queries changed text and were not compared "
                  f"({_qids(cmp_['query_changed'])}): replay the baseline's workload, or, for callers the "
                  f"candidate rewrote on purpose, name them with --rewritten", file=sys.stderr)
        if reason in ("rows_changed", "query_failed", "answers_unchecked"):
            print(refusal_message(cid, run, cmp_), file=sys.stderr)
        if cmp_.get("set_aside"):
            print(f"# {len(cmp_['set_aside'])} queries were set aside because their source's data moved since the "
                  f"baseline ({_qids(cmp_['set_aside'])}): not compared and not timed"
                  + ("; the candidate was aimed at one, so it is undecided" if reason == "data_moved" else "")
                  + ". Replay the baseline and the candidate at the same time, right after a refresh, to settle "
                    "them.", file=sys.stderr)
    st.save()
    return rc


# Publisher's INHERITED_FILTER_UNVERIFIED 403 names one reason class at the end
# of its message (`...; reason: <class>)`, packages/server/src/errors.ts,
# INHERITED_FILTER_WHY). Every class says "could not be verified here", and only
# `unresolved_declaration` is fixed by an import, so the advice goes by class.
INHERITED_FILTER_ADVICE = {
    "redefined_field": "a field the inherited filter reads is defined again between the source that "
                       "declares it and this one (rename:, except: or a new definition), so Publisher "
                       "cannot show the table keeps the filter. An import does not fix it: keep that "
                       "field's definition on the way down, or leave this source's queries off the table.",
    "unrecorded_join": "the inherited filter reads through a join whose inputs are not recorded, so "
                       "Publisher cannot show the table keeps it. An import does not fix it: read the "
                       "server log for the filter and the join.",
    "resolution_bound": "the inherited filter is nested past the depth Publisher's check follows, or its "
                        "proof leads back to itself. An import does not fix it: read the server log for "
                        "the filter and flatten the chain of sources it comes through.",
    "check_failed": "Publisher's check itself failed unexpectedly: neither the edit nor the model is "
                    "shown wrong. Read the server log for the error and report it.",
}


def inherited_filter_reason(error: str | None) -> str | None:
    """The reason class of a 403 INHERITED_FILTER_UNVERIFIED (a filter the
    source inherits could not be verified on it), `unknown` when the error is
    one but names no class (a cut-off message), None when it is not one."""
    e = error or ""
    if "403" not in e or not ("INHERITED_FILTER_UNVERIFIED" in e or "could not be verified here" in e):
        return None
    m = re.search(r"reason: ([a-z_]+)\)", e)
    return m.group(1) if m else "unknown"


def _qids(xs: list[str]) -> str:
    return ", ".join(xs[:8]) + (f" and {len(xs) - 8} more" if len(xs) > 8 else "")


def refusal_message(cid: str, run: pathlib.Path, cmp_: dict) -> str:
    """Why a confirm replay refused the candidate, one line per cause
    (decide.replay_lists sets `blocked` for each): rows that changed (a wrong
    answer), queries that failed (each Publisher refusal named by its class),
    queries the baseline ran and this replay did not, answers that could not
    be checked, and nothing compared at all. Only rows that changed are a
    wrong answer; the rest leave the answers unchecked."""
    changed = list(cmp_.get("rows_changed") or [])
    broke = list(cmp_.get("broke") or [])
    missing = list(cmp_.get("missing") or [])
    capped = set(cmp_.get("rows_capped") or [])
    unverifiable = list(cmp_.get("rows_unverifiable") or [])
    errors: dict[str, str] = {}
    try:
        for line in (run / "results.jsonl").read_text().splitlines():
            r = json.loads(line)
            if r.get("qid") in broke:
                errors[r["qid"]] = r.get("error") or ""
    except (OSError, ValueError):
        pass
    by_reason: dict[str, list[str]] = {}
    other = []
    for q in broke:
        reason = inherited_filter_reason(errors.get(q))
        (by_reason.setdefault(reason, []) if reason else other).append(q)
    # The verdict is decision_line's; this says why, without a second one.
    parts = [f"# why: its confirm replay did not show that it returns the baseline's rows."]
    if changed:
        parts.append(f"# {len(changed)} returned other rows ({_qids(changed)}): a wrong answer. Find the "
                     f"table that answered each (its path in results.jsonl) and take that annotation out; a "
                     f"faster wrong answer is never kept.")
    for reason, qs in by_reason.items():
        head = (f"# {len(qs)} failed with 403 INHERITED_FILTER_UNVERIFIED, reason {reason} ({_qids(qs)}): "
                f"Publisher refused the table, which is not shown wrong. ")
        if reason == "unresolved_declaration":
            parts.append(head + "The source inherits a filter (a where:) declared on a source that the "
                         "queried model cannot reach. Follow the source's `extend` chain, and any source "
                         "it is a query of, to the file whose source declares that where:, and add a bare "
                         "import of that file to the model path the workload queries. Then open a new "
                         "candidate with the same tables and the same option, build, and confirm again "
                         "(improve-latency.md, step 4).")
        elif reason in INHERITED_FILTER_ADVICE:
            parts.append(head + INHERITED_FILTER_ADVICE[reason])
        else:
            parts.append(head + "Read the reason in each error in results.jsonl, and the server log, "
                         "before deciding what to change.")
    if other:
        parts.append(f"# {len(other)} failed ({_qids(other)}): read each error in results.jsonl before "
                     f"deciding whether the edit or Publisher owns it.")
    if missing:
        parts.append(f"# {len(missing)} the baseline ran were not run in the confirm replay ({_qids(missing)}), "
                     f"so their answers were never checked. Confirm again over the same workload as the "
                     f"baseline.")
    if unverifiable:
        cut = [q for q in unverifiable if q in capped]
        hashed = [q for q in unverifiable if q not in capped]
        if cut:
            parts.append(f"# {len(cut)} answers could not be checked because the server's default row limit "
                         f"cut them off ({_qids(cut)}). Give each query a `limit:` above its row count, or "
                         f"raise the servers' row limit, and replay the baseline and the candidate.")
        if hashed:
            parts.append(f"# {len(hashed)} answers could not be checked because the baseline hashed its rows "
                         f"at another precision and kept too few to hash again ({_qids(hashed)}). Replay the "
                         f"baseline, then confirm again.")
    if not cmp_.get("compared"):
        parts.append("# no query ran without error in both the baseline and the confirm replay with the same "
                     "text, so no answer was compared" + (": the failures above are why." if broke else
                     ". Check both replays ran the same workload against a server that answers it."))
    if len(parts) == 1:
        parts.append("# the comparison was blocked for a reason not listed here: read summary.json's compare.")
    return "\n".join(parts)


def replay_bounds(a, meta: dict) -> tuple[float, float]:
    """The band and floor a replay compared times by (run.json `latencyBand`
    and `minDeltaMs`), else the set's (decide_rules.bounds_of)."""
    import config
    return decide_rules.bounds_of(meta, config.load(a.set_dir) if (a.set_dir / "eval.toml").is_file() else None)


def kept_tree(st: State) -> tuple[str | None, str]:
    """The model this run keeps now, as a git tree, and what it is: the
    newest kept latency candidate's model, else the model the run started
    from. None when no repository records it."""
    kept = [c for _, c in sorted(st.cands().items(), key=lambda x: int(x[0]))
            if c.get("kind") == "latency" and c.get("last") in KEPT_STATES and c.get("cand_tree")]
    if kept:
        return kept[-1]["cand_tree"], f"the model with {kept[-1]['id']} kept"
    return st.get("start_tree"), "the model this run started from"


def kept_model_guard(a, st: State) -> None:
    """A base replay measures the model the run keeps. After a dropped
    candidate the watched package still holds its edit, with its tables
    bound, so a base replay then would measure the dropped edit: refused,
    with how to put the model back, unless --why gives a reason."""
    want, what = kept_tree(st)
    now_tree = snapshot_tree(a) if want else None
    if not want or not now_tree or now_tree == want:
        return
    repo = model_repo(a)
    paths = model_paths(a, repo)
    added = (git(repo, "diff-tree", "-r", "--name-only", "--diff-filter=A", "--relative", want, now_tree,
                 "--", *paths) or "").split()
    dropped = [c["id"] for _, c in sorted(st.cands().items(), key=lambda x: int(x[0]))
               if c.get("kind") == "latency" and c.get("last") not in (*KEPT_STATES, "open")]
    past_gate(a, "unkept_model",
              f"the model's files are not the model this run keeps ({what}, tree {want[:12]})"
              + (f": the edit of {dropped[-1]} is still in them, and a base replay would measure it" if dropped
                 else "") + ".",
              f"put the model back, then reload it (a watched package reloads on save): git -C {repo} restore "
              f"--source={want} --staged --worktree -- {' '.join(shlex.quote(x) for x in paths)}"
              + (f", and remove {', '.join(added)}" if added else "")
              + ". A dropped edit stays stored with its candidate (its model_edit diff), to apply again later")


def confirm_decision(a, st: State, run: pathlib.Path, sc, base: str | None, cid: str, beside: bool,
                     noise: list[str] | None, aimed: list[str]):
    """A confirm replay decided, by the one path every caller of the latency
    keep rule takes (boxes/chain.confirm_replay): its Scorecard `sc` beside
    its base replay's through Compare (the base's noise over `noise`, the
    other replays of the base's model, then each query's move by the run's
    band, floor and noise), stored with the candidate, both run labels and
    which base it was compared with (BASE_KINDS): the package replayed beside
    it, a replay of this workflow run, or a baseline of another. Then the
    keep rule through Decide (decide.replay_rule, which is
    decide_rules.latency_keep), stored as the candidate's decision. With no
    Comparison the decision is undecided, and it is stored too.

    Returns the Comparison (None when there is none), the Comparison as the
    replay's lists (decide.replay_lists, None when there is none to read),
    the result, its reason code, and why there is no Comparison or it holds
    nothing. R reads the result and the reason here and nowhere else."""
    from boxes import chain, decide as decide_box
    band, floor = replay_bounds(a, json.loads((run / "run.json").read_text()))
    store = record_store(a, st)
    rows = store.rows("measurement", run_id=base)
    kind = decide_rules.base_kind(beside, bool(rows) and rows[-1].get("workflow_run_id") == st.wf)
    c, d, lists, error = chain.confirm_replay(
        store, run, base, sc, aimed, cid, band, floor, noise=noise, at=now(),
        bookkeeping={"candidate_id": cid, "base_run_id": base, "candidate_run_id": run.name, "base_kind": kind})
    return c, lists, d.result, decide_box.reason_code(d) or None, error


def noise_said(noise: dict, s: dict) -> str:
    """One counted query, before and with the tables, and the noise it was
    allowed with each part measured (compare.noise): "w1 200 -> 900 ms
    (noise 200 ms: replays 200, base calls 30, confirm calls 30)"."""
    parts = [f"{w} {(noise.get(k) or {})[s['qid']]:g}" for k, w in (
        ("across", "replays"), ("base_calls", "base calls"), ("confirm_calls", "confirm calls"))
        if s["qid"] in (noise.get(k) or {})]
    allowed = f" (noise {s['noise_ms']:g} ms" + (f": {', '.join(parts)})" if parts else ")") \
        if s.get("noise_ms") else ""
    return f"{s['qid']} {s['before_ms']:g} -> {s['after_ms']:g} ms{allowed}"


def decision_line(cid: str, result: str, reason: str | None, cmp_: dict, c) -> str:
    """A confirm's decision in one line, kept or dropped, with the numbers:
    why (decide_rules.REASONS), the typical query and the slowest 5% before
    and with the tables, the keep rule's tally, each query it counted slower
    and each it let pass by its noise, with the noise measured, how far the
    queries the change cannot have touched moved (decide_rules.untouched),
    and what the noise was measured over. The one verdict and the one tally a confirm
    prints (the replay's own tally is left out: --no-tally)."""
    def ms(x) -> str:
        return "?" if x is None else f"{x / 1000:.2f} s" if x >= 1000 else f"{x:g} ms"
    bt, ct = (c.base_totals, c.candidate_totals) if c is not None else ({}, {})
    noise = bt.get("noise") or {}
    worst = sorted(cmp_.get("slower") or [], key=lambda s: -(s.get("ratio") or 0))
    within = cmp_.get("within_noise") or []
    slower = ", ".join(noise_said(noise, s) for s in worst[:6]) + (
        f", and {len(worst) - 6} more" if len(worst) > 6 else "")
    control = decide_rules.control_words({u["qid"]: u["after_ms"] - u["before_ms"]
                                          for u in cmp_.get("untouched") or []})
    left = decide_rules.left_out_words(decide_rules.left_out(cmp_))
    unrecorded = [s["qid"] for s in worst if s["qid"] in (cmp_.get("sql_unrecorded") or [])]
    over = ", ".join(noise.get("runs") or [])
    said = (f"Noise: each query's largest move with nothing changed, over replays {over} and the timed calls "
            f"of the base and this replay, allowed to a query answered live." if over else
            "Noise: the timed calls of the base and this replay only (no other replay of the unchanged model), "
            "allowed to a query answered live." if noise else "Noise not measured.")
    if noise.get("refused"):
        said += " Left out: " + "; ".join(f"{k} ({v})" for k, v in noise["refused"].items()) + "."
    return (f"# candidate {cid} is {decide_rules.OUTCOME_WORDS[result]}: "
            f"{decide_rules.REASON_WORDS.get(reason or '', reason or '')}. Typical query {ms(bt.get('p50_ms'))} -> "
            f"{ms(ct.get('p50_ms'))}, slowest 5% {ms(bt.get('p95_ms'))} -> {ms(ct.get('p95_ms'))}; "
            f"{len(cmp_.get('faster') or [])} faster, {len(worst)} slower, "
            f"{cmp_.get('within_band', 0)} within (band {cmp_.get('band', 0):.0%}, floor "
            f"{cmp_.get('min_delta_ms', 0):g} ms" + (f", {len(within)} only by their noise" if within else "")
            + ")." + (f" {left}." if left else "") + (f" Slower: {slower}. Each slower row's path in results.jsonl says what answered it."
                      if worst else "")
            + (f" Within their noise: {', '.join(noise_said(noise, s) for s in within)}." if within else "")
            + (f" {control[0].upper()}{control[1:]}." if control else "")
            + (f" No SQL recorded on a side, so counted as touched: {', '.join(unrecorded[:6])}."
               if unrecorded else "")
            + f" {said}")


def undecided(a, st: State, cand: int | None, cid: str, reason: str) -> None:
    """A confirm replay that settled nothing: an `undecided` event with why
    (decide_rules.REASONS), so it replaces an older outcome in the app."""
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


def replay_status(run: pathlib.Path) -> str:
    """A replay's status as its run.json says it (measure_rules.run_status): `complete`, or what it is
    instead. A run.json with no status was written before replays recorded one, and is complete. Only a
    complete replay is ever named as a base: the state's baseline_replay, a candidate's baseline, the
    baseline replayed beside a confirm."""
    try:
        return str(json.loads((run / "run.json").read_text()).get("status") or "complete")
    except (OSError, ValueError):
        return "unreadable"


def side_by_side_baseline(a, st: State, label: str, workload: pathlib.Path, extra: list[str]) -> str | None:
    """Replay the baseline package or version named by --baseline-package /
    --baseline-version, as a baseline measurement of this workflow run, and
    return its label for the confirm replay to compare with. None when it
    could not be measured."""
    blabel = f"{label}b"
    # The flags after `--` name the candidate's package or version when it is
    # served apart; the baseline is never replayed there.
    words = ["EVAL", "query-replay", "--set", str(a.set_dir), "--queries", str(workload), "--label", blabel,
             "--out", str(run_dir(a, blabel)),
             "--cold", *without_flags(extra, ("--package", "--target-version")),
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
    if replay_status(run) != "complete":
        st["incomplete_replays"] = [*(st.get("incomplete_replays") or []), blabel]
        print(f"# the baseline replay {blabel} of {what} is {replay_status(run)}: it is kept as a run and is no "
              f"baseline; the confirm was not replayed. Fix what its first error names, then run the command "
              f"again.", file=sys.stderr)
        return None
    return blabel


# ---------------------------------------------------------------- check

def record_store(a, st: State):
    """The record's values under R's out folder, written by this workflow run."""
    from boxes import store as box_store
    return box_store.Store(a.out, st["target"], quiet=False, workflow_run_id=st.wf)


def check_scorecards(a, st: State, p: dict) -> dict:
    """Each run of a check's Scorecard, by run name: the one R measure stored
    (store.run_scorecard), from the out folder, else from the rows a resume
    read (`R begin --resume ... --rows DIR`)."""
    from boxes import store as box_store
    homes = [box_store.Store(a.out, "")] + ([box_store.Store(pathlib.Path(st["rows_dir"]), "")]
                                            if st.get("rows_dir") else [])
    cards = {}
    for r in p["a"] + p["b"]:
        sc = next((x for h in homes for x in [h.run_scorecard(r["label"])] if x), None)
        if sc is None:
            raise Refused(f"run {r['label']} has no Scorecard in the record, so it cannot be compared.",
                          "R measure records one for each run it measures; R check --abandon and measure again")
        cards[r["label"]] = sc
    return cards


def check_comparison(p: dict, cards: dict):
    """The Comparison of a check: run a's Scorecards pooled against run b's
    (boxes/compare.pool), each side one model."""
    from boxes import compare
    try:
        return compare.pool([cards[r["label"]] for r in p["a"]], [cards[r["label"]] for r in p["b"]])
    except compare.CompareRefused as e:
        raise Refused(str(e).removeprefix("Refused: "), "measure run a and run b of one model the same way")


def side_outcome(item: dict, side: str) -> str | None:
    """`pass` when every try of a side passed, `fail` when every try failed, else None."""
    tries = item.get(f"{side}_tries") or 0
    if tries and item.get(f"{side}_passes") == tries:
        return "pass"
    if tries and item.get(f"{side}_fails") == tries:
        return "fail"
    return None


def flipped(item: dict) -> bool:
    """A flip: a pair of verdicts on opposite sides, pass on one try and fail
    on the other. An undecided verdict is neither, and is counted as
    unscored."""
    return {side_outcome(item, "base"), side_outcome(item, "candidate")} == {"pass", "fail"}


def flip_values(sa, sb, n: int, rows: list[dict]) -> list:
    """The flip classifier's reply about each flipped pair (flip_triage.py's
    rows) as a Finding of run b's Scorecard (code `flip`), naming both tries,
    their verdicts and the check."""
    from boxes import values
    return [values.Finding(
        instrument="answer", scorecard_id=sb.id, measurement_id=sb.measurement_id, need="",
        cause=r.get("class") or "", code="flip", owner=diagnose_rules.flip_owner(r.get("class")),
        failure_group=diagnose_rules.finding_group("flip"),
        items=[{"qid": r["qid"], "split": r.get("split"), "verdict_a": r.get("verdict_a"),
                "verdict_b": r.get("verdict_b"), "run_a": r["run_a"], "run_b": r["run_b"],
                "scorecard_a": sa.id, "dimension": r.get("dimension") or "", "check_n": n}],
        model={}, at=now()) for r in rows]


def cmd_check(a) -> int:
    st = State.load(a.out)
    st.wf
    p = st.get("pending")
    slices = slice_names(a.set_dir)
    if a.abandon:
        return abandon_check(a, st, p)
    if a.recover:
        pay_owed(a, st, "R check --recover")
        p = recover_check(a, st, p, slices)
    last = (st.get("checks") or {}).get(str(st.get("check_n") or ""))
    if not p and last and "quick" in (last.get("failed") or []):
        raise Refused(f"check {st['check_n']} was a quick measurement (one run), so it is already stored as "
                      f"unverified (quick); there is no run b to compare it with.",
                      "for a verified check, R measure (without --quick) twice, then R check")
    if not p and last and last.get("verdict") == "VALID" and not st.open_candidate():
        # Nothing is half measured, and the newest check stands (a run taken over keeps its paid check:
        # take_over). "R measure until both are measured" here would send the conductor to pay for it again.
        raise Refused(f"no check is open: check {st['check_n']} is VALID and stands, so there is nothing to "
                      f"check.", "R show says what comes next. R measure would start a new check, which is paid")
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
    cards = check_scorecards(a, st, p)
    cmp_ = check_comparison(p, cards)
    flips: list[dict] = []
    flip_findings: list = []
    untriaged = 0  # flips in a pair compared from stored rows: never classified
    # A question Compare set aside (its golden changed between the runs, or a try of it had its fields
    # served unpicked) is compared on nothing: its two verdicts are no flip, and no classifier is paid for it.
    aside = {i["qid"]: i.get("why") or "" for i in cmp_.items if i.get("moved") == "set_aside"}
    if not a.skip_triage:
        for ra, rb in pairs:
            da, db = run_dir(a, ra["label"]), run_dir(a, rb["label"])
            if not ((da / "run.json").is_file() and (db / "run.json").is_file()):
                # Triage reads both answers, which are never stored: a pair
                # compared from stored rows has its flips unclassified.
                print(f"# {ra['label']} / {rb['label']}: a run folder is gone, so their flips are compared "
                      f"from stored rows and left unclassified", file=sys.stderr)
                asked = {v["qid"] for v in cards[ra["label"]].items}
                untriaged += sum(1 for i in cmp_.items if i["qid"] in asked and i["qid"] not in aside and flipped(i))
                continue
            words = ["SCRIPT", "flip_triage.py", "--a", str(da), "--b", str(db), "--set", str(a.set_dir),
                     *(["--skip", ",".join(sorted(aside))] if aside else [])]
            rc, _ = call(words, a.env_file)
            f = db / "flips.jsonl"
            if rc != 0 or not f.is_file():
                raise Refused(f"flip triage exited {rc}.", "R check --skip-triage (the check is then unverified)")
            rows = [json.loads(l) for l in f.read_text().splitlines() if l.strip()]
            flips += rows
            flip_findings += flip_values(cards[ra["label"]], cards[rb["label"]], p["n"], rows)
            # What classifying them cost (paid run 9, item 12: no line said it, and no total held it).
            import flip_triage
            print(f"# {rb['label']}: {flip_triage.cost_words(flip_triage.read_cost(db))}; it is in the run's "
                  f"spend (R show)", file=sys.stderr)
    if flip_findings:
        record_store(a, st).write_findings("", flip_findings, batch=f"{st.wf}_{p['n']}_fl")
    # A question the two runs disagree on is a failure with a finding (eval-diagnose,
    # "A question unstable across tries"), whatever the flip classifier said.
    unstable = unstable_findings(a, st, [r["label"] for r in p["a"] + p["b"]])
    if unstable:
        record_store(a, st).write_findings("", unstable, batch=f"{st.wf}_{p['n']}_un")
    compared = [i["qid"] for i in cmp_.items if i.get("base_measured") and i.get("candidate_measured")
                and i["qid"] not in aside]
    changed = [i["qid"] for i in cmp_.items if flipped(i) and i["qid"] not in aside]
    va = {q: v for r in p["a"] for q, v in r["verdicts"].items()}
    vb = {q: v for r in p["b"] for q, v in r["verdicts"].items()}
    no_golden = sorted({q for r in p["a"] + p["b"] for q in r.get("no_golden") or []}
                       | set(unscorable_in_set(a.set_dir, p.get("members"))))
    unscored = max(cases - sum(r["scored"] for r in side) for side in (p["a"], p["b"])) if cases else \
        max(sum(1 for v in side_v.values() if v is None) for side_v in (va, vb))
    unscored = max(unscored - len(no_golden), 0)
    doubted, matched_elsewhere = split_doubts(p["a"] + p["b"])
    run_failed = sum(f.get("class") == "run_failed" for f in flips)
    voided, recovered = {}, {}
    for r in p["a"] + p["b"]:
        v, rec = voided_attempts(run_dir(a, r["label"]))
        voided.update({f"{r['label']}: {q}": why for q, why in v.items()})
        recovered.update({f"{r['label']}: {q}": why for q, why in rec.items()})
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
        failed = score_rules.check_failures(items=cases - len(no_golden), unscored=unscored,
                                            doubted=len(doubted), voided=len(voided),
                                            run_failed_flips=run_failed)
        verdict = "INVALID" if failed else "VALID"
        if verdict == "VALID" and unclassified:
            verdict, failed = "unverified", ["unclassified_flips"]
    finish_check(a, st, p, verdict, failed, numbers, cmp_)
    st.save()
    print(f"# check {p['n']}: {verdict}" + (f" ({', '.join(failed)})" if failed else "")
          + f"; {json.dumps(numbers)}", file=sys.stderr)
    if doubted:
        print(f"# doubted goldens (counted, limit {MAX_DOUBTED}): {', '.join(doubted)}", file=sys.stderr)
    if recovered:
        print(f"# recovered: {len(recovered)} answer(s) voided once and answered again, the first attempt "
              f"kept under the run's voided/ folder: "
              + ", ".join(f"{k} ({why})" for k, why in sorted(recovered.items())), file=sys.stderr)
    if voided:
        print(f"# voided, no verdict: " + ", ".join(f"{k} ({why})" for k, why in sorted(voided.items()))
              + (". Each was answered twice: the harness is at fault, find the cause" if
                 set(voided) <= set(recovered) else
                 ". R check --recover answers each once more and checks again"), file=sys.stderr)
    said = unscored_words(p["a"] + p["b"], set(no_golden), set(voided), case_splits(a.set_dir))
    if said:
        print(said, file=sys.stderr)
    for q, labels in matched_elsewhere.items():
        print(f"# {q}: doubted, but matched in run {', '.join(labels)}. Not counted as a doubt: "
              f"the golden was reachable, so it counts with the flip", file=sys.stderr)
    if flip_range:
        print(f"# flips: {len(changed)} of {len(compared)}, {flip_range[0]:.0%} to {flip_range[1]:.0%}; "
              f"reported, not a test", file=sys.stderr)
    if changed:
        print(f"# unstable (the two runs disagree): {', '.join(sorted(changed))}", file=sys.stderr)
    if aside:
        splits = case_splits(a.set_dir)
        named = sorted(q for q in aside if splits.get(q, "") in WORKING_SPLITS)
        held = len(aside) - len(named)
        print(f"# set aside, not compared and no flip: "
              + "; ".join([*(f"{q} ({aside[q]})" for q in named), *([f"{held} held out"] if held else [])]),
              file=sys.stderr)
    for f in unstable:
        print(f"# unstable {unstable_words(f)}; fix: {f.items[0]['fix']}", file=sys.stderr)
    for side in ("a", "b"):
        if p[side]:
            print(f"# run {side} ({', '.join(r['label'] for r in p[side])}), passed of scored and the "
                  f"95% range: {ranges_line(p[side])}", file=sys.stderr)
    if tries_line([p["a"], p["b"]]):
        print(f"# check {p['n']}, its two tries: {tries_line([p['a'], p['b']])}", file=sys.stderr)
    held_out_failures(a.set_dir, [va, vb])
    repaired = repaired_keys(a.set_dir)
    if repaired:
        # A golden an agent repaired counts, and a person has not checked it yet:
        # the number without it travels with the number (concepts.md).
        # A check's run entries keep `verdicts` (qid -> verdict), not their
        # answer rows (with_summary drops those).
        import flip_table
        for side in ("a", "b"):
            vs = [v for r in p[side] for q, v in r["verdicts"].items() if q not in repaired]
            if vs:
                print(f"# run {side} without the {len(repaired)} golden(s) repaired and not reviewed "
                      f"({', '.join(repaired)}): passed {sum(flip_table.passed(v) is True for v in vs)} of "
                      f"{sum(v is not None for v in vs)}", file=sys.stderr)
    return 0


# How each void kind (boxes/measure_rules.VOID_KINDS) reads to a person.
VOID_WORDS = {"truncated": "out of turns", "contaminated": "contaminated", "failed": "failed"}


def voided_attempts(run: pathlib.Path) -> tuple[dict[str, str], dict[str, str]]:
    """(the answers of a run with no verdict for a harness reason, the answers
    the harness answered a second time), each qid -> why in words. Voided: the
    answerer ran out of turns, was contaminated, or failed (`environment_failure`
    in score_answer.run_judge). An answer with no verdict because its golden is
    not established (`golden_*`) is the set's, not voided. Read from the run's
    own record: the events, run.json and voided/<qid>/recovered.json."""
    from ledger import read_jsonl
    from boxes.measure_rules import void_kind_of_score
    events = read_jsonl(run / "events.jsonl") if (run / "events.jsonl").is_file() else []
    voided = {}
    for e in events:
        if e.get("kind") != "score" or e.get("verdict") is not None:
            continue
        kind = void_kind_of_score(e.get("reason"))
        if kind:
            voided[e["qid"]] = VOID_WORDS[kind]
    try:
        meta = json.loads((run / "run.json").read_text())
    except (OSError, ValueError):
        meta = {}
    recovered = {}
    for q in meta.get("recovered") or []:
        try:
            why = json.loads((run / "voided" / q / "recovered.json").read_text()).get("reason")
        except (OSError, ValueError):
            why = None
        recovered[q] = VOID_WORDS.get(why, why or "voided")
    return voided, recovered


def answered_in(run: pathlib.Path) -> list[str]:
    from ledger import read_jsonl
    return sorted({e["qid"] for e in read_jsonl(run / "events.jsonl") if e.get("kind") == "attempt"}) \
        if (run / "events.jsonl").is_file() else []


def recover_check(a, st: State, p: dict | None, slices: dict[str, str]) -> dict:
    """R check --recover: answer each voided answer of a check's runs once
    more, in place, and return the check to take again on the same runs
    (reference/measurement.md, "Voided answers"). For the open check once
    both runs are measured, or for the last check when it is INVALID only
    for tests a voided answer fails (RECOVERABLE_TESTS); that one is taken
    again as the next check number, and the earlier stays INVALID.

    The harness does the answering (`eval.py run --rebuild --recover`): once
    per answer, ever, a run out of turns at double the turn limit, the first
    attempt kept under the run's voided/ folder and marked recovered. An
    answer that finished and was judged, however wrong, is never answered
    again. A run with more than half its answers voided is refused: that is a
    broken harness, not a measurement. Nothing here reads the set's keys; the
    harness scores each answer it gives again."""
    if p and not (p["a"] and side_complete(p["a"], slices) and side_complete(p["b"], slices)):
        raise Refused(f"check {p['n']} is half measured.", "R measure until it has run a and run b, then R check")
    if p:
        sides, role, cand, cid, n = ({s: [r["label"] for r in p[s]] for s in ("a", "b")}, p["role"],
                                     p.get("cand"), p.get("cid") or "", p["n"])
    else:
        n = int(st.get("check_n") or 0)
        ck = (st.get("checks") or {}).get(str(n))
        if not ck:
            raise Refused("no check to recover.", "R measure, R measure, R check")
        failed = ck.get("failed")
        if failed is None:  # a check stored before its tests were kept in state
            rows = read_rows(a.out, "check", workflow_run_id=st.wf, check_n=str(n))
            failed = [t for t in ((rows[-1].get("reasons") or "").split(",") if rows else []) if t]
        if ck.get("verdict") != "INVALID" or not failed or not set(failed) <= set(RECOVERABLE_TESTS):
            raise Refused(f"check {n} is {ck.get('verdict')}" + (f" ({', '.join(failed)})" if failed else "")
                          + ": --recover is for a check INVALID only because answers were voided "
                          f"({', '.join(RECOVERABLE_TESTS)}).", "R measure starts a new check")
        if (st.get("confirm") or {}).get("check") == n:
            raise Refused(f"check {n} is the confirm check, already decided on.", "measure the confirm check again")
        role, cand = ck.get("role") or "", ck.get("cand")
        cid = st.cands()[str(cand)]["id"] if cand is not None and str(cand) in st.cands() else ""
        sides = {"a": list(ck["a"]), "b": list(ck["b"])}
    served_guards(a, st, role)
    for label in sides["a"] + sides["b"]:
        run = need_dir(run_dir(a, label), "Run")
        voided, recovered = voided_attempts(run)
        answered = answered_in(run)
        if 2 * len(voided) > max(len(answered), 1):
            raise Refused(f"{len(voided)} of {len(answered)} answers of {label} are voided. More than half is a "
                          f"broken harness, not a measurement, and answering them again would measure the same "
                          f"fault.", "read why (its run.json and the attempts), fix the harness, then R check "
                          "--abandon and measure again")
        todo = sorted(q for q in voided if q not in recovered)
        if not todo:
            print(f"# {label}: no voided answer to answer again" + (
                f" ({len(voided)} stay voided after their second attempt)" if voided else ""), file=sys.stderr)
            continue
        budget_refusal(a, st, len(todo) * answer_cost(a), f"answering {len(todo)} voided answer(s) of {label} again")
        meta = json.loads((run / "run.json").read_text())
        print(f"# {label}: answering {len(todo)} voided answer(s) once more: "
              + ", ".join(f"{q} ({voided[q]})" for q in todo), file=sys.stderr)
        words = [*eval_run(a, label), "--rebuild", "--recover",
                 "--skip-golden-check", "--no-coverage", "--parallel", "5",
                 "--max-turns", str(meta.get("maxTurns") or 30)]
        rc, _ = call(words, a.env_file)
        after = json.loads((run / "run.json").read_text())
        if (after.get("packageSha") or meta.get("packageSha")) != meta.get("packageSha"):
            raise Refused(f"{label} was measured on one model and its voided answers were answered on another "
                          f"(packageSha {meta.get('packageSha')} then {after.get('packageSha')}).",
                          "R check --abandon, serve the model to measure, and measure again")
        if rc not in (0, 3) and after.get("status") != "complete":
            raise Refused(f"the harness exited {rc} answering {label} again, and the run is {after.get('status')!r}.",
                          "read its output above; R check --recover again once fixed, or R check --abandon")
    if p:
        out = p
        for side in ("a", "b"):
            out[side] = [rerecord(a, st, label, role, cand, cid, n, side, None, p.get("selection") or "all",
                                  p.get("params")) for label in sides[side]]
        return out
    meas = {r["run_id"]: r for r in read_rows(a.out, "measurement", workflow_run_id=st.wf)}
    first = meas.get(sides["a"][0]) or {}
    try:
        params = json.loads(first.get("selection_params") or "{}") or None
    except ValueError:
        params = None
    sel = first.get("selection") or "all"
    st["check_n"] = n + 1
    out = {"n": n + 1, "role": role, "cand": cand, "cid": cid, "a": [], "b": [], "selection": sel,
           "params": params, "requested": (params or {}).get("requested") or "all", "recovered_from_check": n}
    if sel == "focus":
        out["members"] = answered_in(run_dir(a, sides["a"][0]))
    for side in ("a", "b"):
        out[side] = [rerecord(a, st, label, role, cand, cid, n + 1, side, meas.get(label), sel, params)
                     for label in sides[side]]
    st["pending"] = out
    st.save()
    print(f"# check {n + 1}: check {n}'s runs, taken again after recovery", file=sys.stderr)
    return out


def rerecord(a, st: State, label: str, role: str, cand, cid: str, n: int, side: str, row: dict | None = None,
             selection: str = "all", params: dict | None = None) -> dict:
    """A run of a check recorded again after recovery: the same measurement
    (the same run id, so its rows are written over), with its new answers."""
    row = row or (read_rows(a.out, "measurement", run_id=label) or [{}])[-1]
    seq = int(row.get("seq") or 0) or st.next_seq()
    return record_measurement(a, st, run_dir(a, label), seq, "quality", role, cand, cid, n, side,
                              row.get("slice") or None, selection=row.get("selection") or selection,
                              params=params)


def route_unstable(flips: list[dict], judge_mixed: set[str]) -> list[str]:
    """Sort each question whose verdict changed between the two runs of a
    check into the step that takes it next (reference/measurement.md, "A
    question that changes result between tries"): a wrong golden goes to
    repair, a rubric the judge grades inconsistently is fixed with evidence,
    a failed run is answered again, and every other flip is diagnosed. The
    flip's class only says where to look first; the owner of the finding is
    the one diagnose decides (diagnose_rules), never re-routed here. A
    holdout or test question is never diagnosed; it is named, with no
    class."""
    out = []
    for f in sorted(flips, key=lambda r: r.get("qid") or ""):
        q, cls, dim = f.get("qid"), f.get("class") or "", f.get("dimension") or ""
        owner = diagnose_rules.flip_owner(cls)
        if f.get("split") in ("holdout", "test"):
            out.append(f"# unstable {q}: held out, never diagnosed; R check named the working questions "
                       f"on its patterns")
        elif cls == "golden_wrong":
            out.append(f"# unstable {q}: the golden is wrong ({dim or 'no dimension'}), owner {owner}. Start the "
                       f"repair agent (reference/repair-agent.md)")
        elif q in judge_mixed:
            out.append(f"# unstable {q}: the judge check split on it, so the rubric is graded inconsistently. "
                       f"Fix the rubric with evidence: R repair --golden (reference/repair-agent.md)")
        elif cls == "run_failed":
            out.append(f"# unstable {q}: a run failed (timeout, error, turn limit). It says nothing about the "
                       f"model: R check --recover answers it again")
        elif cls:
            out.append(f"# unstable {q}: {FLIP_LABEL[cls]}" + (f" ({dim})" if dim else "")
                       + f", owner {owner}. Diagnose both runs (diagnose --both-arms); the owner diagnose "
                         f"finds decides whether it is a target")
        else:
            out.append(f"# unstable {q}: not classified. Read both answers, then sort it by hand")
    return out


def held_out_failures(set_dir: pathlib.Path, runs: list[dict]) -> list[str]:
    """For each holdout or test question that failed on any run, print the
    working questions that share its patterns, and its pattern pairs no
    working question has (reference/measurement.md, "A question that changes result between tries"). Reads the set's
    tags only, never the question's answer, key or failure reason: the
    verdicts give pass or fail, and nothing else is read."""
    import flip_table
    import set_audit
    tags = set_audit.read_tags(set_dir)
    split = {t["qid"]: t.get("split") for t in tags}
    failed = sorted({q for v in runs for q, x in v.items()
                     if split.get(q) in ("holdout", "test") and flip_table.passed(x) is False})
    lines: list[str] = []
    for q in failed:
        lines += set_audit.neighbour_lines(set_audit.working_neighbours(tags, q))
    for line in lines:
        print(line, file=sys.stderr)
    return lines


def repaired_keys(set_dir: pathlib.Path) -> list[str]:
    """The questions whose golden an agent repaired and no person has reviewed."""
    import set_store
    return sorted(c["qid"] for c in set_store.read_cases(set_dir)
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


def runs_check(set_dir: pathlib.Path, runs: list[pathlib.Path]) -> list[str]:
    """R check's tests (score_rules.check_failures) on runs of one model read
    from their folders, for the path with no R state (improve mode). The flip
    test is not run: flip triage asks an agent, so it is left to R check.
    Each run's share of unscored answers is its own: the runs may answer
    different questions."""
    sums = [{**quality_summary(r, set_dir), "label": r.name} for r in runs]
    keyless = set(unscorable_in_set(set_dir))
    worst = max(sums, key=lambda x: (sum(v is None for q, v in x["verdicts"].items()
                                         if q not in keyless and q not in x["no_golden"])
                                     / max(len(set(x["verdicts"]) - keyless - set(x["no_golden"])), 1)),
                default=None)
    if worst is None:
        return []
    asked = set(worst["verdicts"]) - keyless - set(worst["no_golden"])
    doubted, _ = split_doubts(sums)
    return score_rules.check_failures(
        items=len(asked), unscored=sum(worst["verdicts"][q] is None for q in asked), doubted=len(doubted),
        voided=sum(len(voided_attempts(r)[0]) for r in runs))


def split_doubts(runs: list[dict]) -> tuple[list[str], dict[str, list[str]]]:
    """(counted, matched elsewhere) for the goldens the judge doubted in a
    check's runs (concepts.md). A doubt counts only when no run of the check
    matched that golden. When another run did match it exactly, the golden was
    reachable and the doubt is the model's ambiguity, so it goes with the
    flip: matched elsewhere maps it to the labels of the runs that matched."""
    from boxes import score_rules
    doubted = sorted({d for r in runs for d in r.get("doubted") or []})
    matched = {q: [r["label"] for r in runs if score_rules.outcome((r.get("verdicts") or {}).get(q)) == "pass"]
               for q in doubted}
    return [q for q in doubted if not matched[q]], {q: m for q, m in matched.items() if m}


def unscorable_in_set(set_dir: pathlib.Path, members: list[str] | None = None) -> list[str]:
    """The set's questions whose golden cannot be scored (missing, provisional,
    needs review, ...), limited to the selection when it has members.

    A run leaves these out by design (Pin's `pin_rules.items`), so a
    check counts them apart, with the no-golden ones, never as unscored.
    Read from the set rather than from the runs, so a check rebuilt from
    stored rows on another machine counts them the same way. Only qids leave
    this function; no golden value does."""
    from ledger import read_cases
    from boxes import pin_rules
    cases = read_cases(set_dir)
    if not cases:
        return []
    keep = set(members) if members else None
    # Pin's own choice of items (pin_rules.items), which answers every case
    # when none is scorable (a set being bootstrapped).
    _, left = pin_rules.items([c for c in cases if keep is None or c["qid"] in keep])
    return sorted(left)


def check_size(a, p: dict) -> int:
    """How many questions a check answers: its selection's size, so a focus
    check is judged on its own denominator. Every question in the set for
    `all`."""
    return len(p["members"]) if p.get("members") else count_lines(a.set_dir / "cases.jsonl")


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


def unscored_words(runs: list[dict], no_golden: set[str], voided: set[str], splits: dict[str, str]) -> str | None:
    """The answers that left the rate with no verdict and no other line naming them (a voided answer
    and a missing golden have their own), or None. A held-out question is counted, never named."""
    lost = [(r["label"], q) for r in runs for q, v in sorted((r.get("verdicts") or {}).items())
            if v is None and q not in no_golden and f"{r['label']}: {q}" not in voided]
    if not lost:
        return None
    named = [f"{label}: {q}" for label, q in lost if splits.get(q, "") in WORKING_SPLITS]
    held = len(lost) - len(named)
    return (f"# no verdict, left out of the rate: {len(lost)} answer(s) nothing scored ("
            + ", ".join([*named, *([f"{held} held out"] if held else [])]) + ")")


def ranges_line(side: list[dict]) -> str:
    """'all 8 of 10 right; the rate is 8 of 8 (100%, likely 68% to 100%);
    left out of the rate: 1 unsure; dev 8 of 8, 68% to 100%': one side's
    whole score in Score's one line (score_rules.score_line, the words the
    run summary and the history app use), then each split's rate and range."""
    from boxes import score_rules
    parts = []
    outcomes = [answer_outcome(v) for r in side for v in (r.get("verdicts") or {}).values()]
    for k, c in sorted(side_splits(side).items(), key=lambda kv: (kv[0] != "all", kv[0])):
        w = wilson(c["passed"], c["scored"])
        if k == "all":
            p = score_rules.score_parts({"passed": c["passed"], "decided": c["scored"],
                                         "unsure": outcomes.count("unsure")},
                                        len(outcomes))
            parts.append("all " + score_rules.score_line(
                p, f"{p['rate']:.0%}, likely {w[0]:.0%} to {w[1]:.0%}" if w and p["rate"] is not None else None))
            continue
        parts.append(f"{k} {c['passed']} of {c['scored']}" + (f", {w[0]:.0%} to {w[1]:.0%}" if w else ""))
    return "; ".join(parts)


def tries_line(sides: list[list[dict]]) -> str | None:
    """A check's number over its tries: each question counted whole by its
    series reading (compare_rules.series_line), then the answers left out of
    the rate in whole answers over the tries (score_rules.score_line with
    `tries`): '8 of 10 right on every try (8 steady right); 1 right on some
    tries; 1 right on no try; over its two tries, 2 unsure were left out of the
    rate'. None with fewer than two tries."""
    sides = [s for s in sides if s]
    if len(sides) < 2:
        return None
    tries: dict[str, list] = {}
    left = {"unsure": 0}
    for side in sides:
        left["unsure"] += [answer_outcome(v) for r in side for v in (r.get("verdicts") or {}).values()].count("unsure")
        for r in side:
            for q, o in (r.get("outcomes") or {}).items():
                tries.setdefault(q, []).append(o)
    readings = {q: compare_rules.series_reading(o) for q, o in tries.items()}
    return compare_rules.series_line(readings) + "; " + score_rules.score_line(left, tries=len(sides))


current_check = loop_rules.current_check
def tries_of(a, st: State, labels: list[str]) -> dict[str, list]:
    """qid -> each try's outcome over these runs (Score's TRY_OUTCOMES names; None for no outcome)."""
    out: dict[str, list] = {}
    for label in labels:
        for q, o in with_summary(a, {"label": label}, st.get("rows_dir"))["outcomes"].items():
            out.setdefault(q, []).append(o)
    return out


def standing_report(a, st: State, labels: list[str], n: int) -> dict:
    """Where each question stands over these runs: its series reading
    (compare_rules.SERIES_READINGS), the line that counts every question, and
    each working question's reading, right tries and tries. A holdout or test
    question is counted, never named."""
    from boxes import loop_rules
    splits = case_splits(a.set_dir)
    tries = tries_of(a, st, labels)
    # A question whose golden changed during the run is set aside, awaiting sign-off (CO2): it is in no count.
    aside = awaiting_signoff(a, st)
    readings = {q: compare_rules.series_reading(o) for q, o in tries.items() if q not in aside}
    own = (st.get("checks") or {}).get(str(n)) or {}
    unknown = first_pin_unknown(a, st)
    line = compare_rules.series_line(readings) + (
        f"; {len(aside)} set aside, awaiting sign-off (its golden changed during the run): {', '.join(sorted(aside))}"
        if aside else "") + (
        f"; {FIRST_PIN_UNKNOWN} for {len(unknown)} question(s): this run's record holds no first pin of their "
        f"goldens, so a golden changed during the run is not caught" if unknown else "")
    return {"check": n, "reruns": max(len(labels) - len((own.get("a") or []) + (own.get("b") or [])), 0),
            "tries": max((len([x for x in o if x is not None]) for o in tries.values()), default=0),
            "line": line, "awaiting_signoff": aside,
            # Counted whole; only the working questions are named (a held-out one never is).
            "first_pin_unknown": {"questions": len(unknown),
                                  "working": [q for q in unknown if splits.get(q, "") in WORKING_SPLITS]},
            "all_right": loop_rules.all_right(
                {q: x for q, x in readings.items() if splits.get(q, "") in WORKING_SPLITS}),
            "questions": {q: {"reading": readings.get(q), "right": sum(x in score_rules.RIGHT_OUTCOMES for x in o),
                              "tries": len([x for x in o if x is not None]),
                              **({"unsure": o.count(compare_rules.UNSURE_TRY)}
                                 if compare_rules.UNSURE_TRY in o else {})}
                          for q, o in sorted(tries.items()) if splits.get(q, "") in WORKING_SPLITS}}


# A try the judges left for a person, in R show's line for a question: a try, neither right nor wrong
# (compare_rules.UNSURE_TRY), so the question is not right on every try.
UNSURE_TRY_WORDS = "no verdict, the judges left it for a person"

# How a try's route check reads in R show (score_rules.ROUTE_CHECKS, by name).
ROUTE_SHORT = {"expected": "expected", "other": "other", "forbidden": "a forbidden field", "unchecked": "not checked",
               "no_route": "none"}


def route_words(r: dict) -> str:
    """One try's route check in R show: 'route expected', or, for a question the model lacks a
    definition for, the check's own note, which names the term ('no route to check: the model lacks
    summer'): nothing was compared, so it never reads as a route taken or missed."""
    if r.get("route_check") == "no_route":
        return r.get("route_note") or score_rules.ROUTE_CHECKS["no_route"]
    return f"route {ROUTE_SHORT.get(r.get('route_check') or '', 'not checked')}"


def question_lines(a, st: State, labels: list[str]) -> list[str]:
    """Each working question over these runs as Score and Compare read it: the reading over its tries
    (compare_rules.SERIES_READINGS), then each try's outcome, a wrong answer's tag, its route check and
    what search did for it (score_rules.TRY_OUTCOMES, WRONG_TAGS, ROUTE_CHECKS, ANSWER_SEARCH_WORDS).
    Questions that read the same on every try share one line. A question steady right by the expected
    route with search found on every try is counted, not listed. A held-out question is never named."""
    splits = case_splits(a.set_dir)
    words = {o["name"]: o["words"].lower() for o in score_rules.TRY_OUTCOMES.values()}
    tries: dict[str, list[dict]] = {}
    for label in labels:
        for r in run_answers(a, label, st.get("rows_dir")):
            if splits.get(r["qid"], "") in WORKING_SPLITS:
                tries.setdefault(r["qid"], []).append(r)
    same: dict[str, list[str]] = {}
    plain: list[str] = []
    for q, rows in sorted(tries.items()):
        reading = compare_rules.series_reading(compare_rules.series_try(r.get("try_outcome"), r.get("outcome"))
                                               for r in rows)
        if reading == "steady_right" and all(r.get("try_outcome") == "right" and r.get("route_check") == "expected"
                                             and r.get("search_outcome") == "first_search" for r in rows):
            plain.append(q)
            continue

        def one(r: dict) -> str:
            tag = score_rules.WRONG_TAGS.get(r.get("wrong_tag") or "")
            found = (score_rules.SEARCH_OUTCOME_WORDS.get(r.get("search_outcome") or "", {}).get("label")
                     or score_rules.SEARCH_OUTCOME_WORDS[score_rules.SEARCH_UNDECIDED]["label"])
            none = UNSURE_TRY_WORDS if r.get("outcome") == compare_rules.UNSURE_TRY else "no verdict"
            return (words.get(r.get("try_outcome") or "", none) + (f": {tag.lower()}" if tag else "")
                    + f" ({route_words(r)}, search: {found})")
        said = compare_rules.SERIES_READINGS[reading]["words"].lower() if reading else compare_rules.NO_READING_WORDS
        each = [one(r) for r in rows]
        same.setdefault(f"{said}. " + (f"every try ({len(each)}): {each[0]}" if len(set(each)) == 1 and len(each) > 1
                                       else "; ".join(f"try {i}: {x}" for i, x in enumerate(each, 1))), []).append(q)
    out = [f"{', '.join(qs)}: {text}" for text, qs in same.items()]
    if plain:
        out.append(f"{len(plain)} more working question(s): steady right, by the expected route, search found, on "
                   f"every try: {', '.join(plain)}")
    return out


def failing_searches(a, st: State, labels: list[str]) -> list[str]:
    """A line per working question not right on every try of these runs: the searches each try that
    was not right sent, as the run stored them (its search_target rows, in the order sent). eval-improve
    says a field is described in the words the failing answers searched with, and that those words are in
    R show (paid run 8, item 9: they were only in the out folder). Tries that sent the same searches share
    a line; a try that sent none says so. A held-out question is never named."""
    splits = case_splits(a.set_dir)
    dirs = [pathlib.Path(d) for d in ([st.get("rows_dir")] if st.get("rows_dir") else [])] + [pathlib.Path(a.out)]
    tries: dict[str, list[tuple[str, str]]] = {}
    for label in labels:
        failing = {r["qid"] for r in run_answers(a, label, st.get("rows_dir"))
                   if splits.get(r["qid"], "") in WORKING_SPLITS
                   and (r.get("try_outcome") or "") not in score_rules.RIGHT_OUTCOMES
                   and compare_rules.series_try(r.get("try_outcome"), r.get("outcome")) is not None}
        if not failing:
            continue
        rows = next((got for d in dirs if d.is_dir() for got in [read_rows(d, "search_target", run_id=label)] if got), [])
        sent: dict[str, list[str]] = {q: [] for q in failing}
        for r in sorted(rows, key=lambda r: (int(r.get("attempt") or 0), int(r.get("seq") or 0),
                                             int(r.get("target_index") or 0))):
            text = f"{r.get('target_type') or '?'}" + (f" \"{r['search_text']}\"" if r.get("search_text") else
                                                      ", listing")
            if r.get("qid") in sent and text not in sent[r["qid"]]:
                sent[r["qid"]].append(text)
        for q in failing:
            tries.setdefault(q, []).append((label, ", ".join(sent[q]) or "no search with a target"))
    out = []
    for q, got in sorted(tries.items()):
        by: dict[str, list[str]] = {}
        for label, said in got:
            by.setdefault(said, []).append(label)
        out.append(f"{q}: " + "; ".join(f"{said} ({', '.join(runs)})" for said, runs in by.items()))
    return out


# A try's search and the search check read ONE measure (score_rules, "the search outcome"): the try's from the
# calls its own answerer made, the check's from those calls sent again on the served model.
TRY_SEARCH_WORDS = ("A try's search is how that answerer's own calls got it the fields of one way to answer: "
                    "by the first search, a later search, a listing, or never. The search check, further down, "
                    "reads the same thing from those calls sent again")


def candidate_runs(st: State, n: int, c: dict) -> tuple[int | None, list[str]]:
    """(the check, its runs so far) of a candidate's own answer check, with its reruns on the candidate:
    the finished check, else the one half measured. (None, []) before any run of it."""
    ck = (st.get("checks") or {}).get(str(c.get("check") or ""))
    p = st.get("pending") or {}
    if ck:
        num, labels = int(c["check"]), [*(ck.get("a") or []), *(ck.get("b") or [])]
    elif p.get("role") == "candidate" and p.get("cand") == n and (p.get("a") or p.get("b")):
        num, labels = int(p["n"]), [r["label"] for r in [*(p.get("a") or []), *(p.get("b") or [])]]
    else:
        return None, []
    return num, labels + list((c.get("reruns") or {}).get("candidate") or [])


def stale_route_lines(a, st: State, labels: list[str]) -> list[str]:
    """A line per working question whose golden's routes are stale on the model these runs measured: a
    stored route no longer gives the golden's value, or no longer runs (the STALE-ROUTES Findings the
    answer runs' Diagnose stored, boxes/diagnose_answer.py). A finding against the set, never a search
    miss. Each question once, from its newest run; a held-out one is counted, never named.

    The same Findings name a question that was right although its routes say the model lacks a definition
    (cause "right with no route"): its line says on how many of these runs' tries it was right, and that
    every try right means the model does answer it, so the golden agent writes it a route."""
    from boxes import diagnose_answer
    splits = case_splits(a.set_dir)
    store = record_store(a, st)
    code = diagnose_answer.CAUSES["stale routes"][0]
    no_route = "right with no route"
    seen: dict[str, tuple] = {}
    right: dict[str, tuple] = {}
    right_tries: dict[str, int] = {}
    tries: dict[str, int] = {}
    for label in reversed(labels):
        sc = store.run_scorecard(label)
        if sc is None:
            continue
        for v in sc.items:
            tries[v["qid"]] = tries.get(v["qid"], 0) + 1
        for f in store.findings(sc.id):
            if f.code != code:
                continue
            for i in f.items:
                if f.cause == no_route:
                    right.setdefault(i["qid"], (f, i))
                    right_tries[i["qid"]] = right_tries.get(i["qid"], 0) + 1
                else:
                    seen.setdefault(i["qid"], (f, i))
    out = [f"stale routes, a finding against the set ({f.code}, {f.failure_group}, owner {f.owner}, finding {f.id}): "
           f"{q}: {i.get('why') or 'a stored route is stale'}; fix: {diagnose_answer.FIX}"
           for q, (f, i) in sorted(seen.items()) if splits.get(q, "") in WORKING_SPLITS]
    for q, (f, i) in sorted(right.items()):
        if splits.get(q, "") not in WORKING_SPLITS:
            continue
        every = right_tries[q] == tries.get(q)
        out.append(f"right with no route, a finding against the set ({f.code}, {f.failure_group}, owner {f.owner}, "
                   f"finding {f.id}): {q}: right on {right_tries[q]} of {tries.get(q, right_tries[q])} tries, and its "
                   f"routes say the model lacks a definition. "
                   + ("Every try was right, so the model does answer it: have the golden agent write a route from "
                      "what the answers read, checked by a script (golden_routes.py rewrite --set <set> --qid "
                      f"{q})." if every else "Not every try was right: the answer may have built the definition "
                                             "by hand. Nothing to do yet.")
                   + (f" {i['why'].split('. Its query: ', 1)[1]}" if ". Its query: " in (i.get("why") or "") else ""))
    held = sum(1 for q in seen if splits.get(q, "") not in WORKING_SPLITS)
    held_right = sum(1 for q in right if splits.get(q, "") not in WORKING_SPLITS)
    return (out + ([f"stale routes on {held} held-out question(s): {diagnose_answer.FIX}"] if held else [])
            + ([f"right with no route on {held_right} held-out question(s): {diagnose_answer.FIX_NO_ROUTE}"]
               if held_right else []))


def try_of(tried: str | None) -> dict:
    """One try as the series reads it (`try`, compare_rules.series_try) and as unstable_half reads it
    (`outcome`: pass for a right try, fail for a wrong one, neither for one the judges left for a
    person, None for no try). One reading: R show's line for a question, the count of questions right
    on every try and the unstable findings all start from `try`."""
    return {"try": tried, "outcome": None if tried is None else "pass" if tried in score_rules.RIGHT_OUTCOMES
            else "neither" if tried == compare_rules.UNSURE_TRY else "fail"}


def run_tries(a, st: State, label: str) -> list[dict]:
    """One run's answers as unstable_half reads them: each working or held-out
    question's try (try_of), result rows, prose and query. From the stored answers;
    for a judged copy the record never holds (R repair), from its run folder."""
    rows = run_answers(a, label, st.get("rows_dir"))
    if rows:
        return [{"run": label, "qid": r["qid"], **try_of(compare_rules.series_try(r.get("try_outcome"), r.get("outcome"))),
                 "rows": r.get("rows"), "judge_votes": r.get("judge_votes"),
                 "answer_text": r.get("answer_text"), "final_query": r.get("final_query")} for r in rows]
    import ledger
    d = run_dir(a, label)
    if not (d / "events.jsonl").is_file():
        return []
    by: dict[str, dict] = {}
    for e in ledger.read_jsonl(d / "events.jsonl"):
        if e.get("qid") and e.get("kind") in ("attempt", "score"):
            by.setdefault(e["qid"], {})[e["kind"]] = e
    v = lambda x: (x.get("score") or {}).get("verdict")  # noqa: E731
    counts = lambda x: score_rules.counts(x.get("score") or {})  # noqa: E731
    return [{"run": label, "qid": q, **try_of(compare_rules.series_try(
                score_rules.try_outcome(v(x), counts=counts(x))[0], score_rules.answer_outcome(v(x), counts(x)))),
             "rows": None, "judge_votes": (x.get("score") or {}).get("judge_votes"),
             "answer_text": (x.get("attempt") or {}).get("answer_text"),
             "final_query": (x.get("attempt") or {}).get("final_query")} for q, x in by.items()]


def unstable_findings(a, st: State, labels: list[str]) -> list:
    """A Finding (code UNSTABLE-*, diagnose_rules.unstable_half) for each
    working question right on some tries of these runs and not on others
    (compare_rules.unstable_series, the series reading "right on some tries", so
    this list and the count of questions right on every try cannot disagree):
    which half is flaky, its owner and its fix, from the stored answers and
    the flip classifier's classes stored for a pair of these runs. Each is
    anchored on the newest run's Scorecard; its id is its content, so the
    same runs always give the same finding. A held-out question is never
    read."""
    from boxes import values
    splits = case_splits(a.set_dir)
    by_q: dict[str, list[dict]] = {}
    for label in labels:
        # A try whose fields were served unpicked was measured another way than the rest (Score's mark):
        # it is no try of the series, so it never makes its question unstable.
        off = unpicked_qids(a, st, label)
        for t in run_tries(a, st, label):
            if splits.get(t["qid"], "") in WORKING_SPLITS and t["qid"] not in off:
                by_q.setdefault(t["qid"], []).append(t)
    store = record_store(a, st)
    classes: dict[str, list[str]] = {}
    for r in store.rows("finding"):
        if r.get("code") != "flip":
            continue
        for i in json.loads(r.get("items_json") or "[]"):
            if i.get("run_a") in labels and i.get("run_b") in labels and r.get("cause"):
                classes.setdefault(i.get("qid"), []).append(r["cause"])
    sc = next((c for c in (store.run_scorecard(lab) for lab in reversed(labels)) if c is not None), None)
    out = []
    for q, tries in sorted(by_q.items()):
        outcomes = [t["outcome"] for t in tries]
        if not compare_rules.unstable_series(t["try"] for t in tries):
            continue
        half, why = diagnose_rules.unstable_half(tries, classes.get(q, []))
        found = nothing_to_repair(st, q)
        if half == "judge" and found:
            # The repair agent read the rubric and both answers and stored nothing: the rubric is not what
            # is flaky. R show stops asking for a repair and says what it found; a diagnosis says the rest.
            half, why = "unknown", (f"{why}; and the repair agent found nothing to repair in its golden "
                                    f"({found}), so the judge is not the flaky half")
        out.append(values.Finding(
            instrument="answer", scorecard_id=sc.id if sc else "", measurement_id=sc.measurement_id if sc else "",
            need="", cause=diagnose_rules.UNSTABLE_CAUSE[half], code=diagnose_rules.UNSTABLE_CODE[half],
            owner=diagnose_rules.UNSTABLE_OWNER[half], failure_group=diagnose_rules.finding_group(
                diagnose_rules.UNSTABLE_CODE[half]),
            items=[{"qid": q, "split": splits.get(q, ""), "half": half, "why": why,
                    "right": outcomes.count("pass"), "tries": len([o for o in outcomes if o is not None]),
                    "unsure": outcomes.count("neither"),
                    "outcomes": outcomes, "runs": [t["run"] for t in tries],
                    "flip_classes": sorted(set(classes.get(q, []))),
                    "component": diagnose_rules.UNSTABLE_COMPONENT[half], "fix": diagnose_rules.UNSTABLE_FIX[half]}],
            model={}, at=now()))
    return out


def unstable_row(f) -> dict:
    """What R show and the loop read of an unstable Finding."""
    i = f.items[0]
    return {"qid": i["qid"], "finding": f.id, "code": f.code, "owner": f.owner, "cause": f.cause,
            "half": i["half"], "why": i["why"], "fix": i["fix"], "right": i["right"], "tries": i["tries"],
            "unsure": int(i.get("unsure") or 0)}


def tries_words(u: dict) -> str:
    """'right on 2 of 3 tries, 1 left for a person by judges that were not sure': an unstable question's
    tries (unstable_row), with the tries that were neither right nor wrong named, so "2 of 3" is never
    read as one wrong try."""
    return (f"right on {u['right']} of {u['tries']} tries"
            + (f", {u['unsure']} left for a person by judges that were not sure" if u.get("unsure") else ""))


def unstable_words(f) -> str:
    """'q1: right on 1 of 2 tries; the answer is flaky: ... (finding fd-..., owner model)'."""
    u = unstable_row(f)
    return (f"{u['qid']}: {tries_words(u)}; {u['cause']} "
            f"(finding {u['finding']}, {u['code']}, owner {u['owner']})")


def finish_check(a, st: State, p: dict, verdict: str, failed: list[str], numbers: dict, cmp_=None) -> None:
    """Store a check as a Check value (boxes/values.Check) read from its
    Comparison `cmp_` (none for a check abandoned or quick), and keep it in state."""
    from boxes import values
    n, role, cand = p["n"], p["role"], p.get("cand")
    if not numbers:
        r = p["a"][0]
        cases = count_lines(a.set_dir / "cases.jsonl")
        numbers = {"cases": cases, "unscored": cases - r["scored"] if cases else None,
                   "doubted": len(r.get("doubted") or []), "passed_a": r["passed"]}
    if cmp_ is not None:
        record_store(a, st).write_comparison(cmp_)
    k = values.Check(
        comparison_id=cmp_.id if cmp_ is not None else "", result=verdict.lower(), reasons=list(failed),
        numbers={x: v for x, v in numbers.items() if v is not None},
        splits={side: {k: {"passed": c["passed"], "scored": c["scored"], "low": w[0] if w else None,
                           "high": w[1] if w else None}
                       for k, c in sorted(side_splits(p[side]).items()) for w in (wilson(c["passed"], c["scored"]),)}
                for side in ("a", "b") if p[side]},
        runs={side: [r["label"] for r in p[side]] for side in ("a", "b")}, at=now())
    record_store(a, st).write_check(k, check_batch(st.wf, n, role, cand, verdict), {
        "workflow_run_id": st.wf, "check_n": n, "role": role, "candidate_id": p.get("cid") or ""})
    st["checks"][str(n)] = {"role": role, "cand": cand, "verdict": verdict, "failed": list(failed),
                            "a": [r["label"] for r in p["a"]], "b": [r["label"] for r in p["b"]],
                            "sliced": any(r.get("slice") for r in p["a"] + p["b"])}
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
        covers = (p.get("params") or {}).get("covers") or []
        if covers and verdict == "VALID":
            # The answer check of the edits kept at search beneath it: the search loop is over.
            st.cands()[str(cand)]["covers"] = list(covers)
            close_search_loop(st)
    if role == "confirm" and p.get("cid"):
        # A quality check of one named candidate (`R measure --confirm <candidate>`) is a measurement. It
        # decides nothing: no rule reads it, so it writes no `kept`. Before, a valid one kept the candidate,
        # whatever the answers said, and an open or dropped candidate measured this way became kept with no
        # Decision behind it. A candidate is kept, dropped or undecided only by a rule (R decide).
        print(f"# check {n} measured {p['cid']} and decides nothing: a change is kept, dropped or undecided "
              f"only by a rule (R decide; the confirm check of kept edits is a plain R measure, twice, then "
              f"R check and R decide)", file=sys.stderr)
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


def doubted_in(a, labels: list[str], rows_dir: str | None = None) -> set[str]:
    """The questions whose golden the judge doubted, or the set says is
    wrong (score_rules.golden_doubted), in any of these runs."""
    out: set[str] = set()
    for label in labels:
        out |= run_doubts(a, label, rows_dir)
    return out


def right_again(a, st: State, targets: list[str]) -> dict[str, str]:
    """The targets an earlier kept candidate aimed at that the base now gets
    right on every try (base_check's runs), each with that candidate's id. A
    kept edit's target may be aimed at again while it is still wrong."""
    from boxes import score_rules
    aimed = {q: c["id"] for _, c in kept_quality(st) for q in c.get("targets") or [] if q in targets}
    if not aimed:
        return {}
    try:
        runs = [side_verdicts(a, [label], st.get("rows_dir")) for label in base_check(st)[1]]
    except Refused:  # a base run no longer here: nothing to read, so nothing is flagged
        return {}
    return {q: cid for q, cid in aimed.items()
            if runs and all(score_rules.outcome(r.get(q)) == "pass" for r in runs)}


def run_doubts(a, label: str, rows_dir: str | None = None) -> set[str]:
    """One run's doubted goldens, from its stored verdicts; for a judged copy
    the record never holds (R repair), from its own score events."""
    rows = run_answers(a, label, rows_dir)
    if rows:
        return {r["qid"] for r in rows if r["doubted"]}
    f = run_dir(a, label) / "events.jsonl"
    from ledger import read_jsonl
    return {e.get("qid") for e in (read_jsonl(f) if f.is_file() else [])
            if e.get("kind") == "score" and e.get("qid") and score_rules.golden_doubted(e)}


def flagged_targets(a, st: State, targets: list[str], doubted: set[str]) -> tuple[list[str], list[str]]:
    """(the targets kept, the gates gone past) for a quality candidate. A
    target whose golden the judge doubted in the baseline check (held for repair:
    the keep rule leaves it out of every rule) or that the judge check gave
    mixed verdicts is usually not worth targeting. Each is dropped with a
    warning, unless --target-ok names it and --why says why."""
    ok = {q.strip() for q in (getattr(a, "target_ok", "") or "").split(",") if q.strip()}
    mixed = set(judge_mixed_qids(a, st))
    right = right_again(a, st, targets)
    kept, gates = [], []
    for q in targets:
        why = ("doubted_target", "the judge doubted its golden in the baseline check, so the keep rule holds it "
               "for repair unless a candidate run matches that golden") if q in doubted else (
              ("mixed_target", "the judge check gave it mixed verdicts, so a failure there is usually the "
               "rubric's") if q in mixed else (
              ("right_target", f"{right[q]} aimed at it and was kept, and the base now gets it right on every "
               "try, so there is nothing left to fix") if q in right else None))
        if why is None:
            kept.append(q)
        elif q in ok:
            past_gate(a, why[0], f"{q}: {why[1]}.", f"leave {q} out of --target-ok")
            kept.append(q)
            gates.append(why[0])
        else:
            print(f"# {q} is left out of the targets: {why[1]}. "
                  + ("" if why[0] == "right_target" else
                     f"Start the repair agent for it (reference/repair-agent.md), handing it {repair_request(a, [q])}"
                     f"{'; when it finds nothing wrong, R repair --qid ' + q + ' --clear' if q in doubted else ''}; or ")
                  + f"{'Keep' if why[0] == 'right_target' else 'keep'} it with --target-ok {q} --why \"<the reason>\".",
                  file=sys.stderr)
    for q in sorted(ok - set(targets)):
        print(f"# --target-ok {q}: not one of --targets, so it does nothing.", file=sys.stderr)
    return kept, gates


def cmd_candidate(a) -> int:
    st = State.load(a.out)
    st.wf
    if getattr(a, "reopen", None):
        return reopen_candidate(a, st)
    if not a.title:
        raise Refused("a new candidate has a title.", '--title "<what the edit does>"')
    task = st.task()
    if not task.startswith("improve-"):
        raise Refused(f"a candidate belongs to an improve task, not {task}.",
                      "R begin --task improve-quality (or improve-latency)")
    kind = "quality" if task == "improve-quality" else "latency"
    gates: list[str] = []
    if kind == "quality":
        if not a.targets:
            raise Refused("a quality candidate names the questions it targets.", "--targets q1,q2")
        if not st.get("baseline_check"):
            raise Refused("there is no VALID baseline check.", "R measure, R measure, R check on the published model")
        signoff_guard(a, st)
        edit_kind, attested, kind_gates0, attested_how = stated_kind(a)
        gates += kind_gates0
    else:
        edit_kind = attested = attested_how = ""
        if not a.option:
            raise Refused("a latency candidate names the simulated option it writes.", "--option <option>")
        if getattr(a, "baseline_replay", None):
            labels = [x.strip() for x in a.baseline_replay.split(",") if x.strip()]
            if len(labels) < 2:
                raise Refused("--baseline-replay names two or more replays of the unchanged model, oldest first: "
                              "all of them measure the noise and the last is the base.",
                              "--baseline-replay <earlier label>,<later label>")
            st["base_replays"] = [earlier_baseline(a, st, x) for x in labels]
            st["baseline_replay"] = st["base_replays"][-1]
            st["base_n"] = st.get("replay_n") or 0
        if not st.get("baseline_replay"):
            raise Refused("there is no baseline replay.", "R measure on the model as it is, twice")
        noise = base_pair(st)[0]
        # The option must be one the stored simulation scored (Propose's check
        # on a latency candidate: it writes an option that exists).
        known = sorted({o.get("option") for o in stored_rows(a, "option")
                        if o.get("workflow_run_id") == st.wf and o.get("option")
                        and o.get("simulation_id") == st.get("simulation_id")})
        if a.option not in known:
            raise Refused(f"--option {a.option} is not an option of this workflow run's stored simulation"
                          + (f" ({st.get('simulation_id')}: {', '.join(known[:12])})" if known else
                             ": none is stored yet") + ".",
                          "R options --simulation <its folder>, then name one of its options in --option")
        repo = model_repo(a)
        option_checks(a, st, a.option, getattr(a, "base_tree", None) or (repo_point(repo)["commit"] if repo else None),
                      finished=False)
        again = propose_rules.latency_repeat(a.option, [c for _, c in sorted(st.cands().items(),
                                                                             key=lambda x: int(x[0]))])
        if again:
            past_gate(a, "repeated_edit", again, "write another option, or put the model back and change what "
                                                 "dropped it")
            gates.append("repeated_edit")
    oc = st.open_candidate()
    if oc:
        raise Refused(f"candidate {oc[1]['id']} is still open.", "R decide, R predict or R reject it first")
    # A model R owes is served before the next edit starts from it, so its base is that model and no restore
    # later writes over the new edit (pay_owed refuses when the files changed).
    pay_owed(a, st, "R candidate")
    skip = (getattr(a, "skip_search", "") or "").strip()
    if skip and kind != "quality":
        raise Refused("--skip-search is for a quality candidate.", "drop --skip-search")
    # An answer candidate: its test is the answer check. A define edit is one by its kind
    # (propose_rules.ANSWER_KINDS); any other is one when --skip-search says search cannot see it. Only
    # the search phase asks: after it every candidate is an answer candidate.
    answers = bool(skip) or edit_kind in propose_rules.ANSWER_KINDS
    if kind == "quality":
        ph = loop_phase(a, st)
        if answers and phase_gate(a, st, ph):
            gates.append("search_first")
        held = None if answers else search_refusal(ph)
        if held:
            raise Refused(*held)
        # The judge check guards a paid answer check, so a candidate the
        # search check screens goes on without it; and it asks once a workflow
        # run: a reason stored on an earlier candidate still holds.
        jc = None if not answers and ph["phase"] == "search" else judge_check_refusal(a, st)
        if jc and jc[0] in gates_past(a, st):
            print(f"# {GATE_WORDS[jc[0]]}: an earlier candidate of this workflow run went past it with a reason, "
                  f"which still holds. {jc[1]}", file=sys.stderr)
        elif jc:
            past_gate(a, *jc)
            gates.append(jc[0])
    paid = answer_checks(st)
    if paid >= a.max_tries:
        raise Refused(f"{paid} candidates that cost an answer check were already tried in this workflow run "
                      f"(at most {a.max_tries}; edits decided at the search check are not counted).", "R end, and report what the candidates showed; or, with a "
                      f'strong reason, --max-tries {paid + 1} --why "<the reason>"')
    if paid >= MAX_TRIES:
        past_gate(a, "max_tries", f"{paid} candidates were already tried in this workflow run, "
                  f"and the usual limit is {MAX_TRIES}.", "R end, and report what the candidates showed")
        gates.append("max_tries")
    n = len(st.cands()) + 1
    cid = candidate_id(st.wf, n)
    targets = [t.strip() for t in (a.targets or "").split(",") if t.strip()]
    if kind == "latency":
        # The queries it is meant to make faster (propose_rules.latency_aims):
        # named, or the ones its option's tables are forecast to answer.
        targets, said = latency_aims(a, st, targets)
        if said:
            raise Refused(said + ".", "--targets <qid,qid>: the queries the option's tables should answer")
    if kind == "quality":
        not_dev = non_dev_targets(a.set_dir, targets)
        if not_dev:
            raise Refused(f"targets must be dev questions; {', '.join(not_dev)} is not.",
                          "name only dev questions in --targets")
        ck0 = st["checks"][str(st["baseline_check"])]
        targets, flagged = flagged_targets(a, st, targets, doubted_in(a, rejudged(st, st.get("base_labels") or ck0["a"] + ck0["b"]),
                                                                  st.get("rows_dir")))
        gates += flagged
        if not targets:
            raise Refused("every target was left out (see above), so the candidate targets nothing.",
                          "name other dev questions in --targets; or keep a flagged one with --target-ok "
                          '<qid> --why "<the reason>"')
        # A search candidate may aim at a question the first search did not find, when a search change can
        # act on a cause of it (propose_rules.check_candidate).
        found = [] if answers or ph["phase"] != "search" else [
            {"cause": c["cause"], "owner": c["owner"], "qids": [x["qid"]]}
            for x in ph.get("not_found") or [] for c in x["causes"]]
        targets, checked = candidate_checks(a, st, targets, base_check(st)[1], found,
                                            searching=not answers and ph["phase"] == "search")
        gates += checked
        # The checks of its kind on the edit made so far: `eval.py optimize` edits before it opens the
        # candidate, so a failure stops it here, before anything is measured (edit_checks runs them again).
        repo0 = model_repo(a)
        base0 = (getattr(a, "base_tree", None) or repo_point(repo0)["commit"]) if repo0 else None
        diff0 = model_diff(a, repo0, base0, None) if base0 else None
        kind_found = None
        if (diff0 or "").strip():
            got0, kind_found = kind_refusals(a, edit_kind, diff0, True)
            for r in got0:
                if not r["passable"]:
                    raise Refused(f"a {edit_kind} edit: {r['said']}", r["fix"])
                past_gate(a, r["check"], f"a {edit_kind} edit: {r['said']}", r["fix"])
                gates.append(r["check"])
    if kind == "quality" and (st.get("confirm") or (st.get("pending") or {}).get("confirm")):
        cf = st.get("confirm") or st.get("pending") or {}
        # A decided confirm check is over: nothing to say.
        cf.get("decided") or print(f"# the confirm check of the kept edits (check {cf.get('check') or cf.get('n')}) has started. A new "
              f"candidate changes what it confirms, so it runs again, on every question, after this candidate "
              f"is decided" + (": the half-measured confirm check is abandoned." if not st.get("confirm") else "."),
              file=sys.stderr)
        if (st.get("pending") or {}).get("confirm"):
            abandon_check(a, st, st["pending"])
        st["confirm"] = None
    base_cand = st.get("base_candidate") if kind == "quality" else ""
    # Where the edit starts: its change is the diff from here (record_change), and R serves its base from here.
    repo = model_repo(a)
    point = repo_point(repo) if repo else {}
    starts = {"base_commit": point.get("commit"), "branch": point.get("branch"),
              "base_tree": getattr(a, "base_tree", None) or snapshot_tree(a)} if repo else {}
    write(a.out, "candidate", cid, [{**base_row(st), "candidate_id": cid, "kind": kind, "n": n,
                                     "base_commit": starts.get("base_commit") or None,
                                     "base_tree": starts.get("base_tree") or None,
                                     "base_version": st.get("base_version"), "option_id": a.option or "",
                                     "simulation_id": (st.get("simulation_id") or "") if a.option else "",
                                     "base_candidate_id": base_cand or "",
                                     "title": clip("candidate", "title", a.title, one_line=True),
                                     "summary": clip("candidate", "summary", a.what),
                                     "gates": ",".join(g for g in CANDIDATE_GATES if g in gates),
                                     "why": clip("candidate", "why", why_given(a)) if gates else None,
                                     "edit_kind": edit_kind,
                                     "attested_source": clip("candidate", "attested_source", attested,
                                                             one_line=True) if attested else ""}])
    write(a.out, "candidate_target", cid, [{**base_row(st), "candidate_id": cid, "qid": q} for q in targets])
    event(a, st, cid, "open")
    if kind == "quality":
        ck = st["checks"][str(st["baseline_check"])]
        # A kept candidate is the base of the next: its runs, reruns included,
        # are the baseline's. One screened on `focus` answered only its focus
        # questions, so the next is compared with the baseline check of every
        # question instead (concepts.md, "Selection").
        base_runs = base_check(st)[1]
    else:
        base_runs = [st["baseline_replay"]]
    write(a.out, "candidate_run", f"{cid}_b", [{**base_row(st), "candidate_id": cid, "run_id": r,
                                                "role": "baseline"} for r in base_runs])
    st.cands()[str(n)] = {"id": cid, "kind": kind, "last": "open", "targets": targets,
                          "option": a.option or "", "baseline": base_runs[0], "base_labels": base_runs,
                          "baseline_check": st.get("baseline_check"), "base_candidate": base_cand or "",
                          **({"skip_search": skip} if skip else {}),
                          **({"edit_kind": edit_kind, "attested_source": attested} if edit_kind else {}),
                          **({"unattested_why": why_given(a)}
                             if propose_rules.unattested(edit_kind, attested) else {}),
                          **({"kind_gates": sorted(g for g in gates if g in propose_rules.KIND_CHECKS)}
                             if kind == "quality" and any(g in propose_rules.KIND_CHECKS for g in gates) else {}),
                          **({"curate_check": {**kind_found, "when": "when it was opened"}}
                             if kind == "quality" and kind_found else {}),
                          **({"noise_runs": noise, "workload": (st.get("replay_workloads") or {}).get(base_runs[0]),
                              "simulation": st.get("simulation_id") or ""}
                             if kind == "latency" else {})}
    record_commits(a, st)
    st.cands()[str(n)].update(starts)
    notes(a, cid, f"# {a.title}\n\n{a.what or ''}" + (
        f"\n\nKind of edit: {edit_kind}" + (f". Attested source: {attested}" if attested else "") + "."
        + (f" {propose_rules.UNATTESTED_WORDS}." if propose_rules.unattested(edit_kind, attested) else "")
        if edit_kind else "") + (
        f"\n\nWent past: {'; '.join(GATE_WORDS[g] for g in gates)}. Why: {why_given(a)}" if gates else "")
          + (f"\n\nNot decided by the search check: {skip}" if skip else ""))
    st.save()
    print(f"# candidate {cid} open; notes in {a.out / 'notes' / (cid + '.md')}", file=sys.stderr)
    if edit_kind:
        print(f"# {cid} is a {edit_kind} edit" + (f", attested by: {attested}" if attested else "")
              + (f" ({attested_how})" if attested_how else "")
              + (f". {propose_rules.UNATTESTED_WORDS}: R show and R end name it"
                 if propose_rules.unattested(edit_kind, attested) else "") + ". "
              + edit_kind_next(edit_kind), file=sys.stderr)
    if skip:
        print(f"# {cid} is not decided by the search check: {skip}. Next: edit, reload, then its answer check "
              f"(R measure)", file=sys.stderr)
    elif kind == "quality" and answers and ph["phase"] == "search":
        print(f"# {cid} is an answer candidate by its kind ({edit_kind}). Next: edit, reload, then R measure: it "
              f"sends the edit the searches already sent before any answer run is paid for", file=sys.stderr)
    elif kind == "quality" and ph["phase"] == "search":
        print("# Next: edit, reload, then R measure --search; no answer run is paid for until search improves",
              file=sys.stderr)
    elif kind == "quality" and ph.get("waiting"):
        print(f"# {cid} stands on the edits kept at search ({', '.join(ph['waiting'])}); its answer check of every "
              f"question covers them too. Next: edit, reload, then R measure, R measure, R check, R decide",
              file=sys.stderr)
    return 0


def stated_kind(a) -> tuple[str, str, list[str], str]:
    """A quality candidate's kind of edit and, for a kind that adds business
    meaning, its attested source, as `R candidate` was told
    (propose_rules.edit_kind, attested_sources), the gates it went past, and
    how each source was read: `--attested-by` may be given more than once, and
    each value is a convention id of the set or a person or a document, said
    back so a mistyped id is seen.
    Every edit states its kind: with none it is refused. A define edit names
    its attested source or is flagged (PR1): with no `--attested-by` it asks
    for `--why`, and is stored with no source and the gate
    propose_rules.UNATTESTED_GATE, so `R show`, `R end` and the change's page
    name it for a person. The agent states them; nothing here reads the edit
    to guess."""
    names = "|".join(k["name"] for k in propose_rules.KINDS_OF_EDIT.values())
    name, why = propose_rules.edit_kind(getattr(a, "edit_kind", ""))
    if why:
        raise Refused(why + ".", f"--edit-kind <{names}> (reference/framework.md, \"The kinds of edit\")")
    try:
        conventions = json.loads((a.set_dir / "set.json").read_text()).get("conventions") or []
    except (OSError, ValueError, AttributeError):
        conventions = []
    given = getattr(a, "attested_by", None) or []
    given = [given] if isinstance(given, str) else list(given)
    said = "; ".join(v for v in (" ".join(str(x).split()) for x in given) if v)
    src, why, how = propose_rules.attested_sources(name, given, conventions)
    named = ('--attested-by "<a convention id of the set (set.json), or the person or the document that '
             'says so>"')
    if why and said:
        raise Refused(f"Invalid --attested-by {said!r}: {why}.",
                      f"{named}; or leave --attested-by out and say why the edit goes ahead (--why): it is "
                      f"then stored flagged for a person")
    if why:
        past_gate(a, propose_rules.UNATTESTED_GATE,
                  why + ". With a reason it goes ahead flagged: a person confirms the definition before "
                        "anyone relies on it.", named)
        return name, "", [propose_rules.UNATTESTED_GATE], ""
    return name, src, [], propose_rules.attested_how(how)


def edit_kind_next(kind: str) -> str:
    """What a script checks once the edit of this kind is made, in words (propose_rules.EDIT_CHECKS)."""
    checks = propose_rules.EDIT_CHECKS.get(kind, ())
    if not checks:
        return "Nothing more is checked for its kind."
    return ("Checked once the edit is served (R measure, R decide): "
            + "; ".join(propose_rules.EDIT_CHECK_WORDS[c] for c in checks) + ".")


def signoff_now(a) -> dict | None:
    """Who signs off, as the set's eval.toml says now (golden_rules.signoff); None when it cannot be read."""
    try:
        import config
        return golden_rules.signoff(config.load(a.set_dir).data.get("signoff"))[0]
    except Exception:  # noqa: BLE001 -- no readable eval.toml: nothing to compare
        return None


def signoff_in_force(a, st: State) -> dict | None:
    """Who signs off now: while a run's step is open, the setting the run pinned when it began, or the
    strictest when the run holds none (signoff_unknown) or the set's eval.toml no longer says the same;
    otherwise what the set's eval.toml says now."""
    now_ = signoff_now(a)
    if st.get("workflow") and st.get("step"):
        if not st.get("signoff"):
            signoff_unknown(st)
            st.save()
        # A setting changed during the run turns nothing on: the strictest holds until the run ends.
        return golden_rules.signoff_in_force(now_, st["signoff"], unknown=bool(st.get("signoff_unknown")))
    return now_


def signoff_guard(a, st: State) -> None:
    """Refuse when the set's sign-off setting is not what the run pinned when
    it began (propose_rules.signoff_changed): only a person changes who signs
    off, and never during a run. The pin is never taken from the setting as it
    is now: a run that holds none cannot show a change, so it reads the
    strictest setting instead (signoff_in_force), and nothing is refused here."""
    if not st.get("signoff"):
        signoff_unknown(st)
    if st.get("signoff_unknown"):
        return
    now_ = signoff_now(a)
    said = propose_rules.signoff_changed(st.get("signoff"), now_)
    if said:
        r = propose_rules.edit_refusals(None, signoff=said)[0]
        raise Refused(r["said"], r["fix"])


def kind_refusals(a, kind: str, diff: str | None, has_repo: bool) -> tuple[list[dict], dict | None]:
    """(what Propose's rules refuse about an edit of this kind as it stands,
    what a curate edit's check on the model server found, else None):
    propose_rules.edit_refusals, fed for a curate edit by edit_checks.py (the
    whole package compiles; the queries people ran compile on the edit).
    Nothing is asked of the server before there is an edit to check."""
    if kind not in propose_rules.EDIT_CHECKS:
        return [], None
    errors = workload = found = reports = apps = None
    if "package_compiles" in propose_rules.EDIT_CHECKS[kind] and ((diff or "").strip() or not has_repo):
        import edit_checks as on_server
        errors, workload = on_server.check(a.set_dir, getattr(a, "workload", None))
        found = {"at": now(), "compiles": errors == [] if errors is not None else None,
                 "queries": workload.get("queries"), "failed": len(workload.get("failed") or []),
                 "missing": workload.get("missing"), "file": workload.get("file")}
        # What curation can break that a compile does not show, asked only of a package that compiles.
        if errors == []:
            reports, apps = on_server.surface(a.set_dir)
            found.update(reports=reports.get("reports"), tiles=reports.get("tiles"),
                         tiles_failed=len(reports.get("failed") or []), reports_missing=reports.get("missing"),
                         app_models=list(apps.get("models") or []), apps_failed=len(apps.get("failed") or []),
                         apps_missing=apps.get("missing"))
    return propose_rules.edit_refusals(kind, diff=diff, compile_errors=errors, workload=workload,
                                       reports=reports, apps=apps), found


def curate_said(cid: str, found: dict | None) -> None:
    if found and found["compiles"] and not found["missing"] and not found["failed"]:
        print(f"# {cid} (curate): the package compiles, and all {found['queries']} queries of "
              f"{found['file']} compile on the edit", file=sys.stderr)
    if found and found.get("tiles") is not None and not found.get("reports_missing") and not found.get("tiles_failed"):
        print(f"# {cid} (curate): all {found['tiles']} tiles of the package's {found['reports']} report(s) load "
              f"on the edit", file=sys.stderr)
    if found and found.get("app_models") is not None and not found.get("apps_missing") \
            and not found.get("apps_failed"):
        print(f"# {cid} (curate): " + (f"every model file the data app queries is still queryable "
                                        f"({', '.join(found['app_models'])})" if found["app_models"]
                                        else "the package has no data app under public/"), file=sys.stderr)


def edit_checks(a, st: State, c: dict, when: str) -> None:
    """Propose's checks on the edit an agent made, by its kind
    (kind_refusals), before it is measured and again before it is decided:
    the sign-off setting is as the run pinned it; a define edit is in the
    model's files; a curate edit leaves the package compiling and the queries
    people ran compiling. The script changes nothing. A failure a reason may
    pass asks for `--why` once for the candidate, stored on its row; the
    others refuse."""
    signoff_guard(a, st)
    kind = c.get("edit_kind") or ""
    if c.get("kind", "quality") != "quality" or kind not in propose_rules.EDIT_CHECKS:
        return
    repo = model_repo(a)
    diff = candidate_diff(a, repo, c, repo_point(repo))[0] if repo and c.get("base_commit") else None
    got, found = kind_refusals(a, kind, diff, bool(repo))
    if found:
        c["curate_check"] = {**found, "when": when}
        st.save()
        curate_said(c["id"], found)
    passed = set(c.get("kind_gates") or [])
    print(f"# {kind_checks_line(c, kind, when, diff, got)}", file=sys.stderr)
    for r in got:
        said = f"{c['id']}, a {kind} edit, {when}: {r['said']}"
        if not r["passable"]:
            raise Refused(said, r["fix"])
        if r["check"] in passed:
            continue
        past_gate(a, r["check"], said, r["fix"])
        passed.add(r["check"])
        c["kind_gates"] = sorted(passed)
        st.save()
        candidate_gate(a, c["id"], r["check"])
        notes(a, c["id"], f"Went past a check of its kind ({GATE_WORDS[r['check']]}): {r['said']} "
                          f"Reason: {why_given(a)}")


# The refusal each check of a kind raises when it fails (propose_rules.edit_refusals), by the check's name.
CHECK_REFUSAL = {"in_the_model": "define_outside_model", "package_compiles": "curate_compile",
                 "workload_runs": "curate_workload", "reports_load": "curate_reports", "apps_query": "curate_apps",
                 "search_reaches": propose_rules.SEARCH_REACH_GATE}


# When the checks of an edit's kind are said: R measure says them before the edit is measured, R decide at
# decision time (edit_checks' `when`).
BEFORE_MEASURED, AT_DECISION = "before it is measured", "at decision time"


def reach_said(c: dict, reach: dict) -> str:
    """How the search check of an edit came out (reach_check's result), for the line that says a
    kind's checks ran: pass, NOT passed with each question and field, or why it did not run."""
    if not reach.get("ran"):
        return f"not run: {reach.get('why')}"
    bad = propose_rules.unreached([reach_question(q) for q in reach.get("questions") or [] if q.get("new_route")])
    if not bad:
        return "pass"
    return ("NOT passed (" + "; ".join(f"{m['qid']}: {', '.join(m['missing'])}" for m in bad) + ")"
            + (", went past with a reason" if propose_rules.SEARCH_REACH_GATE in (c.get("kind_gates") or []) else ""))


def reach_line(c: dict, reach: dict, again: bool = False) -> str:
    """The line that says the search check of an edit's kind ran, printed after the check, from the
    result it just gave (paid run 8, item 4: the line was printed before the check, from the check
    before it, so "pass" stood two lines above "NOT reached", and "NOT passed" above a check that then
    passed and a run that was paid for). `again` is the check of this very model version read back, not
    run twice (run b of a check, or one asked for by hand first)."""
    kind = c.get("edit_kind") or "no kind stated"
    when = f"read on this model version already ({reach.get('run')})" if again else \
        f"just run ({reach.get('run')})" if reach.get("ran") else "just read"
    return (f"{c['id']} ({kind} edit), the search check of its kind, {when}: "
            f"{propose_rules.EDIT_CHECK_WORDS['search_reaches']}: {reach_said(c, reach)}")


def kind_checks_line(c: dict, kind: str, when: str, diff: str | None, got: list[dict]) -> str:
    """One line saying each check `R candidate` promised for an edit's kind ran, and how it came out
    (paid run 7, item 7): pass, not passed, went past with a reason, or why it could not run. Each
    result is of a check that ran for this line. The search check is run by R measure after the
    routes are written, so before a measurement it is named as coming next, never read from an earlier
    check of another version of the edit: its own line follows it (reach_line). At a decision it is
    read from the check R measure kept for the edit, which the line names."""
    failed = {r["check"] for r in got}
    passed = set(c.get("kind_gates") or [])
    out = []
    for name in propose_rules.EDIT_CHECKS.get(kind, ()):
        gate = CHECK_REFUSAL[name]
        if name == "search_reaches":
            reach = c.get("reach")
            if c.get("search"):
                said = f"decided by the search rule at its search check ({c['search'].get('result')})"
            elif when != AT_DECISION:
                said = "runs next, on the edit as it is served now; its result is the next line about it"
            elif reach is None:
                said = "not run: no R measure of this edit reached it"
            else:
                said = reach_said(c, reach) + (f", as R measure read it ({reach['run']})" if reach.get("run") else "")
        elif not (diff or "").strip() and name == "in_the_model":
            said = "not checked: there is no edit to read (no model repository, or no change in it yet)"
        elif gate in failed:
            said = "NOT passed" + (", went past with a reason" if gate in passed else "")
        else:
            said = "pass"
        out.append(f"{propose_rules.EDIT_CHECK_WORDS[name]}: {said}")
    return f"{c['id']} ({kind} edit), {when}, the checks of its kind: " + "; ".join(out)


def candidate_update(a, cid: str, **cols) -> None:
    """Write a candidate's stored row again with some of its columns changed: the row as it was last
    written here (a batch already loaded is written again under a new name, and the newest is the row)."""
    rows = [{k: (v if v != "" else None) for k, v in r.items() if k in columns("candidate") and k != "key"}
            for r in read_rows(a.out, "candidate", candidate_id=cid)[-1:]]
    for r in rows:
        r.update(cols)
    write(a.out, "candidate", cid, rows)


def candidate_gate(a, cid: str, gate: str) -> None:
    """Write a candidate's stored row again with one more gate it went past, and the reason."""
    path = a.out / f"{table_name('candidate', cid)}.csv"
    if not path.is_file():
        return
    with path.open(newline="") as f:
        rows = [{k: (v if v != "" else None) for k, v in r.items() if k != "key"} for r in csv.DictReader(f)]
    for r in rows:
        gates = [g for g in str(r.get("gates") or "").split(",") if g] + [gate]
        r.update(gates=",".join(g for g in CANDIDATE_GATES if g in gates),
                 why=clip("candidate", "why", "; ".join(x for x in (r.get("why"), why_given(a)) if x)))
    write(a.out, "candidate", cid, rows)


def base_pair(st: State) -> tuple[list[str], str]:
    """The replays of the unchanged model in this workflow run (R measure
    with no candidate open; a kept candidate's confirm replay starts the
    list again): (the others, which measure the noise with it, the base, the
    newest). Each query's noise is measured over all of them and the timed
    calls of the base and the confirm (decide_rules.query_noise), allowed to
    a query answered live (decide_rules.noise_allowance). A first replay on
    a fresh server is often slow from a cold start, so it is never a
    decision's base alone: refused until there are two. Says so when a
    confirm replay ran after the base, so the base was not replayed beside
    the candidate."""
    runs = [r for r in (st.get("base_replays") or [st.get("baseline_replay")]) if r]
    pair = decide_rules.noise_and_base(runs)
    if pair is None:
        raise Refused(f"the base has one replay ({runs[-1] if runs else None}). One replay cannot measure its own "
                      f"noise, and a first replay on a fresh server is often slow from a cold start.",
                      "R measure once more on the unchanged model: each query's moves between the replays are its "
                      "noise, and the newest is the base")
    if int(st.get("confirm_n") or 0) > int(st.get("base_n") or 0):
        print(f"# the base {runs[-1]} was replayed before the last confirm replay: replay the unchanged model "
              f"again (R measure) right before opening this candidate, so its base is beside it.",
              file=sys.stderr)
    return pair


def latency_aims(a, st: State, named: list[str]) -> tuple[list[str], str | None]:
    """propose_rules.latency_aims over this workflow run: the baseline
    replay's queries, and the ones the stored simulation forecasts the
    candidate's option to answer from a stored table."""
    from boxes import propose_rules
    try:
        rows = (run_dir(a, st["baseline_replay"]) / "results.jsonl").read_text().splitlines()
        workload = {json.loads(x).get("qid") for x in rows if x.strip()}
    except (OSError, ValueError):
        workload = None
    covered = [r.get("query_id") for r in stored_rows(a, "option_query")
               if r.get("workflow_run_id") == st.wf and r.get("simulation_id") == st.get("simulation_id")
               and r.get("option") == a.option and str(r.get("covered")).lower() == "true"]
    return propose_rules.latency_aims(named, covered, workload)


def rejudge_reopened(a, st: State, c: dict, qids: list[str], n: int) -> None:
    """A reopened candidate's own runs, and any base rerun not judged again
    since, judged again on the repaired questions under today's keys (copies
    labelled <run>-ro<n>), so both sides read the same golden. R repair already
    did this for the base's check."""
    bck = st["checks"].get(str(c.get("baseline_check") or "")) or {}
    cck = st["checks"].get(str(c.get("check") or "")) or {}
    reruns = c.get("reruns") or {}
    mapped = st.get("rejudged") or {}
    labels = [*(cck.get("a") or []), *(cck.get("b") or []), *reruns.get("candidate", []),
              *(r for r in reruns.get("baseline", []) if r not in mapped)]
    got = rejudge_runs(a, st, labels, qids, f"ro{n}")
    print(f"# {c['id']}: its runs judged again on {', '.join(qids)} under the repaired golden: "
          + "; ".join(f"{q} passed {b} of {k} before, {f} of {k} after" for q, (b, f, k) in got.items()),
          file=sys.stderr)


def parse_at(t: str | None) -> datetime.datetime | None:
    try:
        d = datetime.datetime.fromisoformat(str(t).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return d if d.tzinfo else d.replace(tzinfo=datetime.timezone.utc)


def decided_at(a, c: dict) -> datetime.datetime | None:
    """When the keep rule last dropped candidate c, or left it undecided."""
    times = [t for t in (parse_at(d.get("at")) for d in quality_decisions(a)
                         if d.get("candidate_id") == c["id"] and d.get("result") in ("dropped", "undecided")) if t]
    return max(times) if times else None


def repaired_since(a, c: dict, at: datetime.datetime) -> list[str]:
    """The questions candidate c's decision read whose golden was repaired after it."""
    read = {q.get("qid") for q in decision_questions(a) if q.get("candidate_id") == c["id"]}
    read |= set(c.get("targets") or [])
    return sorted(decide_rules.repaired_after(read, stored_rows(a, "golden"), at, parse_at)
                  | set(c.get("repaired_after_decision") or []))


def answer_checks(st: State, coming: bool = False) -> int:
    """The answer checks the limit counts (`--max-tries`): each candidate that
    cost one (one decided at the search check does not: the search loop
    has its own limits), and each confirm check of reopened edits, the one
    still to come included (`coming`, or one already waiting)."""
    waiting = coming or any(c.get("reconfirm") and c.get("last") == "kept" and c["id"] not in (st.get("confirmed") or [])
                            for c in st.cands().values())
    return (sum(1 for c in st.cands().values() if not c.get("search")) + len(st.get("reconfirms") or [])
            + (1 if waiting else 0))


def reopen_to_confirm(a, st: State, c: dict) -> int:
    """Put back an edit a confirm check of several edits dropped
    (c["confirm_dropped"]): kept at its search check and not confirmed, so the
    next confirm check measures it alone, or with the others reopened (a
    half). Nothing finds which edit lost the question: this is how the
    conductor finds it, one answer check at a time, under the limit."""
    cd = c["confirm_dropped"]
    if c.get("reconfirm"):
        raise Refused(f"{c['id']} was already confirmed again on its own, and dropped.",
                      "open a new candidate if the edit is different")
    if not cd.get("with"):
        raise Refused(f"{c['id']} was the only edit its confirm check (check {cd['check']}) measured, so another "
                      f"confirm check of it alone would measure the same thing.", "open a new candidate instead")
    n = cand_n(c["id"]) or 0
    later = [x["id"] for k, x in kept_quality(st) if k > n and x.get("selection") not in SCREENS]
    if later:
        raise Refused(f"{', '.join(later)} was kept since on its own answer check, so it is the base now and a "
                      f"confirm check of {c['id']} would measure it too.", "open a new candidate with the edit instead")
    paid = answer_checks(st, coming=True)
    if paid > a.max_tries:
        raise Refused(f"its confirm check would be answer check {paid} of this workflow run (at most "
                      f"{a.max_tries}).", "R end, and report which edits are left unconfirmed; or, with a strong "
                      f'reason, --max-tries {paid} --why "<the reason>"')
    why = why_given(a)
    c.update(last="kept", reconfirm=True)
    st["confirmed"] = [x for x in st.get("confirmed") or [] if x != c["id"]]
    if (st.get("confirm") or {}).get("decided"):
        st["confirm"] = None
    c.setdefault("reopened", []).append({"at": now(), "why": why, "changed": [f"confirm check {cd['check']}"]})
    event(a, st, c["id"], "reopened", reason=clip("candidate_event", "reason", why))
    notes(a, c["id"], f"Reopened to be confirmed again without {', '.join(cd['with'])}: {why}.")
    st.save()
    print(f"# {c['id']} reopened: kept{' at search' if c.get('selection') == 'search' else ''}, not confirmed. Put its edit in the model's files (alone, or "
          f"with the others of its half reopened too) and reload, then its own answer check: R measure, R measure, "
          f"R check, R decide (answer check {paid} of at most {a.max_tries}).", file=sys.stderr)
    return 0


def reopen_changes(a, st: State, c: dict) -> list[str]:
    """What changed since the keep rule dropped candidate c, in words: a new
    keep rule, or a golden its decision read repaired after it. Empty when
    nothing did, or when no rule decided it (R reject closed it), or the
    search check decided it (its rule read no golden: measure it again)."""
    import accept
    if c.get("kind") != "quality" or c.get("last") not in ("dropped", "undecided") or c.get("search"):
        return []
    at = decided_at(a, c)
    if at is None:
        return []
    changed = []
    ver = int(c.get("rule_version") or 1)
    if ver < accept.KEEP_RULE_VERSION:
        changed.append(f"the keep rule changed (version {ver} decided it; it is {accept.KEEP_RULE_VERSION} now)")
    repaired = repaired_since(a, c, at)
    if repaired:
        changed.append(f"key repaired after the decision: {', '.join(repaired)}")
    return changed


def reopen_candidate(a, st: State) -> int:
    """Open a decided quality candidate again (`R candidate --reopen <id>`),
    when something it was decided on has changed since: the keep rule's
    version (accept.KEEP_RULE_VERSION), or the golden of a question it read,
    repaired after the decision (R repair). Refused otherwise: a rerun of the
    same decision is not a reason. The candidate keeps its check and the
    reruns it has, so R decide reuses its recorded runs and asks only for the
    tries still missing. The reason and what changed are stored on its
    `reopened` event and in its notes."""
    import accept
    if st.task() != "improve-quality":
        raise Refused("only a quality candidate is reopened, in an improve-quality step.",
                      "R begin --task improve-quality")
    want = str(a.reopen).strip()
    found = [(k, c) for k, c in st.cands().items() if want in (c.get("id"), k, f"c{k}")]
    if not found:
        raise Refused(f"no candidate {want} in workflow run {st.wf}.",
                      "name it by its id (R status lists them) or its number")
    k, c = found[0]
    if c.get("kind") != "quality":
        raise Refused(f"{c['id']} is a {c.get('kind') or 'latency'} candidate; only a quality one is reopened.",
                      "measure a new latency candidate instead")
    oc = st.open_candidate()
    if oc:
        raise Refused(f"candidate {oc[1]['id']} is open.", "R decide or R reject it first")
    if c.get("last") not in ("dropped", "undecided"):
        raise Refused(f"{c['id']} is {c.get('last')}; only a dropped or undecided candidate is reopened.",
                      "open a new candidate instead")
    why = why_given(a)
    if len(why) < 20:
        raise Refused("a reopen says why, in a sentence: what changed since the decision.",
                      '--why "<the rule or key that changed, and where>"')
    if c.get("confirm_dropped") and c.get("last") == "dropped":
        return reopen_to_confirm(a, st, c)
    at = decided_at(a, c)
    if at is None:
        raise Refused(f"{c['id']} has no keep-rule decision stored (one R reject closed is the conductor's "
                      f"call, not the rule's), so nothing it was decided on can have changed.",
                      "open a new candidate instead")
    ver = int(c.get("rule_version") or 1)
    changed = reopen_changes(a, st, c)
    repaired = repaired_since(a, c, at)
    if not changed:
        raise Refused(f"nothing {c['id']} was decided on has changed since {at.isoformat()}: the same keep rule "
                      f"(version {ver}) and no golden it read repaired since.",
                      "open a new candidate if the edit is different; rerunning the same decision is not a reason")
    # A model R owes (a serve after the decision that failed) is served before the candidate opens again:
    # later its reruns serve its own sides, and nothing serves the owed model over them.
    pay_owed(a, st, f"R candidate --reopen {c['id']}")
    if repaired:
        rejudge_reopened(a, st, c, repaired, len(c.get("reopened") or []) + 1)
    c["last"] = "open"
    c.pop("plan", None)
    c.pop("repaired_after_decision", None)
    # The next decision is a new round, so it never overwrites the one that
    # dropped it, and it gets the usual rerun rounds after it.
    rounds = int(c.get("rounds") or 0) + 1
    c.update(rounds=rounds, max_rounds=rounds + MAX_RERUN_ROUNDS)
    c.setdefault("reopened", []).append({"at": now(), "why": why, "changed": changed})
    event(a, st, c["id"], "reopened", reason=clip("candidate_event", "reason", f"{why} ({'; '.join(changed)})"))
    notes(a, c["id"], f"Reopened: {why}. What changed since the decision: {'; '.join(changed)}.")
    st.save()
    print(f"# {c['id']} reopened: {'; '.join(changed)}. Serve its edit"
          + (f" (it started from commit {c['base_commit'][:9]})" if c.get("base_commit") else "")
          + ", then R decide: it reuses the candidate's recorded runs and asks only for the tries still missing.",
          file=sys.stderr)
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
                      f"another model, so its times are not this candidate's baseline. An edit already in the "
                      f"watched package counts: the check reads what the server serves now.",
                      "open the candidate before editing (or put the edit back first); or R measure the model "
                      "served now, twice")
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
    """Targets on another split, or not in the set (propose_rules.not_working).
    Reads each case's split only, never its golden."""
    return propose_rules.not_working(targets, case_splits(set_dir))


def base_findings(a, labels: list[str]) -> list[dict] | None:
    """The open quality findings of the base's runs that an edit may act on
    (propose_rules.open_findings): from each run's findings.jsonl when its
    folder is here, else from the stored issue rows. None when none of the
    runs was diagnosed."""
    import ledger
    found, diagnosed = [], False
    stored = None
    for label in labels:
        rd = run_dir(a, label)
        if rd.is_dir():
            events = ledger.read_findings(rd)
            diagnosed = diagnosed or (rd / "clusters.jsonl").is_file() or any(
                e.get("kind") == "issue" for e in events)
            found += propose_rules.open_findings(events, kind="quality")
            continue
        stored = stored if stored is not None else issue_rows(a)
        by_id: dict[str, dict] = {}
        for r in stored:
            if r.get("run_id") == label:
                diagnosed = True
                by_id.setdefault(r.get("issue_id"), {"kind": "issue", "issue_id": r.get("issue_id"),
                                                     "owner": r.get("owner"), "component": r.get("component"),
                                                     "primary_code": r.get("code"), "subject": r.get("subject"),
                                                     "status": r.get("status"), "qids": []})["qids"].append(r.get("qid"))
        found += propose_rules.open_findings(
            [*by_id.values(), *({"kind": "issue_status", "issue_id": i, "status": x["status"]}
                                for i, x in by_id.items())], kind="quality")
    return found if diagnosed else None


def rejected_edits(a) -> list[dict]:
    """Every edit already tried and dropped: the set's attempts (accept.py
    writes them) and each candidate R dropped, with its stored change."""
    import attempts
    # A candidate is dropped when its latest event says so (a reopened one is open again).
    last: dict[str, str] = {}
    for e in sorted(stored_rows(a, "candidate_event"), key=lambda e: str(e.get("at") or "")):
        if e.get("event") not in SERVE_EVENTS:
            last[e.get("candidate_id")] = e.get("event")
    rejected = {c for c, ev in last.items() if ev == "dropped"}
    # "dropped": attempts.same_edit's word for an edit not kept.
    rows = [{"at": r.get("at"), "what": r.get("candidate_id"), "outcome": "dropped",
             "patchSha": attempts.patch_sha(r.get("diff"))}
            for r in stored_rows(a, "model_edit") if r.get("candidate_id") in rejected]
    return attempts.read(a.set_dir) + rows


def declared_at(repo: pathlib.Path, tree: str) -> dict | None:
    """The tables the model declared at `tree` (a commit or a tree id), read
    as simulate.declared_tables reads them. None when git cannot give it."""
    import io
    import tarfile
    import tempfile
    import simulate
    prefix = (git(repo, "rev-parse", "--show-prefix") or "").strip()
    try:
        p = subprocess.run(["git", "-C", str(repo), "archive", "--format=tar", f"{tree}:{prefix}"], capture_output=True)
    except OSError:
        return None
    if p.returncode != 0:
        return None
    with tempfile.TemporaryDirectory() as d:
        tarfile.open(fileobj=io.BytesIO(p.stdout)).extractall(d, filter="data")
        return simulate.declared_tables(pathlib.Path(d))


def option_checks(a, st: State, option: str, base: str | None, finished: bool) -> None:
    """Propose's check on a latency edit (propose_rules.option_mismatch): the
    tables it declares, over the model at `base`, are the ones the simulated
    option it names costs. At R candidate the edit may not be made yet, so an
    edit that declares nothing new is checked only once it is finished (its
    confirm replay). Refuses with what differs."""
    repo = model_repo(a)
    row = next((o for o in stored_rows(a, "option") if o.get("workflow_run_id") == st.wf
                and o.get("option") == option and o.get("simulation_id") == st.get("simulation_id")), None)
    if not repo or not base or row is None:
        return
    import simulate
    before, after = declared_at(repo, base), simulate.declared_tables(repo)
    if before is None or (not finished and after == before):
        return
    wrong = propose_rules.option_mismatch(row, before, after)
    if wrong:
        raise Refused(f"the edit's declared tables do not match the option it writes: {'; '.join(wrong)}.",
                      f"declare exactly the tables option {option} costs (R options shows them), or name the "
                      f"option the edit writes")


def candidate_checks(a, st: State, targets: list[str], base_runs: list[str],
                     search_findings: list[dict] = (), searching: bool = False) -> tuple[list[str], list[str]]:
    """Propose's checks on a quality candidate (propose_rules.check_candidate),
    whichever path made it: (the targets kept, the gates gone past). A target
    in no open finding owned by the model or a package skill (nor, for a
    search candidate, in an open search finding) is left out, as
    a doubted one is, unless --target-ok keeps it with --why. An unstable
    question has a finding of its own (unstable_findings): it is a target
    when that finding is the model's (the answer is the flaky half), and is
    left out like any other when it is the set's (the judge is). The rule
    that kept or left out each target is printed (target_rule_lines). A leak of a
    working golden or a repeat of a dropped edit needs --why; a leak of a
    held-out golden, or a read of one by the candidate's author, cannot be
    passed. The edit is the diff of the model's files from the base as it
    stands: under `eval.py optimize` the edit is made before this runs; in
    an agent session the procedure opens the candidate first, so this sees
    the edit made so far. A search candidate (`searching`) needs only the
    search check's findings, so an undiagnosed base is not said."""
    findings = base_findings(a, base_runs)
    if findings is None and not searching:
        n = base_check(st)[0]
        print(f"# check {n}, the newest valid check of the base model, was not diagnosed, so whether the model "
              f"or a package skill owns what the targets need is not checked. Diagnose it once ({diagnose_words(a, st, n)}); "
              f"it stays good until an edit is kept (improve-quality.md, step 2.1).", file=sys.stderr)
    repo = model_repo(a)
    diff = None
    if repo:
        base = getattr(a, "base_tree", None) or repo_point(repo)["commit"]
        diff = model_diff(a, repo, base, None) if base else None

    def read() -> list[dict]:
        if st.get("void"):
            raise void_refusal(a, st, "No candidate is opened.")
        try:
            return golden_audit_gate(a, st)
        except AuditUnavailable as exc:
            raise audit_refusal(exc, "no candidate is opened") from exc
    got = propose_rules.check_candidate(
        targets=targets, splits=case_splits(a.set_dir), findings=findings, diff=diff,
        leaks_of=lambda d: propose_rules.leaks(d, a.set_dir), rejected=rejected_edits(a), golden_read=read,
        search_findings=search_findings)
    ok = {q.strip() for q in (getattr(a, "target_ok", "") or "").split(",") if q.strip()}
    # An unstable question is a failure with a finding of its own (unstable_findings): a target with no reason.
    unstable = {u["qid"]: u for u in map(unstable_row, unstable_findings(a, st, base_runs)) if u["qid"] in targets}
    for q, u in unstable.items():
        if u["half"] == "judge":
            print(f"# {q}: its finding {u['finding']} says {u['cause']}, so the fix is likely the golden's: "
                  f"{u['fix']}. An edit to the model may not change it.", file=sys.stderr)
    kept, gates = list(targets), []
    # The rule that kept each target, for the line printed below (paid run 7, item 6: the script opened a
    # candidate on a question whose only cluster was the answering skill's, and did not say why).
    rule = {q: "an open finding the model or a package skill owns" for q in targets} if findings is not None else {}
    for r in got:
        if not r["passable"]:
            if r["check"] == "golden_read":
                raise void_refusal(a, st, "No candidate is opened.")
            raise Refused(r["said"], r["fix"])
        u = unstable.get(r.get("qid")) if r["check"] == "not_actionable" else None
        if u and u["owner"] in propose_rules.ACTIONABLE_OWNERS:
            rule[r["qid"]] = (f"unstable, right on {u['right']} of {u['tries']} tries: its own finding {u['finding']} "
                              f"is the model's, though no diagnose finding of it is")
            continue
        if r["check"] == "not_actionable" and r["qid"] not in ok:
            print(f"# {r['qid']} is left out of the targets: {r['said']}"
                  + (f" It is unstable, and its finding {u['finding']} is the set's ({u['cause']})." if u else "")
                  + f" Keep it with --target-ok {r['qid']} "
                  f"--why \"<what a model doc would change for the agent>\".", file=sys.stderr)
            kept.remove(r["qid"])
            rule.pop(r["qid"], None)
            continue
        past_gate(a, r["check"], r["said"], r["fix"])
        gates.append(r["check"])
        if r["check"] == "not_actionable":
            rule[r["qid"]] = "in no finding the model or a package skill owns, kept with --target-ok and your reason"
    if rule and kept:
        by: dict[str, list[str]] = {}
        for q in kept:
            by.setdefault(rule.get(q, "an open finding the model or a package skill owns"), []).append(q)
        print("# targets, and the rule that kept each: " + "; ".join(f"{', '.join(qs)} ({why})" for why, qs in by.items()),
              file=sys.stderr)
    if not kept:
        raise Refused("every target was left out (see above), so the candidate targets nothing.",
                      "name questions of a model or package-skill finding in --targets; or keep one with "
                      '--target-ok <qid> --why "<the reason>"')
    return kept, sorted(set(gates))


def decision_checks(a, st: State, c: dict) -> None:
    """Propose's checks on the edit as it stands when R decide runs
    (propose_rules.check_candidate), because in an agent session R candidate
    ran before the edit was finished. A held-out golden in it refuses; a
    working golden or a repeat of a dropped edit needs --why, unless R candidate
    already went past that gate with a reason for this candidate. The
    targets and their owners were checked when it was opened, and the golden
    audit ran just before this."""
    edit_checks(a, st, c, AT_DECISION)
    repo = model_repo(a)
    if not repo or not c.get("base_commit"):
        return
    diff, _ = candidate_diff(a, repo, c, repo_point(repo))
    got = propose_rules.check_candidate(
        targets=c.get("targets") or [], splits=case_splits(a.set_dir), findings=None, diff=diff,
        leaks_of=lambda d: propose_rules.leaks(d, a.set_dir), rejected=rejected_edits(a))
    passed = {g for r in stored_rows(a, "candidate") if r.get("candidate_id") == c["id"]
              for g in str(r.get("gates") or "").split(",") if g}
    for r in got:
        said = f"At decision time, the edit as it stands: {r['said']}"
        if not r["passable"]:
            raise Refused(said, r["fix"])
        if r["check"] in passed:
            continue
        past_gate(a, r["check"], said, r["fix"])
        notes(a, c["id"], f"Went past a gate at R decide ({GATE_WORDS[r['check']]}): {r['said']} "
                          f"Reason: {why_given(a)}")


def cmd_decide(a) -> int:
    st = State.load(a.out)
    st.wf
    if st.get("void"):
        raise void_refusal(a, st, "No candidate is decided.")
    try:
        read = golden_audit_gate(a, st)
    except AuditUnavailable as exc:
        raise audit_refusal(exc, "no candidate is decided") from exc
    if read:
        raise void_refusal(a, st, "No candidate is decided.")
    # Before any rerun serves the side it wants: a model R owes is served first, or R decide refuses.
    pay_owed(a, st, "R decide")
    oc = st.open_candidate()
    cf = st.get("confirm") or {}
    if not oc and cf and not cf.get("decided"):
        return decide_confirm(a, st, cf)
    if not oc or oc[1].get("kind") == "latency":
        offers = [(c["id"], ch) for c in st.cands().values() for ch in [reopen_changes(a, st, c)] if ch]
        raise Refused("no open quality candidate." + "".join(
            f" {cid} can be decided again: {'; '.join(ch)}." for cid, ch in offers),
            (f'R candidate --reopen {offers[0][0]} --why "<what changed>", then R decide' if offers
             else "R candidate --targets ... first"))
    n, c = oc
    bck = st["checks"].get(str(c.get("baseline_check") or st.get("baseline_check") or ""))
    cck = st["checks"].get(str(c.get("check") or ""))
    if not bck or bck["verdict"] != "VALID":
        raise Refused("the baseline check is not VALID.", "measure the baseline again")
    if not cck or cck["verdict"] != "VALID":
        raise Refused("the candidate's check is not VALID" + (f" ({cck['verdict']})" if cck else
                      ": it has none") + ".", "R measure, R measure, R check on the candidate, or R reject it")
    # Reruns asked for earlier (an R decide --no-auto, or an auto run that stopped): R runs what is left
    # itself when it can serve each model.
    if next_rerun(c) and (getattr(a, "no_auto", False) or not fill_reruns(a, st, n, c)):
        side, i = next_rerun(c)
        raise Refused(f"round {c['plan']['round']} of reruns is not done ({side} {i} of "
                      f"{rerun_count(c['plan'], side)} is next).",
                      "R measure --rerun, serving the model it names" + ("" if getattr(a, "no_auto", False)
                      else " (R cannot serve each model itself here)"))
    targets = a.targets or ",".join(c.get("targets") or [])
    if not targets:
        raise Refused("the candidate's targets are not known here (state was rebuilt).", "R decide --targets q1,q2")
    decision_checks(a, st, c)
    reruns = c.get("reruns") or {}
    if not c.get("base_labels") and base_is_origin(st, n):  # state was rebuilt
        c["base_labels"] = st["origin"]["a"] + st["origin"]["b"]
    base = rejudged(st, (c.get("base_labels") or bck["a"] + bck["b"]) + reruns.get("baseline", []))
    cand = rejudged(st, cck["a"] + cck["b"] + reruns.get("candidate", []))
    if not base or not cand:
        raise Refused("the runs of these checks are not known here.", "measure the baseline again")
    base_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in base]
    cand_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in cand]
    rounds = int(c.get("rounds") or 0)
    last_round = int(c.get("max_rounds") or MAX_RERUN_ROUNDS)
    final = rounds >= last_round
    result = a.out / "accept" / f"{c['id']}_{rounds}.json"
    words = ["EVAL", "accept", "--set", str(a.set_dir), *(w for d in cand_dirs for w in ("--run", d)),
             *(w for d in base_dirs for w in ("--baseline", d)), "--aa", "none", "--targets", targets,
             "--no-record", "--rules-only", "--result", str(result), *(["--final"] if final else []),
             "--first-pin", str(first_pin(a, st)), *accept_record(a, st)]
    rc, out = call(words, a.env_file, capture=True)
    if rc not in (0, 1, 4, 5):
        sys.stderr.write(out)
        raise Refused(f"eval.py accept could not check (exit {rc}); nothing recorded.",
                      "read its message above; usually a run to measure again, or a rerun served "
                      "the wrong model")
    r = read_result(result)
    # The one quality decision, made as every caller makes it (boxes/decide.decide over the Comparison
    # accept read, with the keep rule's reading of it): the rule, the triggers that ask for a written
    # reason, the flip trigger over the earlier kept edits, and, when its check also measured edits kept
    # at search beneath it, that those lost no question (nothing tells which edit lost one, so a loss
    # there drops this one too). Both checks are VALID and no held-out golden was read: refused above.
    covered = [x for _, x in kept_quality(st) if x["id"] in (c.get("covers") or [])]
    dec, c_value = quality_decision(
        a, st, c["id"], r, [t for t in targets.split(",") if t],
        decide_box_rule=lambda box: box.answer_rule(
            final=final, explanation=(a.explain or "").strip(), earlier=earlier_kept(a, st, c),
            covers=[x["id"] for x in covered], extra=box.keep_answer.extra_rules(r)))
    d = decision_said(dec)
    from boxes import keep_answer
    fired, flips = keep_answer.fired(r, dec.rule["conditions"][0]["params"]) if r.get("result") == "kept" \
        else ({}, {})
    # The keep rule's lines, when they are this decision's: set aside by the
    # rule of the edits beneath it, they would say kept or undecided.
    if d["reason"] != "lost_with_search_edits":
        sys.stderr.write(out)
    explain = fired if d["reason"] != "lost_with_search_edits" else {}
    if d["reason"] == "needs_reason":
        sc = r.get("score") or {}
        # A lot of movement hands over every question gained and lost (the
        # owner's ruling Q1); the other triggers name at most 20.
        told = "; ".join(f"{decide_rules.TRIGGER_WORDS[k]}: " + (
            f"gained {', '.join(sc.get('gained') or []) or 'none'}; lost {', '.join(v)}"
            if k == "movement" else ', '.join(v[:20]) + (f" and {len(v) - 20} more" if len(v) > 20 else ""))
            for k, v in explain.items())
        told += "".join(f"; {q} was {how}" for q, how in flips.items())
        short = (a.explain or "").strip()
        raise Refused(f"the keep rule would keep {c['id']} (gained {len(sc.get('gained') or [])}, lost "
                      f"{len(sc.get('lost') or [])}, net {sc.get('net', 0):+d}), but it asks for your judgement "
                      f"first. {told}." + (f" Your reason lacks {decide_rules.reason_missing(explain, short)}."
                                           if short else "")
                      + " Nothing is recorded.",
                      "read the lost questions' verdicts in R show and what diagnose wrote about them "
                      "(never their answers: that reads a held-out golden), then either R decide --explain "
                      "\"<what changed in behaviour, and why the gains outweigh the losses; with a lot of movement, "
                      "each lost question by its id>\", or R reject "
                      "--reason trade when it only reshuffles which questions pass", reason="needs_reason")
    if rc in (0, 1, 5):
        siblings(a, st, c)
    aside = set_aside_findings(a, st, c, base, r)
    # The edits kept at search beneath it, decided by the rule of their answer check (the confirm rule,
    # over the same Comparison): not read while the keep rule waits for reruns.
    # Their Decisions name what THEY aimed at, not what this candidate did: the rule asks that the check
    # measured each of those questions (decide_rules.confirm_quality, `aimed_unmeasured`). They are decided
    # together, so each is held to the aims of all of them.
    under_aims = sorted({t for x in covered for t in x.get("targets") or []})
    sdecs = [] if not covered or d["reason"] == "more_runs" else [
        quality_decision(a, st, x["id"], r, under_aims,
                         decide_box_rule=lambda box: box.confirm_rule(search_kept=True, final=final))[0]
        for x in covered]
    sd = decision_said(sdecs[0]) if sdecs else None
    titles = {x.get("candidate_id"): x.get("title") for x in stored_rows(a, "candidate")} if flips else {}
    store_decision(a, st, dec, c_value, r, round_=rounds, batch=f"{c['id']}_d{rounds}{resumed_tag(st)}",
                   rerun_plan=rerun_plan_of(r, rounds + 1) if d["reason"] == "more_runs" else None,
                   questions={q: {"flip_title": titles.get(flip_cid(flips.get(q))) or None, "finding": aside.get(q)}
                              for q in {*flips, *aside}})
    for x in sdecs:
        store_decision(a, st, x, c_value, r)
    # What decided it, so R candidate --reopen can tell when that changed.
    c["rule_version"] = int(dec.rule.get("version") or 1)
    if d["reason"] != "more_runs":
        record_change(a, st, c)
    if d["result"] == "kept":
        event(a, st, c["id"], "kept", reason=d["reason"])
        c["last"] = "kept"
        notes(a, c["id"], f"Kept by the keep rule: {decide_rules.REASON_WORDS[d['reason']]}." + (
            f" Asked for judgement ({', '.join(explain)}); the conductor's explanation: {a.explain.strip()}"
            if explain else ""))
        # Edits stack only when kept: this candidate is the next one's base.
        st["baseline_check"] = c["check"]
        st["base_labels"] = cand
        st["base_candidate"] = c["id"]
    elif d["result"] == "dropped":
        event(a, st, c["id"], "dropped", reason=d["reason"])
        c["last"] = "dropped"
        if d["reason"] == "lost_with_search_edits":
            c["confirm_dropped"] = {"check": c["check"], "with": [x["id"] for x in covered],
                                    "lost": list((r.get("score") or {}).get("lost") or [])}
            notes(a, c["id"], f"Dropped: its answer check measured it on the edits kept at search "
                              f"({', '.join(x['id'] for x in covered)}) and {sd['detail']}; nothing tells which "
                              f"edit lost it.")
        else:
            notes(a, c["id"], f"Dropped by the keep rule: {', '.join(d['failed']) or d['reason']}.")
        said = split_words(c, r)
        if said:
            print(f"# {said}", file=sys.stderr)
            notes(a, c["id"], said)
    elif d["reason"] == "more_runs":
        want = r.get("rerun")
        if want is None:
            raise Refused(f"eval.py accept asked for more runs but wrote no result to {result}.",
                          "R decide again")
        c["rounds"] = rounds + 1
        c["plan"] = rerun_plan_of(r, rounds + 1)
        runs = sum(rerun_count(c["plan"], side) for side in ("baseline", "candidate") if c["plan"][side])
        st.save()
        print(f"# {c['id']}: more runs needed (round {rounds + 1} of {last_round}).", file=sys.stderr)
        if not getattr(a, "no_auto", False) and fill_reruns(a, st, n, c):
            return cmd_decide(a)
        print(f"# Next: R measure --rerun, {runs} times, serving the model each names, then R decide.",
              file=sys.stderr)
        return 0
    else:
        event(a, st, c["id"], "undecided", reason=d["reason"])
        c["last"] = "undecided"
        if d["reason"] == "aimed_unmeasured":
            # No more runs: hand an agent what it needs to repair the measurement.
            print(f"# {c['id']}: an aimed-at question could not be measured ({d['detail']}). R asks for no more "
                  f"runs. Give an agent the decision ({result}, the comparison is in it), why each try was void "
                  f"and the transcripts (each run's voided/<qid> and artifacts/<qid> under "
                  f"{', '.join(cand_dirs)}). It can raise the turn limit and measure again, fix the question or "
                  f"its golden, or give the edit up (R reject).", file=sys.stderr)
        notes(a, c["id"], f"Undecided, not dropped: {decide_rules.REASON_WORDS.get(d['reason'], d['reason'])} "
                          f"({d['detail']}).")
    if sd is not None:
        decide_covered(a, st, c, covered, sd, r)
    st.save()
    print(f"# {c['id']}: {c['last']}", file=sys.stderr)
    if c.get("served_by_r"):
        # The next candidate starts from the base: the kept edit, the edits kept at search it stood on, or the
        # base again.
        if c["last"] != "kept" and sd is not None and sd["result"] != "dropped":
            # The edits kept at search stand (kept, or not yet confirmed): the base is still them.
            ok = serve_tree(a, st, c, c.get("base_tree"), covered[-1]["id"])
            model = ("candidate", covered[-1]["id"], c.get("base_tree"))
        else:
            side = "candidate" if c["last"] == "kept" else "baseline"
            ok = serve_model(a, st, c, side)
            model = model_of(st, c, side)
        if not ok:
            # The model this serve tried, exactly, so the debt is paid with it whatever c is later.
            owe_model(a, st, *model, f"the model the run goes on from after {c['id']} was decided")
    after_decision(a, st, c, read_result(result))
    return 0


def split_words(c: dict, r: dict) -> str:
    """What to do with a dropped candidate that carried the fixes for
    several targets in one edit: which targets it fixed, which questions it
    lost, and to split it. "" for a candidate of one target, or one that lost
    nothing and fixed nothing to keep."""
    targets = list(c.get("targets") or [])
    if len(targets) < 2:
        return ""
    moved = {q.get("qid"): q.get("moved") for q in r.get("questions") or [] if q.get("role") == "target"}
    fixed = [t for t in targets if moved.get(t) == "gained"]
    lost = list((r.get("score") or {}).get("lost") or [])
    if not fixed and not lost:
        return ""
    not_fixed = [t for t in targets if t not in fixed]
    return (f"{c['id']} carried fixes for {len(targets)} targets in one edit: it fixed {', '.join(fixed) or 'none'}"
            + (f"; it did not fix {', '.join(not_fixed)}" if not_fixed else "")
            + (f"; it lost {', '.join(lost)}" if lost else "")
            + ". Split it: a candidate with only the fixes for the targets it fixed, and leave out the fixes for "
              "the rest" + (f"; nothing measured which fix lost {', '.join(lost)}, so if that candidate loses it "
                            f"again, split it in halves" if lost else "") + ".")


def decide_covered(a, st: State, c: dict, covered: list[dict], sd: dict, r: dict) -> None:
    """The edits kept at search that candidate c's answer check covered,
    decided by the rule of their answer check (sd: the confirm rule's
    Decision as R says it, decide.confirm_rule, stored by cmd_decide):
    kept when it lost no question, whatever became of c. Otherwise every edit
    it measured is dropped, and the conductor finds the one at fault by
    confirming them again in parts (reference/keep-rule.md, "Reopening a
    decided candidate")."""
    ids = [x["id"] for x in covered]
    lost = list((r.get("score") or {}).get("lost") or [])
    why = decide_rules.REASON_WORDS.get(sd["reason"] or "", "")
    if sd["result"] == "undecided":
        # A condition of their answer check could not be read: neither kept nor dropped here. They stay
        # kept at search and not confirmed, so their answer check is still due (confirm_due).
        for x in covered:
            notes(a, x["id"], f"Not confirmed by {c['id']}'s answer check (check {c['check']}), which measured it "
                              f"beneath that edit: {why} ({sd['detail']}).")
        print(f"# the edits kept at search ({', '.join(ids)}) are not confirmed by {c['id']}'s answer check: "
              f"undecided: {why} ({sd['detail']}). They stay kept at search, and their answer check is still due.",
              file=sys.stderr)
        return
    if sd["result"] == "kept":
        for x in covered:
            event(a, st, x["id"], "kept", reason=sd["reason"])
            notes(a, x["id"], f"Kept: {c['id']}'s answer check (check {c['check']}) measured it beneath that edit "
                              f"and {why}.")
        st["confirmed"] = sorted(set(st.get("confirmed") or []) | set(ids))
        if c.get("last") != "kept":
            st["base_candidate"] = ids[-1]
        print(f"# the edits kept at search ({', '.join(ids)}) lost no question on {c['id']}'s answer check: kept "
              f"({why}).", file=sys.stderr)
        return
    together = ids + ([c["id"]] if c.get("confirm_dropped") else [])
    for x in covered:
        event(a, st, x["id"], "dropped", reason=sd["reason"])
        x["last"] = "dropped"
        x["confirm_dropped"] = {"check": c["check"], "with": [y for y in together if y != x["id"]], "lost": lost}
        notes(a, x["id"], f"Dropped at {c['id']}'s answer check (check {c['check']}), which measured it beneath "
                          f"that edit: {why} ({sd['detail']}).")
    st["base_candidate"] = next((x["id"] for _, x in reversed(kept_quality(st))), "")
    print(f"# {c['id']}'s answer check also measured the edits kept at search ({', '.join(ids)}): {why} "
          f"({sd['detail']}). They are dropped" + (f", and {c['id']} with them" if c["id"] in together else "")
          + "; put the base back and reload it.", file=sys.stderr)
    if len(together) > 1:
        print(f"# {confirm_split_words(st, together, lost)}", file=sys.stderr)


def serve_tree(a, st: State, c: dict, tree: str | None, under: str) -> bool:
    """Serve the model candidate c started from when that is the edits kept
    at search, `under` the newest of them: the serve command is asked for it
    as `candidate`, by its id; otherwise the recorded tree is written back."""
    cmd = serve_command(a)
    if cmd:
        rc, _ = call(["sh", "-c", cmd.format(side="candidate", candidate=under, tree=tree or "")], a.env_file)
        ok = rc == 0
    else:
        ok = bool(tree) and write_and_reload(a, st, tree)
    if ok:
        c["serving"] = "baseline"
        st.save()
        print(f"# serving the base of {c['id']}: the edits kept at search, up to {under}", file=sys.stderr)
    else:
        serving_unknown(st, c)
    return ok


def serving_unknown(st: State, c: dict) -> None:
    """A serve of candidate c failed. Its files may be written already and the server not seen to take
    them up, so neither side is said served (`unknown`): the next serve of either side is made, and R end
    puts the edit back rather than take it as back already."""
    c["serving"] = "unknown"
    st.save()


def serve_before(a, st: State, c: dict) -> bool:
    """Serve the model candidate c's edit was made on, to undo an edit that was not kept. While the kept
    edit c stood on is still kept, that is its model: the edits kept at search, confirmed or not. `baseline`
    of c is not that model for such a candidate: its base runs measured the model before the edits kept at
    search (base_candidate_of), which is what a rerun on its base needs and not what the next candidate
    starts from. With no kept edit beneath it, it is `baseline`, and one R already serves is left."""
    under = next((x for x in st.cands().values() if x["id"] == c.get("base_candidate")
                  and x.get("last") in KEPT_STATES), None)
    if under and under is not base_candidate_of(st, c):
        return serve_tree(a, st, c, c.get("base_tree"), under["id"])
    return c.get("serving") == "baseline" or serve_model(a, st, c, "baseline")


def held_goldens(r: dict) -> list[str]:
    """The goldens a decision held or halted on (the keep rule's result): the
    ones the Golden step repairs before the candidate is decided again."""
    return sorted(set(r.get("heldForRepair") or []) | set(r.get("doubtedGoldens") or []))


def after_decision(a, st: State, c: dict, r: dict) -> None:
    """Once a candidate is decided, name each golden the keep rule held or
    halted on. Decide only decides: repairing a golden is the Golden step's
    (repair_held), which the loop that called R decide asks for next."""
    doubted = held_goldens(r)
    if doubted:
        print(f"# held for repair: {', '.join(doubted)}. Start the repair agent for each "
              f"(reference/repair-agent.md), handing it {repair_request(a, doubted)}.", file=sys.stderr)


def repair_held(a, cid: str) -> None:
    """The Golden step after a decision: start the repair agent for each golden
    the candidate's last decision held or halted on (auto_repair, inside the
    run's repair limits), and say when the candidate can then be decided again,
    storing the offer. Needs a repair agent ($R_AGENT); without one, or with
    --no-auto, it does nothing (R decide has named the goldens). eval.py
    optimize calls it after each R decide."""
    if agent_command(a) is None or getattr(a, "no_auto", False):
        return
    st = State.load(a.out)
    c = next(x for x in st.cands().values() if x["id"] == cid)
    r = read_result(a.out / "accept" / f"{c['id']}_{int(c.get('rounds') or 0)}.json")
    doubted = held_goldens(r)
    if not doubted:
        return
    for q in doubted:
        got = auto_repair(a, State.load(a.out), q, why="the judge doubted its golden in the decision of " + c["id"])
        if got == "repaired":
            # Kept on the candidate too: a repair in the same second as the
            # decision cannot be told apart by the rows' times.
            st2 = State.load(a.out)
            c2 = next(x for x in st2.cands().values() if x["id"] == c["id"])
            c2["repaired_after_decision"] = sorted({*(c2.get("repaired_after_decision") or []), q})
            st2.save()
    st2 = State.load(a.out)
    c2 = next((x for x in st2.cands().values() if x["id"] == c["id"]), c)
    ch = reopen_changes(a, st2, c2)
    if ch:
        print(f"# {c['id']} can be decided again: {'; '.join(ch)}. R candidate --reopen {c['id']} --why "
              f"\"<what changed>\", then R decide.", file=sys.stderr)
        st2.setdefault("reopen_offers", [])
        if c["id"] not in st2["reopen_offers"]:
            st2["reopen_offers"].append(c["id"])
        st2.save()


# ---------------------------------------------------------------- serving a model for R itself
# R decide runs the reruns the keep rule asks for when it can serve each
# model itself: with a `serve` command ($R_SERVE: "{side}" is candidate,
# the edit of candidate "{candidate}" with every kept edit beneath it, or
# baseline, the model before any edit of this workflow run; "{tree}" the git
# tree of the model's files), or, with eval.toml's [model] repo, by writing the files of
# the tree R recorded for that side into the repo (watch mode reloads them)
# and asking the model server to reload. Otherwise it asks the conductor.

def snapshot_tree(a) -> str | None:
    """The git tree of the model's files as they are now, through a scratch
    index (the repo's own index is never touched). None with no repo."""
    repo = model_repo(a)
    if not repo:
        return None
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "GIT_INDEX_FILE": str(pathlib.Path(tmp) / "index")}
        if git(repo, "read-tree", "HEAD", env=env) is None or \
                git(repo, "add", "-A", "--", *model_paths(a, repo), env=env) is None:
            return None
        return (git(repo, "write-tree", env=env) or "").strip() or None


def write_tree(a, tree: str) -> bool:
    """Make the model's files those of `tree`: each file that differs is
    written from it, each it lacks removed. The set inside the repo is left
    alone. Returns False when git cannot."""
    repo = model_repo(a)
    now_tree = snapshot_tree(a)
    if not repo or not now_tree:
        return False
    if now_tree == tree:
        return True
    # -z: each path as it is, NUL-separated. Without it git quotes a path
    # with a non-ASCII character ("caf\303\251.malloy"), which names no file.
    # The raw form gives each entry's new mode too: 120000 is a symlink.
    diff = git(repo, "diff-tree", "-r", "-z", "--no-renames", "--raw", now_tree, tree, "--",
               *model_paths(a, repo))
    # diff-tree names each path from the repository's root, and [model] repo
    # may be a folder inside it, so a path is joined to the root, not the folder.
    top = (git(repo, "rev-parse", "--show-toplevel") or "").strip()
    if diff is None or not top:
        return False
    fields = diff.split("\0")
    changes = [(meta.split()[-1], meta.split()[1], path) for meta, path in zip(fields[0::2], fields[1::2])]
    # Every blob is read before any file is written, so a failure leaves the
    # files as they were rather than half of each tree.
    bodies = {}
    for status, _, path in changes:
        if status.startswith("D"):
            continue
        body = subprocess.run(["git", "-C", str(repo), "cat-file", "blob", f"{tree}:{path}"], capture_output=True)
        if body.returncode != 0:
            return False
        bodies[path] = body.stdout
    root = pathlib.Path(top)

    def prune(d: pathlib.Path) -> None:
        """Remove `d` and each parent left empty, up to the repository's root."""
        while d != root and d.is_dir() and not d.is_symlink() and not any(d.iterdir()):
            d.rmdir()
            d = d.parent

    # Every removal first, deepest first, so a file an edit turned into a
    # folder (or a folder into a file) has its place free before it is written.
    for status, mode, path in sorted(changes, key=lambda c: -c[2].count("/")):
        f = root / path
        if f.is_symlink() or mode == "120000":
            # Never written through: a link left in a file's place would
            # write the file it points at, wherever that is.
            f.unlink(missing_ok=True)
        if path not in bodies:
            f.unlink(missing_ok=True)
            prune(f.parent)
    for status, mode, path in changes:
        if path not in bodies:
            continue
        f = root / path
        prune(f)  # a folder the removals emptied, where this file goes
        f.parent.mkdir(parents=True, exist_ok=True)
        if mode == "120000":
            os.symlink(os.fsdecode(bodies[path]), f)
        else:
            f.write_bytes(bodies[path])
    return True


# How long R waits for a watching server to take up files R wrote, and between two looks.
WATCH_ADOPT_S = 60.0
WATCH_ADOPT_PAUSE_S = 0.25
# A load R has not seen this tree served as before must hold this long before R takes it: a burst of saves
# makes a watching server load twice, and the first load may have read the files half written.
WATCH_SETTLE_S = 1.0
# How long a watching server may go on serving the load from before R wrote before R asks it to reload: a
# write that changes no file the server recompiles for (a data file) never makes a new load.
WATCH_QUIET_S = 5.0


def served_load(a, st: State) -> dict | None:
    """What the model server says it serves now (publisher_rest.package_identity: the content hash, and
    the id of the load, which is new on every load whatever changed), or None when eval.toml names no
    server or it does not answer. Read before R writes a tree, so reload_target can tell when a watching
    server has taken the files up."""
    try:
        import config
        cfg = config.load(a.set_dir)
        if not cfg.path:
            return None
        return publisher_rest.package_identity(cfg.model_publisher(), cfg.get("model", "environment"),
                                               st.get("target")) or None
    except Exception:  # noqa: BLE001
        return None


def served_shas(st: State) -> dict:
    """The content hash (`sourceContentSha`) the server served each model tree as, once R saw it served.
    The hash is a function of the bytes the server read, so a tree served again must come back with it."""
    return st.setdefault("served_shas", {})


def reload_target(a, st: State, tree: str | None = None, was: dict | None = None,
                  force: bool = False) -> str | None:
    """Make the model server serve the target's files, which hold `tree`. None once the server is seen to
    serve it, or when eval.toml names no server; otherwise why not, for the caller to refuse on.

    A server that watches the environment recompiles a saved file by itself and builds its index: asking it
    to reload as well starts a second build over the first (paid run 10: 22 builds on one server, five
    within seconds). So the reload is sent only to a server that does not watch, or whose watch mode cannot
    be read; its reply carries the content hash of what it read. A watching server is waited for instead
    (adopted). Either way, a tree R saw served before must come back with the content hash it had then.
    `force` sends the reload to a watching server too: for a write R could not see served before
    (write_and_reload), where there is no load from before the write left to wait past."""
    target = st.get("target")
    try:
        import config
        cfg = config.load(a.set_dir)
        if not cfg.path:
            return None
        base, env = cfg.model_publisher(), cfg.get("model", "environment")
        try:
            watched = None if force else watched_environment(base)
        except (OSError, ValueError):
            watched = None
        if watched == env:
            return adopted(a, st, base, env, tree, was)
        return reload_read(st, base, env, tree)
    except Exception as exc:  # noqa: BLE001
        return f"the reload of {target} was not confirmed ({exc})"


def reload_read(st: State, base: str, env: str, tree: str | None) -> str | None:
    """Ask the server to reload the target: the reply carries the content hash of the files it read then.
    None when that is `tree`'s (or `tree` was never seen served, and the hash is learned as its own);
    otherwise why not. Raises when the server does not answer."""
    target = st.get("target")
    got = publisher_rest.get_json(base, f"api/v0/environments/{env}/packages/{target}?reload=true")
    sha = got.get("sourceContentSha") if isinstance(got, dict) else None
    known = served_shas(st).get(tree) if tree else None
    if known and sha and sha != known:
        return (f"the reload of {target} serves content {sha[:12]}, and model tree {tree[:12]} was served "
                f"as {known[:12]}: the server did not read the files R wrote")
    if tree and sha:
        served_shas(st)[tree] = sha
        st.save()
    return None


def adopted(a, st: State, base: str, env: str, tree: str | None, was: dict | None) -> str | None:
    """Wait, up to WATCH_ADOPT_S, for a watching server to serve `tree`, which R just wrote over the load
    `was` (None when R wrote nothing: the files held it already, so only a known content hash is checked).
    None once it does; otherwise why not.

    A watching server serves the load it had until it takes the files up a moment after the save. A new
    load proves a load happened, not what it read, so R checks its content: a tree R saw served before must
    come back with the content hash it had then (the reload path, reload_target, holds the same rule), and
    a tree new to R must hold for WATCH_SETTLE_S. The content hash of a tree R has never seen served is not
    known beforehand (the server hashes the files it serves, and no route says which), so that last check
    is the one a first serve rests on. A new tree that comes back with another tree's hash is either a load
    of the files before R wrote them (a second load from a burst of saves) or a tree that serves the same
    content: the hash covers only the files the server serves (models, skills, the manifest's
    declarations), and the tree every file of the model's folder, so two trees that differ in a data file
    share one hash. R cannot tell which from the hash, so it asks the server to reload (reload_read), which
    reads the files as they are now and says what it read: the rule of a server that does not watch. The
    same reload is sent when the server still serves the load from before the write after WATCH_QUIET_S:
    a write that changes only a file the server does not recompile for (a data file) makes no new load, and
    a save that does not compile makes the reload fail, which R refuses on."""
    target = st.get("target")
    shas = served_shas(st)
    known = shas.get(tree) if tree else None
    if was is None and not known:
        return None  # nothing written, and nothing known to check what is served against
    others = {v for k, v in shas.items() if k != tree}
    start = time.monotonic()
    deadline = start + WATCH_ADOPT_S
    held = since = None
    last = None
    while True:
        now = publisher_rest.package_identity(base, env, target) or None
        last = now or last
        sha = (now or {}).get("sourceContentSha")
        if now and (was is None or now != was) and sha:
            if known:
                if sha == known:
                    return None
            elif sha in others:
                return reload_read(st, base, env, tree)
            else:
                if now != held:
                    held, since = now, time.monotonic()
                if time.monotonic() - since >= WATCH_SETTLE_S:
                    if tree:
                        shas[tree] = sha
                        st.save()
                    return None
        else:
            # An unreadable answer, or one that is not the new load, ends the hold: the settle interval counts
            # only looks in a row that each saw the same new load.
            held = since = None
            if was is not None and now == was and time.monotonic() - start >= WATCH_QUIET_S:
                try:
                    return reload_read(st, base, env, tree)
                except Exception as exc:  # noqa: BLE001
                    return (f"the watching server still serves the load it had before R wrote {target}'s files "
                            f"({WATCH_QUIET_S:.0f} s), and R's own reload of it failed ({exc}): a save that "
                            f"does not compile keeps the earlier model. GET {base.rstrip('/')}/api/v0/status "
                            f"names it under loadErrors")
        if time.monotonic() >= deadline:
            break
        time.sleep(WATCH_ADOPT_PAUSE_S)
    sha = (last or {}).get("sourceContentSha")
    status = f"GET {base.rstrip('/')}/api/v0/status names a save that did not compile under loadErrors"
    if not last:
        return f"the watching server did not say what it serves for {target}"
    if was is not None and last == was:
        return (f"the watching server still serves the load it had before R wrote {target}'s files "
                f"({WATCH_ADOPT_S:.0f} s): a save that does not compile keeps the earlier model. {status}")
    if known:
        return (f"the watching server serves {target} as content {(sha or '?')[:12]}, and model tree "
                f"{(tree or '?')[:12]} was served as {known[:12]}: it does not hold the model R wrote "
                f"({WATCH_ADOPT_S:.0f} s). {status}")
    return (f"the watching server's load of {target} did not hold still for {WATCH_SETTLE_S:.0f} s "
            f"within {WATCH_ADOPT_S:.0f} s")


def write_and_reload(a, st: State, tree: str) -> bool:
    """Make the model's files those of `tree` (write_tree) and have the model server serve them
    (reload_target). False, with the reason said, when the files could not be written or the server is
    not seen to serve them: the caller must not take the model as served.

    A write R could not see served stays in the state (`unconfirmed_write`) until it is. Asked again for the
    same tree, the files already hold it, so there is no write to wait past: R sends the target a reload of
    its own, which reads the files as they are and says what it read, rather than take files that match as
    a model served (a watching server that has not taken them up still serves the model before)."""
    wrote = snapshot_tree(a) != tree
    unconfirmed = (st.get("unconfirmed_write") or {}).get("tree") == tree
    was = served_load(a, st) if wrote else None
    if wrote:
        # Kept before the first file is written: a write that stops half way is not served either.
        st["unconfirmed_write"] = {"tree": tree}
        st.save()
    if not write_tree(a, tree):
        print(f"# the model's files could not be made model tree {tree[:12]} (git in the model's repository)",
              file=sys.stderr)
        return False
    if wrote and was is None and served_shas(st).get(tree) is None and served_load(a, st) is not None:
        # The server answers now but did not before the write: R cannot tell its next load from the last.
        print(f"# {st.get('target')}: not served: the model server did not say what it served before R wrote "
              f"model tree {tree[:12]}, so R cannot tell the load of it from the one before. Fix: check the "
              f"server answers, then serve it again", file=sys.stderr)
        return False
    # A reload of R's own reads the files and says what it read: for a write R could not see served (asked
    # again with the files matching it), and for a write over a server that did not say what it served
    # before, which has no load from before the write to wait past.
    why = reload_target(a, st, tree, was, (unconfirmed and not wrote) or (wrote and was is None))
    if why:
        print(f"# {st.get('target')}: not served: {why}", file=sys.stderr)
        return False
    if st.pop("unconfirmed_write", None) is not None:
        st.save()
    return True


def serve_command(a) -> str | None:
    if os.environ.get("R_SERVE"):
        return os.environ["R_SERVE"]
    try:
        import config
        cfg = config.load(a.set_dir)
        return cfg.get("optimize", "serve") if cfg.path else None
    except Exception:  # noqa: BLE001
        return None


def record_tree(a, st: State, c: dict) -> str | None:
    """Record candidate c's own model files as they are now, as a git tree: in the state, and on its row
    (`tree`), so a resume still has the edit when the files hold something else. Returns the tree."""
    c["cand_tree"] = snapshot_tree(a)
    st.save()
    if c.get("cand_tree") and c.get("id"):
        candidate_update(a, c["id"], tree=c["cand_tree"])
    return c["cand_tree"]


def serve_model(a, st: State, c: dict, side: str) -> bool:
    """Serve candidate c's edit (`candidate`) or the model its base runs
    measured (`baseline`). True when served. The candidate's own tree is
    recorded the first time, from the files as the conductor left them. A
    base that holds kept edits (base_candidate_of) is that kept candidate's
    edit, and the serve command is asked for it as `candidate`, by its id;
    so `baseline` always means the model before any edit of this workflow
    run."""
    if side == "candidate" and not c.get("cand_tree"):
        record_tree(a, st, c)
    ok = serve_as(a, st, *model_of(st, c, side))
    if ok:
        c["served_by_r"] = True
        c["serving"] = side
        st.save()
        print(f"# serving {'the candidate' if side == 'candidate' else 'its base'} of {c['id']}", file=sys.stderr)
    else:
        serving_unknown(st, c)
    return ok


def model_of(st: State, c: dict, side: str) -> tuple[str, str, str | None]:
    """The model serve_model serves for candidate c's `side`, as serve_as takes it: the serve command's side,
    the candidate it is asked for, and the git tree written back without one."""
    under = base_candidate_of(st, c) if side == "baseline" and c.get("id") else None
    if side == "candidate":
        tree = c.get("cand_tree")
    elif under:
        tree = under.get("cand_tree") or c.get("base_tree")
    else:  # the model before any edit of this workflow run: where its first candidate started
        first = min(st.cands().items(), key=lambda kv: int(kv[0]), default=(None, {}))[1]
        tree = first.get("base_tree") or c.get("base_tree")
    return ("candidate", under["id"], tree) if under else (side, c["id"], tree)


def serve_as(a, st: State, side: str, who: str, tree: str | None) -> bool:
    """Serve one model: the serve command is asked for `side` of candidate `who` (with its recorded
    `tree`); with no command, the tree is written back to the model's files and the target reloaded.
    False when neither can."""
    cmd = serve_command(a)
    if cmd:
        rc, _ = call(["sh", "-c", cmd.format(side=side, candidate=who, tree=tree or "")], a.env_file)
        ok = rc == 0
    else:
        ok = bool(tree) and write_and_reload(a, st, tree)
    if ok:
        # The load R's own serve left: a run continued across turns may span it (answer_run).
        st["r_served_load"] = served_load(a, st)
        st.save()
    return ok


def serve_for_confirm(a, st: State, side: str, top: dict) -> bool:
    """Serve a model a confirm check's reruns need. `baseline`: the model its baseline check measured, which
    is the model before any edit of this workflow run, or the newest edit an earlier confirm check kept
    (origin_candidate). `candidate`: the kept edits it measured, back again (`top`, the newest of them)."""
    if side == "candidate":
        return serve_as(a, st, "candidate", top["id"], top.get("cand_tree"))
    under = origin_candidate(st)
    if under:
        return serve_as(a, st, "candidate", under["id"], under.get("cand_tree"))
    first = min(st.cands().items(), key=lambda kv: int(kv[0]), default=(None, {}))[1]
    return serve_as(a, st, "baseline", first.get("id") or "", first.get("base_tree"))


def confirm_rerun_label(wf: str, check: int, round_: int, i: int, taken: set[str] = frozenset()) -> str:
    """A rerun a confirm check asked for, on its base: `k` for the confirm check (LABEL_MARK), its number,
    the round and which of the round's runs. A label taken already gets the next free suffix, as
    rerun_label gives."""
    label = f"q-{wf}-k{check}r{round_}b{i}"
    k = 1
    while (label if k == 1 else f"{label}-{k}") in taken:
        k += 1
    return label if k == 1 else f"{label}-{k}"


def confirm_reruns(a, st: State, cf: dict, kept: list[dict], want: dict[str, int]) -> bool:
    """One round of the reruns a confirm check needs before it can be decided (the owner's choice of
    2026-12-14): the held-out questions that passed every try before, failed with the edits, and had too
    few tries before to call them stable passes (decide_rules.confirm_quality's `rerun`). Each is tried
    again on the base, the model the confirm check's baseline check measured, as R decide reruns a
    candidate's unsure questions (decide_rules.rerun_plan), inside the run's budget. R serves the base,
    runs them and serves the kept edits again. Their runs are added to `cf["reruns"]`, which the next
    decide reads with the baseline check's. False when R cannot serve a model itself here; nothing is run.

    Only ids and counts are printed: the questions are held out, and their answers stay in the run
    folders the conductor may not open."""
    plan = decide_rules.rerun_plan(want)
    if not plan or not kept:
        return False
    round_ = int(cf.get("rounds") or 0) + 1
    top = kept[-1]
    budget_refusal(a, st, sum(len(qs) for qs in plan) * answer_cost(a),
                   f"the reruns confirm check {cf['check']} needs")
    if not top.get("cand_tree"):
        record_tree(a, st, top)  # the kept edits as they are now, to serve again afterwards: on its row too
    if not serve_for_confirm(a, st, "baseline", top):
        # R may have written the model before the edits already: the kept edits are served again, or R owes
        # them and nothing is measured until they are.
        if not serve_for_confirm(a, st, "candidate", top):
            owe_model(a, st, "candidate", top["id"], top.get("cand_tree"),
                      f"the model with the kept edits ({top['id']})")
        return False
    print(f"# confirm check {cf['check']}: rerunning {len(want)} held-out question(s) on the model before the "
          f"edits, round {round_} of {MAX_RERUN_ROUNDS} ({len(plan)} run(s)); R serves each model.", file=sys.stderr)
    task = st.task()
    try:
        for i, qs in enumerate(plan, 1):
            served_guards(a, st, "rerun")
            search_ready(a, st)
            taken = {r["run_id"] for r in read_rows(a.out, "measurement", workflow_run_id=st.wf)}
            label = confirm_rerun_label(st.wf, int(cf["check"]), round_, i, taken)
            run = run_dir(a, label)
            words = with_cap(a, [*eval_run(a, label), "--skip-golden-check", "--no-coverage", "--parallel", "5",
                                 "--recover", "--only", ",".join(qs)], len(qs))
            set_aside_bound(a, label, "R decide again")
            moved_run_guard(a, st, run, label, "R decide again")
            set_aside_unfinished(a, run, len(qs))
            seq = st.next_seq()
            st.save()
            said = (f"Rerun {i} of {len(plan)} for confirm check {cf['check']}, round {round_}, on the model "
                    f"before the edits")
            write_step(a, st, seq, "started", task, command=True, run_id=label, label=said)
            # The same check as every other measurement: a run the server moved under is set aside and R
            # refuses (the kept edits are served again below, whatever happened).
            rc = answer_run(a, st, words, run, seq, task, label, said, "R decide again")
            done = (run / "run.json").is_file()
            write_step(a, st, seq, "ended", task, command=True, status="done" if rc == 0 and done else "stopped",
                       reason="" if rc == 0 and done else f"exit {rc}", run_id=label, label=said)
            s = record_measurement(a, st, run, seq, "quality", "baseline", None, "", rerun=round_,
                                   selection="rerun", params={"requested": "rerun", "members": len(qs),
                                                              "confirm_check": int(cf["check"])}) if done else None
            if not s or s["status"] != "complete":
                raise Refused(f"a rerun for confirm check {cf['check']} stopped (exit {rc}"
                              + (f", {s['status']!r}" if s else ", no run.json") + "); nothing decided.",
                              "R decide again when the cause is cleared: it runs the round again")
            cf.setdefault("reruns", []).append(label)
            st.save()
    finally:
        # Whatever happened, the model the run goes on from is the kept edits.
        if not serve_for_confirm(a, st, "candidate", top):
            # The next command that serves or measures serves them first, or refuses.
            owe_model(a, st, "candidate", top["id"], top.get("cand_tree"),
                      f"the model with the kept edits ({top['id']})")
    cf["rounds"] = round_
    st.save()
    return True


def fill_reruns(a, st: State, n: int, c: dict) -> bool:
    """Run the reruns R decide asked for, serving each model first, inside
    the run's budget. False when R cannot serve a model itself: the conductor
    then runs them."""
    plan = c.get("plan") or {}
    est = sum(len(qs) for side in ("candidate", "baseline") if plan.get(side)
              for qs in ((plan.get("tries") or {}).get(side) or [plan[side]] * RERUNS)) * answer_cost(a)
    budget_refusal(a, st, est, f"the {c['id']} reruns the keep rule asks for")
    while True:
        nxt = next_rerun(c)
        if not nxt:
            break
        side = nxt[0]
        if c.get("serving") != side and not serve_model(a, st, c, side):
            if serve_command(a) or model_repo(a):
                raise Refused(f"R could not serve the {side} of {c['id']} for its rerun (the line above says "
                              f"why); nothing was measured.",
                              "fix what the line above names (the serve command, git in the model's "
                              "repository, or the model server), then R decide again")
            if nxt == ("candidate", 1) or nxt[1] == 1:
                print("# R cannot serve each model itself here (no $R_SERVE, no [model] repo): "
                      "you serve each before its rerun.", file=sys.stderr)
            return False
        served_guards(a, st, "rerun")
        search_ready(a, st)
        rc = measure_rerun(a, st, [])
        if rc != 0:
            raise Refused(f"a rerun of {c['id']} stopped (exit {rc}); nothing decided.",
                          "R measure --rerun when the cause is cleared, then R decide")
    return True


# ---------------------------------------------------------------- agents R calls for judgement
# `eval.py optimize`, and R decide when one is set, call an agent for the
# judgement a script cannot make: the conductor (choose and write an edit,
# explain a trade) and the repair agent (a doubted golden). The command is
# $R_AGENT. It is run as
#   <command> --role conductor|repair --request <file> --response <file> --transcript <file>
# and writes one JSON object to --response, and its own transcript (stream
# JSON) to --transcript. The conductor's transcripts are what the golden audit
# reads under optimize; the repair agent reads keys by design and is not.

def agent_command(a) -> list[str] | None:
    cmd = os.environ.get("R_AGENT")
    if not cmd:
        try:
            import config
            cfg = config.load(a.set_dir)
            cmd = cfg.get("optimize", "agent") if cfg.path else None
        except Exception:  # noqa: BLE001
            cmd = None
    return shlex.split(cmd) if cmd else None


def run_agent(words: list[str]) -> int:
    """Run one agent call. Tests replace this function."""
    return subprocess.run(words, stdout=sys.stderr).returncode


def agent_call(a, st: State, role: str, request: dict, name: str) -> dict | None:
    """One judgement call. Returns the agent's response, or None when no
    agent is set. Its cost (`cost_usd` in the response) counts against the
    run's budget."""
    cmd = agent_command(a)
    if cmd is None:
        return None
    d = a.out / AGENT_DIR
    d.mkdir(parents=True, exist_ok=True)
    k = int(st.get("agent_n") or 0) + 1
    st["agent_n"] = k
    st.save()
    stem = d / f"{role}-{k:03d}-{slug(name)[:40]}"
    req, resp, tr = (stem.with_suffix(".request.json"), stem.with_suffix(".response.json"),
                     stem.with_suffix(".jsonl"))
    req.write_text(json.dumps({"role": role, "set": str(a.set_dir), "out": str(a.out),
                               "workdir": str(workdir(a)), **request}, indent=1))
    # A response left at this name by an earlier run in this out folder (the
    # count starts again with each new workflow) must never pass as this call's.
    resp.unlink(missing_ok=True)
    rc = run_agent([*cmd, "--role", role, "--request", str(req), "--response", str(resp), "--transcript", str(tr)])
    try:
        got = json.loads(resp.read_text())
    except (OSError, ValueError):
        got = {}
    st2 = State.load(a.out)
    said = got if isinstance(got, dict) else {}
    spend(a, st2, "agent_call", said.get("cost_usd"), estimated=said.get("cost_estimated_usd"))
    if rc != 0 and not got:
        print(f"# the {role} agent exited {rc} with no response ({stem.name})", file=sys.stderr)
    return got if isinstance(got, dict) else {}


def r_verb(a, verb: str, *argv: str) -> int:
    """Run one R verb in this process, on this run."""
    return main([verb, "--out", str(a.out), "--set", str(a.set_dir), "--env-file", str(a.env_file),
                 *(["--workdir", str(a.workdir)] if a.workdir else []),
                 *(w for t in (getattr(a, "transcript", None) or []) for w in ("--transcript", t)), *argv])


def auto_repair(a, st: State, qid: str, why: str) -> str:
    """Start the repair agent for one doubted golden and store what it
    settled: `repaired` only when golden_rules.REPAIR_DERIVATIONS_AUTOMATIC
    derivations agree (the truth model, an agent that saw only the question
    and the raw tables, and a direct query), else `held` for a person.
    Returns repaired, held or nothing.

    It counts against the run's repair limits like any repair, and never goes
    past them: only a person or the conductor does, with a reason. A doubted
    golden past the per-run limit is held for a person without starting the
    agent."""
    from boxes.golden_rules import MAX_REPAIRS_PER_RUN, REPAIR_DERIVATIONS_AUTOMATIC
    if qid in (st.get("repaired") or []) or qid in (st.get("held") or []):
        print(f"# {qid}: already repaired or held in this run; not repaired again", file=sys.stderr)
        return "nothing"
    done = st.get("repaired") or []
    if max(len(done), int(st.get("repair_n", 0))) >= MAX_REPAIRS_PER_RUN:
        r_verb(a, "repair", "--qid", qid, "--hold", "--reason",
               f"The judge doubted the golden of {qid} ({why}). This run already repaired {len(done)} keys, its "
               f"limit, so a person decides this one.")
        return "held"
    resp = agent_call(a, st, "repair", {"qid": qid, "why": why, "procedure": "reference/repair-agent.md",
                                        "derivations": REPAIR_DERIVATIONS_AUTOMATIC}, qid)
    if resp is None:
        return "nothing"
    d = a.out / AGENT_DIR
    outcome = resp.get("outcome")
    reason = " ".join(str(resp.get("reason") or "").split())
    if len(reason) < 40:
        reason = (reason + " " if reason else "") + f"The judge doubted the golden of {qid}; the repair agent ran on its own."
    if outcome == "repaired" and isinstance(resp.get("golden"), dict):
        rec = resp.get("record") or {}
        rows = [rec.get("truthRows"), (rec.get("independent") or {}).get("rows"), (rec.get("direct") or {}).get("rows")]
        cols = repair_value_columns(resp["golden"], rows[0])
        if any(r is None for r in rows) or not all(rows_agree(rows[0], r, cols) for r in rows[1:]):
            outcome = "hold"
            reason += " Held: the three derivations did not all agree."
        else:
            g, rf = d / f"repair-{slug(qid)}.golden.json", d / f"repair-{slug(qid)}.record.json"
            g.write_text(json.dumps(resp["golden"]))
            rf.write_text(json.dumps(rec))
            try:
                # The agent's reply may name the fields the repaired answer
                # needs; when it does not, they stay as they were, and R says so.
                needs = resp.get("needs")
                if not needs:
                    print(f"# {qid}: the repair agent named no needs, so they are kept as they were; "
                          f"check them before the pull request", file=sys.stderr)
                r_verb(a, "repair", "--qid", qid, "--golden", str(g), "--record", str(rf), "--reason", reason,
                       "--derivations", str(REPAIR_DERIVATIONS_AUTOMATIC),
                       *(["--needs", needs if isinstance(needs, str) else ", ".join(needs)] if needs
                         else ["--needs-unchanged"]),
                       *(["--reading", resp["reading"], "--still-wrong", resp.get("still_wrong") or "none"]
                         if resp.get("reading") else []))
                return "repaired"
            except Refused as exc:
                outcome = "hold"
                reason += f" Held: R refused the repair ({str(exc).splitlines()[0][:200]})."
    if outcome == "hold":
        r_verb(a, "repair", "--qid", qid, "--hold", "--reason", reason)
        return "held"
    print(f"# {qid}: the repair agent found nothing to repair ({outcome})", file=sys.stderr)
    if outcome == "nothing" and qid in doubted_in(a, rejudged(st, base_labels_now(st)), st.get("rows_dir")):
        try:
            r_verb(a, "repair", "--qid", qid, "--clear", "--reason", reason)
        except Refused as exc:
            print(f"# {qid}: the doubt stays: {str(exc).splitlines()[0][:200]}", file=sys.stderr)
    return "nothing"


def read_result(result: pathlib.Path) -> dict:
    try:
        return json.loads(result.read_text())
    except (OSError, ValueError):
        return {}


def earlier_kept(a, st: State, c: dict) -> dict[str, dict[str, str]]:
    """What the flip trigger reads (keep_answer.flips): each question an
    earlier kept edit of the same target gained, and each it lost or
    regressed, with that edit's id, from the stored decision rows of the keep
    rule: this run's in <out>, and with local storage every earlier run's.
    An edit dropped after it was kept (at a confirm check) does not count.
    The answer rule carries it as data (decide.answer_rule's `earlier`)."""
    cid, target = c["id"], st.get("target")
    rejected = {e.get("candidate_id") for e in stored_rows(a, "candidate_event") if e.get("event") == "dropped"}
    kept = {(d.get("candidate_id"), str(d.get("round"))) for d in quality_decisions(a)
            if d.get("result") == "kept" and d.get("candidate_id") != cid and d.get("candidate_id") not in rejected
            and (target is None or d.get("target") in (target, "", None))}
    fixed: dict[str, str] = {}
    broke: dict[str, str] = {}

    def num(x) -> int:
        try:
            return int(float(x))
        except (TypeError, ValueError):
            return 0
    for q in decision_questions(a):
        if (q.get("candidate_id"), str(q.get("round"))) not in kept or q.get("role") == "unstable":
            continue
        bf, ba, cf, ca = (num(q.get(k)) for k in ("base_failed", "base_attempts", "candidate_failed",
                                                  "candidate_attempts"))
        moved = q.get("moved") or ("gained" if ba and ca and cf / ca < bf / ba else
                                   "lost" if ba and ca and cf / ca > bf / ba else "")
        if moved == "gained":
            fixed[q["qid"]] = q["candidate_id"]
        elif moved == "lost" or q.get("role") == "regression":
            broke[q["qid"]] = q["candidate_id"]
    return {"gained": fixed, "lost": broke}


def siblings(a, st: State, c: dict) -> None:
    """Print the net of every other decided candidate of this run that
    shares a target with this one, beside this one's: all else equal, the
    best net is the one to prefer (concepts.md, "The keep rule")."""
    mine = set(c.get("targets") or [])
    rows = []
    for _, o in sorted(st.cands().items(), key=lambda x: int(x[0])):
        if o.get("kind") != "quality" or not (mine & set(o.get("targets") or [])):
            continue
        r = read_result(a.out / "accept" / f"{o['id']}_{int(o.get('rounds') or 0)}.json")
        sc = r.get("score") or {}
        if "net" in sc:
            rows.append(f"{o['id']} ({o.get('last')}): gained {len(sc['gained'])}, lost {len(sc['lost'])}, "
                        f"net {sc['net']:+d}")
    if len(rows) > 1:
        print("# candidates for the same targets, by net:\n#   " + "\n#   ".join(rows), file=sys.stderr)


def set_aside_findings(a, st: State, c: dict, base: list[str], r: dict) -> dict[str, str]:
    """qid -> the finding of each question the keep rule set aside as unstable
    at the base (role `unstable`), from the base runs it read
    (unstable_findings), stored, said and noted, so setting a question aside
    is never the end of it: its finding is a target."""
    aside = [q["qid"] for q in r.get("questions") or [] if q.get("role") == "unstable" and q.get("qid")]
    if not aside:
        return {}
    found = {f.items[0]["qid"]: f for f in unstable_findings(a, st, base) if f.items[0]["qid"] in aside}
    if found:
        record_store(a, st).write_findings("", list(found.values()), batch=f"{c['id']}_d{int(c.get('rounds') or 0)}_un")
    for q in aside:
        f = found.get(q)
        print(f"# {q}: set aside, unstable before the edit: " + (
            f"see finding {f.id}, aim an edit at it" if f else
            "its base runs are not stored, so it has no finding here; R show names its finding"), file=sys.stderr)
        if f:
            notes(a, c["id"], f"{q} set aside as unstable: see finding {f.id} ({f.cause}), and aim an edit at it.")
    return {q: f.id for q, f in found.items()}


def accept_record(a, st: State) -> list[str]:
    """What tells eval.py accept to store the Scorecards it reads in this run's record, under its target and
    workflow run: the Comparison it decides on then names values the record holds."""
    return ["--record", str(a.out), "--record-target", str(st.get("target") or ""), "--record-run", st.wf]


def quality_decision(a, st: State, cid: str, r: dict, aims: list[str], decide_box_rule):
    """One quality Decision of candidate `cid`, made as every caller makes it
    (boxes/decide.decide): the rule `decide_box_rule` gives (the answer keep
    rule, or the confirm check's) over the pooled Comparison accept read and
    wrote into its result `r`, with the keep rule's reading of it (`r`
    itself). The rule's version is the reading's (`ruleVersion`): the rule
    that read the runs is the one that decided. Returns the Decision and the
    Comparison. R reads a quality result here and nowhere else."""
    from boxes import decide as decide_box, values
    compared = r.get("comparison")
    if not compared:
        raise Refused("eval.py accept wrote no Comparison into its result, so there is nothing to decide on.",
                      "R decide again; if it repeats, read accept's own message")
    c_value = values.Comparison(**compared)
    rule = decide_box_rule(decide_box)
    rule = {**rule, "version": int(r.get("ruleVersion") or rule.get("version") or 1)}
    return decide_box.decide(c_value, rule, aims, cid, at=now(), keep=r), c_value


def decision_said(dec) -> dict:
    """A Decision as R says it: its result, its reason code
    (decide.reason_code), the conditions that failed, and the words of the
    conditions that decided it (the ones that failed for a drop, the ones
    that could not be read for undecided)."""
    from boxes import decide as decide_box
    want = {"dropped": False, "undecided": None}.get(dec.result, True)
    said = "; ".join(x["detail"] for x in dec.conditions if x["held"] is want and x.get("detail"))
    return {"result": dec.result, "reason": decide_box.reason_code(dec) or None,
            "failed": decide_box.keep_answer.failed_codes(dec.conditions),
            "detail": said if dec.result != "kept" else "every rule holds"}


def store_decision(a, st: State, dec, c_value, r: dict | None = None, round_: int | None = None,
                   batch: str = "", rerun_plan: dict | None = None, questions: dict | None = None) -> None:
    """Store a Decision R made, by the one writer every caller uses
    (boxes/store.Store.write_decision): its Comparison first, then the
    decision row with the rule, its version, the aims and every condition,
    and its reading of each question as decision_item rows. `r` is the keep
    rule's reading of the Comparison (accept's result). `round_` is R's own
    number for a keep-rule decision (the candidate's round of reruns, which a
    resume reads); `rerun_plan` the round of reruns it asks for; `questions`
    what R alone knows of a question ({qid: {"flip_title", "finding"}})."""
    store = record_store(a, st)
    if c_value is not None:
        store.write_comparison(c_value)
    store.write_decision(dec, c_value, round=round_, batch=batch, keep=r,
                         workflow={"rerun_plan": rerun_plan, "questions": questions or {}})


def decision_items(questions: list[dict], items: list[dict], names: dict) -> list[dict]:
    """A decision's reading of each question as its decision_item rows, with
    how the question changed (compare_rules.question_change) over the tries
    its Comparison item pooled on each side. `names` holds the rows' own
    columns (the candidate, the round, the Comparison)."""

    def tally(i: dict, side: str) -> tuple | None:
        try:
            t, p, f = (int(float(i[f"{side}_{k}"])) for k in ("tries", "passes", "fails"))
        except (KeyError, TypeError, ValueError):
            return None
        return (p, f, t)
    by_qid = {i.get("qid"): i for i in items or []}
    return [{**names, **q, "change": compare_rules.question_change(
                q.get("role"), tally(by_qid.get(q["qid"]) or {}, "base"), tally(by_qid.get(q["qid"]) or {}, "candidate"))}
            for q in questions]


def quality_decisions(a) -> list[dict]:
    """The stored decisions of the answer keep rule (decide.ANSWER_RULE_NAME).
    The search check, the latency confirm, the confirm check and the edits an
    answer check covered store theirs in the same table, under their own
    rules."""
    from boxes import decide as decide_box
    return [d for d in stored_rows(a, "decision") if d.get("rule") == decide_box.ANSWER_RULE_NAME]


def decision_questions(a) -> list[dict]:
    """Each question a stored decision read, in the old decision_question
    row's words: the decision's reading of it (role, moved, flip) and its
    tries on each side from the Comparison's item. `base_failed` and
    `candidate_failed` count every try that did not pass."""
    items = {(i.get("comparison_id"), i.get("qid")): i for i in stored_rows(a, "comparison_item")}

    def num(x) -> int | None:
        try:
            return int(float(x))
        except (TypeError, ValueError):
            return None
    out = []
    for d in quality_decisions(a):
        for q in json.loads(d.get("questions_json") or "[]"):
            i = items.get((d.get("comparison_id"), q["qid"])) or {}
            bt, bp, ct, cp = (num(i.get(k)) for k in ("base_tries", "base_passes", "candidate_tries",
                                                       "candidate_passes"))
            out.append({**q, "candidate_id": d.get("candidate_id"), "round": d.get("round"),
                        "target": d.get("target"), "split": i.get("split") or "",
                        "base_attempts": bt, "base_failed": decide_rules.not_passed(bt, bp),
                        "candidate_attempts": ct, "candidate_failed": decide_rules.not_passed(ct, cp),
                        "base_fails": num(i.get("base_fails")), "candidate_fails": num(i.get("candidate_fails"))})
    return out


def flip_cid(words: str | None) -> str:
    """The earlier candidate's id out of the flip trigger's words (keep_answer.flips)."""
    m = re.search(r"earlier kept (\S+?)(?:,|$)", words or "")
    return m[1] if m else ""


def confirm_split_words(st: State, ids: list[str], lost: list[str]) -> str:
    """What to do after a confirm check of several edits lost a question:
    nothing finds the edit at fault, so the conductor confirms them again in
    parts, each part its own answer check under the limit."""
    left = MAX_TRIES - answer_checks(st)
    return (f"Nothing finds which of {', '.join(ids)} lost {', '.join(lost) or 'the question'}. They are not "
            f"confirmed: to find it, confirm them again one at a time or in halves, each with its own answer check "
            f"({max(left, 0)} of the {MAX_TRIES} answer checks a run tries are left): put one edit or half back in "
            f"the model's files and reload, R candidate --reopen <candidate> --why \"<reason>\" for each edit in "
            f"it, then R measure, R measure, R check, R decide.")


def decide_confirm(a, st: State, cf: dict) -> int:
    """The confirm check of the kept edits, decided: the score and the
    holdout rule on every question, against the baseline check (concepts.md,
    "Confirm check"), or for edits kept at search no lost question
    (decide_rules.confirm_quality). Accept runs with --final, so what it
    cannot read is read as it stands, and a condition it could not read is
    never read as held: the check is then undecided (confirm_undecided),
    after R reran the held-out questions short of tries on the base
    (confirm_reruns), whose runs are read with the baseline check's. A drop
    drops every kept candidate: their edits stack, so no one of them can be
    kept alone. `cf["decided"]` is the result, kept or dropped; an undecided
    check leaves it unset, so the kept edits stay not confirmed."""
    if cf.get("verdict") != "VALID":
        raise Refused(f"the confirm check (check {cf['check']}) is {cf.get('verdict')}, so it decides nothing.",
                      "measure it again (R measure, R measure, R check), or stop and report it")
    origin = st.get("origin")
    if not origin:
        raise Refused("this state does not hold the baseline check of every question the confirm check "
                      "compares with.", "R begin --resume <W> --rows <dir>")
    kept = [c for _, c in kept_quality(st) if c["id"] in cf["cids"]]
    targets = sorted({t for c in kept for t in c.get("targets") or []})
    base_dirs = [str(need_dir(run_dir(a, lab), "Run"))
                 for lab in rejudged(st, origin["a"] + origin["b"] + list(cf.get("reruns") or []))]
    run_dirs = [str(need_dir(run_dir(a, lab), "Run")) for lab in cf["a"] + cf["b"]]
    result = a.out / "accept" / f"{st.wf}_confirm_{cf['check']}.json"
    words = ["EVAL", "accept", "--set", str(a.set_dir), *(w for d in run_dirs for w in ("--run", d)),
             *(w for d in base_dirs for w in ("--baseline", d)), "--aa", "none",
             *(["--targets", ",".join(targets)] if targets else []), "--no-record", "--rules-only",
             "--result", str(result), "--final", "--first-pin", str(first_pin(a, st)), *accept_record(a, st)]
    # Accept's own lines are not printed: they are the keep rule's (targets
    # short of tries, say), and the confirm check is decided by its own rule,
    # whose lines follow.
    rc, out = call(words, a.env_file, capture=True)
    got = read_result(result)
    rules_ = got.get("rules") or {}
    if rc not in (0, 1, 5) or not all("ok" in (rules_.get(k) or {}) for k in ("score rises", "no held-out question broke")):
        sys.stderr.write(out)
        raise Refused(f"eval.py accept could not check the confirm check (exit {rc}); nothing recorded.",
                      "read its message above; usually a run to measure again")
    sc = got.get("score") or {}
    if sc.get("lost"):
        print(f"# confirm check {cf['check']}: lost against the baseline check: {', '.join(sc['lost'])}",
              file=sys.stderr)
    # The confirm check's rule (decide.confirm_rule, which is decide_rules.confirm_quality), one Decision
    # for each kept edit it measured, each stored whatever it says: an undecided check is a decision too,
    # so a resume reads it. Edits kept at search showed their gain there; here they show no harm.
    search_kept = bool(kept) and all((c.get("search") or {}).get("result") == "kept" for c in kept)
    decs = [quality_decision(a, st, c["id"], got, targets,
                             decide_box_rule=lambda box: box.confirm_rule(search_kept)) for c in kept]
    for dec, c_value in decs:
        store_decision(a, st, dec, c_value, got)
    # With no kept edit to name, the rule still says what the check shows: nothing is stored under no candidate.
    d = decision_said(decs[0][0] if decs else quality_decision(
        a, st, "", got, targets, decide_box_rule=lambda box: box.confirm_rule(search_kept))[0])
    if d["reason"] == "held_out_short":
        # The tries that would settle it: the keep rule's own list (keep_answer.keep's heldOutShort).
        d["rerun"] = {"baseline": {q: int(n) for q, n in (got.get("heldOutShort") or {}).items()}}
    why = decide_rules.REASON_WORDS.get(d["reason"] or "", "")
    if d["result"] == "undecided":
        return confirm_undecided(a, st, cf, kept, d)
    cf.pop("undecided", None)
    if any(c.get("reconfirm") for c in kept):
        st["reconfirms"] = sorted({*(st.get("reconfirms") or []), cf["check"]})
    if d["result"] == "dropped":
        # Their edits stack, and nothing here says which one lost: every one is dropped.
        ids = [c["id"] for c in kept]
        for c in kept:
            event(a, st, c["id"], "dropped", reason=d["reason"])
            c["last"] = "dropped"
            c["confirm_dropped"] = {"check": cf["check"], "with": [x for x in ids if x != c["id"]],
                                    "lost": list(sc.get("lost") or [])}
            notes(a, c["id"], f"Dropped at the confirm check (check {cf['check']}): with every kept edit, "
                              f"measured on every question against the baseline check, {why} ({d['detail']}).")
        cf["decided"] = "dropped"
        print(f"# confirm check {cf['check']}: the kept edits together are dropped: {why} ({d['detail']}); "
              f"every kept candidate is dropped and there is nothing to put in a pull request.", file=sys.stderr)
        if len(ids) > 1:
            print(f"# {confirm_split_words(st, ids, list(sc.get('lost') or []))}", file=sys.stderr)
    else:
        cf["decided"] = "kept"
        for c in kept:
            # An edit kept at search gets its answer-check reason here; one an answer check kept has its own.
            if d["reason"] == "search_gain_held":
                event(a, st, c["id"], "kept", reason=d["reason"])
                notes(a, c["id"], f"Kept at the confirm check (check {cf['check']}): {why}.")
        report = ("Report its test split as the improve result." if "test" in case_splits(a.set_dir).values()
                  else "The set has no test group: report this check's working number, labelled, as "
                       "improve-quality.md says after step 6.")
        print(f"# confirm check {cf['check']}: the kept edits together are kept on every question against the "
              f"baseline check{': ' + why if why else ''} (gained {len(sc.get('gained') or [])}, lost "
              f"{len(sc.get('lost') or [])}, net {sc.get('net', 0):+d}). {report}", file=sys.stderr)
    if cf["decided"] == "kept":  # a dropped edit is not confirmed: optimize.unconfirmed_edits puts the model back
        st["confirmed"] = sorted(set(st.get("confirmed") or []) | set(cf["cids"]))
    if st.get("search"):
        # The search loop starts again from the model this check measured,
        # with the searches its runs sent (R measure --search).
        if cf["decided"] == "kept":
            # Its runs measured the newest kept edit with every one beneath it (origin_candidate):
            # the model's files now, recorded as that edit's tree so R can serve it again.
            top = kept[-1] if kept else {}
            if top and not top.get("cand_tree"):
                record_tree(a, st, top)
            st["origin"] = {"check": cf["check"], "a": list(cf["a"]), "b": list(cf["b"]), "candidate": top.get("id", "")}
            st["baseline_check"], st["base_labels"] = cf["check"], list(cf["a"]) + list(cf["b"])
        else:
            st["base_candidate"] = next((c["id"] for _, c in reversed(kept_quality(st))), "")
        close_search_loop(st)
        ck = st["checks"][str(st["baseline_check"])]
        print(f"# Next: {'' if cf['decided'] == 'kept' else 'put the base back and reload it; '}the answer phase: "
              f"diagnose again (R exec -- EVAL diagnose --set <set> --run {ck['a'][0]} --compare-run {ck['b'][0]} "
              f"--both-arms), then edits that need an answer run, each with its own answer check", file=sys.stderr)
    st.save()
    return 0


def confirm_undecided(a, st: State, cf: dict, kept: list[dict], d: dict) -> int:
    """A confirm check a condition of which could not be read (decide.confirm_rule): neither kept
    nor dropped. Its Decision is stored (decide_confirm), so a resume says it is not confirmed. When more tries would settle it, R runs them (confirm_reruns) and decides again, for at
    most MAX_RERUN_ROUNDS rounds. Still unread after that, or unread for a reason more tries cannot clear,
    it is undecided: nothing is recorded as decided, the kept edits stay kept and not confirmed, so no
    pull request carries them (confirm_due), and the reason says what evidence is missing. Held-out
    questions are named by id and counted, never shown."""
    want = (d.get("rerun") or {}).get("baseline") or {}
    rounds = int(cf.get("rounds") or 0)
    cannot_serve = False
    if want and rounds < MAX_RERUN_ROUNDS and not getattr(a, "no_auto", False):
        if confirm_reruns(a, st, cf, kept, want):
            return decide_confirm(a, st, cf)
        cannot_serve = True
    why = decide_rules.REASON_WORDS.get(d["reason"] or "", "")
    ids = [c["id"] for c in kept]
    cf["undecided"] = {"reason": d["reason"], "detail": d["detail"], "rounds": rounds}
    nxt = ("R could not serve each model itself here, so the reruns that would settle it were not run "
           f"({decide_rules.REASON_WORDS['reruns_not_served']}); then R decide again" if cannot_serve else
           "R decide again without --no-auto runs the reruns that would settle it" if want and rounds < MAX_RERUN_ROUNDS
           else f"the {MAX_RERUN_ROUNDS} rounds of reruns are used and it is still not settled: measure the "
                f"confirm check again (R measure, R measure, R check, R decide), or R end and report the kept "
                f"edits as not confirmed" if want else
           "a person repairs the doubted golden (R repair), then R decide again" if d["reason"] == "doubted_golden"
           else "measure the confirm check again (R measure, R measure, R check, R decide), or R end and report "
                "the kept edits as not confirmed")
    for c in kept:
        notes(a, c["id"], f"Not confirmed at the confirm check (check {cf['check']}): undecided, not dropped: "
                          f"{why} ({d['detail']}).")
    st.save()
    print(f"# confirm check {cf['check']}: undecided: {why} ({d['detail']}). The kept edits "
          f"({', '.join(ids)}) are neither confirmed nor dropped, and nothing goes in a pull request on this "
          f"check. Next: {nxt}.", file=sys.stderr)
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
    oc[1]["dry_run"] = a.dry_run or ""
    record_change(a, st, oc[1])
    st.save()
    print(f"# {oc[1]['id']} predicted: {a.metric} {a.before:g} -> {a.after:g} ({a.basis}"
          + (f"; dry run: {a.dry_run}" if a.dry_run else "; no dry run named") + "), stored.", file=sys.stderr)
    return 0


def state_decision(a, st: State, c: dict, result: str, reason: str) -> None:
    """A candidate dropped or left undecided with no keep rule applied (R
    reject; reruns nobody could serve; a held-out golden read), stored as a
    Decision by the one writer (decide.stated): every outcome of a candidate
    is a decision row with its reason. The row holds the reason code and that
    code's words; what a person wrote beside it stays in the candidate's
    notes, as before."""
    from boxes import decide as decide_box
    d = decide_box.stated(result, reason, decide_rules.REASON_WORDS.get(reason, reason), c["id"],
                          "replay" if c.get("kind") == "latency" else "answer", aims=c.get("targets") or [], at=now())
    record_store(a, st).write_decision(d, None)


def leave_undecided(a, st: State, c: dict, reason: str) -> None:
    """Record candidate c as undecided for `reason` (decide_rules.REASONS),
    not dropped, so it can be decided again."""
    words = decide_rules.REASON_WORDS[reason]
    state_decision(a, st, c, "undecided", reason)
    event(a, st, c["id"], "undecided", reason=reason)
    c["last"] = "undecided"
    record_change(a, st, c)
    notes(a, c["id"], f"Undecided, not dropped: {words}.")
    st.save()
    print(f"# {c['id']}: undecided: {words}", file=sys.stderr)


def cmd_reject(a) -> int:
    st = State.load(a.out)
    st.wf
    oc = st.open_candidate()
    if not oc:
        raise Refused("no open candidate.", "nothing to drop")
    state_decision(a, st, oc[1], "dropped", a.reason)
    event(a, st, oc[1]["id"], "dropped", reason=a.reason)
    oc[1]["last"] = "dropped"
    record_change(a, st, oc[1])
    notes(a, oc[1]["id"], f"Dropped ({a.reason}). {a.note or ''}")
    st.save()
    return 0


def cmd_pr(a) -> int:
    st = State.load(a.out)
    st.wf
    ready = [(int(k), c) for k, c in st.cands().items()
             if c.get("last") in (("kept",) if c.get("kind") == "quality" else ("kept", "predicted"))]
    if not ready:
        raise Refused("no candidate is kept (quality) or kept or predicted (latency).",
                      "R decide (quality), or R predict or R measure --confirm (latency), first")
    if ready[0][1].get("kind") == "quality" and confirm_due(st):
        raise Refused("the kept edits were screened on focus questions and their confirm check has not "
                      "passed: no check has answered every question with them.",
                      "R measure, R measure, R check, R decide: the confirm check of every question")
    # One pull request carries every kept quality edit (they stack); a
    # latency one carries the newest kept or predicted candidate.
    if ready[0][1].get("kind") != "quality":
        ready = [max(ready, key=lambda x: x[0])]
    num = a.number
    if num is None:
        m = re.search(r"/(\d+)/?$", a.url)
        num = int(m[1]) if m else None
    for _, c in ready:
        event(a, st, c["id"], "pr_opened", pr_url=a.url, pr_number=num)
        c["last"] = "pr_opened"
        c["pr_url"] = a.url
        with_pr_url(a, c["id"], a.url)
    st.save()
    return 0


# ---------------------------------------------------------------- what a change did to the model's files

def git(repo: pathlib.Path, *args: str, env: dict | None = None) -> str | None:
    """`git -C repo args`: its output, or None when git fails (no git, or not a repository)."""
    try:
        p = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, env=env)
    except OSError:
        return None
    return p.stdout if p.returncode == 0 else None


def model_repo(a) -> pathlib.Path | None:
    """eval.toml's [model] repo when it is a folder in a git repository: the
    model's files, which every candidate edits. None otherwise."""
    try:
        import config
        cfg = config.load(a.set_dir)
        repo = cfg.get("model", "repo") if cfg.path else None
    except Exception:  # noqa: BLE001 -- no readable eval.toml: no repo to read
        return None
    if not repo or not pathlib.Path(repo).is_dir():
        return None
    return pathlib.Path(repo) if git(pathlib.Path(repo), "rev-parse", "--git-dir") is not None else None


def repo_point(repo: pathlib.Path) -> dict:
    """The repository's HEAD commit and branch ("" when detached)."""
    branch = (git(repo, "rev-parse", "--abbrev-ref", "HEAD") or "").strip()
    return {"commit": (git(repo, "rev-parse", "HEAD") or "").strip(), "branch": "" if branch == "HEAD" else branch}


def model_paths(a, repo: pathlib.Path) -> list[str]:
    """The pathspec of the model's files: the repo folder, without the set
    when the set sits inside it (its cases and keys are not the model)."""
    paths = ["."]
    try:
        rel = pathlib.Path(a.set_dir).resolve().relative_to(repo.resolve())
        if str(rel) != ".":
            paths.append(f":(exclude){rel.as_posix()}")
    except (ValueError, OSError, TypeError):
        pass
    return paths


def model_diff(a, repo: pathlib.Path, base: str, commit: str | None) -> str | None:
    """The unified diff of the model's files from `base` to `commit`, or to
    the working tree, new files included, when `commit` is None. The working
    tree is read through a scratch index, so the repository's own index is
    never touched."""
    paths = model_paths(a, repo)
    if commit:
        return git(repo, "diff", "--no-color", "--no-ext-diff", base, commit, "--", *paths)
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "GIT_INDEX_FILE": str(pathlib.Path(tmp) / "index")}
        if git(repo, "read-tree", "HEAD", env=env) is None or git(repo, "add", "-A", "--", *paths, env=env) is None:
            return None
        return git(repo, "diff", "--cached", "--no-color", "--no-ext-diff", base, "--", *paths, env=env)


def diff_stats(text: str) -> tuple[list[str], int, int]:
    """The files a unified diff touches, and its added and removed lines. A
    line counts only inside a hunk, so a removed line that starts with "--"
    is not read as a file header."""
    files: list[str] = []
    added = removed = 0
    in_hunk = False
    for line in text.splitlines():
        if line.startswith("diff --git "):
            m = re.match(r"diff --git a/(.*) b/(.*)$", line)
            files.append(m[2] if m else line[len("diff --git "):])
            in_hunk = False
        elif line.startswith("@@"):
            in_hunk = True
        elif in_hunk and line.startswith("+"):
            added += 1
        elif in_hunk and line.startswith("-"):
            removed += 1
    return files, added, removed


def cap_diff(text: str, cap: int = DIFF_CAP) -> tuple[str, bool]:
    """At most `cap` bytes of a diff, cut after a whole line, and whether it was cut."""
    raw = text.encode()
    if len(raw) <= cap:
        return text, False
    cut = raw[:cap].decode("utf-8", "ignore")
    return (cut[:cut.rfind("\n") + 1] if "\n" in cut else cut), True


def change_row(*, edit_id: str, workflow_run_id: str, target: str, diff: str, kind: str = "candidate",
               candidate_id: str | None = None, base_commit: str | None = None, commit: str | None = None,
               branch: str | None = None, pr_url: str | None = None, undoes: str | None = None,
               caveat: str | None = None, at: str | None = None) -> dict:
    """One model_edit row: the whole diff counted, at most DIFF_CAP bytes of it stored."""
    files, added, removed = diff_stats(diff)
    stored, truncated = cap_diff(diff)
    return {"edit_id": edit_id, "candidate_id": candidate_id or None, "workflow_run_id": workflow_run_id,
            "target": target, "kind": kind, "at": at or now(), "base_commit": base_commit or None,
            "commit": commit or None, "branch": branch or None, "pr_url": pr_url or None,
            "undoes": undoes or None, "caveat": (caveat or "").strip() or None, "files": ",".join(files) or None,
            "added": added, "removed": removed, "diff": stored, "diff_bytes": len(diff.encode()),
            "truncated": truncated}


def candidate_diff(a, repo: pathlib.Path, c: dict, head: dict) -> tuple[str | None, bool]:
    """(a candidate's edit as it stands, whether it is committed): the diff of
    the model's files from the commit `R candidate` opened it on, to the tree
    R recorded when it served the candidate itself, else to the commit `head`
    when the model's files are clean, else to the working tree. None when git
    cannot diff."""
    paths = model_paths(a, repo)
    if c.get("cand_tree"):
        diff = git(repo, "diff", "--no-color", "--no-ext-diff", c["base_commit"], c["cand_tree"], "--", *paths)
        clean = bool(head["commit"]) and git(repo, "diff", "--quiet", head["commit"], c["cand_tree"],
                                             "--", *paths) == ""
        return diff, clean
    clean = git(repo, "status", "--porcelain", "--", *paths) == ""
    return model_diff(a, repo, c["base_commit"], head["commit"] if clean else None), clean


def record_change(a, st: State, c: dict) -> None:
    """Store a candidate's edit as its run decided it: the diff of the
    model's files from the commit `R candidate` opened it on. When the edit
    is committed and the model's files are clean, the diff is to that commit
    and the commit is stored; otherwise it is the working tree's, with no
    commit. Nothing is stored when there is no git repository to read.
    When R served the candidate itself, the edit is the tree it recorded
    then: the checkout may hold the base now, after the reruns on it."""
    repo = model_repo(a)
    if not repo or not c.get("base_commit"):
        return
    head = repo_point(repo)
    diff, clean = candidate_diff(a, repo, c, head)
    if diff is None:
        print(f"# {c['id']}: git could not diff {repo}; its change is not stored", file=sys.stderr)
        return
    write(a.out, "model_edit", c["id"], [change_row(
        edit_id=c["id"], candidate_id=c["id"], workflow_run_id=st.wf, target=st.get("target"), diff=diff,
        base_commit=c["base_commit"], commit=head["commit"] if clean else None,
        branch=head["branch"] or c.get("branch"), pr_url=c.get("pr_url"))])


def record_commits(a, st: State) -> None:
    """Store the commit of each kept edit the record holds none for, quality
    or latency. The workflow says to commit a kept edit to the model repo
    before the next candidate (improve-quality.md, step 2.5); R records it here, when the
    next candidate opens and at R end. A commit holds the edit when the model's
    files differ from the edit's base exactly as its stored diff does. A kept
    edit still in the working tree is flagged, not refused."""
    repo = model_repo(a)
    if not repo:
        return
    head = repo_point(repo)["commit"]
    kept = [c for _, c in sorted(st.cands().items(), key=lambda x: int(x[0]))
            if c.get("last") == "kept" and c.get("base_commit")]
    later = [c.get("base_commit") for _, c in sorted(st.cands().items(), key=lambda x: int(x[0]))] + [head]
    for c in kept:
        path = a.out / f"{table_name('model_edit', c['id'])}.csv"
        if not path.is_file():
            continue
        with path.open(newline="") as f:
            rows = [{k: (v if v != "" else None) for k, v in r.items() if k != "key"} for r in csv.DictReader(f)]
        if not rows or rows[0].get("commit"):
            continue
        for x in dict.fromkeys(x for x in later if x and x != c["base_commit"]):
            diff = model_diff(a, repo, c["base_commit"], x)
            if diff and cap_diff(diff)[0] == (rows[0].get("diff") or "") \
                    and str(len(diff.encode())) == str(rows[0].get("diff_bytes")):
                write(a.out, "model_edit", c["id"], [{**r, "commit": x} for r in rows])
                print(f"# {c['id']}: kept, and committed since: stored its commit {x[:12]}", file=sys.stderr)
                break
        else:
            print(f"# {c['id']}: kept, and its edit is not committed. Commit the model's files (git commit) "
                  f"before the next candidate: R stores the commit then, and the run's page shows it",
                  file=sys.stderr)


def with_pr_url(a, cid: str, url: str) -> None:
    """The candidate's stored change, written again with its pull request."""
    path = a.out / f"{table_name('model_edit', cid)}.csv"
    if not path.is_file():
        return
    with path.open(newline="") as f:
        rows = [{k: (v if v != "" else None) for k, v in r.items() if k != "key"} for r in csv.DictReader(f)]
    if rows:
        write(a.out, "model_edit", cid, [{**r, "pr_url": url} for r in rows])


def cmd_model_edit(a) -> int:
    """Store one change to the model's files by hand: a candidate recorded
    before R stored changes, or a change the run did not make, such as a flaw
    planted for a demo (`--planted`, with the run's caveat). The diff comes
    from the model repo (`--base` to `--commit`), or from `--diff`."""
    st = State.load(a.out)
    m = re.fullmatch(r"(.+)_c\d+", a.candidate or "")
    wf = a.workflow or (m[1] if m else None) or st.get("workflow")
    target = a.target or st.get("target")
    cid = a.id or a.candidate
    if not (wf and target and cid):
        raise Refused("a change names its id, its workflow run and its target.",
                      "--candidate <id> (or --id <id> --planted), --workflow <W> and --target <T>")
    if a.planted and a.candidate:
        raise Refused("a planted change is not a candidate.", "drop --candidate, and name it with --id")
    if not re.fullmatch(r"[a-z0-9_]{1,40}", cid):
        raise Refused(f"--id {cid!r} is not a plain name.", "lowercase letters, digits and _, at most 40")
    if a.diff:
        try:
            diff = a.diff.read_text()
        except OSError as exc:
            raise Refused(f"cannot read --diff {a.diff}: {exc}.", "name a unified diff file") from exc
    else:
        repo = a.repo or model_repo(a)
        if not repo or not a.base or not a.commit:
            raise Refused("with no --diff, the diff is read from the model repo, from --base to --commit.",
                          "--base <commit> --commit <commit> [--repo <the model's folder>], or --diff <file>")
        diff = model_diff(a, pathlib.Path(repo), a.base, a.commit)
        if diff is None:
            raise Refused(f"git could not diff {a.base}..{a.commit} in {repo}.", "check both commits exist there")
    caveat = a.caveat
    if a.planted and not caveat and wf == st.get("workflow"):
        caveat = (st.get("workflow_row") or {}).get("caveat") or ""
    if a.planted and not (caveat or "").strip():
        raise Refused("a planted change carries the run's caveat, so a reader is warned wherever it shows.",
                      '--caveat "<the run\'s caveat>"')
    at = None
    if a.at:
        try:
            # Stored in UTC: a stored timestamp keeps no offset, so a local time would read hours off.
            t = datetime.datetime.fromisoformat(a.at)
            at = (t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)).astimezone(
                datetime.timezone.utc).isoformat(timespec="seconds")
        except ValueError as exc:
            raise Refused(f"--at {a.at!r} is not an ISO time.", "--at 2026-12-09T19:34:02+00:00") from exc
    write(a.out, "model_edit", cid, [change_row(
        edit_id=cid, candidate_id=a.candidate, workflow_run_id=wf, target=target, diff=diff,
        kind="planted" if a.planted else "candidate", base_commit=a.base, commit=a.commit, branch=a.branch,
        pr_url=a.pr_url, undoes=a.undoes, caveat=caveat, at=at)])
    return 0


def cmd_candidate_status(a) -> int:
    st = State.load(a.out)
    if not re.fullmatch(r".+_c\d+", a.candidate):
        raise Refused(f"{a.candidate!r} is not a candidate id.", "--candidate <workflow>_c<n>")
    known = next((c for c in st.get("candidates", {}).values() if c["id"] == a.candidate), None)
    # A candidate this state does not hold is read as its confirm reads it: the state's carried copy, else
    # the record (stored_pin).
    target = a.target or (st.get("target") if known else
                          (st.get("known", {}).get(a.candidate) or stored_pin(a, a.candidate)).get("target"))
    if not target:
        raise Refused("this candidate is not in the state here, so its target is not known.", "--target <target>")
    ev = "merged" if a.merged else "published"
    if known:
        # A candidate left in the draft for a person (kept, or proposed with
        # its prediction) is published with no pull request of this run's.
        need = {"merged": ("pr_opened",), "published": ("merged", "pr_opened", "predicted", "kept")}[ev]
        if known.get("last") not in need:
            # Out of order, as far as this state knows: a step may have been
            # taken where R did not see it. Recorded, with a warning.
            print(f"# warning: {a.candidate} is {known.get('last')}, and {ev} usually follows {need[0]}. "
                  f"Recorded anyway; record the step before it too if it happened.", file=sys.stderr)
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
    a.logs = a.logs or workdir(a) / "logs"
    a.logs.mkdir(parents=True, exist_ok=True)
    if a.action == "pick":
        if not a.rows:
            raise Refused("pick needs --rows.", "R sample-logs pick --rows <logs>/questions.json")
        from boxes.collect_rules import WINDOW_DAYS
        until = a.until or datetime.date.today().isoformat()
        since = a.since or (datetime.date.fromisoformat(until[:10])
                            - datetime.timedelta(days=WINDOW_DAYS)).isoformat()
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
    started = time.monotonic()
    sm_path = a.logs / "summary.json"
    if not (a.logs / "candidates.jsonl").is_file() or not sm_path.is_file():
        raise Refused(f"no picked questions in {a.logs}.", "R sample-logs pick first")
    sm = json.loads(sm_path.read_text())
    words = ["SCRIPT", "derive_keys.py", "--candidates", str(a.logs / "candidates.jsonl"),
             "--set", str(a.set_dir), "--source", f"logs {sm.get('window_start')}..{sm.get('window_end')}",
             "--minutes", str(a.minutes)] + truth_flags(a.set_dir)
    import set_store
    derived = lambda: {c.get("qid"): c for c in (  # noqa: E731
        set_store.read_jsonl(a.logs / "new_cases.jsonl") if (a.logs / "new_cases.jsonl").is_file() else [])}
    before = derived()
    rc, _, _ = command_step(a, st, words, label="Derive goldens for the picked questions")
    # Each new case says what deriving it cost; no run folder holds it.
    paid = [c for q, c in derived().items() if q not in before]
    spend(a, st, "derived_goldens", sum(float(c.get("deriveCostUsd") or 0) for c in paid),
          estimated=sum(float(c.get("deriveCostEstimatedUsd") or 0) for c in paid))
    if rc != 0:
        return rc
    # The cases to store are fixed before they are appended to the set, and
    # kept in state until their rows are written: a seal that fails after the
    # append must not leave them in <set> and out of storage.
    if not st.get("keys_to_store"):
        had = {c.get("qid") for c in set_store.read_cases(a.set_dir)}
        st["keys_to_store"] = [c["qid"] for c in set_store.read_jsonl(a.logs / "new_cases.jsonl")
                               if c.get("qid") not in had]
        st.save()
    new = st["keys_to_store"]
    added = append_cases(a.logs / "new_cases.jsonl", a.set_dir / "cases.jsonl")
    set_store.ledger.seal_set(a.set_dir)  # a new holdout or test golden goes to the sealed folder
    rc2, _ = call([sys.executable, str(HERE.parent.parent / "eval-import" / "scripts" / "import_cases.py"),
                   "--set", str(a.set_dir), "--stamp"], a.env_file)
    print(f"# {added} new case(s) appended to the set and sealed (exit {rc2}).", file=sys.stderr)
    if rc2 != 0:
        return rc2
    routes = routes_for_keys(a, st, new, started)
    if routes is None:
        print("# exit 3: the goldens are derived, and too little of this turn is left to write their routes. "
              "Run R sample-logs keys again: nothing is derived or paid for twice.", file=sys.stderr)
        return 3
    # The only writer of golden.status. It re-runs both derivations on the
    # truth model the set's eval.toml [truth] names (the history package's truth/<target>/,
    # often over REST) and marks a golden verified where they agree. A refusal key has
    # no value to re-derive and is verified here. Exit 3 means no truth model:
    # expected, and every golden with a value then needs a person's review.
    call([sys.executable, str(HERE.parent.parent / "eval-answer" / "scripts" / "verify_goldens.py"),
          "--set", str(a.set_dir), "--promote"], a.env_file)
    store_new_cases(a, st, new)
    for line in routes_for_keys_words(a, routes):
        print(f"# {line}", file=sys.stderr)
    st["keys_to_store"] = []
    st.save()
    return 0


def routes_for_keys(a, st: State, qids: list[str], started: float) -> dict | None:
    """Routes for the new goldens that only a route can verify: those that hold a value and rest on the
    model's definition (golden_rules.verified_blocker). first_routes has them written and run; what it
    returns is this function's too."""
    from boxes import golden_rules
    import set_store
    want = []
    for c in set_store.read_cases(a.set_dir):
        g = c.get("golden") or {}
        if c.get("qid") in qids and g.get("value") is not None and golden_rules.status_of(g) == "provisional" \
                and golden_rules.authority_of(g) == "model_definition":
            want.append(c["qid"])
    return first_routes(a, st, want, f"{st.wf}_keys{int(st.get('set_rows_n', 0)) + 1}", started,
                        "the sampled questions")


def first_routes(a, st: State, want: list[str], name: str, started: float, whose: str,
                 reserve_usd: float = 0.0) -> dict | None:
    """The routes of the goldens in `want` that have none on the served model version, from the one place
    that has them written for the first time (R sample-logs keys, and R measure before a baseline check).
    A question with a line on an earlier version, or one checked against a golden repaired since, has it
    run again first, free (golden_routes.rerun).
    The golden agent writes the rest in one paid call, and the script runs them on the served model
    (golden_routes.ask_agent, check), which keeps them in the set's routes files, a held-out question's in
    the sealed one, and marks a golden `disagreed` when every route gives another value. They are stored
    here too (store_set_routes): a run that measures nothing would leave them on this machine alone.

    `name` names the one paid call: its folder under <out>/golden-agent, and its entry of `first_routes`
    in the state. It is made once: a call cut off is not made again, and a reply saved but not checked is
    checked without asking again. `reserve_usd` is what must be left in the run's budget after it.

    Returns None when too little of the turn's --minutes is left to start the call: the next turn makes
    it, and waits no further. Else {"want", "model": the served model's content hash, "why": what stopped
    it, "reply": the agent's saved reply, "carried": how many an earlier version's line settled, "actions":
    {qid: what golden_rules.after_change says of its earlier routes}}. Nothing that goes wrong here stops
    the step."""
    from boxes import golden_rules
    import golden_routes
    out: dict = {"want": want, "model": "", "why": "", "reply": None, "carried": 0, "actions": {}}
    if not want:
        return out
    store_first = lambda: store_set_routes(a, a.set_dir, st["target"], st.wf, only=want)  # noqa: E731
    work = a.out / "golden-agent" / name
    saved = work / "reply.json"
    try:
        server = golden_routes.Server(a.set_dir)
        out["model"] = server.content_hash() or ""
        if not out["model"]:
            raise ValueError("the model server names no content hash, so it is not reached or serves no package")

        def without() -> list[str]:
            have = golden_routes.routes_for(a.set_dir, out["model"])
            return [q for q in want if q not in have or have[q].get("action") == golden_rules.AWAITING_REWRITE]
        todo = without()
        if set(todo) & set(golden_routes.latest_routes(a.set_dir)):
            # What moved since is a model a person merged or published: no edit of this run is served here.
            out["actions"] = golden_routes.rerun(a.set_dir, server, changed_by="person")["actions"]
            left_ = without()
            out["carried"], todo = len(todo) - len(left_), left_
        if not todo:
            store_first()   # nothing to store twice: a turn cut off before it stored them is made good here
            return out
        batch = st.setdefault("first_routes", {}).setdefault(name, {})
        if not saved.is_file():
            if batch.get("asked"):
                raise ValueError("the golden agent was asked in an earlier turn, and that call left no reply")
            left = a.minutes * 60 - (time.monotonic() - started)
            if left < a.minutes * 30 and not batch.get("waited"):
                batch["waited"] = True
                st.save()
                return None
            budget_refusal(a, st, golden_rules.ROUTES_REWRITE_USD + reserve_usd,
                           f"the golden agent's routes for {len(todo)} question(s) ({whose})"
                           + (", with the answers that follow," if reserve_usd else ""))
            # Kept before the call: a turn cut off during it must not pay for it again.
            batch["asked"] = True
            st.save()
            got = golden_routes.ask_agent(a.set_dir, server, todo, work, timeout=max(60, int(left)), retries=0)
            spend(a, st, "golden_routes", got["cost_usd"], estimated=got.get("cost_estimated_usd"))
            if not got["reply"].get("questions"):
                raise ValueError(f"the golden agent gave no routes ({got['error'] or 'its reply holds none'})"
                                 + (f". The call may have been billed: ${got['cost_estimated_usd']:.2f} is counted "
                                    f"for it, as an estimate" if got.get("cost_estimated_usd") else ""))
            saved.write_text(json.dumps(got["reply"], indent=1))
        out["reply"] = saved
        reply = json.loads(saved.read_text())
        golden_routes.check(a.set_dir, {"questions": [q for q in reply["questions"] if isinstance(q, dict)
                                                      and q.get("qid") in todo]}, server,
                            by=f"golden agent, for {whose}")
        store_first()
    except (Exception, SystemExit) as exc:  # noqa: BLE001 -- the step goes on whatever fails here
        out["why"] = clip_line(str(exc) or type(exc).__name__).removeprefix("Refused: ")
    return out


def first_routes_later(a, res: dict, qids: list[str]) -> str:
    """The command that has the routes of `qids` written or run later (qid_words)."""
    at = shlex.quote(str(a.set_dir))
    # A saved reply is already paid for: `check` runs it for free.
    return "R exec -- SCRIPT golden_routes.py " + (
        f"check --set {at} --reply {shlex.quote(str(res['reply']))}" if res["reply"] and res["why"] else
        f"ask --set {at} {qid_words(a, qids)} (one paid call)")


def routes_before_baseline(a, st: State, started: float) -> bool:
    """Before run a of a baseline check: every scorable golden that holds a value has a routes line on the
    served model version (first_routes), or Score could not say how any try got its fields, and Diagnose
    could not say whether search caused a wrong answer. Done before the server's load and index are read
    (search_ready): the routes files are in the package's folder, and a server that watches it may load
    again when they are written. A golden every route of which gives another value is marked `disagreed`
    here as anywhere, and leaves the score of the check about to start: nothing is measured yet, so no
    comparison moves under it. False when the turn has too little time left (exit 3); a check that cannot
    be made says so in a line and stops nothing."""
    from boxes import golden_rules
    import golden_routes
    import set_store
    want = [c["qid"] for c in set_store.read_cases(a.set_dir) if (c.get("golden") or {}).get("value") is not None
            and golden_rules.scorable(golden_rules.status_of(c.get("golden")))]
    res = first_routes(a, st, want, f"{st.wf}_baseline", started, "the baseline check",
                       reserve_usd=count_lines(a.set_dir / "cases.jsonl") * answer_cost(a))
    if res is None:
        print("# exit 3: too little of this turn is left to have the goldens' first routes written before the "
              "baseline is answered. Run the same command again: nothing is paid for twice.", file=sys.stderr)
        return False
    if not want or not (res["why"] or res["carried"] or res["reply"]):
        return True   # every golden has its line on this version already
    goldens = {c["qid"]: c.get("golden") or {} for c in set_store.read_cases(a.set_dir)}
    lines = golden_routes.routes_for(a.set_dir, res["model"]) if res["model"] else {}
    by: dict[str, list[str]] = {}
    for q in want:
        line = lines.get(q) or {}
        state = "none" if line.get("action") == golden_rules.AWAITING_REWRITE else line.get("state")
        by.setdefault("disagreed" if goldens[q].get("needsReviewBecause") == "disagreed" else
                      "route" if state in golden_rules.ROUTE_STATES_READ else
                      "lacks" if state == "nothing_to_find" else
                      "moved" if state == "differs" else "none", []).append(q)
    n = lambda k: len(by.get(k) or [])  # noqa: E731
    splits = case_splits(a.set_dir)
    print(f"# routes of the {len(want)} scorable golden(s) with a value, before the baseline is answered: "
          f"{n('route')} have a route, {n('lacks')} rest on something the model or the data lacks, "
          f"{n('disagreed')} disagreed, {n('none')} have none"
          + (f"; {res['carried']} came from an earlier model version, free" if res["carried"] else ""),
          file=sys.stderr)
    if by.get("disagreed"):
        print(f"#   disagreed: {named_questions(a, by['disagreed'])}. The model's route gives another value than the golden, so "
              f"it needs review and is not scored in this check. Both values are kept. A person settles it: "
              f"golden_routes.py resolve --set {shlex.quote(str(a.set_dir))} --qid <qid> --side raw|model --by "
              f"<who> --why \"<sentence>\"", file=sys.stderr)
    for q in by.get("moved") or []:
        if splits.get(q) in WORKING_SPLITS and res["actions"].get(q):
            print(f"#   {q}: its earlier route gives another value on this model version. "
                  f"{golden_rules.CHANGE_ACTIONS[res['actions'][q]]}", file=sys.stderr)
    if by.get("none"):
        print(f"#   not written: {res['why'].rstrip('.') or 'the golden agent gave no route that runs'}. The baseline goes on, "
              f"and what search did for these reads undecided. To have them written later: "
              f"{first_routes_later(a, res, by['none'])}", file=sys.stderr)
    return True


def clip_line(text: str) -> str:
    """The first line of an error, short enough for one line of output."""
    return (text.strip().splitlines() or [""])[0][:200]


def routes_for_keys_words(a, res: dict) -> list[str]:
    """What the routes of the new goldens gave, as counts (a held-out question's outcome is never named),
    and how to run the ones that could not be checked. Read after the promotion."""
    if not res["want"]:
        return []
    import golden_routes
    import set_store
    goldens = {c["qid"]: c.get("golden") or {} for c in set_store.read_cases(a.set_dir)}
    lines = golden_routes.routes_for(a.set_dir, res["model"]) if res["model"] else {}
    by: dict[str, list[str]] = {}
    for q in res["want"]:
        state = (lines.get(q) or {}).get("state")
        by.setdefault("verified" if goldens[q].get("status") == "verified" else
                      "disagreed" if goldens[q].get("needsReviewBecause") == "disagreed" else
                      "missing" if state == "nothing_to_find" else
                      "held back" if state == "reproduces" else "unchecked", []).append(q)
    n = lambda k: len(by.get(k) or [])  # noqa: E731
    out = [f"routes for {len(res['want'])} golden(s) that rest on the model's definition: {n('verified')} verified, "
           f"{n('disagreed')} disagreed (the model gives another value; both are kept), {n('missing')} where the "
           f"model lacks a definition, {n('unchecked')} could not be checked"
           + (f", {n('held back')} with a route that gives the value but not promoted (verify_goldens.py says why "
              f"above)" if n("held back") else "")]
    if by.get("unchecked"):
        at = shlex.quote(str(a.set_dir))
        verify = HERE.parent.parent / "eval-answer" / "scripts" / "verify_goldens.py"
        out += [f"not checked: {res['why'] or 'no route the golden agent wrote runs on the served model'}",
                f"to run them later: {first_routes_later(a, res, by['unchecked'])}; then python3 "
                f"{shlex.quote(str(verify))} --set {at} --promote; then R set-rows --from {at}"]
    return out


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
    and its goldens need a person's review."""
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
    """A new golden is stored verified only when verify_goldens promoted it (both
    derivations agreed on the truth model); any other golden needs a person's
    review and is not scored until one accepts it."""
    g = case.get("golden")
    if not isinstance(g, dict):
        return None
    return "verified" if g.get("status") == "verified" else "needs_review"


def needs_review_because(set_dir: pathlib.Path, qid: str) -> str:
    """Why a new golden needs a review (golden_rules.NEEDS_REVIEW_BECAUSE):
    `disagreed` when its derivation record shows the two derivations
    disagreeing, else `unchecked` (no truth model checked it)."""
    import ledger
    f = ledger.gold_record(set_dir, qid)
    try:
        agree = (json.loads(f.read_text()).get("agreement") or {}).get("agree") if f.is_file() else None
    except (OSError, ValueError):
        agree = None
    return "disagreed" if agree is False else "unchecked"


def store_new_cases(a, st: State, qids: list[str]) -> None:
    """case, golden and case_ask rows for the cases this sample added. The
    goldens go to storage, never to the screen."""
    import set_store
    if not qids:
        return
    cases = {c["qid"]: c for c in set_store.read_cases(a.set_dir)}
    statuses = {q: s for q in qids if q in cases for s in (golden_status_to_store(cases[q]),) if s}
    # A golden its route marked says why itself (golden_rules.mark_disagreed).
    because = {q: cases[q]["golden"].get("needsReviewBecause") or needs_review_because(a.set_dir, q)
               for q, s in statuses.items() if s == "needs_review"}
    rows = set_store.rows_from_set(a.set_dir, st["target"], st.wf, now(), only=qids, statuses=statuses,
                                   meta=False, because=because)
    n = int(st.get("set_rows_n", 0)) + 1
    st["set_rows_n"] = n
    st.save()
    write(a.out, "case", f"{st.wf}_k{n}{resumed_tag(st)}", rows["case"])
    write(a.out, "golden", f"{st.wf}_k{n}{resumed_tag(st)}", rows["golden"])
    from boxes.collect_rules import question_id
    asks = {question_id(c["question"]): c for c in set_store.read_jsonl(a.logs / "candidates.jsonl")}
    write(a.out, "case_ask", f"{st.wf}_k{n}{resumed_tag(st)}", [{
        **base_row(st), "qid": q, "sample_id": st.get("sample_id") or "", "asks": asks[q].get("asks"),
        "users": asks[q].get("users"), "first_seen": asks[q].get("first_seen"),
        "last_seen": asks[q].get("last_seen")} for q in qids if q in asks])
    told = {}
    for q in qids:
        k = statuses.get(q, "no golden")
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
    routed = store_set_routes(a, src, target, wf)
    if routed:
        print(f"# {target}: the routes of {routed} question(s) stored", file=sys.stderr)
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


# What makes two stored rows of a case or a golden the same row, and the
# comparison itself: set_store defines both, for R begin's set check too.
from set_store import ROW_IDENTITY_SKIP, same_row  # noqa: E402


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


def of_question(stored: list[dict], target: str, qid: str) -> list[dict]:
    return [s for s in stored if str(s.get("target") or "") == str(target or "")
            and str(s.get("qid") or "") == str(qid or "")]


def next_revision(stored: list[dict], target: str, qid: str, floor: int = 0) -> int:
    """The revision a new row of one question gets: one above every stored
    revision of it, and above `floor` (the set file's number: storage R
    cannot read, such as a command loader's, may be ahead of what it sees).
    Every writer of a new case or golden revision numbers it here, never
    from the set file alone: a file that fell behind wrote a changed row
    under a stored higher revision, and the older content read as newest."""
    import set_store
    return max([floor, *(set_store.revision(s) for s in of_question(stored, target, qid))]) + 1


def stored_revision(stored: list[dict], target: str, qid: str, sha: str | None) -> int | None:
    """The revision storage gave the content `sha` of one question, or None
    when that content is not stored."""
    import set_store
    got = [set_store.revision(s) for s in of_question(stored, target, qid) if sha and s.get("content_sha") == sha]
    return max(got) if got else None


def new_revisions(table: str, rows: list[dict], stored: list[dict],
                  keep_stored: bool = False) -> tuple[list[dict], list[str]]:
    """The rows to store, numbered from storage (next_revision).

    A changed row whose revision is not above every stored one gets the
    next revision, so the two can be ordered (a status changed by hand keeps
    its goldenRevision). A row the same as the latest stored one is left out,
    unless `keep_stored`: a run stores every row of the set it measured, and
    a row whose content is stored at any revision keeps that revision, so a
    keyed load (the content is in the key) never renumbers the stored row.
    Returns (rows, the qids bumped)."""
    import set_store
    latest = set_store.latest(stored)
    # Each question's stored rows, grouped once: a scan of every stored row
    # per incoming row is quadratic on a large set.
    by_q: dict[tuple[str, str], list[dict]] = {}
    for s in stored:
        by_q.setdefault((str(s.get("target") or ""), str(s.get("qid") or "")), []).append(s)
    out, bumped = [], []
    for r in rows:
        target, qid = str(r.get("target") or ""), str(r.get("qid") or "")
        prev = latest.get((target, qid))
        if prev is None:
            out.append(r)
            continue
        mine = by_q.get((target, qid), [])
        if keep_stored:
            had = [s for s in mine if same_row(r, s)]
            if had:
                out.append({**r, "revision": max(set_store.revision(s) for s in had)})
                continue
        elif same_row(r, prev):
            continue
        if set_store.revision(r) <= set_store.revision(prev):
            r = {**r, "revision": next_revision(mine, target, qid)}
            bumped.append(qid)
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
    signer = getattr(a, "signer", None) or golden_rules.DEFAULT_SIGNER
    if signer not in golden_rules.SIGNERS:
        raise Refused(f"Invalid --signer: expected one of {', '.join(golden_rules.SIGNERS)}, got {signer!r}.",
                      "--signer person")
    if signer != golden_rules.DEFAULT_SIGNER and (accept or reject):
        # The review agent signs only when a person turned it on for this set (eval.toml [signoff]).
        setting = signoff_in_force(a, st) or {}
        if setting.get("by") != signer:
            raise Refused("the set's [signoff] does not turn the review agent on, so a person signs off."
                          if not st.get("signoff_unknown") or not st.get("step") else
                          "this run's record does not hold the sign-off setting it began with, so it is read as "
                          "the strictest: a person signs off.",
                          "a person runs R review --accept <qids> --reviewer <name>; or a person sets [signoff] "
                          'by = "review_agent" and turned_on_by = "<their name>" in the set\'s eval.toml')
    target = st["target"]
    measured = {c["qid"]: c for c in set_store.read_cases(a.set_dir)}
    held = {c["qid"]: c for c in set_store.read_jsonl(a.set_dir / set_store.NOT_SELECTED)}
    wrong = [f"{q} is not a measured question of {a.set_dir}" for q in accept + reject + retire if q not in measured]
    wrong += [f"{q} is not a retired question of {a.set_dir}" for q in select if q not in held]
    acts = {q: golden_rules.review_act((measured.get(q) or {}).get("golden")) for q in accept + reject}
    for q in accept + reject:
        status = ((measured.get(q) or {}).get("golden") or {}).get("status")
        # A review settles a golden that waits for one, or one a review rejected.
        if q in measured and status not in (*set_store.REVIEWABLE, "invalid"):
            wrong.append(f"{q} is not waiting for a review (its golden is {status or 'missing'})")
        # What the review agent may sign is Golden's rule (may_sign): a repair, never an attestation.
        elif q in accept and not golden_rules.may_sign(signer, acts[q]):
            wrong.append(f"{q} waits for a person: accepting it is {golden_rules.REPAIR_ACTS[acts[q]].lower()}, "
                         f"which the review agent may not sign")
    if wrong:
        raise Refused("; ".join(wrong) + ".", "pull the set again (pull_set.py) and name questions it lists; "
                      "the app's Keys to review page lists the goldens that wait")
    wf, at = st.wf, now()
    n = int(st.get("review_n", 0)) + 1
    st["review_n"] = n
    st.save()
    batch = f"{wf}_rv{n}{resumed_tag(st)}"
    # A review names the revision storage gave the content the person saw;
    # a new case revision is one above every stored one (next_revision).
    goldens, stored_cases = stored_rows(a, "golden"), stored_rows(a, "case")
    write(a.out, "review", batch, [
        {"target": target, "qid": q,
         "revision": stored_revision(goldens, target, q, measured[q].get("goldenSha"))
         or int(measured[q].get("goldenRevision") or 1),
         "golden_sha": measured[q].get("goldenSha") or "",
         "workflow_run_id": wf, "decision": d, "reviewer": a.reviewer, "at": at,
         "signer": signer, "act": acts[q]}
        for d, qids in (("accept", accept), ("reject", reject)) for q in qids])
    write(a.out, "case", batch, [
        set_store.case_row({**src[q], "caseRevision": next_revision(stored_cases, target, q,
                                                                    int(src[q].get("caseRevision") or 1))},
                           target, wf, at, state=state)
        for state, qids, src in (("retired", retire, measured), ("selected", select, held)) for q in qids])
    print(f"# {target}: {len(accept)} accepted, {len(reject)} rejected, {len(retire)} retired, "
          f"{len(select)} selected again. Load the CSVs, then pull the set again.", file=sys.stderr)
    return 0


LOOPS = ("quality", "latency")


def cmd_target(a) -> int:
    """Add a target to the list, change which loops are on, or remove it: one
    `target` row, the next revision. Needs no workflow run. The revision is
    the time in whole seconds, so a later change always wins."""
    import time
    if not a.environment:
        raise Refused("a target is named with its environment.", "R target --add <package> --environment <env>")
    name = a.add or a.remove
    if not name or not NAME_TARGET.match(name):
        raise Refused(f"Invalid target {name!r}: expected a package name (letters, digits, - _ .).",
                      "R target --add feederwatch --environment demo")
    if name == HISTORY_PACKAGE:
        raise Refused(f"{HISTORY_PACKAGE} holds every target's goldens: it is never a target.",
                      "name the package to optimize")
    loops = [x.strip() for x in (a.loops or ",".join(LOOPS)).split(",") if x.strip()]
    bad = [x for x in loops if x not in LOOPS]
    if bad:
        raise Refused(f"Invalid --loops: expected {', '.join(LOOPS)}, got {', '.join(bad)}.", "--loops quality,latency")
    row = {"environment": a.environment, "target": name, "revision": int(time.time()), "workflow_run_id": "",
           "at": now(), "quality": bool(a.add) and "quality" in loops, "latency": bool(a.add) and "latency" in loops,
           "removed": bool(a.remove), "changed_by": a.by or ""}
    write(a.out, "target", target_batch(a.environment, name, row["revision"]), [row])
    what = "removed" if a.remove else "loops on: " + (", ".join(l for l in LOOPS if row[l]) or "none")
    print(f"# {a.environment}/{name}: {what}. R push stores it.", file=sys.stderr)
    return 0


NAME_TARGET = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")


def target_batch(environment: str, name: str, revision: int) -> str:
    """A list change's batch: its revision and a hash of the environment and
    package, so the longest package name still fits a table name."""
    return f"t{revision}_{hashlib.sha256(f'{environment}|{name}'.encode()).hexdigest()[:8]}"


def cmd_void(a) -> int:
    """A step or a measurement that must not count, with why. Like a voided
    answer or a golden_read event, it adds a row and changes none: a `voided`
    step row, or a measurement_void row. A rerun of the open candidate that
    is voided leaves the round, so R measure --rerun runs it again under a
    new label. A run the open check or a decision still to come reads is
    refused, never dropped from under it."""
    st = State.load(a.out)
    st.wf
    why = (a.why or "").strip()
    if bool(a.step) == bool(a.run) or not why:
        raise Refused("R void names one step or one measurement, and why it must not count.",
                      'R void --step <n> --why "<what was wrong>", or R void --run <run id> --why "<...>"')
    if a.step:
        steps = read_rows(a.out, "step", workflow_run_id=st.wf, seq=str(a.step))
        began = [r for r in steps if r["event"] == "started"]
        if not began:
            raise Refused(f"workflow run {st.wf} has no step {a.step} recorded here.",
                          "R show lists the run; name a step it started")
        if any(r["event"] == "voided" for r in steps):
            raise Refused(f"step {a.step} is voided already.", "nothing to do")
        if (st.get("step") or {}).get("seq") == a.step:
            raise Refused(f"step {a.step} is the open step.", f"R end it first, then R void --step {a.step}")
        r = began[-1]
        write_step(a, st, a.step, "voided", r["task"], command=truthy(r.get("command")),
                   run_id=r.get("run_id") or "", label=r.get("label") or "", why=why)
        print(f"# step {a.step} voided: {why}", file=sys.stderr)
        return 0
    if not read_rows(a.out, "measurement", workflow_run_id=st.wf, run_id=a.run):
        raise Refused(f"workflow run {st.wf} has no measurement {a.run} recorded here.",
                      "name a run id from R show, or from the measurement rows")
    if read_rows(a.out, "measurement_void", run_id=a.run):
        # A void stopped after its row and before the state: finish it now.
        if leave_reruns(a, st, a.run):
            st.save()
            print(f"# measurement {a.run} was voided already; the open candidate's reruns now leave it out",
                  file=sys.stderr)
            return 0
        raise Refused(f"measurement {a.run} is voided already.", "nothing to do")
    p = st.get("pending") or {}
    if a.run in [x["label"] for x in p.get("a", []) + p.get("b", [])]:
        raise Refused(f"{a.run} is a run of the open check {p.get('n')}.",
                      "R check --abandon drops the whole check (stored as INVALID, abandoned)")
    oc = st.open_candidate()
    def runs_of(n) -> list[str]:
        ck = st["checks"].get(str(n)) or {}
        return (ck.get("a") or []) + (ck.get("b") or [])
    reads = {"the base the next decision compares with": runs_of(st.get("baseline_check"))
             + (st.get("base_labels") or [])}
    if oc and oc[1].get("check"):
        reads[f"the open candidate's check {oc[1]['check']}"] = runs_of(oc[1]["check"])
    cf = st.get("confirm") or {}
    if cf and not cf.get("decided"):
        # decide_confirm reads the confirm check's runs and the origin check's.
        reads[f"the confirm check {cf.get('check')}"] = (cf.get("a") or []) + (cf.get("b") or [])
        reads["the baseline check the confirm check compares with"] = (
            (st.get("origin") or {}).get("a", []) + (st.get("origin") or {}).get("b", []))
    for what, runs in reads.items():
        if a.run in runs:
            raise Refused(f"{a.run} is a run of {what}, so voiding it would leave that decision reading it.",
                          "decide or R reject the open candidate first, or measure the model again as a new "
                          "check; then void it")
    write(a.out, "measurement_void", f"{a.run}_v", [{
        **base_row(st), "run_id": a.run, "at": now(), "by": holder_name(),
        "why": clip("measurement_void", "why", why, one_line=True)}])
    if leave_reruns(a, st, a.run):
        st.save()
    print(f"# measurement {a.run} voided: {why}", file=sys.stderr)
    return 0


def leave_reruns(a, st: State, run: str) -> bool:
    """Take a voided run out of the open candidate's reruns and its round's
    count, so R decide never reads it. True when it was there."""
    oc = st.open_candidate()
    if not oc:
        return False
    c, left = oc[1], False
    for side, runs in (c.get("reruns") or {}).items():
        if run in runs:
            runs.remove(run)
            left = True
            row = read_rows(a.out, "measurement", run_id=run)[-1]
            plan = c.get("plan") or {}
            if str(plan.get("round")) == row.get("rerun") and plan["done"][side] > 0:
                plan["done"][side] -= 1
                print(f"# {run} left round {plan['round']}: R measure --rerun runs it again, under a new "
                      f"label.", file=sys.stderr)
    return left


def cmd_override(a) -> int:
    """A person's correction of one answer's verdict. The judge's row stays;
    an `answer_override` row says what the person decided and why. The
    outcome is one of the framework's (score_rules.TRY_OUTCOMES: right,
    right_other_route, followed_policy, wrong), or the record's pass or fail;
    a wrong one may say how (`--tag`, score_rules.WRONG_TAGS). It writes what
    they said and never reads or prints a golden value."""
    st = State.load(a.out)
    st.wf
    try:
        outcome, tried, tag = score_rules.person_outcome(a.outcome, getattr(a, "tag", None))
    except ValueError as exc:
        said, _, fix = str(exc).partition(" Fix: ")
        raise Refused(said, fix or "--outcome right") from exc
    if not a.reviewer or not (a.why or "").strip():
        raise Refused("an override names who decided and why.", "--reviewer <name> --why '<one line>'")
    # The answer's stored outcome is filled from this out folder's rows (write_facts). A hosted run's folder holds
    # its own runs only: an override of an earlier run would be stored and change nothing anyone reads.
    out = pathlib.Path(a.out)
    if not holds_whole_record(out) and not read_rows(out, "measurement", run_id=a.run):
        mine = sorted({m["run_id"] for m in read_rows(out, "measurement")})
        raise Refused(f"run {a.run} was not measured by this workflow run, and on a hosted record R fills an "
                      f"answer's stored outcome from this run's own rows. The override would be stored, but "
                      f"{a.run}'s answers, counts and page would not change.",
                      "override an answer of a run this workflow measured ("
                      + (", ".join(mine) if mine else "none yet") + "). An earlier run of a hosted record "
                      "cannot be corrected from a later run")
    n = int(st.get("override_n", 0)) + 1
    st["override_n"] = n
    st.save()
    write(a.out, "answer_override", f"{st.wf}_ov{n}{resumed_tag(st)}", [{
        **base_row(st), "run_id": a.run, "qid": a.qid, "attempt": a.attempt, "at": now(),
        "outcome": outcome, "reviewer": a.reviewer, "try_outcome": tried, "wrong_tag": tag,
        "reason": clip("answer_override", "reason", a.why, one_line=True)}])
    words = next(o["words"] for o in score_rules.TRY_OUTCOMES.values() if o["name"] == tried)
    print(f"# {a.run} {a.qid}: {words.lower()}" + (f" ({score_rules.WRONG_TAGS[tag].lower()})" if tag else "")
          + f", by {a.reviewer}", file=sys.stderr)
    return 0


# The text an answer run's values hold: what the answerer wrote and ran (its
# Measurement's item), and the judge's reasons (its verdict).
REDACTED_EVENT = ("answer_text", "final_query", "queries", "query_givens", "final_givens", "rows")
REDACTED_JUDGE = ("reason", "judge_doubt_note", "model_gap")
REDACTED = (("answer_override", ("reason",)), ("tool_call", ("arguments", "error")),
            ("search_target", ("search_text", "example_values")), ("message", ("text",)))


def cmd_redact(a) -> int:
    """Store a target's answers again with their text blank: the same goldens,
    so a keyed load replaces each row, and a later file wins locally. By
    question (--qid) or by measurement (--run). Verdicts and numbers stay."""
    if not (a.qid or a.run):
        raise Refused("redact names what to blank.", "--qid <qid> or --run <run id>")
    st = State.load(a.out)
    rows_dir = a.rows
    if rows_dir is None:
        try:
            got = storage(a)
            rows_dir = got["dir"] if got["kind"] == "local" else None
        except Refused:
            rows_dir = None
    if rows_dir is None or not rows_dir.is_dir():
        raise Refused("redact reads the stored rows to blank, and none are here.",
                      "--rows <a folder of the stored answer rows> (local storage is read by itself)")
    where = {"target": a.target, **({"qid": a.qid} if a.qid else {}), **({"run_id": a.run} if a.run else {})}
    n = int(st.get("redact_n", 0)) + 1
    told = []
    for table, cols in REDACTED:
        rows = [{**{k: v for k, v in r.items() if k not in ("key", "content_sha")}, **{c: "" for c in cols}}
                for r in read_rows(rows_dir, table, **where)]
        # One batch per run, named after the run's own: it sorts after it, so
        # a reader that takes the later batch takes the blank row.
        for run in sorted({r["run_id"] for r in rows}):
            write(a.out, table, f"{run}_rd{n}", [r for r in rows if r["run_id"] == run])
        told.append(f"{len(rows)} {table}")
    items = read_rows(rows_dir, "measurement_item", **where)
    for r in items:
        e = json.loads(r.get("event_json") or "null") or {}
        r["event_json"] = json.dumps({k: (None if k in REDACTED_EVENT else v) for k, v in e.items()}, sort_keys=True)
    for run in sorted({r["run_id"] for r in items}):
        write(a.out, "measurement_item", f"{run}_rd{n}",
              [{k: v for k, v in r.items() if k != "key"} for r in items if r["run_id"] == run])
    told.append(f"{len(items)} measurement_item")
    runs = {m["measurement_id"] for m in read_rows(rows_dir, "measurement", target=a.target,
                                                   **({"run_id": a.run} if a.run else {})) if m.get("measurement_id")}
    verdicts = [v for v in read_rows(rows_dir, "verdict", target=a.target, **({"qid": a.qid} if a.qid else {}))
                if v.get("measurement_id") in runs]
    for v in verdicts:
        d = json.loads(v.get("detail_json") or "{}")
        d["reason"] = None
        d["judge"] = {k: ([] if k == "model_gap" else None) if k in REDACTED_JUDGE else x
                      for k, x in (d.get("judge") or {}).items()}
        v["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
    for sc in sorted({v["scorecard_id"] for v in verdicts}):
        write(a.out, "verdict", f"{sc}_rd{n}",
              [{k: x for k, x in v.items() if k != "key"} for v in verdicts if v["scorecard_id"] == sc])
    told.append(f"{len(verdicts)} verdict")
    st["redact_n"] = n
    st.save()
    print(f"# redacted: {', '.join(told)} row(s); load them to replace the stored text", file=sys.stderr)
    return 0


def cmd_backfill(a) -> int:
    """Store a target's runs again from their run folders, for the columns
    and tables added since they were recorded. A replay: its Measurement, read
    again from its folder (boxes/measure_replay.measure_run) under the same
    name, so a later file wins, and its host builds when its folder has
    host_builds.json; its Scorecards stay as they were. A quality run: its search tables (tool_call,
    search_target, search_hit), scored against the set's
    cases as they are now. A run keeps its workflow run; one whose folder is
    not here is listed and left as it was. An answer `R redact` blanked
    (its stored answer text is all blank) keeps its text blank in every
    table backfill writes again."""
    st = State.load(a.out)
    rows_dir = a.rows
    if rows_dir is None:
        try:
            got = storage(a)
            rows_dir = got["dir"] if got["kind"] == "local" else None
        except Refused:
            rows_dir = None
    if rows_dir is None or not rows_dir.is_dir():
        raise Refused("backfill reads the stored measurements to find the replays, and none are here.",
                      "--rows <a folder of the stored rows> (local storage is read by itself)")
    runs = a.runs or workdir(a) / "runs"
    # The replays the workflow named: a measurement of the replay instrument
    # whose name is not its id.
    stored: dict[str, dict] = {}
    for r in read_rows(rows_dir, "measurement", target=a.target):
        if r.get("instrument") == "replay" and r.get("measurement_id") not in (None, "", r["run_id"]):
            stored[r["run_id"]] = r
    n = int(st.get("backfill_n", 0)) + 1
    done, missing, calls, hosted = [], [], 0, 0
    answered: dict[str, dict] = {}
    # An answer `R redact` blanked: its pair's text stays blank here, or the
    # run folder would put it back.
    redacted: set[tuple[str, str]] = set()
    for r in read_rows(rows_dir, "measurement_item", target=a.target):
        e = json.loads(r.get("event_json") or "null") or {}
        if "answer_text" not in e:
            continue  # an item of another instrument
        answered.setdefault(r["run_id"], r)
        if all(not e.get(c) for c in REDACTED_EVENT):
            redacted.add((r["run_id"], r.get("qid")))
    import set_store
    cases = {c["qid"]: c for c in set_store.read_cases(a.set_dir)} if a.set_dir else {}
    searched, tool_rows = [], 0
    for rid, r in sorted(answered.items()):
        run = runs / rid
        if not (run / "events.jsonl").is_file():
            missing.append(rid)
            continue
        tool_rows += write_searches(a.out, {"workflow_run_id": r.get("workflow_run_id") or None,
                                            "target": a.target}, rid, run, cases, f"{rid}_bf{n}",
                                 blank=redacted)
        searched.append(rid)
    from boxes import measure_replay, pin_replay, store as box_store
    for rid, r in sorted(stored.items()):
        run = runs / rid
        try:
            meta = json.loads((run / "run.json").read_text())
        except (OSError, ValueError):
            missing.append(rid)
            continue
        if meta.get("phase") != "query-replay" or not (run / "results.jsonl").is_file():
            missing.append(rid)
            continue
        w, s = pin_replay.workload_of_run(run), pin_replay.subject_of_run(meta)
        m = measure_replay.measure_run(run, w, s)
        bst = box_store.Store(a.out, a.target, quiet=False, workflow_run_id=r.get("workflow_run_id") or "")
        if not bst.rows("workload", workload_id=w.id):
            bst.write_workload(w)
        if not bst.rows("subject", subject_id=s.id):
            bst.write_subject(s)
        # Named after the run's own batch, so it sorts after it and wins.
        bst.write_measurement(m, s, w, run_id=rid, searches=False, batch=f"{rid}_bf{n}",
                              bookkeeping={k: v for k, v in r.items() if k != "key"})
        hosted += write_host_builds(a.out, {"workflow_run_id": r.get("workflow_run_id") or None,
                                            "target": a.target}, rid, run, meta, f"{rid}_bf{n}")
        done.append(rid)
        calls += sum(len(it["event"].get("call_log") or []) for it in m.items)
    st["backfill_n"] = n
    st.save()
    print(f"# backfill: {len(done)} replay(s) stored again, with {calls} call row(s) "
          f"and {hosted} host build row(s); "
          f"{len(searched)} quality run(s), with {tool_rows} tool call row(s)"
          + (f"; not here, left as they were: {', '.join(missing)}" if missing else "")
          + ". Load them to replace the stored rows.", file=sys.stderr)
    return 0


def cmd_judge_check(a) -> int:
    """Judge a sample of one quality run's answers again (`check_judge.py
    --from-run`), each JUDGE_CHECK_REPEAT times, and store how often a
    verdict changed as a `judge_check` row. Its result depends on the judge
    and the set version, not on the run: once per set version and judge,
    before the first quality candidate. A later run of the same set with the
    same judge reuses it (judge_checks). `R candidate` refuses without it,
    and while more than JUDGE_MIXED_MAX of the answers got mixed verdicts,
    unless --why says why to go ahead, since a failure the judge cannot agree
    on is the rubric's before it is the answerer's. After fixing those
    rubrics, --again judges the same run under them. The run is the last
    quality run this workflow run measured, unless --run names another. The
    default sample costs about measure_rules.JUDGE_CHECK_USD. It prints the
    questions with mixed verdicts; the table holds counts only."""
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
    done = judge_check_rows(a, st, sha, judge_version_of(meta))
    if done and not a.again:
        print(f"# set version {str(sha)[:12]} with this judge already has a judge check: "
              f"{judge_check_words(st, done[-1])}; --again to run another.", file=sys.stderr)
        return 0
    import check_judge
    repeat = a.repeat or measure_rules.JUDGE_CHECK_REPEAT
    available = len(check_judge.sample_answers(run, EVERY_ANSWER))
    sample = a.sample or measure_rules.judge_check_sample(check_judge.judge_cost_per_answer(run), repeat, available)
    answers = len(check_judge.sample_answers(run, sample))
    expected, default_cap = check_judge.estimate(run, answers, repeat)
    too_much = measure_rules.over_cap(expected, a.max_cost_usd if a.max_cost_usd is not None else default_cap,
                                      answers, "answer")
    if too_much:
        again = "--again " if a.again else ""
        raise Refused(f"the judge check {too_much[0]}.",
                      " or ".join(f"R judge-check {again}{f}" for f in too_much[1]))
    budget_refusal(a, st, expected, "the judge check")
    print(f"# the judge check: {answers} of {available} answers, each judged {repeat} times: about ${expected:.2f} "
          f"(cap ${a.max_cost_usd if a.max_cost_usd is not None else default_cap:g}). A later run of this set with "
          f"the same judge and goldens reuses it.", file=sys.stderr)
    report = run / "judge_check.json"
    report.unlink(missing_ok=True)  # an earlier check's: its spend is charged already
    rc, _ = call(["SCRIPT", "check_judge.py", "--set", str(a.set_dir), "--from-run", str(run),
                  "--sample", str(sample), "--repeat", str(repeat), "--out", str(report),
                  *(["--max-cost-usd", f"{a.max_cost_usd:g}"] if a.max_cost_usd is not None else [])],
                 a.env_file)
    # The judge check writes no run of its own, so spent_usd cannot find its spend in runs/: it is charged
    # here, once a check, whether or not the check may be stored (a part of a check is no check).
    paid = json.loads(report.read_text()) if report.is_file() else {}
    spend(a, st, "judge_check", paid.get("costUsd") or 0)
    capped = paid if rc != 0 else {}
    if capped.get("notJudged"):
        left = capped["notJudged"]
        raise Refused(f"the judge check stopped at its cost cap (${float(capped.get('costUsd') or 0):.2f} spent, "
                      f"--max-cost-usd {float(capped.get('maxCostUsd') or 0):g}): {len(left)} answer(s) not judged "
                      f"again ({', '.join(left[:10])}{' ...' if len(left) > 10 else ''}), so nothing is stored.",
                      "R judge-check --again --max-cost-usd <a larger cap>")
    if rc != 0 or not report.is_file():
        raise Refused(f"check_judge.py exited {rc}" + ("" if report.is_file() else " and wrote no report") + ".",
                      "read its output above, fix, run again")
    r = json.loads(report.read_text())
    write(a.out, "judge_check", label, [{
        **base_row(st), "run_id": label, "set_sha": sha, "judge_version": judge_version_of(meta), "at": now(),
        "judge_model": r.get("judgeModel"), "repeat": r.get("repeat"), "sampled": r.get("sampled"),
        "sure": r.get("sure"), "sure_changed": r.get("sureChanged"), "changed": r.get("changed"),
        "unstable": r.get("unstable")}])
    print(f"# judge check on {label}: {r.get('sureChanged')} of {r.get('sure')} sure verdicts changed, "
          f"{r.get('unstable')} of {r.get('sampled')} split across {r.get('repeat')} judgements"
          + ("" if r.get("costUsd") is None else f", judge spend ${r['costUsd']:.2f}") + ".",
          file=sys.stderr)
    mixed = mixed_qids(r)
    if mixed:
        print(f"# mixed verdicts: {', '.join(mixed)}. The judge disagrees with itself on these answers, "
              f"so a failure there is the rubric's before it is the answerer's.", file=sys.stderr)
    flips = run / "flips.jsonl"
    if flips.is_file():
        for line in route_unstable([json.loads(l) for l in flips.read_text().splitlines() if l.strip()],
                                   set(mixed)):
            print(line, file=sys.stderr)
    if judge_mixed_share(r) > JUDGE_MIXED_MAX:
        print(f"# more than {JUDGE_MIXED_MAX:.0%} of answers got mixed verdicts: usually fix those rubrics "
              f"(R repair --golden) before any candidate, then R judge-check --again. R candidate refuses "
              f"until then, or goes ahead with --why and leaves the mixed questions out of its targets.",
              file=sys.stderr)
    return 0


def judge_version_of(meta: dict) -> str:
    """The judge a run's verdicts came from, as one value: its model, the
    judge's version and its prompt. A judge check of one judge says nothing
    about another."""
    return (f"{meta.get('judgeModel') or '-'}/{meta.get('judgeVersion') or '-'}/"
            f"{str(meta.get('judgePromptSha') or '-')[:12]}")


def judge_check_rows(a, st: State, sha: str | None, judge: str) -> list[dict]:
    """The stored judge checks of one set version and judge, from any
    workflow run, oldest first."""
    rows = [r for r in stored_rows(a, "judge_check")
            if r.get("target") == st.get("target") and (r.get("set_sha") or "") == (sha or "")
            and (r.get("judge_version") or "") == judge]
    # By time, then by the order the rows were stored.
    return [r for _, r in sorted(enumerate(rows), key=lambda x: (str(x[1].get("at") or ""), x[0]))]


def judge_check_words(st: State, r: dict) -> str:
    """Which judge check is relied on, in words: this workflow run's, or the
    one an earlier run of the same set and judge stored."""
    who = ("this workflow run's" if r.get("workflow_run_id") == st.wf
           else f"the one workflow run {r.get('workflow_run_id')} stored")
    return (f"relied on {who} ({r.get('run_id')}, {str(r.get('at') or '')[:10]}): {r.get('unstable') or 0} of "
            f"{r.get('sampled') or 0} answers split")


# The judge check before a quality candidate (concepts.md, "The keep rule"):
# a sample of a baseline run's answers judged again (measure_rules,
# JUDGE_CHECK_USD and JUDGE_CHECK_REPEAT). More than
# JUDGE_MIXED_MAX (score_rules) of them with mixed outcomes means rubrics to
# fix first.
EVERY_ANSWER = 1_000_000


def judge_mixed_share(r: dict) -> float:
    """The share of the answers a judge check judged that got mixed verdicts."""
    n = int(r.get("sampled") or 0)
    return int(r.get("unstable") or 0) / n if n else 0.0


def judge_checks(a, st: State) -> list[dict]:
    """The judge check rows of the baseline's set version and judge, from
    any workflow run, oldest first."""
    bck = st["checks"].get(str(st.get("baseline_check") or "")) or {}
    try:
        meta = json.loads((run_dir(a, (bck.get("a") or [""])[0]) / "run.json").read_text())
    except (OSError, ValueError):
        meta = {}
    return judge_check_rows(a, st, meta.get("datasetSha"), judge_version_of(meta))


def judge_mixed_qids(a, st: State) -> list[str]:
    """The questions the newest judge check gave mixed verdicts, from its
    report in the run folder. Empty when there is none, or the folder is gone:
    the stored row holds counts only."""
    rows = judge_checks(a, st)
    if not rows:
        return []
    try:
        r = json.loads((run_dir(a, rows[-1].get("run_id") or "") / "judge_check.json").read_text())
    except (OSError, ValueError):
        return []
    return mixed_qids(r)


def mixed_qids(report: dict) -> list[str]:
    """The questions a judge check gave mixed outcomes (`mixed`)."""
    return sorted({x["qid"] for x in report.get("rows") or [] if x.get("qid") and x.get("mixed")})


def judge_check_refusal(a, st: State) -> tuple[str, str, str] | None:
    """(gate, what was found, the fix) when the judge check says no quality
    candidate should start yet: none was run, or it found too many mixed
    verdicts. None when it may. The conductor may go past it with --why."""
    rows = judge_checks(a, st)
    if not rows:
        return ("no_judge_check", "this set version has no judge check with this judge: before blaming the "
                "answerer, judge a sample of the baseline's answers again (about "
                f"${measure_rules.JUDGE_CHECK_USD:.0f}).", "R judge-check")
    last = rows[-1]
    if judge_mixed_share(last) > JUDGE_MIXED_MAX:
        mixed = judge_mixed_qids(a, st)
        return ("judge_mixed", f"the judge check gave mixed verdicts on {last.get('unstable')} of "
                f"{last.get('sampled')} answers, more than {JUDGE_MIXED_MAX:.0%}: those are usually rubric "
                f"problems, not the model's" + (f" ({', '.join(mixed)})" if mixed else "") + ".",
                "fix their rubrics (R repair --golden, reference/repair-agent.md), then R judge-check --again")
    return None


def gates_past(a, st: State) -> set[str]:
    """The gates an earlier candidate of this workflow run went past with a reason."""
    return {g for r in stored_rows(a, "candidate") if r.get("workflow_run_id") == st.wf
            for g in str(r.get("gates") or "").split(",") if g}


def why_given(a) -> str:
    """The conductor's reason for going past a gate (`--why`), one line."""
    return " ".join((getattr(a, "why", "") or "").split())


def past_gate(a, gate: str, said: str, fix: str, kept: str = "") -> None:
    """Refuse without a reason; with one, print what the gate found and go on. `kept` says what the
    command had already recorded when the gate refused it (default: nothing). One command takes one
    `--why`: when it goes past a second gate, the line says the same reason is stored for both, so the
    conductor knows to give a reason for each in it (paid run 9b: each gate's stored reason held the
    other's, and nothing said so)."""
    if not why_given(a):
        raise Refused(f"{said} {kept or 'Nothing is recorded.'}",
                      f'{fix}; or, with a strong reason to go ahead, --why "<the reason>", stored on the row',
                      reason=gate if gate in REFUSAL_CODES else "")
    earlier = list(getattr(a, "gates_passed", None) or [])
    a.gates_passed = [*earlier, gate]
    print(f"# going past a gate ({GATE_WORDS[gate]}): {said} Your reason is stored: {why_given(a)}"
          + (f" (This command went past {len(earlier) + 1} gates on one --why, so the same words are stored "
             f"for each: {', '.join(GATE_WORDS[g] for g in a.gates_passed)}. Each gate needs its own reason in "
             f"them.)" if earlier else ""), file=sys.stderr)


# The repair limits and derivation counts are Golden's rules (boxes/golden_rules.py).
from boxes.golden_rules import MAX_REPAIRS_PER_QUESTION, MAX_REPAIRS_PER_RUN as MAX_REPAIRS  # noqa: E402


def cmd_repair(a) -> int:
    """What a repair settles for one question, stored as rows. The conductor
    or the repair agent runs it (reference/repair-agent.md). Exactly one of:

    --golden FILE [--record FILE]: the golden or its rubric was wrong. A new golden
      revision with status `repaired`: scored at once, and listed in the
      run's pull request, which a person approves. A changed value or query
      needs the derivation record with an independent derivation (an agent
      that saw only the question and the raw tables) whose rows agree with
      the golden's. A changed rubric names the labelled reading it now accepts
      (--reading) and the stored answers that were wrong for other reasons
      (--still-wrong), which it must still fail.
    --question TEXT [--golden FILE]: the question read two fair ways. A new
      case revision with the new wording, and a new golden revision marked
      `repaired` (the same golden unless --golden changes it), so the question is
      set aside in every comparison with a run scored before.
    --hold: it cannot be settled here. A new golden revision with status
      `needs_review`: not scored, and the workflow run ends "Incomplete: needs
      a person". A person decides it, or lets an agent decide (--decide).
    --retire --decide: a person let an agent decide a held question, and it
      retires it. A new case revision with state `retired`.
    --clear: the judge doubted the golden, and the question, its rubric and its
      golden are all right. No new revision: the base's runs are copied
      (<run>-cl<n>) without that doubt, and the keep rule and R candidate read
      the copies, so both count the question by its results. For a question
      R show named because its judging read as the flaky half, with no
      doubt to clear, it stores that the repair agent found nothing to
      repair: R show then stops asking and the finding asks for a diagnosis.

    A change of key, rubric or wording also says what its answer needs:
    `--needs "<entity ids>"` (a new case revision with those expectedEntities)
    or `--needs-unchanged`. R prints the needs either way.

    --decide marks a held question's resolution as the agent's choice, which a
    person asked for. Only a held question takes it, and only --retire needs
    it. A new revision of anything sets the question aside in every comparison
    with a run scored on the old one, so a repair never counts as an edit
    fixing it. It writes the new case into <set> too, so the rest of this
    workflow run uses it, and prints no value.

    A golden or rubric repair never shares a candidate with a model edit: it is
    refused while a quality candidate is open. Once stored, the base's runs
    are judged again on that question under the new golden (copies labelled
    <run>-rp<n>), and later candidates compare with those, so the repair's
    gain is counted apart from any edit's."""
    import set_store
    st = State.load(a.out)
    wf = st.wf
    reason = " ".join((a.reason or "").split())
    if len(reason) < 40:
        raise Refused("a repair says what was wrong and how the new golden settles it.",
                      '--reason "<one paragraph: the judge\'s doubt, what you found, what changed>"')
    modes = [m for m, on in (("--hold", a.hold), ("--retire", a.retire), ("--question", a.question is not None))
             if on]
    if a.clear:
        if modes or a.golden or a.decide:
            raise Refused("--clear says nothing was wrong, so it takes no other change.",
                          "R repair --qid <qid> --clear --reason \"...\" alone")
        return clear_doubt(a, st, reason)
    if len(modes) > 1 or (a.golden and (a.hold or a.retire)):
        raise Refused(f"{' and '.join(modes + (['--golden'] if a.golden else []))} together.",
                      "one of: --golden, --question (with --golden if the golden changes too), --hold, "
                      "--retire --decide")
    if not modes and not a.golden:
        raise Refused("nothing to store.", "--golden FILE, --question TEXT, --hold, or --retire --decide")
    if a.retire and not a.decide:
        raise Refused("retiring a question is a person's call.",
                      "--hold it for a person; with their go-ahead, --retire --decide")
    path = a.set_dir / "cases.jsonl"
    cases = set_store.read_cases(a.set_dir)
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
    # A rename is found below, once the golden is read: it is not a repair the limits count.
    counts = not (a.hold or a.retire or (a.golden and renames_only(a, g0)))
    gates: list[str] = []
    if counts and done.count(a.qid) >= MAX_REPAIRS_PER_QUESTION:
        past_gate(a, "repeat_repair", f"{a.qid} was already repaired in this workflow run.",
                  "a second repair is usually a person's call: R review --reject, then repair in a new run")
        gates.append("repeat_repair")
    n = max(len(done), int(st.get("repair_n", 0)))
    if counts and n >= MAX_REPAIRS:
        past_gate(a, "max_repairs", f"this workflow run already repaired {n} keys "
                  f"({', '.join(done) or 'see its rows'}), and the usual limit is {MAX_REPAIRS}.",
                  "hold the rest for a person: R repair --hold, with the evidence")
        gates.append("max_repairs")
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
                          "R repair --question TEXT, with --golden FILE when the golden changes too")
        # A repair changes what it states: who has the authority, the definitions it rests on, the
        # policy override and what must not be used stay the old golden's when the new one leaves them out.
        new = {**{k: g0[k] for k in REPAIR_KEEPS if k in g0 and k not in new}, **new}
    question = " ".join((a.question or "").split())
    if a.question is not None and (len(question) < 10 or question == " ".join(str(old.get("question") or "").split())):
        raise Refused("--question is the new wording, and it differs from the old.", '--question "<the new wording>"')
    moved = any(new.get(k) != g0.get(k) for k in ("value", "canonicalQuery"))
    if moved:
        indep = (record or {}).get("independent") or {}
        if not record or "rows" not in indep or "truthRows" not in record:
            raise Refused("a repair that changes the golden's value or query needs the derivation record: your "
                          "derivation's rows (truthRows) and an independent one's (independent.rows), from an "
                          "agent that saw only the question and the raw tables.",
                          "start that agent (reference/repair-agent.md, step 4), write the record, then "
                          "--record FILE")
        from boxes.golden_rules import REPAIR_DERIVATIONS_MANUAL
        need = int(getattr(a, "derivations", None) or REPAIR_DERIVATIONS_MANUAL)
        cols = repair_value_columns(new, record["truthRows"])
        if need >= 3 and not ("rows" in ((record or {}).get("direct") or {})
                              and rows_agree(record["truthRows"], record["direct"]["rows"], cols)):
            raise Refused("this repair needs a third derivation (record.direct.rows, a direct query of the "
                          "raw data) that agrees with the other two.", "hold it: R repair --hold, with all three")
        if not rows_agree(record["truthRows"], indep["rows"], cols):
            from boxes.golden_rules import rows_disagreement
            raise Refused(f"the independent derivation's rows differ from the new golden's "
                          f"({rows_disagreement(record['truthRows'], indep['rows'], cols)}), so the golden is not "
                          f"changed.", "hold it for the end-of-run report: R repair --hold, with both "
                          "derivations in --reason")
    # What the change is, and who signs it (golden_rules.repair_act, signs; GO8). A rename the model
    # made is applied without a person; a new value or definition a person vouches for waits for them.
    act = golden_rules.repair_act(g0, new, model_renames(a, g0, new)) if a.golden else (
        "repair" if a.question is not None else None)
    if act in golden_rules.WAITS_FOR_A_PERSON:
        raise Refused(f"this repair of {a.qid} is {golden_rules.REPAIR_ACTS[act].lower()}"
                      + (f" (its authority is {new.get('authority') or 'not stated'})" if act == "attest_value" else "")
                      + ", which waits for a person: the loop never attests what the business means or what a "
                        "person vouched for. Nothing is changed.",
                      "R repair --hold, with the evidence in --reason; the person then changes it in the set "
                      "themselves (verify_goldens.py --attest for a value). A golden that states no authority "
                      "states it first (data or model_definition, where two derivations can settle the value). "
                      "A field the model only renamed is applied without a person once the model serves the "
                      "new name")
    rename = act in golden_rules.SIGNED_BY_NOBODY
    signer = golden_rules.signs(act, signoff_in_force(a, st)) if act else None
    rubric_moved = bool(a.golden) and new.get("rubric") != g0.get("rubric")
    if rubric_moved and not (a.reading or "").strip():
        raise Refused("a rubric only widens to accept a labelled reading, and this one names none.",
                      '--reading "<the reading it now accepts, as an answer labels it>"')
    if rubric_moved and a.still_wrong is None:
        raise Refused("a changed rubric must still fail the stored answers that were wrong for other "
                      "reasons, and this repair names none.",
                      "--still-wrong <run label>,<run label> (the runs whose answer to this question was "
                      "wrong for another reason), or --still-wrong none")
    oc = st.open_candidate()
    if (moved or rubric_moved) and oc and oc[1].get("kind") == "quality":
        raise Refused(f"candidate {oc[1]['id']} is open, and a golden or rubric change never shares a candidate "
                      f"with a model edit.", "R decide or R reject it, then repair; the repair is measured "
                      "on its own")
    if question and oc and oc[1].get("kind") == "quality":
        # A reworded question is answered again on the base, and the model's files hold the open candidate's
        # edit (served by R or written by the conductor): the answers would come from the edit, or the base
        # would be written over it.
        raise Refused(f"candidate {oc[1]['id']} is open, and a reworded question is answered again on the base, "
                      f"which would be served over its edit.", "R decide or R reject it, then reword the question")
    changed = ("held" if a.hold else "retired" if a.retire else "question" if question
               else "key" if moved else "rename" if rename else "rubric")
    if changed == "question":
        # A reworded question is answered again on the model served now: the model the run owes is served
        # first, or the repair refuses before it stores anything.
        pay_owed(a, st, "R repair")
    needs = repair_needs(a, old, changed)
    note = {"reason": reason, "workflowRun": wf, "changed": changed,
            **({"reading": " ".join(a.reading.split())} if rubric_moved else {}),
            **({"act": act, "signs": signer} if act else {}),
            **({"decidedBy": "agent"} if a.decide else {}),
            **({"gates": gates, "why": why_given(a)} if gates else {})}
    target, at = st["target"], now()
    case = dict(old)
    rows_golden, rows_case = [], []
    if needs is not None:
        case["expectedEntities"] = needs
    if a.retire or question or needs is not None:
        # One above every stored revision (next_revision), not the set file's number plus one.
        case["caseRevision"] = next_revision(stored_rows(a, "case"), target, a.qid,
                                             int(old.get("caseRevision") or 1))
        case["repair"] = note
        if question:
            case["question"] = question
            # A recorded rewording, not drift: the seal follows the new
            # wording, and the old seal stays in the note.
            if old.get("questionSha"):
                stamp = str(old["questionSha"])
                case["repair"] = {**note, "fromQuestionSha": stamp}
                case["questionSha"] = hashlib.sha256(question.encode()).hexdigest()[:max(16, len(stamp))]
        row = set_store.case_row(case, target, wf, at, state="retired" if a.retire else None)
        case["caseSha"] = check_row("case", dict(row))["content_sha"]
        rows_case.append(row)
    if not a.retire:
        stored_goldens = stored_rows(a, "golden")
        was = (stored_revision(stored_goldens, target, a.qid, old.get("goldenSha"))
               or int(old.get("goldenRevision") or 1))
        rev = next_revision(stored_goldens, target, a.qid, was)
        golden = {k: v for k, v in new.items() if k not in ("status", "repair", "needsReviewBecause")}
        # A rename keeps the golden's status: nobody reviews it.
        golden.update(status="needs_review" if a.hold else (g0.get("status") or "repaired") if rename
                      else "repaired",
                      repair={**note, "fromRevision": was, **({"held": True} if a.hold else {})},
                      **({"needsReviewBecause": "held"} if a.hold else {}))
        case.update(golden=golden, goldenRevision=rev)
        rec = record
        if rec is None:
            gp = set_store.ledger.gold_record(a.set_dir, a.qid)
            rec = json.loads(gp.read_text()) if gp.is_file() else None
        row = set_store.golden_row(case, rec, target, wf, at)
        case["goldenSha"] = check_row("golden", dict(row))["content_sha"]
        rows_golden.append(row)
    if rubric_moved:
        still_fails(a, path, cases, case)
    if counts:
        done += [] if a.qid in done else [a.qid]
        st.update(repaired=done, repair_n=n + 1)
    if a.hold:
        st["held"] = sorted({*(st.get("held") or []), a.qid})
    elif a.decide:
        st["held"] = sorted(set(st.get("held") or []) - {a.qid})
    k = int(st.get("repair_rows", 0)) + 1
    st["repair_rows"] = k
    st.save()
    if rows_golden:
        write(a.out, "golden", f"{wf}_rp{k}{resumed_tag(st)}", rows_golden)
    if rows_case:
        write(a.out, "case", f"{wf}_rp{k}{resumed_tag(st)}", rows_case)
    if a.retire:
        path.write_text("".join(json.dumps(c, ensure_ascii=False) + "\n" for c in cases if c.get("qid") != a.qid))
        with (a.set_dir / set_store.NOT_SELECTED).open("a") as f:
            kept = {k: v for k, v in case.items()
                    if not (set_store.ledger.is_held_out(case) and k in set_store.ledger.KEY_FIELDS)}
            f.write(json.dumps({**kept, "state": "retired"}, ensure_ascii=False) + "\n")
    else:
        path.write_text("".join(json.dumps(case if c.get("qid") == a.qid else c, ensure_ascii=False) + "\n"
                                for c in cases))
    if record is not None:
        (a.set_dir / "gold").mkdir(exist_ok=True)
        (a.set_dir / "gold" / f"{a.qid}.json").write_text(json.dumps(record, indent=1, ensure_ascii=False) + "\n")
    # The cases were written back whole, with every golden in place: a held-out
    # key goes back to the sealed folder.
    set_store.ledger.seal_set(a.set_dir)
    if changed in ("key", "rubric"):
        rejudge_base(a, st, a.qid, k, changed, reason)
    elif changed == "question":
        reanswer_base(a, st, a.qid, k, reason)
    elif changed == "rename":
        repin(a, st, a.qid)
    who = signoff_words(a.qid, signer)
    said = {"held": "held for a person: not scored until a person decides it, or lets an agent decide "
                    "(R repair --decide). The workflow run ends incomplete",
            "retired": "retired, as the agent decided at a person's request. Not measured from now on",
            "rename": "follows a rename the model made, applied without a person: its value, rubric and "
                      "definitions are as they were, so it stays in every comparison of this run",
            "question": f"reworded, and its golden marked repaired. Scored from now on, and set aside for the "
                        f"rest of this run; {who}",
            "key": f"repaired (key). Scored from now on, and set aside for the rest of this run; {who}",
            "rubric": f"repaired (rubric). Scored from now on, and set aside for the rest of this run; {who}"}
    print(f"# {target}: {a.qid} {said[changed]}{' (the agent decided)' if a.decide else ''}. Load the CSV.",
          file=sys.stderr)
    if changed in ("key", "rubric", "question"):
        print(f"# {a.qid} needs: {needs_words(case.get('expectedEntities'))}"
              f"{'' if needs is not None else ' (unchanged)'}", file=sys.stderr)
    return 0


# The parts of a golden a repair keeps when its --golden file leaves them out.
REPAIR_KEEPS = ("authority", "definitions", "unclearPolicy", "mustNotUse")


def model_renames(a, old: dict, new: dict) -> dict[str, str]:
    """The renames among the field names a repair changes that the served
    model shows (golden_rules.renamed_fields, each checked): the old id is
    gone from the compiled model and the new one is in it. Empty when there
    is none, or the server cannot be asked: a name nobody could check is not
    a rename."""
    cand = golden_rules.renamed_fields(old, new)
    if not cand:
        return {}
    try:
        import golden_routes
        have = golden_routes.compiled(golden_routes.Server(a.set_dir))
    except (SystemExit, OSError, ValueError):
        return {}

    def there(eid: str) -> bool:
        kind, _, rest = eid.partition(":")
        source, _, name = rest.partition(":")
        return f"{kind}:{name}" in (have.get(source) or set())
    return {o: n for o, n in cand.items() if have and not there(o) and there(n)}


def renames_only(a, old: dict) -> bool:
    """Whether `--golden` is only a rename the model made (repair_act), read before the repair's own checks."""
    try:
        new = json.loads(a.golden.read_text())
    except (OSError, ValueError):
        return False
    if not isinstance(new, dict):
        return False
    new = {**{k: old[k] for k in REPAIR_KEEPS if k in old and k not in new}, **new}
    return golden_rules.repair_act(old, new, model_renames(a, old, new)) in golden_rules.SIGNED_BY_NOBODY


def repin(a, st: State, qid: str) -> None:
    """Move the run's pin of one question to its golden as it is now: a
    change nobody needs to sign (a rename the model made) does not set the
    question aside for the rest of the run (CO2). The move is a `golden_pin`
    row of its own, the question's next pin; its first stays as written."""
    from boxes import pin
    if not pins_known(st):
        return
    try:
        now_ = {x["qid"]: x["golden_sha"] for x in pin.workload(a.set_dir).shas}
    except (pin.PinRefused, OSError, ValueError):
        return
    if qid in now_ and now_[qid] != st["first_pin"].get(qid):
        n = int((st.get("pin_n") or {}).get(qid) or 1) + 1
        k = int(st.get("repin_n") or 0) + 1
        st["first_pin"][qid] = now_[qid]
        st.setdefault("pin_n", {})[qid] = n
        st["repin_n"] = k
        st.save()
        write(a.out, "golden_pin", f"{st.wf}_p{k}{resumed_tag(st)}",
              [{**base_row(st), "qid": qid, "pin": n, "golden_sha": now_[qid] or "", "why": "rename", "at": now()}])
        first_pin(a, st)


def signoff_words(qid: str, signer: str | None) -> str:
    """Who signs a change to a golden off, and the command, in words."""
    if signer == "review_agent":
        return (f"the review agent signs it off, as the set's [signoff] allows (R review --accept {qid} "
                f"--signer review_agent --reviewer <its name>), or a person does")
    return f"a person signs it off (R review --accept {qid} --reviewer <name>, or --reject)"


def awaiting_lines(a, st: State, aside: dict[str, str]) -> list[str]:
    """One line for each question set aside because its golden changed during
    the run: what changed, as its repair recorded it, and who signs it off
    (golden_rules.review_act, signs)."""
    import set_store
    try:
        goldens = {c.get("qid"): c.get("golden") or {} for c in set_store.read_cases(a.set_dir)}
    except (OSError, ValueError):
        goldens = {}
    setting = signoff_in_force(a, st)
    out = []
    for q, why in sorted(aside.items()):
        g = goldens.get(q) or {}
        recorded = isinstance(g.get("repair"), dict) and g["repair"].get("act")
        act = golden_rules.review_act(g)
        out.append(f"{q}: {why}; " + (f"{golden_rules.REPAIR_ACTS[act].lower()}; " if recorded else
                                      "no repair recorded what changed; ")
                   + signoff_words(q, golden_rules.signs(act, setting) if recorded else "person"))
    return out


def clear_doubt(a, st: State, reason: str) -> int:
    """R repair --clear: the judge doubted a golden, and the repair agent found
    the question, its rubric and its golden all right. Each base run that
    doubted it is copied to <run>-cl<k> with the doubt cleared (the judge's
    word kept as `judge_doubt_was`), and mapped like a rejudged copy, so the
    keep rule and R candidate's targets read the same runs and both count the
    question by its results."""
    import shutil
    from boxes.score_rules import DOUBTED
    qid = a.qid
    oc = st.open_candidate()
    if oc and oc[1].get("kind") == "quality":
        raise Refused(f"candidate {oc[1]['id']} is open, and clearing a doubt changes the base it is compared "
                      f"with.", "R decide or R reject it, then clear the doubt")
    base = rejudged(st, base_labels_now(st))
    if qid not in doubted_in(a, base, st.get("rows_dir")):
        if qid in judging_unsettled(a, st):
            # No doubt to clear, and R show asked for a repair because the judging read as the flaky half
            # (paid run 9, item 6: the repair agent found the rubric right, could store nothing, and R show
            # went on asking for it). What it found is kept, and nothing else changes: no copy, no revision.
            st.setdefault("repairs", []).append({"qid": qid, "changed": "nothing", "reason": reason, "at": now()})
            st.save()
            notes(a, f"{st.wf}_repairs", f"{qid}: the repair agent found nothing to repair. {reason}")
            print(f"# {st['target']}: {qid}: nothing to repair in its golden, as the repair agent found. R show "
                  f"no longer asks for a repair of it and says so; its finding now asks for a diagnosis.",
                  file=sys.stderr)
            return 0
        raise Refused(f"the judge doubted no golden of {qid} in the base's runs, so there is no doubt to clear.",
                      "nothing to do; a doubt raised with a candidate is decided by the keep rule")
    k = int(st.get("repair_rows", 0)) + 1
    m = dict(st.get("rejudged") or {})
    copied = []
    for lab in dict.fromkeys(base):
        src = run_dir(a, lab)
        meta = json.loads((src / "run.json").read_text()) if (src / "run.json").is_file() else {}
        if qid not in run_doubts(a, lab, st.get("rows_dir")):
            continue
        new = f"{lab}-cl{k}"
        dst = run_dir(a, new)
        if not dst.exists():
            shutil.copytree(src, dst)
            meta.update(runId=new, label=new,
                        doubtedGoldens=[d for d in meta.get("doubtedGoldens") or [] if d.get("qid") != qid],
                        doubtsCleared=[*(meta.get("doubtsCleared") or []), {"qid": qid, "reason": reason}])
            (dst / "run.json").write_text(json.dumps(meta, indent=1))
            ev = dst / "events.jsonl"
            if ev.is_file():
                out = []
                for line in ev.read_text().splitlines():
                    e = json.loads(line) if line.strip() else None
                    if (isinstance(e, dict) and e.get("kind") == "score" and e.get("qid") == qid
                            and e.get("judge_doubt") in DOUBTED):
                        e.update(judge_doubt_was=e["judge_doubt"], judge_doubt="verified")
                        line = json.dumps(e, ensure_ascii=False)
                    out.append(line)
                ev.write_text("\n".join(out) + "\n")
        m[lab] = new
        copied.append(new)
    map_copies(a, st, m, [qid])
    st["repair_rows"] = k
    st.setdefault("repairs", []).append({"qid": qid, "changed": "cleared", "reason": reason, "at": now(),
                                         "base_runs": len(copied)})
    st.save()
    notes(a, f"{st.wf}_repairs", f"{qid}: the judge's doubt cleared. {reason}")
    print(f"# {st['target']}: {qid}: the judge's doubt of its golden is cleared ({len(copied)} base run(s) copied "
          f"as -cl{k}). It counts in R candidate's targets and in the keep rule by its results.", file=sys.stderr)
    return 0


def needs_words(exp: dict | None) -> str:
    """A case's expectedEntities as `--needs` takes them: needs joined by
    `, `, alternatives within one by ` | `; `none` when it names none."""
    import score_retrieval
    return ", ".join(" | ".join(g) for g in score_retrieval.groups(exp or {})) or "none"


def repair_needs(a, old: dict, changed: str) -> dict | None:
    """The case's expectedEntities after a repair that changes its golden,
    rubric or wording, or None when they stay as they are. Such a repair
    names them (`--needs`) or says they did not change (`--needs-unchanged`):
    a golden repaired without its needs left one question needing the old field
    and another needing none, so its search was never scored."""
    given = getattr(a, "needs", None)
    same = bool(getattr(a, "needs_unchanged", False))
    if changed not in ("key", "rubric", "question"):
        if given is not None or same:
            raise Refused(f"--needs and --needs-unchanged go with a change of key, rubric or wording, and this "
                          f"repair is {changed}.", "leave them out")
        return None
    now_ = needs_words(old.get("expectedEntities"))
    if given is not None and same:
        raise Refused("--needs and --needs-unchanged together.", "one of them")
    if given is None and not same:
        raise Refused(f"this repair changes the {changed} of {a.qid}, so say whether the fields its answer needs "
                      f"changed too. It needs now: {now_}.",
                      '--needs "<kind:source:name>, <kind:source:a> | <kind:source:b>" (a comma between needs, '
                      '| between alternatives, none for no field), or --needs-unchanged')
    if same:
        return None
    exp = {k: v for k, v in (old.get("expectedEntities") or {}).items() if k not in ("required", "requiredAnyOf")}
    if given.strip().lower() == "none":
        return exp
    groups = [[e.strip() for e in part.split("|") if e.strip()] for part in given.split(",") if part.strip()]
    bad = [e for g in groups for e in g if not re.fullmatch(r"[a-z_]+:[^\s:]+(:[^\s]+)?", e)]
    if bad or not groups:
        raise Refused(f"Invalid --needs on {a.qid}: expected entity ids (kind:source:name), got "
                      f"{', '.join(map(repr, bad)) or repr(given)}.",
                      '--needs "measure:observations:state_count" (or none)')
    singles = [g[0] for g in groups if len(g) == 1]
    anyof = [g for g in groups if len(g) > 1]
    return {**exp, **({"required": singles} if singles else {}), **({"requiredAnyOf": anyof} if anyof else {})}


# Whether two derivations returned the same rows: Golden's one row comparison.
from boxes.golden_rules import rows_agree, value_columns  # noqa: E402


def repair_value_columns(golden: dict, truth_rows) -> list[str]:
    """The columns of a repaired golden every derivation must name the same: the
    golden's value columns (golden_rules.value_columns)."""
    rows = truth_rows if isinstance(truth_rows, list) and all(isinstance(r, dict) for r in truth_rows) else []
    return value_columns((golden or {}).get("value"), rows)


def still_fails(a, path: pathlib.Path, cases: list[dict], case: dict) -> None:
    """A changed rubric must still fail the stored answers that were wrong for
    other reasons (--still-wrong): judge each run's answer to this question
    again under the new rubric. One that passes refuses the repair, and the
    set is left as it was."""
    labels = [x.strip() for x in (a.still_wrong or "").split(",") if x.strip() and x.strip() != "none"]
    if not labels:
        return
    old = path.read_text()
    path.write_text("".join(json.dumps(case if c.get("qid") == a.qid else c, ensure_ascii=False) + "\n"
                            for c in cases))
    passed = []
    try:
        for lab in labels:
            run = need_dir(run_dir(a, lab), "Run")
            out = a.out / "repair" / f"{a.qid}_{lab}_still_wrong.json"
            out.parent.mkdir(parents=True, exist_ok=True)
            rc, _ = call(["SCRIPT", "check_judge.py", "--set", str(a.set_dir), "--from-run", str(run),
                          "--only", a.qid, "--sample", str(EVERY_ANSWER), "--repeat", "1", "--out", str(out)],
                         a.env_file)
            try:
                got = [g for r in json.loads(out.read_text()).get("rows") or [] for g in r.get("got") or []]
            except (OSError, ValueError):
                got = None
            if rc != 0 or not got:
                raise Refused(f"could not judge {lab}'s answer to {a.qid} under the new rubric "
                              f"(check_judge.py exited {rc}).", "read its output above, then repair again")
            if "match" in got:
                passed.append(lab)
    finally:
        path.write_text(old)
    if passed:
        raise Refused(f"under the new rubric, the answer of {', '.join(passed)}, which you named wrong for "
                      f"another reason, passes: the rubric widened past the labelled reading.",
                      "narrow the rubric to accept only that reading, then repair again")


def rejudged(st: State, labels: list[str]) -> list[str]:
    """Run labels with each replaced by its copy judged under the latest key
    repair (R repair), so a comparison reads the base under today's keys."""
    m = st.get("rejudged") or {}
    out = []
    for lab in labels:
        seen = set()
        while lab in m and lab not in seen:
            seen.add(lab)
            lab = m[lab]
        out.append(lab)
    return out


# Why a run was copied, by the mark its copy's label ends with (COPY_OF).
COPY_WHY = {"cl": "cleared", "rp": "rejudged", "ro": "reopened", "rq": "reanswered"}


def map_copies(a, st: State, m: dict[str, str], qids: list[str]) -> None:
    """Keep which copy replaces each run: in the state, where every comparison reads it (rejudged), and
    as a `run_copy` row for each one new here, which is all the record holds of a copy."""
    old = st.get("rejudged") or {}
    fresh = {src: new for src, new in m.items() if old.get(src) != new}
    st["rejudged"] = m
    if not fresh:
        return
    k = int(st.get("copy_n") or 0) + 1
    st["copy_n"] = k
    write(a.out, "run_copy", f"{st.wf}_cp{k}{resumed_tag(st)}", [{
        **base_row(st), "run_id": src, "copy_run_id": new, "qids": ",".join(qids), "at": now(),
        "why": COPY_WHY.get((re.search(r"-(cl|rp|ro|rq)\d+$", new) or ["", ""])[1], "rejudged")}
        for src, new in fresh.items()])


def restore_copies(a, st: State, rows: list[dict]) -> None:
    """Put back, on resume, which copy replaces each run (R repair, R candidate --reopen), from the run's
    `run_copy` rows. A record with none, written before they were stored, is read from the copies' own
    folders on this machine, by their names (COPY_OF), and says so."""
    m = {r["run_id"]: r["copy_run_id"] for r in rows if r.get("run_id") and r.get("copy_run_id")}
    if not m:
        runs = workdir(a) / "runs"
        here = sorted(d.name for d in runs.iterdir() if d.is_dir() and COPY_OF.match(d.name)
                      and (RUN_LABEL.match(d.name) or {"wf": ""})["wf"] == st.wf) if runs.is_dir() else []
        m = {re.sub(r"-(?:cl|rp|ro|rq)\d+$", "", lab): lab for lab in here}
        if m:
            print(f"# the record of workflow run {st.wf} holds no row of the runs judged again (it was written "
                  f"before they were stored): {len(m)} cop{'y' if len(m) == 1 else 'ies'} read from the run "
                  f"folders here instead. A copy made on another machine is not known.", file=sys.stderr)
    if m:
        st["rejudged"] = m


def rejudge_runs(a, st: State, labels: list[str], qids: list[str], suffix: str) -> dict[str, tuple[int, int, int]]:
    """Copy each run (its latest judged copy) to <label>-<suffix> and judge
    it again on `qids` alone, under the set's keys now. Each copy judged is
    mapped in st["rejudged"], so comparisons read it from then on. Returns
    {qid: (passed before, passed after, runs judged)}; a run that could not
    be judged again is left out and says so."""
    import shutil
    import flip_table
    m = dict(st.get("rejudged") or {})
    tally = {q: [0, 0, 0] for q in qids}
    missing = []
    for lab in dict.fromkeys(rejudged(st, labels)):
        src = run_dir(a, lab)
        if not (src / "run.json").is_file():
            missing.append(lab)
            continue
        new = f"{lab}-{suffix}"
        dst = run_dir(a, new)
        if not dst.exists():
            shutil.copytree(src, dst)
            rc, _ = call([*eval_run(a, new), "--rejudge", "--only",
                          ",".join(qids), "--skip-golden-check", "--no-coverage"], a.env_file)
            if rc != 0:
                shutil.rmtree(dst, ignore_errors=True)
                missing.append(lab)
                continue
        # Before: the run's stored verdicts. A judged copy (<run>-rp<k>) is never a stored
        # measurement, so it, and the copy judged now, are read from their folders.
        v0 = {r["qid"]: r for r in stored_answers(a.out, lab)} or flip_table.verdicts(src)
        v1 = flip_table.verdicts(dst)
        if not any((v1.get(q) or {}).get("verdict") is not None for q in qids):
            missing.append(lab)
            continue
        for q in qids:
            if (v1.get(q) or {}).get("verdict") is None:
                continue
            t = tally[q]
            t[0] += (v0.get(q) or {}).get("passed") is True
            t[1] += (v1.get(q) or {}).get("passed") is True
            t[2] += 1
        m[lab] = new
    map_copies(a, st, m, qids)
    st.save()
    if missing:
        print(f"# not judged again (not on this machine, or the judge failed): {', '.join(missing)}; those runs "
              f"set the question aside.", file=sys.stderr)
    return {q: tuple(t) for q, t in tally.items()}


def rejudge_base(a, st: State, qid: str, k: int, changed: str, reason: str) -> None:
    """After a golden or rubric repair, judge the base's answers to that question
    again under it: each base run is copied to <run>-rp<k> and judged on that
    question alone. The base side then reads those copies, and the repair's
    gain (how often the base passed it before and after) is stored apart
    from any edit's."""
    bck = st["checks"].get(str(st.get("baseline_check") or "")) or {}
    origin = st.get("origin") or {}
    labels = list(dict.fromkeys((st.get("base_labels") or (bck.get("a") or []) + (bck.get("b") or []))
                                + (origin.get("a") or []) + (origin.get("b") or [])))
    before, after, n = rejudge_runs(a, st, labels, [qid], f"rp{k}")[qid]
    st.setdefault("repairs", []).append({"qid": qid, "changed": changed, "reason": reason, "at": now(),
                                         "base_before": before, "base_after": after, "base_runs": n})
    st.save()
    print(f"# {qid}: the base's answers judged again under the new golden: passed {before} of {n} before the "
          f"repair, {after} of {n} after. That is the repair's gain, counted apart from any edit.", file=sys.stderr)


def base_labels_now(st: State) -> list[str]:
    """The base's runs a repair judges or answers again: the base side of the
    keep rule now, and the baseline check of every question."""
    bck = st["checks"].get(str(st.get("baseline_check") or "")) or {}
    origin = st.get("origin") or {}
    return list(dict.fromkeys((st.get("base_labels") or (bck.get("a") or []) + (bck.get("b") or []))
                              + (origin.get("a") or []) + (origin.get("b") or [])))


def reanswer_base(a, st: State, qid: str, k: int, reason: str) -> None:
    """After a question is reworded, its stored answers answered another
    question, so each base run answers it again: that one question alone,
    once per run (`<run>-rq<k>a`), spliced into a copy of the run
    (`<run>-rq<k>`) that comparisons read from then on. Every other answer
    is kept as it was. Nothing else is answered again. Each run answers it
    on the model it measured: after a kept edit, the baseline check of every
    question measured the model before it, which R serves for those runs
    and then serves the kept edits again. Each answer is checked like every
    measurement (answer_run): one the server moved under is set aside, that
    run sets the question aside, and R refuses once the others are done."""
    import shutil
    from ledger import read_jsonl
    m = dict(st.get("rejudged") or {})
    done = 0
    bck = st["checks"].get(str(st.get("baseline_check") or "")) or {}
    now_ = set(rejudged(st, st.get("base_labels") or (bck.get("a") or []) + (bck.get("b") or [])))
    labels = list(dict.fromkeys(rejudged(st, base_labels_now(st))))
    labels.sort(key=lambda lab: lab not in now_)  # the served model's runs first
    back = origin = None
    ready = False  # whether the index of the model served now was read (search_ready)
    moved: list[str] = []
    try:
        for lab in labels:
            src = run_dir(a, lab)
            if not (src / "run.json").is_file():
                continue
            if lab not in now_ and origin is None:
                got = serve_origin_model(a, st)
                origin, back = got is not False, got or None
                # A model R served is read again; `back` is held before the read, so a refused index
                # still serves the kept edits again below.
                ready = ready and not back
            if lab not in now_ and not origin:
                # Its answer would come from another model and be read as this run's.
                print(f"# {lab}: {qid} not answered again: the model it measured could not be served; that run "
                      f"sets the question aside", file=sys.stderr)
                continue
            if not ready:
                search_ready(a, st)
                ready = True
            tiny, new = f"{lab}-rq{k}a", f"{lab}-rq{k}"
            budget_refusal(a, st, answer_cost(a), f"answering the reworded {qid} again")
            t = run_dir(a, tiny)
            # A step's command when a step is open; a repair after the run ended has none to write.
            task, seq = (st.get("step") or {}).get("task"), st.next_seq()
            st.save()
            said = f"{qid} answered again after it was reworded, on the model {lab} measured"
            if task:
                write_step(a, st, seq, "started", task, command=True, run_id=tiny, label=said)
            try:
                rc = answer_run(a, st, with_cap(a, [*eval_run(a, tiny), "--only", qid, "--skip-golden-check",
                                                    "--no-coverage"], 1), t, seq, task, tiny, said,
                                "measure")
            except Refused as exc:
                moved.append(str(exc).split("\nFix:")[0].removeprefix("Refused: "))
                print(f"# {lab}: {qid} not answered again: the server moved while it ran; that run sets the "
                      f"question aside", file=sys.stderr)
                continue
            if task:
                write_step(a, st, seq, "ended", task, command=True, status="done" if rc == 0 else "stopped",
                           reason="" if rc == 0 else f"exit {rc}", run_id=tiny, label=said)
            if rc != 0 or not (t / "events.jsonl").is_file():
                print(f"# {lab}: {qid} not answered again (exit {rc}); that run sets the question aside", file=sys.stderr)
                continue
            dst = run_dir(a, new)
            if dst.exists():
                shutil.rmtree(dst)
            shutil.copytree(src, dst)
            kept = [e for e in read_jsonl(dst / "events.jsonl") if e.get("qid") != qid]
            fresh = [e for e in read_jsonl(t / "events.jsonl") if e.get("qid") == qid]
            (dst / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in kept + fresh))
            if (t / "artifacts" / qid).is_dir():
                shutil.rmtree(dst / "artifacts" / qid, ignore_errors=True)
                shutil.copytree(t / "artifacts" / qid, dst / "artifacts" / qid)
            m[lab] = new
            done += 1
    finally:
        # R repair refuses a reworded question while a candidate is open, so the model served before the
        # answers is the kept edits.
        if back:
            # Every measurement from here would measure the model before the kept edits: R owes them until
            # they are served again.
            serve_kept_edits(a, st, back)
    map_copies(a, st, m, [qid])
    st.setdefault("repairs", []).append({"qid": qid, "changed": "question", "reason": reason, "at": now(),
                                         "base_runs": done})
    st.save()
    print(f"# {qid}: reworded, so the base answered it again: {done} run(s), that question alone", file=sys.stderr)
    if moved:
        raise Refused(f"{qid}'s new wording is stored, but the server moved while it was answered again for "
                      f"{len(moved)} run(s), so those answers are set aside and those runs set the question "
                      f"aside. " + " ".join(moved),
                      "stop whatever saved the model's files or reloaded the server before the next "
                      "measurement; nothing needs running again for this repair")


def serve_origin_model(a, st: State) -> dict | bool | None:
    """Serve the model the baseline check of every question measured: the
    base of this run's first candidate, or, once a confirm check kept the
    search edits, those edits (origin_candidate). Returns the kept candidate whose
    edits to serve again afterwards; None when R cannot serve models itself
    here, and the runs are then answered on the model served now (said);
    False when R tried to serve it and could not, and the runs are not
    answered (their answers would come from another model). The caller
    waits for the index after holding what it returns."""
    first = min(st.cands().items(), key=lambda kv: int(kv[0]), default=(None, None))[1]
    kept = next((c for c in st.cands().values() if c["id"] == st.get("base_candidate")), None)
    under = origin_candidate(st)
    if under and kept and under["id"] == kept["id"]:
        return {}  # the baseline check of every question measured the kept edits served now
    if under and kept:
        # After a confirm check kept the search edits, the baseline check measured them.
        if not kept.get("cand_tree"):
            record_tree(a, st, kept)
            st.save()
        if not serve_model(a, st, under, "candidate"):
            print(f"# the kept edits the baseline check measured ({under['id']}) could not be served: its runs "
                  f"do not answer the reworded question", file=sys.stderr)
            return put_kept_back(a, st, kept)
        return kept
    if not first or not kept or not first.get("base_tree"):
        print("# the baseline check measured the model before the kept edits, and R cannot serve it here: "
              "its runs answer the reworded question on the model served now", file=sys.stderr)
        return None
    if not kept.get("cand_tree"):
        record_tree(a, st, kept)  # the model served now: the kept edits
        st.save()
    if not serve_model(a, st, {"id": first["id"], "base_tree": first["base_tree"]}, "baseline"):
        print("# the model before the kept edits could not be served: the baseline check's runs do not answer "
              "the reworded question", file=sys.stderr)
        return put_kept_back(a, st, kept)
    return kept


def put_kept_back(a, st: State, kept: dict) -> bool:
    """After a model before the kept edits could not be served, R may have written its files already: the
    kept edits are served again now, or, when they cannot be, R owes them (serve_kept_edits). Returns False:
    the model asked for was not served."""
    serve_kept_edits(a, st, kept)
    return False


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


def miss_code(why: str | None) -> str | None:
    """The code a simulator's reason starts with ("JOIN_NOT_STORED: ..."), or None."""
    m = re.match(r"([A-Z][A-Z_]+):", str(why or ""))
    return m[1] if m else None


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
    st["simulation_id"] = a.simulation.name
    # The base replay these options were chosen beside (latency_steps).
    st["options_at"] = int(st.get("replay_n") or 0)
    # The replay the options were simulated against: --run, else the one the
    # simulation names (its options.json `from`), else the baseline replay.
    try:
        named = json.loads((a.simulation / "options.json").read_text()).get("from")
    except (OSError, ValueError, AttributeError):
        named = None
    replay = (a.run or (pathlib.Path(str(named).rstrip("/")).name if named else None)
              or st.get("baseline_replay") or "")
    keep = [c for c, _, _ in SCHEMA["option"][1]]
    simulated_at = now()
    write(a.out, "option", f"{st.wf}_o{st['option_n']}{resumed_tag(st)}", [{
        **{k: r.get(k) for k in keep}, "infeasible_because": r.get("why_not"), **base_row(st), "run_id": replay,
        "simulation_id": a.simulation.name, "simulated_at": simulated_at} for r in rows])
    # Each option's forecast for each workload row, when the simulation wrote
    # it: what the app's page of one replayed row reads.
    preds = a.simulation / "predictions.csv"
    if preds.is_file():
        with preds.open() as f:
            write(a.out, "option_query", f"{st.wf}_oq{st['option_n']}{resumed_tag(st)}", [{
                **base_row(st), "run_id": replay,
                "simulation_id": a.simulation.name, "option": p.get("option"), "query_id": p.get("qid"),
                "source_name": p.get("source"), "times_run": p.get("count") or None,
                "before_ms": p.get("before_ms") or None, "predicted_ms": p.get("predicted_ms") or None,
                "covered": {"yes": True, "no": False}.get(p.get("covered")),
                "stored_table": p.get("table") or None, "missed_because": p.get("why_not") or None,
                "missed_code": miss_code(p.get("why_not")),
                "bytes": p.get("bytes") if p.get("bytes") not in (None, "") else None}
                for p in csv.DictReader(f) if p.get("option") and p.get("qid")])
    # Each option's result per domain (domains.py), when the simulation
    # wrote it: what the app's domain page reads.
    doms = a.simulation / "domains.csv"
    if doms.is_file():
        yes = {"yes": True, "no": False}
        num = lambda v: v if v not in (None, "") else None  # noqa: E731
        with doms.open() as f:
            write(a.out, "domain_result", f"{st.wf}_dr{st['option_n']}{resumed_tag(st)}", [{
                **base_row(st), "run_id": replay, "simulation_id": a.simulation.name,
                "recorded_from": "forecast", "simulated_at": simulated_at,
                **{c: num(d.get(c)) for c in ("option", "domain", "serving", "freshness_hours", "tail_ms",
                                              "staleness_hours", "refreshes_per_day", "p95_ms", "p95_basis",
                                              "queries", "runs_per_day", "slowest_tile", "slowest_tile_ms",
                                              "slowest_report", "report_load_ms", "report_tiles",
                                              "report_load_basis", "option_usd_per_day", "price_basis")},
                "target_missed_because": num(d.get("why_not")),
                **{c: yes.get(d.get(c)) for c in ("meets", "closest", "chosen")}}
                for d in csv.DictReader(f) if d.get("option") and d.get("domain")])
    write(a.out, "source_size", f"{st.wf}_ss{st['option_n']}{resumed_tag(st)}", simulation_sizes(a, st))
    write_workflow_row(a, st, {"price_card_at": now(), **costmodel.price_card(priced_with(a))})
    st.save()
    names = [r.get("option") or "?" for r in rows]
    print(f"# recorded {len(rows)} option{'s' if len(rows) != 1 else ''} from {a.simulation.name} "
          f"({', '.join(names)}), against replay {replay or '(none)'}.", file=sys.stderr)
    return 0


# ---------------------------------------------------------------- the stored record
# Where the stored tables are is said once, in the history package template's
# two record files: record.local.malloy reads each table as a Parquet file in
# the package's rows/ folder, record.hosted.malloy as a keyed table in the
# hosted record database. The history package is laid down with one of them as
# its record.malloy (history_model.place_record). The writer reads them too:
# the local file names each table's file, the hosted file the database and the
# keyed table a load goes into. So a name changes in one file.
RECORD_FILES = {form: HERE.parent / "templates" / "history-package" / f"record.{form}.malloy"
                for form in ("local", "hosted")}
# The record file a set's [storage] kind is read with: R writes a local store
# itself; every other kind loads into the hosted database.
RECORD_OF_KIND = {"local": "local", "command": "hosted", "manual": "hosted"}
RECORD_LINE = re.compile(r"^source: (\w+) is (\w+)\.table\('([^']+)'\)", re.M)


def record_tables(form: str) -> dict[str, tuple[str, str, str]]:
    """{table: (its source's name, the connection, the table's name or path)}
    as the record file of `form` (local or hosted) declares them."""
    out = {}
    for name, conn, ref in RECORD_LINE.findall(RECORD_FILES[form].read_text()):
        table = pathlib.PurePosixPath(ref).stem if ref.endswith(".parquet") else ref.rsplit(".", 1)[-1]
        out[table] = (name, conn, ref)
    return out


def hosted_database() -> str:
    """The hosted record database: the connection record.hosted.malloy reads."""
    return {conn for _, conn, _ in record_tables("hosted").values()}.pop()


# A batch merges into its stored table by LOAD_KEYS: the row's key, and its
# revision where the table has one, so a revisioned table keeps every
# revision. A later row of the same key replaces the earlier one. The local
# writer and the hosted keyed load apply the same rule.
LOAD_KEYS = {t: ("key", "revision") if "revision" in {c for c, _, _ in cols} else ("key",)
             for t, (_, cols) in SCHEMA.items()}


def keyed_table(csv_name: str) -> tuple[str, str] | None:
    """(the hosted keyed table, its key columns) a batch file loads into."""
    stem = pathlib.Path(csv_name).stem
    if not stem.startswith(PREFIX) or "__" not in stem:
        return None
    t = stem[len(PREFIX):].split("__", 1)[0]
    return (record_tables("hosted")[t][2], ",".join(LOAD_KEYS[t])) if t in SCHEMA else None


def duckdb(sql: str) -> None:
    """Run DuckDB SQL: the `duckdb` command where there is one (a laptop),
    else `uv run --with duckdb` (a hosted machine has uv and no DuckDB).
    Parquet needs DuckDB to write and to read, so with neither it refuses."""
    import shutil
    if shutil.which("duckdb"):
        argv = ["duckdb", "-batch", "-bail"]
    elif shutil.which("uv"):
        argv = ["uv", "run", "-q", "--with", "duckdb", "python3", "-c",
                "import duckdb, sys; duckdb.connect().execute(sys.stdin.read())"]
    else:
        raise Refused("the stored record is Parquet, and neither the `duckdb` command nor `uv` is on PATH, so "
                      "it cannot be written or read.",
                      "install the DuckDB CLI (https://duckdb.org/docs/installation), or uv, which runs DuckDB "
                      "from Python")
    r = subprocess.run(argv, input=sql, capture_output=True, text=True)
    if r.returncode != 0:
        raise OSError(f"DuckDB failed: {(r.stderr or r.stdout).strip()[-600:]}")


def sql_text(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def typed_columns(table: str, raw: bool, lacks: frozenset[str] | set[str] = frozenset()) -> str:
    """The table's columns in their SCHEMA types: cast from a CSV batch's
    text (`raw`), or as stored. A timestamp's offset is applied: it is stored
    as UTC. A column the stored file `lacks` (it was written before the
    column existed) is read as null."""
    out = ['"key"::varchar as "key"']
    for c, t, _ in SCHEMA[table][1]:
        if c in lacks:
            out.append(f'null::{t} as "{c}"')
        elif not raw or t == "varchar":
            out.append(f'"{c}"::{t} as "{c}"')
        elif t == "timestamp":
            out.append(f'"{c}"::timestamptz::timestamp as "{c}"')
        else:
            out.append(f'"{c}"::{t} as "{c}"')
    return ", ".join(out)


def merge_sql(table: str, inputs: list[pathlib.Path], old: pathlib.Path | None, dst: pathlib.Path,
              lacks: frozenset[str] | set[str] = frozenset()) -> str:
    """One statement: `old` (a stored Parquet file, or None) and each CSV
    batch in `inputs` after it, typed, merged by LOAD_KEYS (the last read
    wins), written as Parquet to `dst`. `lacks`: the table's columns `old`
    does not have, which its rows get empty."""
    parts = []
    if old is not None and old.is_file():
        parts.append(f"select {typed_columns(table, False, lacks)}, 0 as __o, row_number() over () as __n "
                     f"from read_parquet({sql_text(old)})")
    for i, f in enumerate(inputs, 1):
        parts.append(f"select {typed_columns(table, True)}, {i} as __o, row_number() over () as __n "
                     f"from read_csv({sql_text(f)}, all_varchar = true, header = true)")
    if not parts:
        nulls = ", ".join(f'null as "{c}"' for c in table_columns(table))
        parts.append(f"select {typed_columns(table, False)}, 0 as __o, 0 as __n from (select {nulls}) where false")
    keys = ", ".join(f'"{k}"' for k in LOAD_KEYS[table])
    union = "\n  union all by name\n  ".join(parts)
    return (f"copy (select * exclude (__o, __n) from (\n  {union}\n) qualify row_number() over "
            f"(partition by {keys} order by __o desc, __n desc) = 1 order by __o, __n)\n"
            f"to {sql_text(dst)} (format parquet);\n")


def write_parquet(jobs: list[tuple[str, list[pathlib.Path], pathlib.Path | None, pathlib.Path]]) -> None:
    """Each job (table, CSV batches, the stored file they merge into or None,
    where the result goes) in one DuckDB run. Each result is written beside
    its place and renamed over it, so a reader never sees half a file, and a
    DuckDB run that fails leaves every stored file as it was."""
    if not jobs:
        return
    tmps = [dst.with_name(f".{dst.name}.{os.getpid()}.tmp") for _, _, _, dst in jobs]
    lacks = missing_columns([(t, old) for t, _, old, _ in jobs if old is not None and old.is_file()])
    for t, cols in lacks.items():
        print(f"# the stored table {t} was written before these columns existed: {', '.join(cols)}. They are "
              f"added, empty on the rows it held.", file=sys.stderr)
    try:
        duckdb("set TimeZone = 'UTC';\n" + "".join(merge_sql(t, ins, old, tmp, set(lacks.get(t) or ()))
                                                   for (t, ins, old, _), tmp in zip(jobs, tmps)))
        for (_, _, _, dst), tmp in zip(jobs, tmps):
            os.replace(tmp, dst)
    finally:
        for tmp in tmps:
            tmp.unlink(missing_ok=True)


def missing_columns(stored: list[tuple[str, pathlib.Path]]) -> dict[str, list[str]]:
    """{table: the columns record.SCHEMA names that its stored Parquet file does not have}, for the files
    that lack one: a store written before a column was added. One DuckDB run reads every file's own
    schema; the merge then adds the columns (merge_sql), so a push into an older store still lands."""
    if not stored:
        return {}
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        out = pathlib.Path(d) / "columns.json"
        files = ", ".join(sql_text(f) for _, f in stored)
        duckdb(f"copy (select file_name, name from parquet_schema([{files}])) to {sql_text(out)} (format json);\n")
        have: dict[str, set[str]] = {}
        for line in out.read_text().splitlines() if out.is_file() else []:
            if line.strip():
                r = json.loads(line)
                have.setdefault(str(r.get("file_name")), set()).add(str(r.get("name")))
    lacks = {}
    for table, f in stored:
        got = have.get(str(f))
        cols = [c for c in table_columns(table) if c != "key" and got is not None and c not in got]
        if cols:
            lacks[table] = cols
    return lacks


# Rows read back from a Parquet file, by (path, its change time and size): R
# reads the same stored table many times in one verb.
_PARQUET_ROWS: dict[tuple, list[dict]] = {}


def parquet_rows(path: pathlib.Path) -> list[dict]:
    """A stored Parquet file's rows as record.py's CSVs hold them: every value
    text, null as "", a boolean as true or false, a timestamp in ISO form, UTC."""
    st = path.stat()
    got = _PARQUET_ROWS.get((str(path), st.st_mtime_ns, st.st_size))
    if got is not None:
        return [dict(r) for r in got]
    import tempfile
    table = path.stem
    types = {c: t for c, t, _ in SCHEMA[table][1]} if table in SCHEMA else {}
    with tempfile.TemporaryDirectory() as d:
        out = pathlib.Path(d) / "rows.json"
        duckdb(f"set TimeZone = 'UTC';\ncopy (select * from read_parquet({sql_text(path)})) "
               f"to {sql_text(out)} (format json);\n")
        raw = [json.loads(l) for l in out.read_text().splitlines() if l.strip()] if out.is_file() else []
    rows = []
    for r in raw:
        row = {}
        for k, v in r.items():
            if v is None:
                row[k] = ""
            elif isinstance(v, bool):
                row[k] = "true" if v else "false"
            elif types.get(k) == "timestamp":
                row[k] = datetime.datetime.fromisoformat(str(v)).replace(tzinfo=datetime.timezone.utc).isoformat()
            else:
                row[k] = str(v)
        rows.append(row)
    _PARQUET_ROWS[(str(path), st.st_mtime_ns, st.st_size)] = rows
    return [dict(r) for r in rows]


def to_parquet(src: pathlib.Path) -> pathlib.Path:
    """A CSV batch as typed Parquet beside it, which a keyed load takes."""
    t = table_of(src)
    if t is None:
        raise OSError(f"{src.name} is not a batch of a table record.py declares")
    dst = src.with_suffix(".parquet")
    write_parquet([(t, [src], None, dst)])
    return dst


def flush_batch(st: State, n: int, table: str) -> str:
    """A flushed table's batch name: `<wf>_l<n>`."""
    wf = st.get("workflow") or "rows"
    return f"{wf}_l{n:03d}" + resumed_tag(st)


PRINTED = "load/printed.jsonl"  # every load line R flush printed
LOADED = "load/loaded.txt"      # the tables a load confirmed (R flush --loaded)


def batches_by_table(files: list[pathlib.Path]) -> dict[str, list[pathlib.Path]]:
    """Batch CSVs by their table, each table's in the order given."""
    out: dict[str, list[pathlib.Path]] = {}
    for f in files:
        t = table_of(f)
        if t is None:
            raise OSError(f"{f.name} is not a batch of a table record.py declares")
        out.setdefault(t, []).append(f)
    return out


def merged_rows(table: str, files: list[pathlib.Path]) -> int:
    """How many rows `files` hold once merged by LOAD_KEYS: one per key."""
    keys = set()
    for f in files:
        with f.open(newline="") as fh:
            keys |= {tuple(r.get(c) for c in LOAD_KEYS[table]) for r in csv.DictReader(fh)}
    return len(keys)


def cmd_flush(a) -> int:
    """Load or print what was written since the last flush, once a turn, when
    loads wait for it (batching). With local storage the batches merge into
    the store. Otherwise each table's batches merge into one typed Parquet
    file, <out>/load/opt_<table>__<wf>_l<n>.parquet, one row per key (the last
    written wins): a command loader loads it, and with none (or `manual`) a
    line names it for the host to load.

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
    written = (a.out / WRITTEN).read_text().splitlines() if (a.out / WRITTEN).is_file() else []
    done = set((a.out / FLUSHED).read_text().splitlines()) if (a.out / FLUSHED).is_file() else set()
    pending = list(dict.fromkeys(f for f in written if f and f not in done and (a.out / f).is_file()))
    if auto and auto["kind"] == "local":
        if not pending:
            print("# nothing written since the last flush", file=sys.stderr)
            return 0
        try:
            tables = local_load(auto["dir"], [a.out / f for f in pending], a.out)
        except OSError as exc:
            # Nothing is marked flushed: the next flush stores it all again.
            print(f"# the batches could not be stored: {exc}", file=sys.stderr)
            return 1
        with (a.out / FLUSHED).open("a") as fh:
            fh.write("".join(f + "\n" for f in pending))
        print(f"# flush: {len(pending)} batch(es) merged into {len(tables)} stored table(s) in {auto['dir']}",
              file=sys.stderr)
        return 0
    earlier = [json.loads(l) for l in printed_path.read_text().splitlines()] if printed_path.is_file() else []
    retry = [l for l in {e["table"]: e for e in earlier}.values() if l["table"] not in loaded]
    if auto:
        for line in list(retry):
            if command_load(auto, line["keyed_table"], pathlib.Path(line["dir"]) / line["filename"]):
                loaded.add(line["table"])
                loaded_path.parent.mkdir(parents=True, exist_ok=True)
                with loaded_path.open("a") as fh:
                    fh.write(line["table"] + "\n")
        retry = [l for l in retry if l["table"] not in loaded]
    for line in retry:
        print(json.dumps(line), flush=True)
    if retry:
        print(f"# {len(retry)} table(s) printed before and not confirmed loaded: load them again, then "
              f"R flush --loaded <table> ...", file=sys.stderr)
    if not pending:
        print("# nothing written since the last flush", file=sys.stderr)
        # A loader R runs itself failed again on a table: not done.
        return 1 if auto and retry else 0
    n = int(st.get("flush_n", 0)) + 1
    load = a.out / "load"
    load.mkdir(parents=True, exist_ok=True)
    groups = batches_by_table([a.out / f for f in pending])
    jobs = [(t, files, None, load / f"{table_name(t, flush_batch(st, n, t), stored=True)}.parquet") for t, files in groups.items()]
    write_parquet(jobs)
    lines = [load_line(dst, t, merged_rows(t, files)) for t, files, _, dst in jobs]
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
            if command_load(auto, d["keyed_table"], pathlib.Path(d["dir"]) / d["filename"]):
                ok.append(d["table"])
        if ok:
            with loaded_path.open("a") as fh:
                fh.write("".join(t + "\n" for t in ok))
        print(f"# flush {n}: {len(pending)} batch(es) in {len(lines)} table(s); {len(ok)} loaded", file=sys.stderr)
        return 0 if len(ok) == len(lines) and not retry else 1
    for line in lines:
        print(line, flush=True)
    print(f"# flush {n}: {len(pending)} batch(es) in {len(lines)} table(s) to load", file=sys.stderr)
    return 0


def cmd_parquet(a) -> int:
    """Each CSV batch as typed Parquet beside it, for a keyed load: one JSON
    line per file, with the keyed table, its key and the digests a load asks for."""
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
#   local    files, no host needed: one typed Parquet file per table,
#            <dir>/<table>.parquet, holding one row per key (LOAD_KEYS); a
#            push merges each batch into it and replaces the file whole,
#            holding the store's lock so two writers both land (store_lock). <dir>
#            is [storage] dir, else <[truth] package_dir>/rows: the history
#            package's rows/ folder, which record.local.malloy reads.
#   command  the host's keyed loader, run by the shell: `append`, with these
#            placeholders, each shell-quoted:
#              {database} the hosted record database (record.hosted.malloy's)
#              {table}    the keyed table, <schema>.<table>
#              {key}      its key columns, comma-separated
#              {parquet}  the table's rows to load, as one typed Parquet file
#            For example, with a host CLI that loads keyed Parquet:
#              append = "<host-cli> load {database} {table} {parquet} --key {key}"
#            Exit 0 means loaded. A push loads each table's new batches as one
#            file, merged by key first.
#   manual   R prints each file to load; your host loads it with its own
#            tool, and `R flush --loaded <table> ...` confirms it.
#
# `rebuild` (any kind but manual, optional): a command R push runs after it
# loaded anything, to rebuild the history model's stored tables when a model
# file marks a source #(materialize), for example
#   rebuild = "malloy-pub materialize --environment <env> --package optimization --force-refresh --wait"
# No placeholders. A built table is as old as its last build, so a model
# that stores tables needs it.
#
# With no [storage], R push and R flush refuse: the conductor asks the person
# which they want and writes it into eval.toml (workflows/concepts.md).

STORAGE_KINDS = ("local", "command", "manual")
# Keys an older [storage] had: a load per batch (`create`, `exists`) and a
# database named per set. The database is record.hosted.malloy's now.
STORAGE_GONE = ("create", "exists", "database")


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
                      "[storage] kind = \"local\" (files in the history package, no host needed), or "
                      "kind = \"command\" with the append command their host gives them")
    kind = st.get("kind")
    if kind not in STORAGE_KINDS:
        raise Refused(f"[storage] kind is {kind!r}.", "kind = \"local\", \"command\" or \"manual\"")
    gone = [k for k in STORAGE_GONE if k in st]
    if gone:
        raise Refused(f"[storage] names {', '.join(gone)}, which R no longer reads: every batch merges into its "
                      f"keyed table, in the database record.hosted.malloy names ({hosted_database()}).",
                      f"remove {', '.join(gone)} from [storage] in {cfg.file_hint}")
    if kind == "local":
        d = cfg.get("storage", "dir")
        if not d:
            pkg = cfg.get("truth", "package_dir")
            if not pkg:
                raise Refused("[storage] kind = \"local\" names no dir, and [truth] has no package_dir.",
                              "set [storage] dir, or [truth] package_dir (the history package)")
            d = pathlib.Path(pkg) / "rows"
        st["dir"] = pathlib.Path(d)
    if kind == "command":
        if not st.get("append"):
            raise Refused("[storage] kind = \"command\" names no append.",
                          "append = \"<your host's keyed loader> {database} {table} {parquet} --key {key}\"")
        st["database"] = hosted_database()
    return st


def store_file(store: pathlib.Path, table: str) -> pathlib.Path:
    """A table's file in a local store: the name record.local.malloy reads."""
    return store / pathlib.PurePosixPath(record_tables("local")[table][2]).name


def local_load(store: pathlib.Path, files: list[pathlib.Path], out: pathlib.Path | None = None) -> list[str]:
    """Merge CSV batches into the local store, in one DuckDB run: each
    table's batches, in the order given, into <store>/<table>.parquet by key
    (a later row replaces an earlier one), typed from SCHEMA. A table with no
    file yet gets an empty one, so every source of the model reads a file.
    Returns the tables changed. The store's lock is held from the read to the
    last replace (store_lock), so two writers at once both land.

    `out` is the folder the batches came from. Its facts were worked out from
    its own rows (write_facts). When the store holds a workflow run of its
    targets that `out` does not (two runs written to two folders, pushed to one
    store), the facts that span runs were worked out from part of the record:
    they are worked out again over the whole store, under the same lock."""
    store.mkdir(parents=True, exist_ok=True)
    groups = batches_by_table(files)
    with store_lock(store):
        jobs = [(t, groups.get(t, []), store_file(store, t), store_file(store, t))
                for t in SCHEMA if t in groups or not store_file(store, t).is_file()]
        write_parquet(jobs)
        if out is not None and groups and runs_elsewhere(store, out):
            refill_store(store)
    return [t for t in SCHEMA if t in groups]


def runs_elsewhere(store: pathlib.Path, out: pathlib.Path) -> bool:
    """Whether the local store holds a workflow run of `out`'s targets that `out` does not hold."""
    mine = read_rows(out, "workflow")
    targets = {r.get("target") for r in mine}
    return bool({r["workflow_run_id"] for r in read_rows(store, "workflow") if r.get("target") in targets}
                - {r["workflow_run_id"] for r in mine})


def refill_store(store: pathlib.Path) -> None:
    """Every fact of the local store worked out again over its whole record (fill_facts), and merged back by key.
    The caller holds the store's lock."""
    import tempfile
    with tempfile.TemporaryDirectory() as t:
        filled = pathlib.Path(t) / "filled"
        with contextlib.redirect_stdout(io.StringIO()):
            fill_facts(store, to=filled)
        groups = batches_by_table(sorted(filled.glob(f"{PREFIX}*__*.csv"), key=name_order))
        write_parquet([(t_, fs, store_file(store, t_), store_file(store, t_)) for t_, fs in groups.items()])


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


def command_load(st: dict, keyed: str, parquet: pathlib.Path) -> bool:
    """Load one typed Parquet file into its keyed table with the host's
    `append`. True when it loaded."""
    t = keyed.rsplit(".", 1)[-1]
    rc, out = run_loader(st["append"], database=str(st["database"]), table=keyed, key=",".join(LOAD_KEYS[t]),
                         parquet=str(parquet))
    if rc != 0:
        print(f"{parquet.name}: load into {keyed} failed\n{out[-600:]}", file=sys.stderr)
    return rc == 0


def cmd_push(a) -> int:
    """Load every CSV batch in --out not loaded before, with the set's
    [storage] loader, and mark it loaded: into the local store, or each
    table's new batches merged into one Parquet file and loaded with the
    host's `append`."""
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
    new = [f for f in sorted(a.out.glob(f"{PREFIX}*.csv"), key=name_order) if f.name not in seen]
    groups = batches_by_table(new)
    done_now: list[tuple[pathlib.Path, str]] = []
    failed = 0
    try:
        if st["kind"] == "local":
            local_load(st["dir"], new, a.out)
            done_now = [(f, str(store_file(st["dir"], table_of(f)))) for f in new]
        else:
            load = a.out / "load"
            load.mkdir(parents=True, exist_ok=True)
            stamp = utcnow().strftime("%Y%m%d%H%M%S")
            jobs = [(t, files, None, load / f"{PREFIX}{t}__push_{stamp}.parquet") for t, files in groups.items()]
            write_parquet(jobs)
            hosted = record_tables("hosted")
            for t, files, _, pq in jobs:
                if command_load(st, hosted[t][2], pq):
                    done_now += [(f, hosted[t][2]) for f in files]
                else:
                    failed += len(files)
    except OSError as exc:
        # Nothing of this push is marked loaded: the next push stores it all again.
        print(f"# the batches could not be stored: {exc}", file=sys.stderr)
        failed = len(new)
    with done.open("a") as m:
        for f, name in done_now:
            print(f"{f.stem}: loaded into {name}")
            m.write(f"{f.name}\t{name}\t{digests(f)[0]}\n")
    if st.get("rebuild") and done_now and not failed:
        rc, out = run_loader(st["rebuild"])
        if rc != 0:
            print(out.strip()[-2000:], file=sys.stderr)
            print(f"# the rows are loaded, but [storage] rebuild failed (exit {rc}): the history app reads its "
                  f"stored tables as of their last build until a rebuild succeeds", file=sys.stderr)
            failed += 1
        else:
            print("# rebuilt the history model's stored tables", file=sys.stderr)
    where = st["dir"] if st["kind"] == "local" else f"the hosted database {st['database']}"
    print(f"# {len(done_now)} batch(es) in {len(groups)} table(s) stored in {where}", file=sys.stderr)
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
                        help="a transcript the golden audit searches for the conductor's own (repeatable); "
                             "default: $R_TRANSCRIPT, else this Claude Code session's and its sub-agents'")
    P = lambda name, h: sub.add_parser(name, parents=[common], help=h)  # noqa: E731

    b = P("begin", "open a workflow run, a step in it, or resume one")
    b.add_argument("--task", choices=tuple(TASK_KIND))
    b.add_argument("--target")
    b.add_argument("--origin", choices=("local", "hosted"), default="local",
                   help="hosted: loads wait for R flush, once a turn (also with --resume)")
    b.add_argument("--base-version", default="")
    b.add_argument("--request", default="")
    b.add_argument("--budget-usd", type=float, default=None,
                   help="what the whole workflow run may spend: a step that would pass it is refused")
    b.add_argument("--objective", choices=tuple(loop_rules.RUN_OBJECTIVES), default=None,
                   help=f"what a quality run works for, set once for the whole run (default "
                        f"{loop_rules.DEFAULT_OBJECTIVE}): first_search goes on after every answer is right, while "
                        f"the search phase is open")
    b.add_argument("--conductor", choices=("optimize",), default=None,
                   help="set by eval.py optimize: the golden audit then reads its conductor calls' transcripts")
    b.add_argument("--agents-version", default="")
    b.add_argument("--caveat", default="",
                   help="a caveat shown wherever the run or its candidates appear, such as that the flaw it "
                        "fixes was planted for a demo")
    b.add_argument("--new", action="store_true", help="always a new workflow run")
    b.add_argument("--skip-set-audit", default="", metavar="WHY",
                   help="run a quality run although the set audit found gaps; the reason is stored")
    b.add_argument("--stale-set", default="", metavar="WHY",
                   help="run a quality run on a set behind the newest stored goldens; the reason is printed")
    b.add_argument("--mark", action="store_true",
                   help="print a new golden-audit mark for the open run, in the agent conducting it now")
    b.add_argument("--take-over", action="store_true",
                   help="quality: a fresh agent session goes on with a run that stopped before its first "
                        "candidate, keeping its paid checks. Refused unless the model served and the set's "
                        "goldens are what those checks measured")
    b.set_defaults(database=None)
    b.add_argument("--resume", metavar="WORKFLOW")
    b.add_argument("--print-queries", action="store_true",
                   help="with --resume: print the queries that fetch the run's rows from the history package")
    b.add_argument("--rows", type=pathlib.Path, default=None,
                   help="with --resume: a folder of the run's stored rows (the out folder, a local store's "
                        "rows folder, or <table>.jsonl files from --print-queries)")

    m = P("measure", "one quality run or one latency replay")
    m.add_argument("--select", choices=("all", "focus"), default=None,
                   help="quality: the questions this check answers. all (the default) is every question; focus "
                        "is the open candidate's targets plus a guard of questions that passed both baseline runs, and falls back "
                        "to all, with its reason stored, when it would be too thin. Run b answers run a's "
                        "questions; naming another selection for it is refused")
    m.add_argument("--slice", default=None, help="quality: one slice of the set (half-a, half-b)")
    m.add_argument("--quick", action="store_true", help="quality: one run, recorded as unverified")
    m.add_argument("--minutes", type=float, default=7,
                   help="quality: how long the golden agent may take, of this turn, to write the first routes of "
                        "goldens that have none, before a baseline check is answered")
    m.add_argument("--probe", action="store_true",
                   help="quality, with --search and no open candidate: make the base's searches again first, on "
                        "the server as it searches now (the search probe: one agent call a question with "
                        "get_context only, a paid step behind the budget), and send those in place of the "
                        "stored tries. For a server whose search mode changed since the answer runs")
    m.add_argument("--search", action="store_true",
                   help="quality: the search check. With no open candidate, of the base, with the searches "
                        "its check's runs sent; with one, of the served edit, decided by the search rule. A "
                        "candidate dropped here gets no answer run. On an open answer candidate it is the "
                        "check R measure runs before the answers, by hand: no answer run is paid for the searches, and when "
                        "the edit changed the model's fields the golden agent first writes the aimed "
                        "questions' routes again (about $0.25, once for the edit)")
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
    m.add_argument("--rewritten", default=None, metavar="QIDS",
                   help="latency, with --confirm and the candidate's rewritten --workload: the "
                        "queries whose callers the candidate rewrote to run a stored named query or "
                        "view by name, comma-separated. Each must return the baseline's rows")
    m.add_argument("--index-as-is", default="", dest="index_as_is",
                   help="the reason to measure on a search index whose build skipped a step for want of a model, "
                        "on a server that has one: the server is set to skip that step. Stored with the "
                        "measurement's index state. A build that failed, was capped or left fields without a "
                        "question is refused whatever is given")
    m.add_argument("--why", default="",
                   help="quality: the reason to start the answer check of the kept edits while search "
                        "findings are open, which ends the search phase; stored on the row of the candidate "
                        "it confirms. latency: the reason to replay as a base a model other than the one the "
                        "run keeps")
    m.add_argument("extra", nargs=argparse.REMAINDER, help="-- then flags passed to eval.py")

    c = P("check", "quality: classify flips and test validity of run a and run b")
    c.add_argument("--skip-triage", action="store_true", help="when triage cannot run: unverified")
    c.add_argument("--abandon", action="store_true",
                   help="drop the open check (stored as INVALID, abandoned); the next R measure starts anew")
    c.add_argument("--recover", action="store_true",
                   help="answer each voided answer (failed, out of turns, contaminated) of the check's runs once "
                        "more, then check again: the open check, or the last one when it is INVALID only for "
                        "voided answers (then taken again as the next check)")

    cd = P("candidate", "open the next candidate")
    cd.add_argument("--targets", default="", help="the qids it targets, comma-separated; latency: the queries it "
                    "is meant to make faster (default: the ones its option is forecast to answer from a table)")
    cd.add_argument("--option", default="", help="latency: the simulated option it writes")
    cd.add_argument("--title", default="")
    cd.add_argument("--reopen", default="", metavar="CANDIDATE",
                    help="quality: open a dropped or undecided candidate again, when the keep rule or a "
                         "key it was decided on changed since; needs --why. R decide then reuses its runs")
    cd.add_argument("--what", default="")
    cd.add_argument("--edit-kind", default="", metavar="KIND",
                    help="quality: the kind of edit, one of " + ", ".join(
                        k["name"] for k in propose_rules.KINDS_OF_EDIT.values()) + " (reference/framework.md)")
    cd.add_argument("--attested-by", action="append", default=[], metavar="SOURCE",
                    help="a define edit: who or what says the business means it: a convention id of the set, "
                         "or the person or document. Give it once for each source; R candidate says back "
                         "which matched a convention and which it took as a person or a document")
    cd.add_argument("--base-tree", default=None, help=argparse.SUPPRESS)
    cd.add_argument("--max-tries", type=int, default=MAX_TRIES,
                    help=f"past {MAX_TRIES} needs --why")
    cd.add_argument("--target-ok", default="", metavar="QIDS",
                    help="quality: keep these flagged targets (a doubted golden, mixed verdicts); needs --why")
    cd.add_argument("--why", default="",
                    help="the reason to go past a gate R candidate would otherwise refuse (no judge check, "
                         "too many mixed verdicts, more than 3 candidates, a flagged target); stored on the "
                         "candidate row")
    cd.add_argument("--skip-search", default="", metavar="WHY",
                    help="quality: why the search check cannot test this edit (a search the agent never "
                         "asked, an answer built wrong with every field found); it goes to its answer check")
    cd.add_argument("--baseline-replay", default=None, metavar="LABEL,LABEL",
                    help="latency: two or more replays of the unchanged model, oldest first, to stand in for "
                         "this run's when the workload is too costly to replay again (each query's moves between "
                         "them count in its noise, and the last is the base). Each must be of the model the "
                         "server serves now, so name them before the edit is in the watched package")

    vd = P("void", "a step or a measurement that must not count, with why")
    vd.add_argument("--step", type=int, default=None, metavar="N", help="the step's number (its seq)")
    vd.add_argument("--run", default=None, metavar="RUN_ID", help="a measurement's run id")
    vd.add_argument("--why", default="", help="one line: what was wrong with it")

    d = P("decide", "quality: keep or reject the open candidate, by eval.py accept")
    d.add_argument("--no-auto", action="store_true",
                   help="only say which reruns and repairs are needed; never run them")
    d.add_argument("--targets", default="", help="only when state was rebuilt and lost them")
    d.add_argument("--why", default="",
                   help="one line: why to go past a gate Propose's checks raise on the finished edit (a "
                        "working question's answer in it, or a repeat of a dropped edit); kept in its notes")
    d.add_argument("--explain", default="",
                   help="one written explanation of the trade, needed to keep an edit when the keep rule "
                        "asks for judgement (a lot of movement, a lost stable pass or critical question, or "
                        "a flip of an earlier kept edit): what changed in behaviour, and why the gains "
                        "outweigh the losses")

    pr = P("predict", "latency: the open candidate's predicted effect")
    pr.add_argument("--metric", required=True, choices=METRICS)
    pr.add_argument("--before", required=True, type=float)
    pr.add_argument("--after", required=True, type=float)
    pr.add_argument("--basis", required=True, choices=BASES)
    pr.add_argument("--dry-run", default=None, choices=DRY_RUNS,
                    help="what the candidate's dry run said (simulate's \"dry run:\" line): "
                         "not_checkable when no origin could be described here, load_fails when this "
                         "server has no managed DuckLake destination for an extract, not_run when "
                         "none ran")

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
    from boxes.collect_rules import SAMPLE_SIZE
    sl.add_argument("--n", type=int, default=SAMPLE_SIZE)
    sl.add_argument("--since", default=None)
    sl.add_argument("--until", default=None)
    sl.add_argument("--logs", type=pathlib.Path, default=None,
                    help="where the picked questions go; default <workdir>/logs")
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
    rv.add_argument("--signer", default="person", help="who signs: person (the default), or review_agent when "
                                                       "the set's [signoff] turned it on")

    tg = P("target", "add a target to the list, change its loops, or remove it (no workflow run needed)")
    tw = tg.add_mutually_exclusive_group(required=True)
    tw.add_argument("--add", default=None, metavar="PACKAGE", help="list it, or change its loops")
    tw.add_argument("--remove", default=None, metavar="PACKAGE", help="take it off the list")
    tg.add_argument("--environment", default=None, help="the environment the package is in")
    tg.add_argument("--loops", default=None, help="with --add: quality, latency or both (default both)")
    tg.add_argument("--by", default=None, help="who changed the list")

    rd = P("redact", "store a target's answers again with their text blank (by question or by measurement)")
    rd.add_argument("--target", required=True)
    rd.add_argument("--qid", default=None)
    rd.add_argument("--run", default=None, help="a measurement's run id")
    rd.add_argument("--rows", type=pathlib.Path, default=None,
                    help="the stored rows to blank; default: local storage's folder")

    bf = P("backfill", "store a target's replays and quality runs again from their run folders, for columns and tables added since")
    bf.add_argument("--target", required=True)
    bf.add_argument("--runs", type=pathlib.Path, default=None,
                    help="the folder of run folders; default: the set's workdir runs/")
    bf.add_argument("--rows", type=pathlib.Path, default=None,
                    help="the stored rows; default: local storage's folder")

    ov = P("override", "a person's correction of one answer's verdict; the judge's row stays")
    ov.add_argument("--run", required=True, help="the measurement's run id")
    ov.add_argument("--qid", required=True)
    ov.add_argument("--attempt", type=int, default=0)
    ov.add_argument("--outcome", required=True,
                    help="right, right_other_route, followed_policy or wrong (or pass, fail)")
    ov.add_argument("--tag", default=None, help="how a wrong answer was wrong: " + ", ".join(score_rules.WRONG_TAGS))
    ov.add_argument("--reviewer", default=None, help="who decided")
    ov.add_argument("--why", default=None, help="one line: why the verdict was wrong")

    rp = P("repair", "what a repair settled for one question: a golden, a rubric or a wording repaired, "
                     "or the question held for a person")
    rp.add_argument("--qid", required=True)
    rp.add_argument("--golden", default=None, type=pathlib.Path,
                    help="JSON: the new golden object (kind, value, rubric, canonicalQuery, ...), no question")
    rp.add_argument("--question", default=None, help="the question's new wording, when it read two fair ways")
    rp.add_argument("--hold", action="store_true",
                    help="it cannot be settled here: not scored until a person decides it")
    rp.add_argument("--retire", action="store_true", help="with --decide: retire a held question")
    rp.add_argument("--clear", action="store_true",
                    help="the judge doubted the golden, and question, rubric and golden are all right: clears "
                         "the doubt, so the question counts in targets and in the keep rule again")
    rp.add_argument("--decide", action="store_true",
                    help="a person let an agent decide this held question; recorded as the agent's choice")
    rp.add_argument("--record", type=pathlib.Path, default=None,
                    help="JSON: the derivation record verify_goldens.py wrote; needed when the value or query changes")
    rp.add_argument("--reason", required=True, help="one paragraph: the doubt, what you found, what changed")
    rp.add_argument("--why", default="",
                    help="the reason to go past a limit R repair would otherwise refuse (more than 2 repairs in "
                         "a workflow run, or a second repair of one question); stored in the repair note")
    rp.add_argument("--derivations", type=int, default=None,
                    help="how many derivations must agree for a changed value (default "
                         "golden_rules.REPAIR_DERIVATIONS_MANUAL; an automatic repair passes "
                         "REPAIR_DERIVATIONS_AUTOMATIC)")
    rp.add_argument("--reading", default=None,
                    help="a changed rubric: the labelled reading it now accepts")
    rp.add_argument("--needs", default=None,
                    help="a change of key, rubric or wording: the entities its answer needs now, comma between "
                         "needs, | between alternatives, or none (the case's expectedEntities)")
    rp.add_argument("--needs-unchanged", action="store_true",
                    help="a change of key, rubric or wording that leaves the entities its answer needs as they are")
    rp.add_argument("--still-wrong", default=None,
                    help="a changed rubric: run labels whose answer was wrong for another reason, which it "
                         "must still fail; or none")

    jc = P("judge-check", "judge a sample of a quality run's answers again; once per set version and judge, before "
                          "any candidate")
    jc.add_argument("--run", default=None, help="the run's label; default the last quality run measured")
    jc.add_argument("--sample", type=int, default=0,
                    help="how many answers to judge again; default as many as about $1 buys")
    jc.add_argument("--repeat", type=int, default=0,
                    help=f"how many times each; default {measure_rules.JUDGE_CHECK_REPEAT}")
    jc.add_argument("--again", action="store_true", help="even when this set version has a check")
    jc.add_argument("--max-cost-usd", type=float, default=None,
                    help="stop judging new answers once the judge has cost this much; nothing is stored "
                         "then (default: check_judge.py's, measure_rules.calls_cap)")

    o = P("options", "the simulator's options")
    o.add_argument("--simulation", required=True, type=pathlib.Path)
    o.add_argument("--run", default="", help="the replay simulated; default the baseline replay")

    fl = P("flush", "load or print what was written since the last flush, merged by table (hosted: once a turn)")
    fl.add_argument("--loaded", nargs="+", default=None, metavar="TABLE",
                    help="the tables a load confirmed, a load that reports the table already exists "
                         "included; the rest print again")

    pq = P("parquet", "each CSV as Parquet, for an append to its keyed table")
    pq.add_argument("files", nargs="+", type=pathlib.Path)

    ch = P("model-edit", "store one change to the model's files by hand: an older candidate's, or a planted flaw")
    ch.add_argument("--candidate", default=None, help="the candidate it is; its id names the change")
    ch.add_argument("--id", default=None, help="the change's id, when it is not a candidate (with --planted)")
    ch.add_argument("--planted", action="store_true",
                    help="a change the run did not make and a reader must know about, such as a flaw planted "
                         "for a demo; stored with the run's caveat")
    ch.add_argument("--workflow", default=None, help="its workflow run; default the candidate's, else the open one")
    ch.add_argument("--target", default=None, help="default the open run's target")
    ch.add_argument("--repo", type=pathlib.Path, default=None, help="the model's folder; default eval.toml's [model] repo")
    ch.add_argument("--base", default=None, help="the commit it started from")
    ch.add_argument("--commit", default=None, help="its own commit")
    ch.add_argument("--diff", type=pathlib.Path, default=None, help="a unified diff file, instead of reading the repo")
    ch.add_argument("--branch", default=None)
    ch.add_argument("--pr-url", default=None)
    ch.add_argument("--undoes", default=None, metavar="CHANGE", help="the id of a change this one undoes")
    ch.add_argument("--caveat", default=None, help="--planted: the run's caveat; default the open run's")
    ch.add_argument("--at", default=None, help="when it was made (ISO time); default now")

    cv = P("caveat", "set the open workflow run's caveat, shown wherever the run or its candidates appear")
    cv.add_argument("--text", required=True, help="the caveat, in plain words; empty clears it")

    sh = P("show", "the run as the conductor needs it: scores per group, working verdicts, clusters, what is next")
    sh.add_argument("--json", action="store_true")

    rec = P("publish-recording", "build the history app over this run's rows, after R end")
    rec.add_argument("--package", default=None, help="the history package's editable copy; default the package "
                     "that holds [storage] dir")
    rec.add_argument("--recording", action="store_true", help="mark it a recording: nothing runs live")

    ul = P("unlock", "clear this conductor's lock on the run; --force clears another's, when it is gone")
    ul.add_argument("--force", action="store_true", help="clear the lock whoever holds it")

    P("push", "load every CSV not loaded yet, with the set's [storage] loader")
    return ap


VERBS = {"begin": cmd_begin, "measure": cmd_measure, "check": cmd_check, "candidate": cmd_candidate,
         "decide": cmd_decide, "predict": cmd_predict, "reject": cmd_reject, "pr": cmd_pr,
         "candidate-status": cmd_candidate_status, "end": cmd_end, "exec": cmd_exec,
         "sample-logs": cmd_sample_logs, "options": cmd_options, "push": cmd_push,
         "set-rows": cmd_set_rows, "target": cmd_target, "parquet": cmd_parquet, "review": cmd_review, "override": cmd_override, "redact": cmd_redact, "backfill": cmd_backfill, "repair": cmd_repair,
         "flush": cmd_flush, "judge-check": cmd_judge_check, "caveat": cmd_caveat, "model-edit": cmd_model_edit,
         "unlock": cmd_unlock, "show": cmd_show, "publish-recording": cmd_publish_recording, "void": cmd_void}


def main(argv: list[str]) -> int:
    a = parser().parse_args(argv)
    # What R starts reads the open run's pins from R's out folder (boxes/pin.run_signoff): the answer run
    # that writes who signs off into its run.json, and any script the conductor runs beside it.
    os.environ["R_OUT"] = str(pathlib.Path(a.out).resolve())
    if a.command not in LOCK_FREE and a.command != "begin":
        check_lock(a)
    if a.command in AUDIT_FIRST:
        audit_first(a)
    before = written_count(pathlib.Path(a.out))
    try:
        rc = VERBS[a.command](a)
    finally:
        # A command that stored rows writes the facts they changed (write_facts), even when it then refused.
        if a.command != "end" and written_count(pathlib.Path(a.out)) > before:
            write_facts(a)
    if a.command in LATENCY_NEXT_VERBS:
        print_latency_next(a)
    if a.command in AFTER_END_VERBS and not rc:
        done_after_end(a, AFTER_END_VERBS[a.command])
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
