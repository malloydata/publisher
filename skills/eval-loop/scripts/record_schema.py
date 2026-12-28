"""What the record holds: each stored table, its columns, types and key, the codes a column may hold and their
words, and where the tables are read. Stdlib only.

One definition for the writer and reader (record_io.py), the boxes' Store, the history model, and set import and
export. The words are here because a code and what it says belong together. Nothing here reads or writes a row.
"""
from __future__ import annotations

import json
import pathlib
import re
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
from boxes import (compare_rules, decide_rules, diagnose_rules, golden_rules, loop_rules, measure_rules,  # noqa: E402
                   propose_rules, score_rules)
from boxes import facts as fact_columns  # noqa: E402
import costmodel  # noqa: E402
import host_build_rows  # noqa: E402
import message_rows  # noqa: E402
import rules  # noqa: E402
import search_rows  # noqa: E402

PREFIX = "opt_"

# A step's kind is decided by its task, here, once.
TASK_KIND = {
    "measure-quality": "measure_quality", "sample-logs": "measure_quality",
    "improve-quality": "improve_quality", "measure-latency": "measure_latency",
    "improve-latency": "improve_latency", "build-history-app": "report", "review-set": "review_set",
}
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
STATUS_LABEL = {"done": "done", "stopped": "stopped", "skipped": "skipped", "running": "running",
                # A step nobody ended, in which an R command crashed and nothing got past it (loop_rules).
                "blocked": "blocked",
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
                     loop_rules.CRASHED: "a command of the loop failed with an error of its own",
                     "needs_person": "incomplete: a question needs a person",
                     # What the audit can know: a call named the place (paid run 9, item 10: the app said
                     # an agent read a golden when a command had only named the sealed folder). What it found
                     # in a run is on the step's own row (`why`).
                     "golden_read": "the golden audit found a call that names a place a held-out golden is kept",
                     "golden_audit_skipped": "no transcript to audit, so nobody checked the held-out goldens"}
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
from set_store import CASE_STATES, GOLDEN_STATUSES, REVIEW_DECISIONS  # noqa: E402
# The tables that hold the eval set rather than a run's results.
SET_TABLES = ("case", "golden", "review", "case_ask", "set_meta")
# What one answer's verdict means: score_rules.answer_outcome.
from boxes.score_rules import ANSWER_OUTCOMES, ROUTE_CHECKS, TRY_OUTCOMES, WRONG_TAGS  # noqa: E402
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
SPEND_KINDS = ("judge_check", "golden_routes", "agent_call", "definitions", "golden_repair", "search_probe",
               "derived_goldens", "confirmed_goldens",
               # What a run's own folder holds the cost of (record.store_folder_spend).
               "answers", "judging", "diagnosis", "flip_classifier", "model_reading")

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
        # whether the skills differed from it as it began: what reproduces the
        # run. A resume with another agents_version or commit adds it ("a, b").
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
        # Empty on another kind of run, and on a row written before it was stored: loop_rules.UNSTORED_OBJECTIVE.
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
        # The release of the server that answered, as the server says it (GET /api/v0/status); empty when it
        # did not say.
        ("server_release", "varchar", V),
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
    # What a run paid for. Of what no run folder holds (spend: the judge check,
    # the golden agent's routes on an edit, each agent call of `eval.py
    # optimize`), one row a payment, written when it is charged. Of what a run
    # folder holds, named in `run_id`, what was paid since the last row, written
    # as the command that paid it ends (store_folder_spend). A resume
    # adds them up again, so the run's spend and its budget do not undercount.
    "spend": (("workflow_run_id", "n"), [
        ("workflow_run_id", "varchar", V), ("target", "varchar", V), ("n", "integer", V),
        ("what", "varchar", SPEND_KINDS), ("candidate_id", "varchar", V), ("run_id", "varchar", V),
        ("usd", "double", V),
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
        # The day's least and most: before a build, what a table's read and its build cost is a range. Null when
        # that end is unknown.
        ("warehouse_bytes_basis", "varchar", ("measured", "estimated", "predicted", "")),
        ("warehouse_bytes_per_day_low", "double", V), ("warehouse_bytes_per_day_high", "double", V),
        ("warehouse_ms_per_day_low", "double", V), ("warehouse_ms_per_day_high", "double", V),
        ("usd_per_day_low", "double", V), ("usd_per_day_high", "double", V),
        # How many reads its tables get between two refreshes (null unless a log counted them), how many pay for
        # one refresh, least and most, and whether they do (simulate.pays_for_itself). It never refuses an option.
        ("reads_per_refresh", "double", V), ("break_even_reads_per_refresh_low", "double", V),
        ("break_even_reads_per_refresh_high", "double", V),
        ("pays_for_builds", "varchar", ("yes", "no", "about even", "never", "")),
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
        ("recorded_from", "varchar", DOMAIN_FROM), ("serving", "varchar", (rules.LAKE, rules.WAREHOUSE, "either", "")),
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
        # A hash of the row's content (record_io.CONTENT_SKIP left out), in its key: a load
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
        # Whether a repair's two queries returned the same rows (repair-agent.md). Empty for any other golden.
        ("agree", "boolean", V), ("agreement_note", "varchar", V),
        # As the derivation wrote it (a date or a time): text, so it comes back the same.
        ("derived_at", "varchar", V), ("data_as_of", "varchar", V), ("truth_package", "varchar", V),
        # Why a `needs_review` key needs one (golden_rules.NEEDS_REVIEW_BECAUSE),
        # and how a golden came to be verified (golden_rules.VERIFIED_BY_*).
        ("needs_review_because", "varchar", (*golden_rules.NEEDS_REVIEW_BECAUSE, "")),
        ("verified_by", "varchar", V),
        # The rest of the golden (rubric, mustState, evidence, ...), and its
        # derivation record (gold/<qid>.json).
        ("golden_json", "varchar", V), ("record_json", "varchar", V),
        # A hash of the row's content (record_io.CONTENT_SKIP left out), in its key: a load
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
                raise SystemExit(f"Invalid record_schema.SCHEMA: {_c} is {_cols[_c][1]} in one kind of {_t} and {_ty} in {_k}.")
            _cols.setdefault(_c, (_c, _ty, V))
    SCHEMA[_t] = ((FROM_TABLE, "kind_key"), list(_cols.values()))
del _t, _k, _c, _ty, _cols


STORAGE_DOC = HERE.parent / "reference" / "recording.md"
STORAGE_BEGIN = "<!-- stored tables: generated by record_schema.write_storage_reference() from record_schema.SCHEMA -->"
STORAGE_END = "<!-- end of the stored tables -->"


def storage_reference() -> str:
    """The table of stored tables recording.md shows: each table of record_schema.SCHEMA, its key, how many columns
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


# The model file every reader of that package queries: its published surface (history_model.PUBLISHED).
HISTORY_INDEX = "index.malloy"

# A step's label: what it did, in plain words.
TASK_LABEL = {"measure-quality": "Measure quality", "sample-logs": "Sample questions from the logs",
              "improve-quality": "Improve quality", "measure-latency": "Measure latency",
              "improve-latency": "Improve latency", "build-history-app": "Rebuild the history app",
              "review-set": "Review the set"}


def columns(table: str) -> list[str]:
    """A kind's or a stored table's columns, `key` first: a kind's when the name is both (`check_item`)."""
    return ["key", *(c for c, _, _ in kind_of(table)[1])]


def table_columns(table: str) -> list[str]:
    """A stored table's columns as stored, `key` first."""
    return ["key", *(c for c, _, _ in SCHEMA[table][1])]


# A stored table's own source in the history model: the record file's source for the table (one source a
# table, its rows as stored: record.local.malloy, record.hosted.malloy), which index.malloy publishes under
# this name (history_model.PUBLISHED). A reader that rebuilds state in Python from rows (a resume, pull_set.py)
# reads these and nothing else. A derived source of the model filters, groups or renames: `steps` is one row
# a step with no `event`, `measurements` leaves the search measurements out, `decisions` leaves out the
# confirm check's, `goldens` keeps a question's newest revision only.
STORED_SOURCE = "stored_{}"


def stored_source(table: str) -> str:
    """The history model's source for the stored table `table`, rows as stored."""
    if table not in SCHEMA:
        raise ValueError(f"Invalid table {table!r}: expected a table record.py stores (record_schema.SCHEMA). A kind of a "
                         f"shared table (record_schema.ROW_KINDS) is read from its table, by from_table.")
    return STORED_SOURCE.format(table)


# The stored tables a resumed workflow run and its decisions read: pull_set.py --answers fetches each one, in this
# order (a table of RESUME_NAMED comes after the tables that name its rows). A test resumes and decides from what it
# fetched alone, and fails when a table that is not here is read.
RESUME_TABLES = ("workflow", "workflow_event", "measurement", "set_member", "check", "candidate", "decision", "golden",
                 "review", "log_sample", "option", "candidate_target", "model_edit", "comparison", "comparison_item", "scorecard", "verdict",
                 "workload", "workload_item", "subject", "finding", "finding_item", "call_field")
# The rows of those tables that a run id alone does not find. A value of boxes/values.py is keyed by its content and
# stored once: a later run, or a box or the model reader outside any run, that writes the same value replaces its row
# and the run id on it. So a resume reads these rows by the ids the run's own rows name, as well as by run id:
# {table: ((its column, ((the table that names it, the column there, a `_json` one a list of ids), ...)), ...)}.
# Every other table's key holds the run's id, or a name made from it, so only that run writes its rows; a golden's
# holds its revision, and a later run stores a new one.
RESUME_NAMED = {
    "set_member": (("set_sha", (("measurement", "set_sha"),)),),
    # Another run stores a person's review of what this one repaired.
    "review": (("qid", (("golden", "qid"),)),),
    "comparison": (("comparison_id", (("decision", "comparison_id"), ("check", "comparison_id"))),),
    "comparison_item": (("comparison_id", (("comparison", "comparison_id"),)),),
    "scorecard": (("measurement_id", (("measurement", "measurement_id"),)),
                  ("scorecard_id", tuple(("comparison", c) for c in (
                      "base_scorecard_id", "candidate_scorecard_id", "base_scorecard_ids_json",
                      "candidate_scorecard_ids_json")))),
    "verdict": (("scorecard_id", (("scorecard", "scorecard_id"),)),),
    "workload": (("workload_id", (("measurement", "workload_id"), ("scorecard", "workload_id"))),),
    "workload_item": (("workload_id", (("workload", "workload_id"),)),),
    "subject": (("subject_id", (("measurement", "subject_id"), ("scorecard", "subject_id"),
                                ("comparison", "base_subject_id"), ("comparison", "candidate_subject_id"))),),
    "finding": (("scorecard_id", (("scorecard", "scorecard_id"),)),),
    "finding_item": (("finding_id", (("finding", "finding_id"),)),),
    "call_field": (("run_id", (("measurement", "run_id"),)),),
}
# Of those, the values a resumed run reads by their own id: one that is named and stored nowhere refuses the resume.
RESUME_MUST_HOLD = ("comparison", "scorecard", "workload", "subject")
# The one kind of a shared table a resume reads, where the table's other kinds are large: the searches each try sent
# (R show's words for a failing question), not every hit they returned.
RESUME_KIND_OF = {"call_field": "search_target"}
# The columns of those tables that hold an edit's diff. An edit can state a golden, and that is one reason it is
# dropped: such a diff is left out of the fetched rows (pull_set.write_answers).
RESUME_DIFFS = {"model_edit": "diff", "subject": "model_diff"}
# The column beside each that is set only when there was a diff.
DIFF_MARKS = {"model_edit": "diff_bytes", "subject": "model_diff_sha"}


def diff_withheld(table: str, row: dict) -> bool:
    """Whether `row` is one whose diff a resume left out. Such a row is only read: a keyed load of it would replace
    the stored diff with an empty one, so record_io.write never writes it."""
    return table in RESUME_DIFFS and not row.get(RESUME_DIFFS[table]) \
        and str(row.get(DIFF_MARKS[table]) or "0") != "0"




def resume_names(table: str, rows: dict[str, list[dict]]) -> dict[tuple[str, str], str]:
    """What a run's rows name of `table` (RESUME_NAMED): {(the table's column, the id): the row that names it}.
    `rows` holds the run's rows by table, those of the tables before it at least."""
    out: dict[tuple[str, str], str] = {}
    for col, sources in RESUME_NAMED[table]:
        for by, named in sources:
            for r in rows.get(by) or []:
                for x in (json.loads(r.get(named) or "[]") if named.endswith("_json") else [r.get(named)]):
                    if x:
                        out.setdefault((col, str(x)), f"{by} {r.get(SCHEMA[by][0][0]) or ''}".strip())
    return out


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
