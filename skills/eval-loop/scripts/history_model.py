#!/usr/bin/env python3
"""Write history.malloy, the model over the optimize history that `record.py`
writes. Stdlib only, apart from DuckDB to give a local store an empty file for
each table it lacks.

  python3 history_model.py --set <set> [--out history.malloy]
  python3 history_model.py --set <set> --package <copy> [--run W] [--target T]
                                     # the whole app: model, page, next version
  python3 history_model.py --record local|hosted ...   # with no set, or to choose

The stored record is read through record.malloy, one source per stored table.
Two forms ship in the template, and this script lays one down as
record.malloy, chosen by the set's [storage] kind (or --record), and says which:

- local (kind = "local"): record.local.malloy, each table a typed Parquet file
  in the package's rows/ folder, read with the package's own `duckdb`
  connection. R push writes them (record.py).
- hosted (kind = "command" or "manual"): record.hosted.malloy, each table a
  keyed table in the hosted record database.

The two differ only in each source's table line. Every other model file is the
same local and hosted: the template's static files (search.malloy, set.malloy,
answers.malloy, ...) are copied as they are, and history.malloy, which this
script still writes for the sources not yet in static Malloy, reads the same
tables through the same connection, named as record.malloy names them
(record_refs).

With --package (the history package, `optimization`, one per environment),
the model goes to <copy>/history.malloy, the template page to <copy>/public/,
the dollar views over each target's price card to cost.malloy, truth/ gets
its note, and the copy's publisher.json gets the next patch version (a
published version never changes, so every rebuild is a new one). The model
reads every target's rows; the app shows one at a time, and --target names the
one it shows first (the FeederWatch recording, one target, is built so). The
app is one page, index.html. With --run, that page names the workflow run it
was built after, and its Overview leads with a link to that run. It prints the
version and the page.

The tables, their columns, types and keys come from `record.py`'s SCHEMA, the
one declaration both the writer and this model read. The writer stores one
row per key, typed, so a source reads a table as stored; a revisioned table
keeps every revision, and the sources that want one row per question pick its
newest (table_sql). Every row carries its target, and every source has a
`target` column to filter on: a question id is a target's own, so every join
and window on one also matches the target.

No view the app runs carries a dollar figure. What a run took is in time,
turns and tokens; what a replay or a build costs the warehouse is in time and
bytes read.

Every status, number and label is defined once: in the template's static
Malloy files (steps.malloy, replays.malloy, measured.malloy, changes.malloy,
latency.malloy, and the files listed below), or, for the families not yet
moved there, in the SQL here. The app runs the named views and lays out what
they return:

  names -> every                    what the app calls each run, measurement, question and
                                    candidate, in one answer
  workflows -> run_row, run_total, run_detail, work_by_kind
                                    each workflow run: the runs table (its numbers are the
                                    run_facts source, computed once a run), one run in full
  timeline -> by_time               one run's steps, checks and candidate moves, in plain words
  measurements -> labels, one, latency_trend; measurement_splits -> by_split
                                    one measurement, and its pass rate per split with a 95% range
  answers -> by_question, by_run, one
                                    a measurement's answers, a question's answers, one answer in full.
                                    Real Malloy in the template's answers.malloy, with
                                    measurement_splits, retrieval_points, retrieval_needs, issues and
                                    question_stability
  questions -> labels, by_question, one; golden_history -> revisions
                                    every question and its golden's status; each revision of a golden,
                                    with its value and both derivation queries, for the person
  set_events -> by_day; set_measured -> by_run
                                    the set over time, and how many questions each run measured
  candidates -> candidate_row, status_counts; candidate_evidence -> by_question, by_candidate;
  candidate_events -> life; candidate_runs -> of_candidate
                                    each candidate, the keep rule's evidence, its life and
                                    its measurements
  model_edits -> every              what each change did to the model's files: its diff,
                                    commits, branch and pull request. Real Malloy in the template's
                                    candidates.malloy, with candidate_events and decisions
  quality_points -> trend           the quality number over time. Real Malloy in the template's
                                    checks.malloy, with checks, check_splits, check_runs and flips
  recently_asked -> by_check        each check on the questions people asked in the week before it
  log_samples -> by_window          each read of the logs, and the asks of stored questions in it
  timings -> by_query, latest_replay, query_history, traffic_by_source, traffic_by_query;
  timing_calls -> of_query          every call a replay sent for one query. Real Malloy in the
                                    template's latency.malloy and replays.malloy, read from the
                                    columns Measure stores on each replayed query, with
                                    measurements, query_pairs, forecast_measured, options,
                                    option_rows, domain_results, builds, built_tables,
                                    host_builds, source_sizes and candidate_runs. The quality and
                                    latency histories, kept_changes and candidate_status are in
                                    changes.malloy
  tool_calls, search_targets, search_hits, retrieval_needs -> of_answer
                                    what one answer searched for, what came back, and each
                                    need it missed with why (retrieval_needs -> by_reason)
  messages -> of_answer             one answer's transcript, block by block
  query_pairs -> totals, by_query   a latency candidate against its base, per query
  forecast_measured -> totals, by_query
                                    the simulator's forecast per query beside what was measured
  needs -> totals, by_source, by_entity    what the set's questions need from the model;
  questions -> most_asked                 what people ask; options -> by_option;
  option_rows -> for_row, for_option
                                    each replayed query with its noise band and the bytes it
                                    read; each simulated option with what a refresh costs;
                                    each option's forecast for each replayed query
  issues -> by_issue, by_question; answers -> misses; built_tables -> by_candidate; flips -> by_question; attention -> needs_person
  targets -> picker                 every target with history or on the list, for the app's picker
  search_scorecards -> over_time; search_comparisons -> every; findings -> of_scorecard
                                    the search loop: the free search check's found share over
                                    time, each candidate it compared and why it was kept or
                                    dropped, and each Finding. No quality number reads them.
  search_checks -> over_time, by_run; search_items -> current, by_check; search_moves -> of_candidate
                                    the search check as the app shows it: each check's found
                                    counts and decision, each question's searches and causes,
                                    and the questions each change moved. Real Malloy in the
                                    template's search.malloy, which history.malloy imports, over
                                    record.malloy: one source per stored table
  verdicts                          every box verdict, of all four instruments, joined to its
                                    scorecard. No quality or latency number reads them.

Views other scripts and agents read: targets -> listed_targets, next_quality,
next_latency (which target a run that names none takes), candidates -> rejected_candidates,
checks -> by_check, check_splits -> by_check_split, flips -> by_class,
log_samples -> last_window, questions -> review_queue, kinds -> columns.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import pathlib
import re
import shutil
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import record  # noqa: E402
from record import (EVENTS, OUTCOMES, RELEASE_EVENTS, KIND_LABEL, KINDS, KINDS_NO_COLUMN,  # noqa: E402
                    FALLBACK_LABEL, SCHEMA, SELECTION_LABEL, STATUS_LABEL, STEP_REASON_LABEL, TASK_LABEL,
                    TEST_LABEL, WILSON_Z, RECORD_OF_KIND, record_tables)
from boxes.compare_rules import REGRESSION_TRIES as REGRESSION_ATTEMPTS  # noqa: E402
from boxes import decide_rules  # noqa: E402
from boxes.decide_rules import KEPT_REPLAYED_WORDS, REASON_WORDS  # noqa: E402
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
from ledger import HELD_OUT_SPLITS  # noqa: E402
import costmodel  # noqa: E402

SAFE_TARGET = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
SAFE_RUN = re.compile(r"^[a-z0-9_]{1,128}$")  # a workflow run id, as record.py writes it
PACKAGE_TEMPLATE = pathlib.Path(__file__).resolve().parent.parent / "templates" / "history-package"
TEMPLATE = PACKAGE_TEMPLATE / "public"
# The history package's manifest: the one the optimization package template
# ships (optimization_package.py lays it down for the local loop too).
MANIFEST = pathlib.Path(__file__).resolve().parent.parent / "templates" / "optimization-package" / "publisher.json.tmpl"
# The data app kit the app is built on: the malloy-html-data-apps skill's.
# It sits beside eval-loop in skills/, or in publisher-skills/ beside skills/
# when a package keeps its copy of the malloy-* skills there.
_SKILLS = pathlib.Path(__file__).resolve().parent.parent.parent
KIT = next((d / "malloy-html-data-apps" / "assets" / "data-app" / "kit"
            for d in (_SKILLS, _SKILLS.parent / "publisher-skills")
            if (d / "malloy-html-data-apps" / "assets" / "data-app" / "kit" / "kit.js").is_file()),
           _SKILLS / "malloy-html-data-apps" / "assets" / "data-app" / "kit")
# The measurements that are a quality or a latency number: the ones the
# workflow measured and named (R's, whose run_id is the run's name, not the
# Measurement's id), of an instrument that is its loop's full one. A
# measurement box.py made alone is named by its id, and is read by its own
# sources:
# - the search check and the simulation are quick instruments;
# - a box.py answer run reads a run the workflow may have recorded already,
#   so counting it too would count the run twice;
# - a box.py replay is a Measurement the workflow did not name, so no
#   latency page reads its queries (the timing view reads the replays R
#   named).
# An empty instrument is a row R wrote before its measurements were values.
FULL_INSTRUMENTS = {"quality": ("", "answer"), "latency": ("", "replay")}
FULL_INSTRUMENT_SQL = "(coalesce(m.measurement_id, '') <> m.run_id and (" + " or ".join(
    f"(m.kind = '{k}' and coalesce(m.instrument, '') in ({', '.join(repr(i) for i in v)}))"
    for k, v in FULL_INSTRUMENTS.items()) + "))"
LOST_AFTER_HOURS = 2  # a step started and never ended this long ago is lost, not running
RECENT_DAYS = 7  # "recently asked": asked in this many days before a check


def table_sql(table: str, ref: str, every_revision: bool = False, every_content: bool = False) -> str:
    """One stored table as its sources read it. The writer keeps one row per
    key (record.LOAD_KEYS), typed, so a table with no revision is read as
    stored. A revisioned table keeps every revision: its newest revision per
    declared key is read (the newest written at that revision breaks a tie),
    `every_revision` keeps one row per key and revision (a golden's history),
    and `every_content` one per key and content hash (the set's tables,
    record.CONTENT_TABLES): every content ever stored, for a reader that finds a
    row by the hash another row names."""
    names = {c for c, _, _ in SCHEMA[table][1]}
    if "revision" not in names:
        return f"select * from {ref}"
    part = ", ".join(f'"{k}"' for k in SCHEMA[table][0])
    order = '"revision" desc nulls last' + (', "at" desc nulls last' if "at" in names else "")
    return (f"select * from {ref}\n    qualify row_number() over (partition by {part}"
            + (', "revision"' if every_revision else "") + (', "content_sha"' if every_content else "")
            + f" order by {order}) = 1")


def record_refs(form: str) -> tuple[str, dict[str, str]]:
    """The connection the record file of `form` reads, and each stored table
    as the SQL sources name it: a Parquet file's path as a quoted string
    (DuckDB reads the file), a database table by its name. Read from the
    record file (record.record_tables), so where a table is lives in one place."""
    tables = record_tables(form)
    conns = {conn for _, conn, _ in tables.values()}
    if len(conns) != 1 or set(tables) != set(SCHEMA):
        raise SystemExit(f"{record.RECORD_FILES[form]} must read every table of record.SCHEMA through one "
                         f"connection; it reads {sorted(tables)} through {sorted(conns)}.")
    return conns.pop(), {t: ("'" + ref + "'" if ref.endswith(".parquet") else ref)
                         for t, (_, _, ref) in tables.items()}


def label(col: str, labels: dict[str, str]) -> str:
    """A CASE that turns a code into the words a person reads, from record.py."""
    whens = " ".join(f"when '{k}' then '{v}'" for k, v in labels.items())
    return f"case {col} {whens} else {col} end"


def wilson_sql(passed: str, n: str) -> tuple[str, str]:
    """The 95% Wilson range around `passed` of `n`, as two SQL expressions:
    record.wilson, for a rate the model adds up itself."""
    z2 = WILSON_Z ** 2
    rate = f"({passed} * 1.0 / {n})"
    centre = f"(({rate} + {z2} / (2.0 * {n})) / (1 + {z2} / {n}))"
    half = f"({WILSON_Z} * sqrt({rate} * (1 - {rate}) / {n} + {z2} / (4.0 * {n} * {n})) / (1 + {z2} / {n}))"
    return (f"case when {n} > 0 then (case when {passed} = 0 then 0.0 else greatest(0.0, {centre} - {half}) end) end",
            f"case when {n} > 0 then (case when {passed} = {n} then 1.0 else least(1.0, {centre} + {half}) end) end")


def words_sql(col: str, labels: dict[str, str]) -> str:
    """A comma-joined list of codes as words: each code replaced by its label.
    Longest code first, so one code inside another is not cut."""
    out = col
    for k in sorted(labels, key=len, reverse=True):
        out = f"replace({out}, '{k}', '{labels[k]}')"
    return f"replace({out}, ',', '; ')"


def step_reason_sql(col: str) -> str:
    """Why a step stopped, in words: record.py's label for a code it knows,
    a command's exit, else the code with its underscores as spaces."""
    whens = " ".join(f"when '{k}' then '{v}'" for k, v in STEP_REASON_LABEL.items())
    return (f"case when nullif({col}, '') is null then null "
            f"when {col} like 'exit %' then 'its command failed (' || {col} || ')' "
            f"else (case {col} {whens} else replace({col}, '_', ' ') end) end")


# The kinds of work, in the runs table's column order, with their words.
KIND_ROWS = " union all ".join(
    f"select '{k}' as kind, '{KIND_LABEL[k]}' as kind_label, {i} as ord, {str(k not in KINDS_NO_COLUMN).lower()} as is_column"
    for i, k in enumerate(KINDS))

# One row per step, from its started and ended rows. Status, defined once:
# the ended row's status; else `done` when the run went on past it (a later
# step began a different task, or, for a command, any later step: its end was
# not recorded, but the run did not stop there); else `lost` when it started
# more than LOST_AFTER_HOURS ago; else `running`. A command that stopped and
# then passed when it was run again is `retried`, never `stopped`. `command`
# is null on rows written before record.py stored it: such a step counts as
# a workflow step.
STEPS = f"""with g0 as (
      select workflow_run_id, seq,
        workflow_run_id || '|' || seq as step_key,
        max(target) as target, max(task) as task, max(kind) as kind,
        bool_or(command) as command_stored,
        max(case when event = 'started' then "at" end) as started_at,
        max(case when event = 'ended' then "at" end) as ended_at,
        max(case when event = 'ended' then status end) as ended_status,
        max("at") as last_at,
        max(case when event = 'ended' then reason end) as reason,
        max(nullif(run_id, '')) as run_id,
        max(nullif(label, '')) as label,
        -- `R void --step`: a row of its own, so the started and ended rows stay
        bool_or(event = 'voided') as voided,
        max(case when event = 'voided' then nullif(why, '') end) as void_why
      from ({{step}}) group by workflow_run_id, seq),
    g as (select *, coalesce(command_stored, false) as command from g0),
    s0 as (select workflow_run_id, seq, step_key, target, task, kind, command, started_at, ended_at, label,
      voided, void_why,
      date_diff('second', started_at, ended_at) as seconds,
      coalesce(ended_status,
               case when exists (select 1 from g later where later.workflow_run_id = g.workflow_run_id
                                   and later.seq > g.seq and (g.command or later.task <> g.task))
                    then 'done'
                    when last_at < now() - interval {LOST_AFTER_HOURS} hour then 'lost'
                    else 'running' end) as status0,
      reason, run_id
    from g)
    -- `retried`: a command that stopped, and a later command of the same run
    -- did the same thing and ended done, and was not voided: the same label,
    -- or, for a step with no label, the same measurement. It is not a stop.
    -- `voided`: a person said the step must not count (`void_why` says why).
    select s0.* exclude (status0),
      case when s0.voided then 'voided'
           when s0.command and s0.status0 = 'stopped' and exists (
             select 1 from s0 later where later.workflow_run_id = s0.workflow_run_id and later.seq > s0.seq
               and later.command and later.status0 = 'done' and not later.voided
               and ((s0.label is not null and later.label = s0.label)
                    or (s0.label is null and nullif(s0.run_id, '') is not null and later.run_id = s0.run_id)))
           then 'retried' else s0.status0 end as status
    from s0"""
STEPS_LABELLED = """select s.*, {kind} as kind_label,
      case when s.status = 'voided' then 'voided, not counted' else {status} end as status_label,
      case when s.status = 'voided' then coalesce(s.void_why, 'no reason was given') else {reason} end as reason_label
    from ({{steps}}) s""".format(
    kind=label("s.kind", KIND_LABEL), status=label("s.status", STATUS_LABEL), reason=step_reason_sql("s.reason"))

# One row per workflow run and step kind. Its status is the worst of its
# workflow steps (the ones `R begin` opened and `R end` closed): stopped,
# lost, running, skipped, done. A command inside one that failed is not the
# kind's status: the workflow went on, or was ended with its own status. Only
# a kind with no workflow step takes its commands' worst status. Its reason
# is the workflow step's; when that stored none and the kind stopped or was
# lost, the reason its last command failed with, if it was not run again.
KIND_STATUS = """select workflow_run_id, target, kind, kind_key, steps, first_seq, status,
      coalesce(wf_reason, case when status in ('stopped', 'lost') and last_command_status = 'stopped'
                               then last_command_reason end) as reason
    from (select workflow_run_id, max(target) as target, kind,
      workflow_run_id || '|' || kind as kind_key,
      count(*) as steps,
      min(seq) as first_seq,
      -- the kind's final outcome: its last workflow step (a run may stop a
      -- step, then begin the same task again and finish it), else its worst command
      case coalesce(arg_max(rnk, seq) filter (where not command), max(rnk))
        when 5 then 'stopped' when 4 then 'lost' when 3 then 'running' when 2 then 'skipped' else 'done' end
        as status,
      -- the last workflow step's reason, kept as null when it stored none
      -- (arg_max would skip a null and reach back to an earlier step's)
      (list(case when status in ('stopped', 'lost', 'skipped') then nullif(reason, '') end order by seq desc)
        filter (where not command))[1] as wf_reason,
      arg_max(status, seq) filter (where command) as last_command_status,
      arg_max(nullif(reason, ''), seq) filter (where command) as last_command_reason
    from (select *, case status when 'stopped' then 5 when 'lost' then 4 when 'running' then 3
                                when 'skipped' then 2 else 1 end as rnk from ({steps}))
    group by workflow_run_id, kind)"""
KIND_STATUS_LABELLED = """select k.*, {kind} as kind_label, {status} as status_label, {reason} as reason_label
    from ({{kind_status}}) k""".format(
    kind=label("k.kind", KIND_LABEL), status=label("k.status", STATUS_LABEL), reason=step_reason_sql("k.reason"))

# An edit whose answers take more than this share more tokens than its base's
# is flagged beside its effect. A flag only: the keep rule decides on answers.
TOKEN_RISE = 0.25

# What the app calls a candidate: its kind and its place among the target's
# candidates of that kind, in the order they were tried (a candidate id starts
# with its run's start time), then its title: "Latency change 2: store checklists".
# "Try" is kept for a repeat of one measurement ("try 1 of 2"), so a candidate is a "change".
# Numbered within the target, not the run, so two runs' first candidates
# have different names.
CANDIDATE_NUMBER = ("(case kind when 'latency' then 'Latency change ' else 'Quality change ' end) || "
                    "(row_number() over (partition by target, kind order by candidate_id))::varchar")
CANDIDATE_TITLE = f"{CANDIDATE_NUMBER} || coalesce(': ' || nullif(title, ''), '')"

# An event's place in a candidate's life (record.py EVENTS). Its status is its
# latest outcome (kept, dropped, undecided: a later decision replaces an
# earlier one), a release step (pr_opened, merged, published) when it was
# kept or never decided, and else the furthest life event it reached.
EVENT_RANK = "case event " + " ".join(f"when '{e}' then {i}" for i, e in enumerate(EVENTS)) + " end"
IS_OUTCOME = "event in (" + ", ".join(f"'{e}'" for e in OUTCOMES) + ")"
IS_RELEASE = "event in (" + ", ".join(f"'{e}'" for e in RELEASE_EVENTS) + ")"

# One row per candidate: where it got to, and its effect. Effect, defined
# once: measured when a candidate or confirm run is linked (confirm wins: it
# measured the published version), else the prediction. Quality in questions
# passed over the whole set, for each of the two tries (`base_a` to `cand_a`,
# `base_b` to `cand_b`, of `out_of` asked): a try that measured the set in
# parts is the sum of its parts. Latency in total milliseconds.
# `undecided`: still open although its run is no longer running, so the run
# stopped before the keep rule decided it; `stop_reason_label` says why, when
# the run stored a reason. Its status stays `open`.
CANDIDATE_STATUS = """with ro as (
      select candidate_id, max("at") as reopened_at from ({candidate_event})
      where event = 'reopened' group by candidate_id),
    -- a reopened candidate is read from the events after its last reopening
    -- (and its `open`), so it reads as open until it is decided again
    ce as (
      select e.*, ro.reopened_at from ({candidate_event}) e left join ro using (candidate_id)
      where e.event <> 'reopened' and (ro.reopened_at is null or e."at" >= ro.reopened_at or e.event = 'open')),
    ev as (
      select candidate_id,
        coalesce(case when coalesce(arg_max(event, "at") filter (where {is_outcome}), 'kept') = 'kept'
                      then arg_max(event, {rank}) filter (where {is_release}) end,
                 arg_max(event, "at") filter (where {is_outcome}), arg_max(event, {rank})) as status,
        arg_max(nullif(reason, ''), "at") filter (where {is_outcome}) as outcome_reason,
        arg_max(metric, "at") filter (where event = 'predicted') as predicted_metric,
        arg_max("before", "at") filter (where event = 'predicted') as predicted_before,
        arg_max("after", "at") filter (where event = 'predicted') as predicted_after,
        arg_max(basis, "at") filter (where event = 'predicted') as predicted_basis,
        max(pr_number) as pr_number,
        max(nullif(pr_url, '')) as pr_url,
        arg_max(nullif(version, ''), "at") filter (where nullif(version, '') is not null) as version,
        -- the reopening is activity too, though its row is not read above
        greatest(max("at"), coalesce(max(reopened_at), max("at"))) as last_event_at
      from ce group by candidate_id),
    -- the questions a candidate screened on `focus` answered: its effect is
    -- counted on those alone, on the base and with it, so both sides are the
    -- same questions
    fm as (select cr.candidate_id, a.qid
           from ({candidate_run}) cr
           join (select run_id from ({measurement_counted}) where rerun is null and selection = 'focus') m
             using (run_id)
           join ({answer}) a on a.run_id = cr.run_id
           where cr.role = 'candidate' group by all),
    -- one row per candidate, role and try: a try that measured the set in parts is their sum.
    -- `kept_confirm` is the confirm check of the kept edits: a draft, on every question.
    t as (
      select cr.candidate_id, case when cr.role = 'confirm' and m.draft then 'kept_confirm' else cr.role end as role,
        coalesce(nullif(m.side, ''), 'a') as side,
        sum(m.passed) as passed, sum(m.questions) as out_of, sum(m.total_ms) as total_ms,
        max(m.p50_ms) as p50_ms, max(m.p95_ms) as p95_ms,
        sum(coalesce(m.input_tokens, 0) + coalesce(m.output_tokens, 0)) as tokens,
        sum(m.answers_with_tokens) as token_answers
      from ({candidate_run}) cr
      -- a rerun answers a few chosen questions, not the set: not an effect
      join (select * from ({measurement_counted}) where rerun is null) m using (run_id)
      where cr.role not in ('baseline', 'candidate') or cr.candidate_id not in (select candidate_id from fm)
      group by all
      union all
      select cr.candidate_id, cr.role, coalesce(nullif(m.side, ''), 'a'),
        count(*) filter (where a.outcome = 'pass'), count(*), null, null, null,
        sum(coalesce(a.input_tokens, 0) + coalesce(a.output_tokens, 0)) filter (where a.input_tokens is not null),
        count(a.input_tokens)
      from ({candidate_run}) cr
      join (select * from ({measurement_counted}) where rerun is null) m using (run_id)
      join ({answer}) a on a.run_id = cr.run_id
      join fm on fm.candidate_id = cr.candidate_id and fm.qid = a.qid
      where cr.role in ('baseline', 'candidate')
      group by all
      -- the base on every question it answered: what a confirm is compared with
      union all
      select cr.candidate_id, 'baseline_every', coalesce(nullif(m.side, ''), 'a'), sum(m.passed), sum(m.questions), null,
        null, null, null, null
      from ({candidate_run}) cr
      join (select * from ({measurement_counted}) where rerun is null) m using (run_id)
      where cr.role = 'baseline'
      group by all),
    r as (
      select candidate_id,
        max(case when role = 'baseline' and side = 'a' then passed end) as base_a,
        max(case when role = 'baseline' and side = 'b' then passed end) as base_b,
        max(case when role = 'candidate' and side = 'a' then passed end) as cand_a,
        max(case when role = 'candidate' and side = 'b' then passed end) as cand_b,
        min(case when role = 'baseline' then passed end) as baseline_passed,
        max(case when role = 'baseline' then out_of end) as baseline_out_of,
        min(case when role = 'baseline_every' then passed end) as baseline_every_passed,
        max(case when role = 'baseline_every' then out_of end) as baseline_every_out_of,
        min(case when role = 'candidate' then passed end) as candidate_passed,
        max(case when role = 'candidate' then out_of end) as candidate_out_of,
        min(case when role in ('confirm', 'kept_confirm') then passed end) as confirm_passed,
        max(case when role in ('confirm', 'kept_confirm') then out_of end) as confirm_out_of,
        bool_or(role = 'kept_confirm') as confirmed_on_draft,
        max(case when role = 'baseline' then total_ms end) as baseline_total_ms,
        max(case when role = 'candidate' then total_ms end) as candidate_total_ms,
        max(case when role = 'confirm' then total_ms end) as confirm_total_ms,
        -- a replay in the numbers the latency goal is in: the typical row and the slowest 5%
        max(case when role = 'baseline' then p50_ms end) as baseline_p50_ms,
        max(case when role = 'baseline' then p95_ms end) as baseline_p95_ms,
        max(case when role = 'confirm' then p50_ms end) as confirm_p50_ms,
        max(case when role = 'confirm' then p95_ms end) as confirm_p95_ms,
        -- what an answer took in tokens (the answerer's, read and written), on the
        -- base and with the edit, over the same runs as its effect: shown beside
        -- the effect, never part of the keep rule
        sum(case when role = 'baseline' then tokens end) / nullif(sum(case when role = 'baseline' then token_answers end), 0)
          as baseline_tokens_per_answer,
        sum(case when role = 'candidate' then tokens end) / nullif(sum(case when role = 'candidate' then token_answers end), 0)
          as candidate_tokens_per_answer
      from t group by candidate_id),
    -- a latency candidate's measured effect: its latest valid confirm replay
    -- (not aborted, and a stored table answered some of it: one no table
    -- answered measured the model as it was), against the baseline replayed
    -- beside it (record.py names it after the confirm, with `b`), else a base
    -- replay earlier in the confirm's own workflow run (same server; the run's
    -- baseline, or one linked to no candidate), else the candidate's own
    -- baseline. `baseline_basis` says
    -- which: a baseline from another server session can differ by more than
    -- the change itself.
    lc as (select cr.candidate_id, arg_max(m.run_id, m.started_at) as confirm_run_id
           from ({candidate_run}) cr join ({measurement_counted}) m using (run_id)
           where cr.role = 'confirm' and m.usable_replay and coalesce(m.from_storage, 0) > 0
           group by cr.candidate_id),
    sr as (select lc.candidate_id, arg_max(s.run_id, s.started_at) as run_id
           from lc join ({measurement_counted}) c on c.run_id = lc.confirm_run_id
           join ({measurement_counted}) s on s.workflow_run_id = c.workflow_run_id and s.kind = 'latency'
             and s.run_id <> c.run_id and s.usable_replay and s.total_ms is not null
             -- a replay another candidate measured with its tables is not a base; a run's own
             -- baseline replay is, though candidate_run links it to its candidates as `baseline`
             and s.run_id not in (select run_id from ({candidate_run}) where role <> 'baseline')
             and s.started_at < c.started_at
           group by lc.candidate_id),
    lv as (select lc.candidate_id, lc.confirm_run_id, b.run_id as side_baseline_run_id,
             case when bc.run_id is not null then 'beside' when sr.run_id is not null then 'same_run' end
               as baseline_basis,
             c.test_package_words as confirm_test_package_words,
             c.total_ms as lv_confirm_total_ms, c.p50_ms as lv_confirm_p50_ms, c.p95_ms as lv_confirm_p95_ms,
             -- the thresholds the confirm replay compared with (record.py stores them from its summary.json)
             c.latency_band as confirm_latency_band, c.min_delta_ms as confirm_min_delta_ms,
             b.total_ms as lv_baseline_total_ms, b.p50_ms as lv_baseline_p50_ms, b.p95_ms as lv_baseline_p95_ms
           from lc join ({measurement_counted}) c on c.run_id = lc.confirm_run_id
           left join ({candidate_run}) bc on bc.candidate_id = lc.candidate_id and bc.role = 'beside_confirm'
             and bc.paired_with = lc.confirm_run_id
           left join sr on sr.candidate_id = lc.candidate_id
           left join ({measurement_counted}) b on b.run_id = coalesce(bc.run_id, sr.run_id)),
    -- whether a candidate's run is still going, and the last reason a step of it stored
    w as (select workflow_run_id, bool_or(status = 'running') as running,
            -- why the run stopped: the code its last workflow step was ended
            -- with (R end --reason). A command's own exit is not that.
            (list(nullif(reason, '') order by seq desc) filter (where not command))[1] as stop_reason
          from ({steps}) group by workflow_run_id),
    c as (select candidate_id, workflow_run_id, target, kind, n::varchar as n,
            nullif(title, '') as title, {candidate_title} as full_title
          from ({candidate})),
    j as (select c.*, ev.* exclude (candidate_id),
            r.* exclude (candidate_id, confirm_total_ms, confirm_p50_ms, confirm_p95_ms,
                         baseline_total_ms, baseline_p50_ms, baseline_p95_ms),
            lv.confirm_run_id, lv.side_baseline_run_id, lv.baseline_basis, lv.confirm_test_package_words,
            lv.confirm_latency_band, lv.confirm_min_delta_ms,
            case when c.kind = 'latency' then lv.lv_confirm_total_ms else r.confirm_total_ms end as confirm_total_ms,
            case when c.kind = 'latency' then lv.lv_confirm_p50_ms else r.confirm_p50_ms end as confirm_p50_ms,
            case when c.kind = 'latency' then lv.lv_confirm_p95_ms else r.confirm_p95_ms end as confirm_p95_ms,
            coalesce(lv.lv_baseline_total_ms, r.baseline_total_ms) as baseline_total_ms,
            case when lv.side_baseline_run_id is not null then lv.lv_baseline_p50_ms else r.baseline_p50_ms end
              as baseline_p50_ms,
            case when lv.side_baseline_run_id is not null then lv.lv_baseline_p95_ms else r.baseline_p95_ms end
              as baseline_p95_ms,
            c.candidate_id in (select candidate_id from fm) as screened_on_focus,
            (coalesce(ev.status, 'open') = 'open' and not coalesce(w.running, false)) as undecided,
            w.stop_reason
          from c left join ev using (candidate_id) left join r using (candidate_id)
          left join lv using (candidate_id)
          left join w using (workflow_run_id)),
    e as (select *,
      case when kind = 'quality' and coalesce(confirm_passed, candidate_passed) is not null then 'measured'
           when kind = 'latency' and confirm_total_ms is not null then 'measured'
           when predicted_after is not null then 'predicted' end as effect_kind
      from j)
    select candidate_id, target, coalesce(status, 'open') as status,
      baseline_tokens_per_answer, candidate_tokens_per_answer,
      candidate_tokens_per_answer / nullif(baseline_tokens_per_answer, 0) - 1 as token_change,
      coalesce(candidate_tokens_per_answer / nullif(baseline_tokens_per_answer, 0) - 1 > {token_rise}, false)
        as token_rise_large,
      case when undecided then 'stopped before it was decided'
           when status in ('dropped', 'undecided') and outcome_reason is not null
             then {status_label} || ': ' || {reason_label}
           -- kept from its confirm replay (lc: a usable replay a stored table answered)
           when kind = 'latency' and status = 'kept' and confirm_run_id is not null then '{kept_replayed}'
           else {status_label} end as status_label,
      undecided, case when undecided then {stop_reason_label} end as stop_reason_label,
      {kind_label} as kind_label, n, full_title as title,
      title is not null as titled,
      base_a, base_b, cand_a, cand_b,
      greatest(baseline_out_of, candidate_out_of) as out_of,
      outcome_reason as reason, {reason_label} as reason_words,
      predicted_metric, predicted_before, predicted_after, predicted_basis,
      pr_number, pr_url, version, last_event_at,
      baseline_passed, baseline_out_of, candidate_passed, candidate_out_of, confirm_passed, confirm_out_of,
      baseline_total_ms, candidate_total_ms, confirm_total_ms,
      baseline_p50_ms, baseline_p95_ms, confirm_p50_ms, confirm_p95_ms,
      confirm_run_id, side_baseline_run_id, baseline_basis, confirm_test_package_words,
      -- a latency change's noise allowance, as its confirm replay recorded it; empty on an older row
      confirm_latency_band as latency_band, confirm_min_delta_ms as min_delta_ms,
      effect_kind,
      screened_on_focus,
      case when effect_kind = 'measured' and confirmed_on_draft then 'confirm_check'
           when effect_kind = 'measured' and (confirm_passed is not null or confirm_total_ms is not null) then 'confirm'
           when effect_kind = 'measured' then 'candidate' end as effect_from,
      case when effect_kind = 'predicted' then (case when predicted_metric = 'usd_per_day' then 'usd' else 'ms' end)
           when kind = 'latency' then 'ms' else 'questions' end as effect_unit,
      case when effect_kind = 'predicted' then predicted_before
           when kind = 'latency' then baseline_total_ms
           -- a confirm answered every question: compare it with the base on every question
           when confirm_passed is not null then baseline_every_passed else baseline_passed end as effect_before,
      case when kind = 'quality' and effect_kind = 'measured'
           then (case when confirm_passed is not null then baseline_every_out_of else baseline_out_of end)
           end as effect_before_of,
      case when effect_kind = 'predicted' then predicted_after
           when kind = 'latency' then confirm_total_ms
           else coalesce(confirm_passed, candidate_passed) end as effect_after,
      case when kind = 'quality' and effect_kind = 'measured'
           then coalesce(confirm_out_of, candidate_out_of) end as effect_after_of
    from e"""

# One row per measurement: its headline numbers, defined once. A replay is
# in per-query numbers, each query counted as often as the workload says it
# runs (once, when no count was stored): the typical query (`p50_ms`), the
# time the slowest 5% take or exceed (`p95_ms`), and the shares that take
# under 1 second (`share_instant`) and over 5 seconds (`share_slow`). (A
# managed database refuses raw SQL that holds the word "query", so no SQL
# comment or string below says it.)
# Its `label` says which model it measured and which try it was, in words a
# person reads: "before any change · try 1 of 2", "with Quality change 1 · try 2
# of 2". The version it ran on is a column of its own, for the measurement's page. The app writes the time before it.
# The storage words (check, run a and b, the slice) are columns of their own,
# for the measurement's page; they are not in the label. `part` and `parts`
# number a try that measured the set in several sittings. The label needs no
# answer and no timing row, so what the app calls each measurement is read
# from here.
MEASUREMENT_LABELLED = """select m.* replace (coalesce(nullif(m.selection, ''), 'all') as selection), {kind_label} as kind_label,
      {selection_label} as selection_label,
      {reason_label} as selection_reason_label,
      -- the confirm check of the kept edits: a draft measured on every
      -- question, linked to the newest kept candidate as its confirm
      cf.confirm_run_id is not null as confirms_kept,
      (case when cf.confirm_run_id is not null then 'every kept change, on every question'
            when m.role = 'candidate' then 'with ' || coalesce(kn.name, 'a change')
            -- a candidate served as a package of its own, beside the untouched one
            when m.role = 'confirm' then 'with ' || coalesce(kn.name, 'a change') || ', its tables built'
            when m.rerun is not null then 'before ' || coalesce(kn.name, 'the change')
            -- the first run's baseline is the model before any change; a later run's starts from what
            -- earlier runs kept
            when m.role = 'baseline' and m.workflow_run_id = min(case when m.role = 'baseline' then m.workflow_run_id end)
                                                          over (partition by m.target, m.kind)
              then 'before any change'
            -- a later run's baseline is named by the first change the run tried on it
            when m.role = 'baseline' then 'before ' || coalesce(fc.first_change, 'this run''s change')
            else 'the model' end)
      || (case when m.kind = 'latency' then ' · replay'
               when m.rerun is not null then ' · rerun of chosen questions, round ' || m.rerun
                 -- a round asks its questions more than once: each repeat is told apart
                 || (case when count(*) over (partition by m.workflow_run_id, m.candidate_id, m.role, m.rerun) > 1
                     then ', repeat ' || row_number() over (partition by m.workflow_run_id, m.candidate_id, m.role, m.rerun order by m.started_at, m.run_id)
                          || ' of ' || count(*) over (partition by m.workflow_run_id, m.candidate_id, m.role, m.rerun) else '' end)
               when m.side = 'a' then ' · try 1 of ' || (1 + max(case when m.side = 'b' then 1 else 0 end)
                                                           over (partition by m.workflow_run_id, m.check_n))
               when m.side = 'b' then ' · try 2 of 2'
               else '' end)
      || (case when m.selection = 'focus' then ' · focus questions' else '' end)
      || (case when m.voided then ' · voided' else '' end) as label,
      {test_package} as test_package_words,
      case when nullif(m.slice, '') is not null then
        dense_rank() over (partition by m.workflow_run_id, m.check_n, m.side order by m.slice) end as part,
      case when nullif(m.slice, '') is not null then
        count(*) over (partition by m.workflow_run_id, m.check_n, m.side) end as parts,
      date_diff('second', m.started_at, m.ended_at) as seconds
    from ({measurement}) m
    left join ({candidate}) k on k.candidate_id = m.candidate_id
    left join (select candidate_id, {candidate_number} as name from ({candidate})) kn on kn.candidate_id = m.candidate_id
    left join (select workflow_run_id, kind, arg_min(name, candidate_id) as first_change
               from (select workflow_run_id, kind, candidate_id, {candidate_number} as name from ({candidate}))
               group by workflow_run_id, kind) fc on fc.workflow_run_id = m.workflow_run_id and fc.kind = m.kind
    left join (select workflow_run_id, origin as workflow_origin from ({workflow})) w
      on w.workflow_run_id = m.workflow_run_id
    left join (select distinct run_id as confirm_run_id from ({candidate_run}) where role = 'confirm') cf
      on cf.confirm_run_id = m.run_id and m.role = 'candidate'"""

# A measurement of a package other than its target (a candidate published as
# a test package beside the untouched one), in words; null otherwise.
TEST_PACKAGE_WORDS = """(case when nullif(m.package, '') is not null and m.package <> m.target
           then 'test package ' || m.package || coalesce(' ' || nullif(m.base_version, ''), '') end)"""

# The version a measurement ran on, in words: published, or a local package
# served from its folder (not published). A row from before `published` was
# recorded says only "version", unless its workflow ran hosted.
VERSION_WORDS = """(case when m.published = false
                then 'local ' || coalesce(nullif(m.base_version, ''), 'model') || ', not published'
           when m.published or w.workflow_origin = 'hosted'
                then 'published ' || coalesce(nullif(m.base_version, ''), 'model')
           else coalesce('version ' || nullif(m.base_version, ''), 'the model') end)"""

# A measurement as stored, with `full` defined once (C2 of the loop plan):
# the column record.full_measurement wrote, and for a row written before it
# existed the same test: no rerun, every question (an empty selection is
# `all`; `focus` is not), and run to the end (`complete`). Every reader that
# wants "the model's number" reads `full`, never its own copy of the test.
# A measurement voided by `R void --run` is `voided`, with who voided it,
# when and why. Its rows stay, and its own page shows them; every number,
# chart and "latest" leaves it out (`measurement_counted`, `answer_counted`,
# a check's `voided`, USABLE_REPLAY).
#
# Only the measurements the workflow named are read (FULL_INSTRUMENTS): a
# measurement box.py made alone is not a quality or a latency number. Their
# own sources read them (search_scorecards and the rest, below).
MEASUREMENT_READ = """select m.* replace (coalesce(m."full", m.rerun is null
        and coalesce(nullif(m.selection, ''), 'all') = 'all' and {complete}) as "full"),
      v.run_id is not null as voided, v.why as void_why, v."at" as voided_at, v."by" as voided_by
    from ({measurement_stored}) m
    left join ({measurement_void}) v on v.run_id = m.run_id
    where {full_instrument}"""

# What an answer's searches were, without the rows a box.py measurement
# wrote: box.py writes tool_call, search_target and search_hit rows under its
# measurement's id, and a box.py answer run copies the calls of a run R
# already recorded. A box's own rows stay in the stored table.
BOX_RUNS = """select run_id from ({measurement_stored}) where coalesce(measurement_id, '') = run_id"""
NOT_A_BOX_RUN = """select * from ({stored}) where run_id not in ({box_runs})"""

# An answer run's answers, read from its values: each verdict of the
# Scorecard the workflow made of the Measurement it named (its first; a
# Scorecard box.py made of it later is its own), with what the answerer did
# from the Measurement's item. One row per answer, in the columns the answer
# table had, so every view over answers reads them unchanged. The tries are
# separate runs, so `attempt` is 0. The verdict's and the item's facts are
# their own columns (score_answer.verdict_columns, measure_answer.item_summary).
ANSWER_FACTS = {
    "split": "v.split", "verdict": "v.judge_verdict",
    "passed": "(case when v.counts = false then null else (case v.outcome when 'pass' then true when 'fail' then false end) end)",
    "outcome": "v.outcome", "golden_revision": "v.golden_revision",
    "doubted": "coalesce(v.flags, '') like '%doubted%'", "no_golden": "v.no_golden",
    "final_query": "i.final_query", "answer_text": "i.answer_text", "judge_reason": "v.judge_reason",
    "seconds": "i.seconds", "turns": "i.turns", "tool_calls": "i.tool_calls",
    # what the answer cost, the answerer's and the judge's: none when neither is known (record.total)
    "cost_usd": ("round(case when i.cost_usd is null and v.judge_cost_usd is null then null "
                 "else coalesce(i.cost_usd, 0) + coalesce(v.judge_cost_usd, 0) end, 6)"),
    "input_tokens": "i.input_tokens", "output_tokens": "i.output_tokens",
    **{c: "v." + c for c in ("entities_required", "entities_delivered", "retrieval", "retrieval_recall",
                             "retrieval_recall_exact", "retrieval_needed", "retrieval_found", "model_gap",
                             "judge_votes", "judge_agree", "counts", "search_group")},
    "scorer": "coalesce(v.scorer, '')"}
# The Scorecard the workflow made of each Measurement it named: its first.
WORKFLOW_SCORECARDS = """select * from (select s.*, m.run_id as named_run, row_number() over (
        partition by s.measurement_id order by s."at", s.scorecard_id) as nth
      from ({scorecard}) s join ({measurement_stored}) m on m.measurement_id = s.measurement_id
      where s.instrument = 'answer' and m.run_id <> m.measurement_id) where nth = 1"""


# The columns of one answer, as every view over answers reads them.
ANSWER_COLUMNS = (
    ("run_id", "varchar"), ("workflow_run_id", "varchar"), ("target", "varchar"), ("qid", "varchar"),
    ("attempt", "integer"), ("split", "varchar"), ("verdict", "varchar"), ("passed", "boolean"),
    ("outcome", "varchar"), ("golden_revision", "varchar"), ("doubted", "boolean"), ("no_golden", "boolean"),
    ("final_query", "varchar"), ("answer_text", "varchar"), ("judge_reason", "varchar"), ("seconds", "double"),
    ("turns", "integer"), ("tool_calls", "integer"), ("cost_usd", "double"), ("input_tokens", "bigint"),
    ("output_tokens", "bigint"), ("entities_required", "varchar"), ("entities_delivered", "varchar"),
    ("retrieval", "varchar"), ("retrieval_recall", "double"), ("retrieval_recall_exact", "double"),
    ("retrieval_needed", "integer"), ("retrieval_found", "integer"), ("golden_sha", "varchar"),
    ("model_gap", "varchar"), ("scorer", "varchar"), ("judge_votes", "varchar"), ("judge_agree", "boolean"),
    ("case_sha", "varchar"), ("counts", "boolean"), ("search_group", "varchar"))


def answer_from_values() -> str:
    cols = [(c, t, None) for c, t in ANSWER_COLUMNS]
    own = {"run_id": "s.named_run", "workflow_run_id": "m.workflow_run_id", "target": "m.target", "qid": "v.qid",
           "attempt": "0", "golden_sha": "null", "case_sha": "null"}
    exprs = ["s.named_run || '|' || v.qid || '|0' as \"key\""] + [
        f'try_cast({own.get(c, ANSWER_FACTS.get(c))} as {t}) as "{c}"' for c, t, _ in cols]
    return ("select " + ",\n      ".join(exprs) + """
    from ({workflow_scorecards}) s
    join ({verdict}) v on v.scorecard_id = s.scorecard_id
    join ({measurement_stored}) m on m.run_id = s.named_run
    left join ({measurement_item}) i on i.run_id = s.named_run and i.qid = v.qid""")



# A latency replay's queries: each item of the replay Measurement the workflow
# named (R's, whose run_id is the run's name), in the columns Measure stored
# (boxes/measure_replay.item_summary). The SQL sources not yet in static Malloy
# read it; replays.malloy's `timing` is the same rows.
TIMING = """select i.run_id || '|' || i.qid as "key", i.run_id, m.workflow_run_id, m.target, i.qid as query_id,
      i.source_name, i.median_ms, i.max_ms, i.served_from, i.query_bytes as "bytes", i.rows_sha,
      i.rows_stable as stable, i.error_line as error, i.min_ms, i.query_text, i.times_run, i.table_id,
      i.ran_on as engine, i.tags, i.served_tier, i.served_mode, i.measured_on, i.served_by_stable, i.as_of_form,
      i.skipped, i.data_as_of, i.error_reason
    from ({measurement_item}) i join ({measurement_stored}) m on m.run_id = i.run_id
    where m.instrument = 'replay' and coalesce(m.measurement_id, '') <> m.run_id"""


# The measurements every number reads: none that was voided.
MEASUREMENT_COUNTED = """select * from ({measurement_totals}) where not voided"""
# The answers every count over questions reads: none of a voided measurement.
ANSWER_COUNTED = """select a.* from ({answer}) a
    where a.run_id not in (select run_id from ({measurement_void}))"""

# A measurement with its numbers. A try that measured the set in parts also
# carries the whole try: `try_passed` of `try_questions`, over its parts.
# What it took is in time, turns and tokens (the answerer's: everything it
# read, cache included, and everything it wrote); a replay's cost to the
# warehouse is in bytes read, once each (`bytes_once`) and as the workload
# runs them (`bytes_weighted`), with how many rows recorded bytes at all
# (`bytes_recorded`: a warehouse that reports none leaves them empty).
MEASUREMENT_TOTALS = """select m.*,
      a.questions, a.passed, a.scored as decided, a.questions - a.scored as not_scored, a.near, a.unsure,
      a.turns_total, a.input_tokens, a.output_tokens, a.answers_with_tokens,
      case when m.parts > 1 then sum(a.passed) over (partition by m.workflow_run_id, m.check_n, m.side) end
        as try_passed,
      case when m.parts > 1 then sum(a.questions) over (partition by m.workflow_run_id, m.check_n, m.side) end
        as try_questions,
      t.queries, t.total_ms, t.failed, t.p50_ms, t.p95_ms, t.share_instant, t.share_slow,
      t.bytes_once, t.bytes_weighted, t.bytes_recorded, t.from_storage,
      coalesce({usable}, false) as usable_replay
    from ({measurement_labelled}) m
    left join (select run_id, count(distinct qid) as questions,
                      count(*) filter (where outcome = 'pass') as passed,
                      count(*) filter (where {scored}) as scored,
                      count(*) filter (where outcome = 'near') as near,
                      count(*) filter (where outcome = 'unsure') as unsure,
                      sum(turns)::bigint as turns_total, sum(input_tokens)::double as input_tokens,
                      sum(output_tokens)::double as output_tokens, count(input_tokens) as answers_with_tokens
               from ({answer}) group by run_id) a using (run_id)
    left join (select run_id, count(*) as queries, sum(median_ms) as total_ms,
                      sum("bytes")::double as bytes_once, sum("bytes" * w)::double as bytes_weighted,
                      count("bytes") as bytes_recorded,
                      count(*) filter (where nullif(error, '') is not null) as failed,
                      count(*) filter (where regexp_matches(served_from, 'storage|database|extract')) as from_storage,
                      min(median_ms) filter (where median_ms is not null and cum >= 0.5 * tot) as p50_ms,
                      min(median_ms) filter (where median_ms is not null and cum >= 0.95 * tot) as p95_ms,
                      sum(w) filter (where median_ms < 1000) / nullif(max(tot), 0) as share_instant,
                      sum(w) filter (where median_ms > 5000) / nullif(max(tot), 0) as share_slow
               from (select *, coalesce(times_run, 1) as w,
                       sum(coalesce(times_run, 1)) over (partition by run_id order by median_ms nulls last
                         rows between unbounded preceding and current row) as cum,
                       sum(coalesce(times_run, 1)) filter (where median_ms is not null)
                         over (partition by run_id) as tot
                     from ({timing}))
               group by run_id) t using (run_id)"""

# One row per question of the set: its golden's kind and status, never its
# value. The set is the one the latest run measured: the target's newest
# `set_version`, and a row per `set_member` (its split and state are the
# member's). Each member's case and golden are the rows its hashes name
# (`case_sha`, `golden_sha`), at whatever revision; a member whose hash names
# no stored row takes the question's newest row, and a member with no case
# row at all is still a question of the set (its text is empty; the build
# refuses such a record, set_store.dangling_hashes). A case no member names
# is kept only when it is retired, or when its target has no set version (a
# record written before set versions were stored reads its case rows).
# Status, defined once for the app (set_store.effective_status is the same
# rule for a run): a golden that needs review, or one an agent repaired, is
# verified by an `accept` review of that revision, and invalid after a
# `reject`. `effective_status` is the same status with `no_golden` for a question that
# has no golden, and its words; `answers_right` and `answers_scored` count the
# question's answers over every measurement.
QUESTION_STATUS = """with v as (
      select target, set_sha from ({set_version})
      qualify row_number() over (partition by target order by "at" desc nulls last, set_sha desc) = 1),
    mem as (select s.* from ({set_member}) s join v using (target, set_sha)),
    mc as (select m.target, m.qid, m.split, m.state, m.golden_sha,
             coalesce(hc.content_sha, lc.content_sha) as case_pick
           from mem m
           left join ({case_every}) hc on hc.target = m.target and hc.qid = m.qid and hc.content_sha = m.case_sha
           left join ({case}) lc on lc.target = m.target and lc.qid = m.qid),
    c0 as (
      select ce.* replace (coalesce(ce."key", mc.target || '|' || mc.qid) as "key", mc.target as target,
                           mc.qid as qid, mc.split as split, mc.state as state),
        mc.golden_sha as member_golden_sha
      from mc left join ({case_every}) ce on ce.target = mc.target and ce.qid = mc.qid and ce.content_sha = mc.case_pick
      union all by name
      select lc.*, null::varchar as member_golden_sha from ({case}) lc
      where not exists (select 1 from mem where mem.target = lc.target and mem.qid = lc.qid)
        and (lc.state = 'retired' or lc.target not in (select target from v))),
    c as (select c0.* exclude (member_golden_sha), coalesce(gh.content_sha, gl.content_sha) as golden_pick
          from c0
          left join ({golden_every}) gh on gh.target = c0.target and gh.qid = c0.qid
            and gh.content_sha = c0.member_golden_sha
          left join ({golden}) gl on gl.target = c0.target and gl.qid = c0.qid)
    select q.*, {effective_label} as effective_status_label from (
    select c.* exclude (golden_pick), g.kind as golden_kind, g.revision as golden_revision, g.agree as golden_agree,
      g.derived_at as golden_derived_at,
      case when g.status in ('needs_review', 'repaired') and r.decision = 'accept' then 'verified'
           when g.status in ('needs_review', 'repaired') and r.decision = 'reject' then 'invalid'
           else g.status end as golden_status,
      case when g.qid is null then 'no_golden'
           when g.status in ('needs_review', 'repaired') and r.decision = 'accept' then 'verified'
           when g.status in ('needs_review', 'repaired') and r.decision = 'reject' then 'invalid'
           else coalesce(nullif(g.status, ''), 'no_golden') end as effective_status,
      coalesce(a.answers_right, 0) as answers_right, coalesce(a.answers_scored, 0) as answers_scored,
      coalesce(k.asks, 0) as asks, k.users, k.first_seen, k.last_seen
    from c
    left join ({golden_every}) g on g.target = c.target and g.qid = c.qid and g.content_sha = c.golden_pick
    left join ({review}) r on r.target = g.target and r.qid = g.qid and r.revision = g.revision
      and (nullif(r.golden_sha, '') is null or nullif(g.content_sha, '') is null or r.golden_sha = g.content_sha)
    left join (select target, qid, count(*) filter (where outcome = 'pass') as answers_right,
                      count(*) filter (where {scored}) as answers_scored
               from ({answer_counted}) group by target, qid) a on a.target = c.target and a.qid = c.qid
    left join (select target, qid, sum(asks) as asks, max(users) as users, min(first_seen) as first_seen,
                      max(last_seen) as last_seen
               from ({case_ask}) group by target, qid) k on k.target = c.target and k.qid = c.qid) q"""
EFFECTIVE_STATUS_LABEL = {"verified": "Verified", "needs_review": "Needs review", "provisional": "Provisional",
                    "repaired": "Repaired by an agent, scored, not reviewed yet",
                    "invalid": "Rejected in review", "no_golden": "No golden"}

# Every revision of every golden, with the review of it and the golden itself:
# its value, both derivation queries and what each returned. The app shows
# these to the person; only modelers can read this package. No script prints
# them, and an agent that edits the model never queries this source: it holds
# the holdout and test goldens (concepts.md, "Who reads which golden").
GOLDEN_HISTORY = """select g.target, g.qid, g.revision, g.target || '|' || g.qid || '|' || g.revision as revision_key,
      g.kind, g.status, g.agree, g.derived_at, g.data_as_of, g."at" as stored_at, g.workflow_run_id,
      g.value_json, g.canonical_query, g.verify_query, g.agreement_note, g.truth_package,
      g.needs_review_because, g.verified_by, g.golden_json, g.record_json,
      r.decision as review_decision, r.reviewer, r."at" as reviewed_at
    from ({golden_all}) g
    left join ({review}) r on r.target = g.target and r.qid = g.qid and r.revision = g.revision
      and (nullif(r.golden_sha, '') is null or nullif(g.content_sha, '') is null or r.golden_sha = g.content_sha)"""

# One row per version of the set a quality run measured: its counts, and
# when it was first and last measured. A check's two sides and a candidate's
# runs measured the same set when their measurements share a set_sha.
SET_VERSIONS = """select v.*, m.first_measured, m.last_measured, coalesce(m.measurements, 0) as measurements
    from ({set_version}) v
    left join (select target, set_sha, min(started_at) as first_measured, max(started_at) as last_measured,
                      count(*) as measurements
               from ({measurement}) where nullif(set_sha, '') is not null and not voided group by target, set_sha) m
      using (target, set_sha)"""

# A check or measurement of the model as it is, never an edit: a baseline, or
# a plain measure (measure-quality stores its check with no role). Its two
# runs measure one model, so their disagreement is noise (an A/A check).
def unedited(col: str) -> str:
    return f"coalesce({col}, '') in ('baseline', '')"


def complete(col: str) -> str:
    """A measurement that ran to the end (run.json's `status`). An incomplete
    or aborted run is stored, and its own page shows it, but it never joins a
    trend: its answers are a part of the set."""
    return f"{col} = 'complete'"


# A replay that measured something: its stored status is complete (Measure's
# measure_rules.run_status decides it, too many failed queries included), it
# has a typical time, and it was not voided.
USABLE_REPLAY = (f"m.kind = 'latency' and {complete('m.status')} and t.p50_ms is not null"
                 " and not m.voided")


# A candidate's statuses that mean it was kept: its change is in the model
# people use. The app's KEPT_STATUSES (words.js) is the same list.
KEPT = ("kept", *RELEASE_EVENTS)


def in_use(alias: str) -> str:
    """A check or measurement (`alias`) of the model people use: a baseline
    or plain measure, one linked to no candidate, or a candidate's that was
    kept. After a kept change, the candidate's own check (or a latency
    candidate's confirm replay) is the first measurement of the model in
    use, so "the latest" includes it; the replay of a change that was not
    kept is never the model in use. Reads the part `candidate_status`."""
    kept = ", ".join(f"'{k}'" for k in KEPT)
    kept_ids = f"(select candidate_id from {CTE.format('candidate_status')} where status in ({kept}))"
    return (f"(case when {alias}.role = 'candidate' then coalesce({alias}.candidate_id in {kept_ids}, false)"
            f" when coalesce({alias}.role, '') in ('baseline', '') then true"
            f" else nullif({alias}.candidate_id, '') is null or {alias}.candidate_id in {kept_ids} end)")


# The measured noise of each set: every VALID check of the model as it is
# (`unedited`: the model against itself, an A/A check), with the set and
# model its runs measured.
# The check and check_run rows store it; this only joins them to the set.
SET_NOISE = """select c.target, c.workflow_run_id, c.check_n, c.at, c.compared, c.flips, c.flip_low, c.flip_high,
      r.set_sha, r.model_key
    from ({check}) c
    join (select cr.workflow_run_id, cr.check_n, max(m.set_sha) as set_sha,
                 max(coalesce(nullif(m.content_hash, ''), m.base_version)) as model_key
          from ({check_run}) cr join ({measurement}) m on m.run_id = cr.run_id
          group by cr.workflow_run_id, cr.check_n) r using (workflow_run_id, check_n)
    where {unedited_c} and c.verdict = 'VALID' and not c.voided"""

# An answer is scored when its outcome is pass or fail (record.ANSWER_OUTCOMES):
# the pass rate is passes over these, as score_rules.pass_rate says. A near
# match, "judges not sure" (`unsure`) and an answer whose golden the judge says is
# wrong (`not_counted`) are none of them. Every count of scored answers here
# uses this, and record.split_counts the same.
SCORED = "outcome in ('pass', 'fail')"







# ---- Before and after, defined once ----
# "Before" is the first measurement in the record of the model people use,
# "after" the latest. The three parts below give the app that, for quality
# and for query time, with no arithmetic left to the page.

# `questions`: how many questions one try scored on the split. A rate over
# fewer than MIN_HEADLINE of them is never the app's headline.
MIN_HEADLINE = 10

# Each check on the questions people asked recently (concepts.md, "Recently
# asked"): the stored questions with an ask (`case_ask`) in the RECENT_DAYS
# days before the check, that the check scored. A question counts as passed
# when every try of the check that scored it passed. The headline (`n`,
# `passed`, and its Wilson range `low` to `high`) is over holdout and test
# only, the questions no edit was chosen from; beside it the same count over
# every split and over test alone, the share of the window's asks those
# headline questions hold, and a pass rate weighted by how many people asked
# each, a point estimate with no range. Every window holds different
# questions, so two checks are compared only by whether their ranges overlap.
RECENTLY_ASKED = """with k as (select k.workflow_run_id, k.target, k.check_n, k.role, k.candidate_id, k.verdict, k."at",
            {in_use_k} as in_use
          from ({check}) k where not k.voided),
    r as (select workflow_run_id, check_n, run_id from ({check_run})),
    q as (select r.workflow_run_id, r.check_n, a.qid, max(coalesce(nullif(a.split, ''), 'none')) as split,
            bool_and(a.outcome = 'pass') as passed
          from r join ({answer}) a on a.run_id = r.run_id
          where {scored_a} group by all),
    asked as (select k.workflow_run_id, k.check_n, ca.qid, sum(ca.asks)::bigint as asks, max(ca.users) as users
              from k join ({case_ask}) ca on ca.target = k.target
                and ca.last_seen >= k."at" - interval {days} day and ca.first_seen <= k."at"
              group by all),
    win as (select k.workflow_run_id, k.check_n, sum(ls.asks)::bigint as window_asks
            from k join ({log_sample}) ls on ls.target = k.target and ls.log_kind = 'questions'
              and ls.window_end >= k."at" - interval {days} day and ls.window_start <= k."at"
            group by all),
    j as (select asked.*, q.split, q.passed from asked join q using (workflow_run_id, check_n, qid)),
    t as (select k.workflow_run_id, k.target, k.check_n, k.role, k.candidate_id, k.verdict, k."at", k.in_use,
            count(j.qid) filter (where j.split in ('holdout', 'test')) as n,
            count(j.qid) filter (where j.split in ('holdout', 'test') and j.passed) as passed,
            count(j.qid) as all_n, count(j.qid) filter (where j.passed) as all_passed,
            count(j.qid) filter (where j.split = 'test') as test_n,
            count(j.qid) filter (where j.split = 'test' and j.passed) as test_passed,
            sum(j.asks) filter (where j.split in ('holdout', 'test'))::bigint as asks_covered,
            sum(j.users) filter (where j.split in ('holdout', 'test') and j.passed) * 1.0
              / nullif(sum(j.users) filter (where j.split in ('holdout', 'test')), 0) as users_rate
          from k left join j using (workflow_run_id, check_n) group by all)
    select t.*, t.workflow_run_id || '|' || t.check_n as recent_key, w.window_asks,
      t.asks_covered * 1.0 / nullif(w.window_asks, 0) as share_of_window_asks,
      t."at" - interval {days} day as window_start, t."at" as window_end, {days} as window_days,
      {low} as low, {high} as high, {all_low} as all_low, {all_high} as all_high,
      {test_low} as test_low, {test_high} as test_high
    from t left join win w using (workflow_run_id, check_n)"""

LOG_SAMPLES = """select ls.*, coalesce(c.questions, 0) as stored_questions_asked, coalesce(c.asks, 0) as stored_asks
    from ({log_sample}) ls
    left join (select sample_id, count(distinct qid) as questions, sum(asks)::bigint as asks
               from ({case_ask}) group by sample_id) c using (sample_id)"""

# Each question a quality decision read, in the columns the decision_question
# table had: the decision's reading of it (its role, how it moved in the
# score, the earlier kept edit it undoes), stored on the decision row as
# JSON, and its tries on each side from the Comparison the decision names.
# A try that did not pass is in `*_failed`; one that failed is in `*_fails`.
DECISION_QUESTION_FROM_VALUES = """select q.candidate_id || '|' || q."round" || '|' || q.qid as "key",
      q.candidate_id, q.workflow_run_id, q.target, q."round", q.qid, nullif(i.split, '') as split,
      q.role, (i.base_tries - i.base_passes)::integer as base_failed, i.base_tries::integer as base_attempts,
      (i.candidate_tries - i.candidate_passes)::integer as candidate_failed,
      i.candidate_tries::integer as candidate_attempts, q.moved, q.flip, q.flip_title,
      i.base_fails::integer as base_fails, i.candidate_fails::integer as candidate_fails
    from (select k.candidate_id, k.workflow_run_id, k.target, k."round", k.comparison_id,
                 json_extract_string(u.q, '$.qid') as qid, nullif(json_extract_string(u.q, '$.role'), '') as role,
                 nullif(json_extract_string(u.q, '$.moved'), '') as moved,
                 nullif(json_extract_string(u.q, '$.flip'), '') as flip,
                 nullif(json_extract_string(u.q, '$.flip_title'), '') as flip_title
          from ({decision}) k, (select unnest(json_extract(k.questions_json, '$[*]')) as q) u
          where k.instrument = 'answer' and nullif(k.questions_json, '') is not null) q
    left join ({comparison_item}) i on i.comparison_id = q.comparison_id and i.qid = q.qid"""

# For each candidate and question: the keep rule's evidence as its latest
# round stored it (DECISION_QUESTION_FROM_VALUES), never worked out again
# here: failures out of attempts on the base and on the candidate, and the
# question's role, and what it did in the score (`moved`: gained, lost or
# same) and the earlier kept edit it undoes (`flip`). `decision_statistic`
# (the rise in the pass rate over every working question), `decision_result`, and the round's
# gained, lost and net counts, the triggers that asked the conductor for
# judgement and the conductor's explanation, are that round's.
# The failed answer and its judge's reason come from the candidate's runs.
CANDIDATE_EVIDENCE = """select d.*, d.candidate_id || '|' || d.qid as evidence_key, c.question,
      d.role = 'target' as is_target, d.role = 'regression' as regression, d.moved = 'lost' as lost,
      -- the question by question comparison, over passes and fails (a near
      -- match or judges not sure is a try that is neither): fixed (failed and
      -- never passed before, passed and never failed with it, or an unstable
      -- target that passed at least compare_rules.REGRESSION_TRIES tries with
      -- it and failed none), regressed (the keep rule's regression), unstable
      -- (passed some tries and failed others, on either side), or same
      case when d.role = 'regression' then 'regressed'
           when d.base_fails > 0 and d.base_attempts - d.base_failed = 0
                and d.candidate_fails = 0 and d.candidate_attempts - d.candidate_failed > 0 then 'fixed'
           when d.role = 'unstable' and d.candidate_fails = 0
                and d.candidate_attempts - d.candidate_failed >= {stable_tries} then 'fixed'
           when (d.base_fails > 0 and d.base_attempts - d.base_failed > 0)
                or (d.candidate_fails > 0 and d.candidate_attempts - d.candidate_failed > 0) then 'unstable'
           else 'same' end as change,
      k.statistic as decision_statistic, k.result as decision_result,
      k.gained as decision_gained, k.lost as decision_lost, k.net as decision_net,
      k.explain_triggers as decision_triggers, k.explanation as decision_explanation,
      f.failed_answer_key, f.failed_judge_reason
    from (select * from ({decision_question})
          qualify "round" = max("round") over (partition by candidate_id)) d
    left join ({decision}) k on k.candidate_id = d.candidate_id and k."round" = d."round"
      and k.instrument = 'answer'
    left join ({case}) c on c.qid = d.qid and c.target = d.target
    left join (select cr.candidate_id, a.qid, arg_max(a."key", a.run_id) as failed_answer_key,
                      arg_max(a.judge_reason, a.run_id) as failed_judge_reason
               from ({candidate_run}) cr join ({answer}) a on a.run_id = cr.run_id
               where cr.role = 'candidate' and a.outcome = 'fail'
               group by all) f on f.candidate_id = d.candidate_id and f.qid = d.qid"""

# Every number the runs table shows for one workflow run, computed once.
# A quality number counts only from a VALID check of every question (a focus
# check answered fewer); the baseline check of an improve run is carried
# whatever its verdict, to be shown marked. A replay is in per-row numbers,
# the lowest when the run replayed more than once. `steps_stopped` counts
# workflow steps that stopped or recorded no end; a command that failed
# inside a workflow that went on is not one. `workflows_done` counts the
# workflow steps that ended done; with no check, replay, candidate, log
# sample or simulated option beside it, a run did nothing.
RUN_FACTS = """select w.workflow_run_id,
      k.quality_low, k.quality_high, k.quality_out_of, coalesce(k.checks_valid, 0) as checks_valid,
      coalesce(k.checks_invalid, 0) as checks_invalid, coalesce(k.checks_unverified, 0) as checks_unverified,
      coalesce(k.checks_total, 0) as checks_total,
      k.baseline_low, k.baseline_high, k.baseline_out_of, coalesce(k.baseline_valid, 0) as baseline_valid,
      coalesce(k.baseline_checks, 0) as baseline_checks,
      m.latency_total_ms, m.latency_queries, m.latency_p50_ms, m.latency_p95_ms, m.latency_run_id, m.measured_hosts,
      coalesce(m.measurements_taken, 0) as measurements_taken,
      coalesce(f.flip_total, 0) as flip_total,
      coalesce(s.steps_stopped, 0) as steps_stopped, coalesce(s.steps_running, 0) as steps_running,
      coalesce(s.workflows_done, 0) as workflows_done,
      coalesce(ls.samples, 0) as samples, coalesce(ls.sampled, 0) as questions_sampled,
      coalesce(o.options_scored, 0) as options_scored, coalesce(o.options_faster, 0) as options_faster,
      coalesce(o.options_over_budget, 0) as options_over_budget
    from ({workflow}) w
    left join (select workflow_run_id,
                 min(least(passed_a, passed_b)) filter (where verdict = 'VALID' and selection = 'all') as quality_low,
                 max(greatest(passed_a, passed_b)) filter (where verdict = 'VALID' and selection = 'all') as quality_high,
                 max(cases) filter (where verdict = 'VALID' and selection = 'all') as quality_out_of,
                 count(*) filter (where verdict = 'VALID') as checks_valid,
                 count(*) filter (where verdict = 'INVALID') as checks_invalid,
                 count(*) filter (where verdict = 'unverified') as checks_unverified,
                 count(*) as checks_total,
                 min(least(passed_a, passed_b)) filter (where role = 'baseline') as baseline_low,
                 max(greatest(passed_a, passed_b)) filter (where role = 'baseline') as baseline_high,
                 max(cases) filter (where role = 'baseline') as baseline_out_of,
                 count(*) filter (where role = 'baseline' and verdict = 'VALID') as baseline_valid,
                 count(*) filter (where role = 'baseline') as baseline_checks
               from ({check_labelled}) where not voided group by workflow_run_id) k using (workflow_run_id)
    -- a run's latency is its latest replay that measured something: not
    -- aborted, and fewer than half of its queries failed (one where most
    -- failed timed the few that ran, and is no headline)
    left join (select workflow_run_id, count(*) as measurements_taken,
                 arg_max(run_id, started_at) filter (where usable_replay) as latency_run_id,
                 arg_max(total_ms, started_at) filter (where usable_replay) as latency_total_ms,
                 arg_max(queries, started_at) filter (where usable_replay) as latency_queries,
                 arg_max(p50_ms, started_at) filter (where usable_replay) as latency_p50_ms,
                 arg_max(p95_ms, started_at) filter (where usable_replay) as latency_p95_ms,
                 -- where its measurements ran, from the rows that say (`host`): one
                 -- run may replay here and on a host
                 string_agg(distinct nullif(host, ''), '|' order by nullif(host, '')) as measured_hosts
               from ({measurement_counted}) group by workflow_run_id) m using (workflow_run_id)
    left join (select workflow_run_id, count(*) as flip_total from ({flip}) group by workflow_run_id) f
      using (workflow_run_id)
    left join (select workflow_run_id,
                 count(*) filter (where not command and status in ('stopped', 'lost')) as steps_stopped,
                 count(*) filter (where status = 'running') as steps_running,
                 count(*) filter (where not command and status = 'done') as workflows_done
               from ({steps}) group by workflow_run_id) s using (workflow_run_id)
    left join (select workflow_run_id, count(*) as samples, sum(sampled)::bigint as sampled
               from ({log_sample}) group by workflow_run_id) ls using (workflow_run_id)
    left join (select workflow_run_id, count(*) as options_scored,
                 count(*) filter (where faster_queries > 0) as options_faster,
                 count(*) filter (where build_ms_per_day > max_build_ms_per_day) as options_over_budget
               from ({option}) where "option" <> 'baseline' group by workflow_run_id) o using (workflow_run_id)"""

# One row per workflow run, with its title: the workflows it ran, in order.
# Its numbers are RUN_FACTS, a source of their own that only the runs table
# joins, so a list that needs a run's title does not pay for its numbers.
WORKFLOW_NAMED = """select w.*, coalesce(t.title, 'Run') as title, e.ended_at
    from ({workflow}) w
    left join (select workflow_run_id,
                      string_agg(case when before is null then task_label else lower(task_label) end,
                                 ', then ' order by seq) as title
               from (select workflow_run_id, seq, task, {task_label} as task_label,
                            lag(task) over (partition by workflow_run_id order by seq) as before
                     from ({steps}) where not command)
               where before is distinct from task
               group by workflow_run_id) t using (workflow_run_id)
    left join (select workflow_run_id, max(coalesce(ended_at, started_at)) as ended_at
               from ({steps}) group by workflow_run_id) e using (workflow_run_id)"""

# What the app calls each run, measurement, question and candidate: one row
# a thing, in one answer, so the app asks once before it draws anything.
NAMES = """select n.*, n.what || '|' || n.target || '|' || n.id as name_key from (
    select 'run' as what, workflow_run_id as id, title as label, null::varchar as workflow_run_id,
      null::varchar as kind, started_at as "at", target
    from ({workflow_named})
    union all
    select 'measurement', run_id, label, workflow_run_id, kind, started_at, target from ({measurement_labelled})
    union all
    select 'question', qid, question, null, null, null, target from ({case})
    union all
    select 'candidate', candidate_id, {candidate_title}, workflow_run_id, kind, null, target from ({candidate})) n"""

# One workflow run as a timeline, oldest first: each step, each check as it
# was compared and each move of a candidate, in plain words, and the page a
# row opens. A step's label is the one record.py stored; a step with no label
# takes its measurement's label, or says it has none.
TIMELINE = """select t.*, w.target, t.workflow_run_id || '|' || t.what || '|' || t.row_id as timeline_key from (
    select s.workflow_run_id, s.started_at as "at", s.ended_at,
      case when s.command then 'step' else 'stage' end as what, s.seq::varchar as row_id, s.seq as seq,
      -- the step that took a measurement takes the measurement's label, so
      -- the storage words in the label R stored for it do not show; a try
      -- of it that failed first says so; any other command on the same
      -- measurement (a diagnosis) keeps its own label
      case when m.run_id is not null and s.measures then 'Measured ' || m.label
           when m.run_id is not null and s.status = 'retried' then 'First attempt to measure ' || m.label
           else coalesce(s.label, case when not s.command then {task_label}
                                       else 'A command (this run did not store which)' end) end as label,
      case when s.measures and m.kind = 'quality' and m.questions is not null
             then m.passed || ' of ' || m.questions || ' right'
                  || (case when m.parts > 1 then ' (part ' || m.part || ' of ' || m.parts || ' of the set)' else '' end)
           end as detail,
      -- a replay's numbers, for the app to write its detail from
      case when s.measures then m.p50_ms end as p50_ms, case when s.measures then m.p95_ms end as p95_ms,
      case when s.measures then m.queries end as queries, case when s.measures then m.failed end as failed,
      s.status, s.status_label, s.reason_label as reason,
      case when m.run_id is not null then 'measurement' end as opens, m.run_id as opens_id,
      -- a command the run did not name: the app folds these away
      (s.command and s.label is null and not coalesce(s.measures, false) and s.status <> 'retried') as unnamed,
      -- a try measured in parts: its place and the whole try, for the app to show the parts as one
      case when s.measures then m.check_n end as check_n, case when s.measures then m.side end as side,
      case when s.measures then m.part end as part, case when s.measures then m.parts end as parts,
      case when s.measures then m.try_passed end as try_passed,
      case when s.measures then m.try_questions end as try_questions,
      case when s.measures then m.label end as measurement_label
    from (select *, (nullif(run_id, '') is not null and row_number() over (
                       partition by workflow_run_id, run_id order by (status = 'done') desc, seq) = 1) as measures
          from ({steps_labelled})) s
    left join ({measurement_totals}) m on m.run_id = s.run_id
    union all
    select k.workflow_run_id, k."at", null, 'check', k.check_n::varchar, null,
      'Compared the two tries on ' || (case when cf.run_id is not null then
            'every question, with the kept changes' else (case coalesce(k.role, '')
          when 'baseline' then 'the model before the change'
          when 'candidate' then coalesce(kcn.name, 'the change')
          when 'confirm' then 'the published version' else 'the model' end) end),
      coalesce(k.passed_a::varchar, '?') || ' and ' || coalesce(k.passed_b::varchar, '?') || ' of '
        || coalesce(k.cases::varchar, '?') || ' right'
        || (case when coalesce(k.flips, 0) > 0 then ', ' || k.flips || ' flipped' else '' end)
        || (case when nullif(k.failed_test, '') is not null then '; not a valid number: ' || {test_words} else '' end),
      null, null, null, null,
      k.verdict, k.verdict, null, 'measurement', k.first_run,
      false, null, null, null, null, null, null, null
    from ({check}) k
    left join ({candidate}) kc on kc.candidate_id = k.candidate_id
    left join (select candidate_id, {candidate_number} as name from ({candidate})) kcn on kcn.candidate_id = k.candidate_id
    left join (select distinct run_id from ({candidate_run}) where role = 'confirm') cf
      on cf.run_id = k.first_run
    union all
    select e.workflow_run_id, e."at", null, 'candidate', e.candidate_id || ' ' || e.event, null,
      coalesce(cn.name, 'A change') || ' ' || (case e.event
          when 'open' then 'opened' when 'predicted' then 'predicted' when 'pr_opened' then 'in a pull request'
          when 'merged' then 'merged' when 'published' then 'published'
          when 'kept' then (case when e.next_outcome is not null and e.next_outcome <> 'kept'
            then 'kept at first; set aside at ' || strftime(try_cast(e.next_at as timestamp), '%H:%M')
                 || ' when a later check said ' || coalesce({next_reason_words}, 'not kept')
            when c.kind = 'latency' then 'kept, built and checked by a replay' else 'kept by the keep rule' end)
          when 'dropped' then (case when e.prev_outcome = 'kept' then 'set aside, not kept' else 'tried, not kept' end)
            || coalesce(': ' || {reason_words}, '')
          when 'undecided' then 'undecided: ' || coalesce({reason_words}, 'it settled nothing')
          when 'reopened' then 'reopened: what it was decided on changed'
          else e.event end),
      case e.event when 'open' then c.title
                   when 'reopened' then e.reason
                   when 'pr_opened' then e.pr_url when 'published' then nullif(e.version, '') end,
      null, null, null, null,
      e.event, (case when e.event = 'kept' and e.next_outcome is not null and e.next_outcome <> 'kept' then 'kept at first, then set aside'
                     when e.prev_outcome = 'kept' and e.event = 'dropped' then 'set aside, not kept'
                     else {event_label} end), null, 'candidate', e.candidate_id,
      false, null, null, null, null, null, null, null
    -- A candidate may be checked by a replay more than once, and the latest outcome is its status (record.py
    -- EVENTS). An earlier outcome a later one overturned says so, so the timeline never reads kept, then not kept.
    from (select *,
            case when {is_outcome} then lead(event) over (partition by candidate_id, {is_outcome} order by "at") end as next_outcome,
            case when {is_outcome} then lead("at") over (partition by candidate_id, {is_outcome} order by "at") end as next_at,
            case when {is_outcome} then lead(reason) over (partition by candidate_id, {is_outcome} order by "at") end as next_reason,
            case when {is_outcome} then lag(event) over (partition by candidate_id, {is_outcome} order by "at") end as prev_outcome
          from ({candidate_event})) e
    left join ({candidate}) c on c.candidate_id = e.candidate_id
    left join (select candidate_id, {candidate_number} as name from ({candidate})) cn on cn.candidate_id = e.candidate_id) t
    left join (select workflow_run_id, target from ({workflow})) w using (workflow_run_id)"""

# An answer as the history reads it: a person's override (record.py's
# answer_override) replaces the judge's outcome, and its scorer reads
# `person`; the judge's own outcome stays beside it.
ANSWER_WITH_OVERRIDE = """select a.* replace (
        coalesce(o.outcome, a.outcome) as outcome,
        case when o.outcome is null then a.passed else o.outcome = 'pass' end as passed,
        case when o.outcome is null then a.scorer else 'person' end as scorer,
        coalesce(o.search_group, a.search_group) as search_group),
      a.outcome as judge_outcome, o.reviewer as overridden_by, o.reason as override_reason
    from ({answer_stored}) a
    left join ({answer_override}) o on o.run_id = a.run_id and o.qid = a.qid and o.attempt = a.attempt"""
# A check as the pages read it, from the stored Check (record.SCHEMA["check"]):
# its result in R's words (VALID, INVALID, unverified), the reasons it failed
# comma-joined, and its numbers. The runs, the splits and the flips below are
# read from the same Check and from its flip Findings.
CHECK_FROM_VALUES = """select k.workflow_run_id || '|' || k.check_n as "key", k.workflow_run_id, k.target, k.check_n,
      k.role, k.candidate_id,
      case k.result when 'valid' then 'VALID' when 'invalid' then 'INVALID' else k.result end as verdict,
      k.reasons as failed_test, k.cases, k.unscored, k.no_golden, k.doubted, k.compared, k.flips,
      k.run_failed_flips, k.passed_a, k.passed_b, k."at", k.flip_low, k.flip_high
    from ({check_value}) k"""
# Each side's runs of a check, in order (`position`): the rows Store writes
# beside the Check (check_try_run).
CHECK_RUN_FROM_VALUES = """select * from ({check_try_run})"""
# A flip with its class: the flip classifier's Finding about one pair (code
# `flip`), whose one item names both tries, their verdicts and the check.
FLIP_FROM_VALUES = """select i.run_a || '|' || i.run_b || '|' || i.qid as "key", d.workflow_run_id, d.target, i.check_n,
      i.run_a, i.run_b, i.qid, i.split, i.verdict_a, i.verdict_b, d.cause, coalesce(i.dimension, '') as dimension
    from ({finding}) d join ({finding_item}) i on i.finding_id = d.finding_id
    where d.code = 'flip'"""
CHECK_WITH_RUNS = """select k.*, r.run_a, r.run_b, r.first_run, coalesce(r.voided, false) as voided from ({check_stored}) k
    left join (select workflow_run_id, check_n,
                      -- a check one of whose runs was voided counts in no number
                      bool_or(run_id in (select run_id from ({measurement_void}))) as voided,
                      string_agg(run_id, ',' order by "position") filter (where side = 'a') as run_a,
                      string_agg(run_id, ',' order by "position") filter (where side = 'b') as run_b,
                      arg_min(run_id, "position") filter (where side = 'a') as first_run
               from ({check_run}) group by all) r using (workflow_run_id, check_n)"""
# `run_caveat`: its workflow run's caveat (`R caveat`), so a candidate's page
# and its mark on a chart say it too.
#
# A candidate the boxes recorded (it names its base subject) is a change the
# quick check tried. It is one of these only once a full measurement of it
# exists (a candidate_run row); until then the search loop's sources show it.
CANDIDATE_WITH_TARGETS = """select c.*, t.target_qids, w.run_caveat from ({candidate_stored}) c
    left join (select candidate_id, string_agg(qid, ',' order by qid) as target_qids
               from ({candidate_target}) group by candidate_id) t using (candidate_id)
    left join (select workflow_run_id, nullif(trim(caveat), '') as run_caveat from ({workflow})) w
      using (workflow_run_id)
    where nullif(c.base_subject_id, '') is null
       or c.candidate_id in (select candidate_id from ({candidate_run}))"""

# A check with why it failed in words.
# A check's selection is its first measurement's: run a and run b answer the
# same questions. An old check reads as `all`.
CHECK_LABELLED = """select k.*, {test_words} as failed_test_words, coalesce(m.selection, 'all') as selection
    from ({check}) k
    left join (select run_id, selection from ({measurement_labelled})) m on m.run_id = k.first_run"""

# What the set's questions need from the model: one row per question and entity
# its golden requires (`answer.entities_required`, `kind:source:field`), with how
# often retrieval delivered it to the answerer. Only questions still measured.
ENTITY_NEEDS = """select n.*, c.split, c.question, n.target || '|' || n.qid || '|' || n.entity as need_key
    from (select target, qid, entity, split_part(entity, ':', 1) as kind,
                 split_part(entity, ':', 2) as source_name, nullif(split_part(entity, ':', 3), '') as field,
                 count(*) as answered, count(*) filter (where list_contains(delivered, entity)) as delivered
          -- each entity trimmed, with no lambda: DuckDB 1.5 warns that the arrow lambda is going away
          from (select target, qid,
                       regexp_split_to_array(trim(coalesce(entities_delivered, '')), '[[:space:]]*,[[:space:]]*')
                         as delivered,
                       trim(unnest(string_split(entities_required, ','))) as entity
                from ({answer_counted}) where coalesce(entities_required, '') != '')
          where entity != ''
          group by all) n
    left join ({case}) c on c.target = n.target and c.qid = n.qid
    where coalesce(c.state, 'selected') = 'selected'"""

# The targets: every package the list names (record.py's `target` table, its
# latest revision), and every package with stored history, listed or not. A
# loop is on only for a listed target with that loop switched on. When each
# loop last ran is read from the runs themselves (a workflow step of that kind),
# never stored, so it cannot go stale. `<loop>_running`: a step of that kind is
# running (one that started more than LOST_AFTER_HOURS ago and never ended is
# lost, not running). `<loop>_turn_at` orders the targets for the next run: never
# run first, then the one run longest ago.
QUALITY_KINDS = "('measure_quality', 'improve_quality')"
LATENCY_KINDS = "('measure_latency', 'improve_latency')"
# The runs that end by publishing the target's draft. They publish one at a
# time per environment: see the publish_queue view.
IMPROVE_KINDS = "('improve_quality', 'improve_latency')"
TARGETS = f"""with seen as (select target from ({{workflow}}) union select target from ({{case}})),
    l as (select target,
            max(started_at) filter (where not command and kind in {QUALITY_KINDS}) as last_quality_run_at,
            max(started_at) filter (where not command and kind in {LATENCY_KINDS}) as last_latency_run_at,
            bool_or(status = 'running' and kind in {QUALITY_KINDS}) as quality_running,
            bool_or(status = 'running' and kind in {LATENCY_KINDS}) as latency_running,
            min(started_at) filter (where status = 'running' and kind in {IMPROVE_KINDS}) as improve_running_since
          from ({{steps}}) group by target),
    t as (select * from ({{target}}))
    select coalesce(t.target, s.target) as target, t.environment,
      coalesce(t.environment, '') || '|' || coalesce(t.target, s.target) as target_key,
      (t.target is not null and not coalesce(t.removed, false)) as listed,
      (coalesce(t.quality, false) and not coalesce(t.removed, false)) as quality_on,
      (coalesce(t.latency, false) and not coalesce(t.removed, false)) as latency_on,
      t.changed_by, t."at" as changed_at,
      l.last_quality_run_at, l.last_latency_run_at,
      coalesce(l.quality_running, false) as quality_running, coalesce(l.latency_running, false) as latency_running,
      l.improve_running_since,
      coalesce(l.last_quality_run_at, timestamp '1970-01-01') as quality_turn_at,
      coalesce(l.last_latency_run_at, timestamp '1970-01-01') as latency_turn_at,
      greatest(coalesce(l.last_quality_run_at, timestamp '1970-01-01'),
               coalesce(l.last_latency_run_at, timestamp '1970-01-01')) as last_run_at
    from t full join seen s on s.target = t.target
    left join l on l.target = coalesce(t.target, s.target)
    where coalesce(t.target, s.target) is not null"""

# What needs a person, counted: one row per kind of thing, with the page that lists it.
ATTENTION = """with t as (select target from ({workflow}) union select target from ({case})
               union select target from ({kind_status})),
    n as (
      select target, 'goldens' as what, count(*) as n from ({question_status})
      where effective_status in ('needs_review', 'repaired') and state = 'selected' group by target
      union all
      select target, 'no_golden', count(*) from ({question_status})
      where effective_status in ('no_golden', 'provisional', 'invalid') and state = 'selected' group by target
      union all
      select target, 'invalid_checks', count(*) from ({check}) where verdict = 'INVALID' group by target
      union all
      -- by its final outcome: a step stopped and then begun again and finished is not one. Nor is a
      -- stop a later run of the same loop (quality, latency) finished past: that run redid the work.
      select k.target, 'stopped', count(*) from ({kind_status}) k where k.status in ('stopped', 'lost')
        and not exists (select 1 from ({kind_status}) l where l.target = k.target and l.status = 'done'
          and l.workflow_run_id > k.workflow_run_id and split_part(l.kind, '_', 2) = split_part(k.kind, '_', 2))
        group by k.target
      union all
      select target, 'open_candidates', count(*) from ({candidate_status}) where undecided group by target)
    select t.target, a.what, a.label, a.todo, a.loop, a.opens, coalesce(n.n, 0) as n, t.target || '|' || a.what as attention_key
    from t cross join (values
        ('goldens', 'Right answers that need a person to review them', 'Check each right answer, then accept or reject it.', 'quality', 'questions'),
        ('no_golden', 'Selected questions with no usable right answer', 'Work out a right answer for each, or retire the question.', 'quality', 'questions'),
        ('invalid_checks', 'Checks that came out invalid', 'Open the run to see why, then measure again.', 'quality', 'runs'),
        ('stopped', 'Runs that stopped early and were not run again', 'Open each to see why it stopped, then start it again.', 'both', 'runs'),
        ('open_candidates', 'Changes a run stopped before deciding', 'Decide each one, or start its run again.', 'both', 'candidates')) a(what, label, todo, loop, opens)
    left join n on n.target = t.target and n.what = a.what"""

# The set over time: one row per day, workflow run and kind of change.
# `added`: questions stored for the first time (their first revision);
# `retired` and `selected_again`: a later revision of a question that changed
# its state; `golden_revised`: a golden stored again with a higher revision;
# `golden_accepted` and `golden_rejected`: a person's review.
SET_EVENTS = """select e.*, e.target || '|' || e.on_day::varchar || '|' || coalesce(e.workflow_run_id, '') || '|'
      || e.what || '|' || coalesce(e.source, '') as event_key
    from (
    select target, "at"::date as on_day, workflow_run_id, 'added' as what, max(source) as source, count(*) as n
    from ({case_all}) where revision = 1 or revision is null group by target, "at"::date, workflow_run_id,
      coalesce(source, '')
    union all
    select target, "at"::date, workflow_run_id, case when state = 'retired' then 'retired' else 'selected_again' end,
      null, count(*)
    from (select *, lag(state) over (partition by target, qid order by revision) as before from ({case_all}))
    where revision > 1 and before is distinct from state group by all
    union all
    select target, "at"::date, workflow_run_id, 'golden_revised', null, count(*)
    from ({golden_all}) where revision > 1 group by all
    union all
    select target, "at"::date, workflow_run_id,
      case decision when 'accept' then 'golden_accepted' else 'golden_rejected' end, null, count(*)
    from ({review}) group by all) e"""

# How many questions each workflow run measured: the most any one of its
# checks compared, so a change in the score can be told from a change in the set.
SET_MEASURED = """select k.workflow_run_id, max(k.target) as target, min(k."at") as "at", max(k.cases) as questions,
      max(k.cases) - max(coalesce(k.no_golden, 0)) as scorable
    from ({check}) k group by k.workflow_run_id"""

# Each target's newest price card (record.py's `price_card`), `basis`
# `price_card`: what cost.malloy prices a replayed row and an option with. A
# target with history and no card is priced at public list prices
# (costmodel.LIST_PRICES), `basis` `list_price`.
PRICES = """with card as (select * from ({price_card})
      qualify row_number() over (partition by target order by "at" desc nulls last, workflow_run_id desc) = 1)
    select card.*, coalesce(nullif(card.price_basis, ''), 'price_card') as basis from card
    union all by name
    select t.target, {list_prices}, 'list_price' as basis
      from (select target from ({workflow}) union select target from ({timing})
            union select target from ({option})) t
      where t.target is not null and t.target not in (select target from card where target is not null)"""

# The search loop (boxes/, reference/boxes.md). Its measurements are left out
# of every quality number (FULL_INSTRUMENTS); these read them on their own.
#
# Each search Scorecard with its found share: `ready` or `shaky` is found
# (boxes/search_loop.FOUND), over every item and over the working items, the
# ones not held out (a workload item's split).
SEARCH_SCORECARDS = """select s.*, s.ready + s.shaky as found, (s.ready + s.shaky) * 1.0 / nullif(s.items, 0) as found_share,
      w.working_items, w.working_found, w.working_found * 1.0 / nullif(w.working_items, 0) as working_found_share,
      b.content_hash
    from ({scorecard}) s
    left join (select v.scorecard_id, count(*) as working_items,
                      count(*) filter (where v.status in ('ready', 'shaky')) as working_found
               from (select * from ({verdict}) where instrument = 'search') v
               join (select scorecard_id, workload_id from ({scorecard})) k using (scorecard_id)
               left join ({workload_item}) i on i.workload_id = k.workload_id and i.qid = v.qid
               where coalesce(json_extract_string(i.item_json, '$.split'), '') not in ({held_out})
               group by v.scorecard_id) w using (scorecard_id)
    left join (select subject_id, content_hash from ({subject})) b using (subject_id)
    where s.instrument = 'search'"""
# Each search Comparison, with the Decision made on it when one was (the
# boxes' words: kept, dropped, undecided), the candidate's title and each
# side's found share.
SEARCH_COMPARISONS = """select c.comparison_id, c.target, c."at" as compared_at, c.base_scorecard_id,
      c.candidate_scorecard_id, c.base_subject_id, c.candidate_subject_id, c.search_mode,
      c.gained as items_gained, c.lost as items_lost, c.same as items_same, c.undecided as items_undecided,
      try_cast(json_extract(c.base_totals_json, '$.recall_exact') as double) as base_recall_exact,
      try_cast(json_extract(c.candidate_totals_json, '$.recall_exact') as double) as candidate_recall_exact,
      bs.working_found_share as base_found_share, cs.working_found_share as candidate_found_share,
      d.decision_id, d.candidate_id, d."at" as decided_at,
      d.result, d.reason as reason_code, d.explanation as reason, d.failed_rules, d.regressions as items_lost_list, d.aims_json,
      k.title as candidate_title
    from ({comparison}) c
    left join (select * from ({decision}) where nullif(decision_id, '') is not null) d using (comparison_id)
    left join (select candidate_id, title from ({candidate_stored})) k on k.candidate_id = d.candidate_id
    left join (select scorecard_id, working_found_share from ({search_scorecards})) bs
      on bs.scorecard_id = c.base_scorecard_id
    left join (select scorecard_id, working_found_share from ({search_scorecards})) cs
      on cs.scorecard_id = c.candidate_scorecard_id
    where c.instrument = 'search'"""

MALLOY = """
import "search.malloy"
import "checks.malloy"
import "answers.malloy"
import "candidates.malloy"
import "steps.malloy"
import "replays.malloy"
import "measured.malloy"
import "changes.malloy"
import "latency.malloy"

// The eval set. Only modelers can read this package: `goldens` holds every
// golden, and pull_set.py reads it to build a run's set. No column here
// carries an index tag: a question's or a golden's text never goes to a value index.
// The app reads `questions` (no golden value) and `golden_history` (the goldens
// themselves, shown to the person on a question's and an answer's page).
source: goldens is {db}.sql(\"\"\"{golden}\"\"\") extend {{
  primary_key: `key`
}}

source: golden_reviews is {db}.sql(\"\"\"{review}\"\"\") extend {{
  primary_key: `key`
}}

source: set_meta is {db}.sql(\"\"\"{set_meta}\"\"\") extend {{
  primary_key: `key`
}}

source: case_asks is {db}.sql(\"\"\"{case_ask}\"\"\") extend {{
  primary_key: `key`
}}

source: questions is {db}.sql(\"\"\"{question_status}\"\"\") extend {{
  primary_key: `key`
  measure: question_count is count()
  // What the app calls each question: its text.
  view: labels is {{
    select: qid, question
    limit: 5000
  }}
  // Every question, with its golden's status and never its value.
  view: by_question is {{
    select: qid, question, split, state, `source`, golden_kind, golden_status, effective_status, effective_status_label,
      golden_revision, golden_agree, golden_derived_at, answers_right, answers_scored, asks
    order_by: qid
    limit: 5000
  }}
  // What people ask: the questions the logs hold asks for, the most asked
  // first, with whether the set can score them and how they did.
  view: most_asked is {{
    where: asks > 0
    select: qid, question, split, state, asks, users, first_seen, last_seen, effective_status, effective_status_label,
      answers_right, answers_scored
    order_by: asks desc, users desc
    limit: 200
  }}
  // One question, filtered by qid.
  view: one is {{
    select: qid, question, split, state, `source`, golden_kind, effective_status, effective_status_label,
      golden_revision, golden_agree, golden_derived_at, answers_right, answers_scored, asks, users,
      first_seen, last_seen
  }}
  // Goldens a person must review: the two derivations disagreed on the truth
  // model, or no truth model checked them (not scored until reviewed); or an
  // agent repaired the golden during a run (scored, until a review rejects it).
  view: review_queue is {{
    where: golden_status = 'needs_review' or golden_status = 'repaired'
    group_by: qid, question, split, golden_kind, golden_revision, golden_agree, golden_derived_at
    order_by: qid
  }}
}}

// Each question's stability over every run of the model people use now:
// always passes, always fails, unstable, or held. The headline counts these.

// The measured noise of each set: each A/A check (the baseline against
// itself) and how many questions changed verdict between its two runs.
source: set_noise is {db}.sql(\"\"\"{set_noise}\"\"\") extend {{
  measure:
    checks is count()
    flips_total is flips.sum()
    compared_total is compared.sum()
  view: by_set is {{
    group_by: set_sha
    aggregate: checks, flips_total, compared_total, last_check is max(`at`)
    order_by: last_check desc
  }}
}}

// Each version of the set a quality run measured, and its questions: a
// measurement's set_sha names the version it measured, so "did the score move
// or did the set move" is a join. Hashes and counts, never a golden.
source: set_versions is {db}.sql(\"\"\"{set_versions}\"\"\") extend {{
  primary_key: `key`
  view: by_version is {{
    select: set_sha, questions, dev, holdout, test, first_measured, last_measured, measurements
    order_by: first_measured desc
    limit: 200
  }}
}}

// The set audit R begin ran before each quality run (set_audit.py): the
// tier and group sizes, its label, its gaps with their fixes, and the reason
// a person gave to run anyway. Splits and pattern names, never a golden.
source: set_audits is {db}.sql(\"\"\"{set_audit}\"\"\") extend {{
  primary_key: `key`
  view: latest is {{
    select: workflow_run_id, `at`, questions, dev, holdout, test, tier, ok, skip_reason, label, gaps_json,
      checks_json, patterns_json, no_working_json, retrieval_configured, retrieval_previous
    order_by: `at` desc
    limit: 50
  }}
}}

source: set_members is {db}.sql(\"\"\"{set_member}\"\"\") extend {{
  primary_key: `key`
  view: by_question is {{
    select: set_sha, qid, split, state, case_sha, golden_sha
    order_by: qid
    limit: 5000
  }}
}}

// Every revision of every golden, the review of it, and the golden itself: its
// value, the canonical and verify queries, and what each returned. For the
// person who reads the app. An agent that edits the model never queries it.
source: golden_history is {db}.sql(\"\"\"{golden_history}\"\"\") extend {{
  primary_key: revision_key
  // One question's key, newest revision first, filtered by qid.
  view: revisions is {{
    select: revision, kind, status, agree, derived_at, data_as_of, stored_at, workflow_run_id,
      review_decision, reviewer, reviewed_at, value_json, canonical_query, verify_query, agreement_note,
      truth_package, needs_review_because, verified_by, golden_json, record_json
    order_by: revision desc
  }}
}}

// The set over time: questions added, retired and selected again, keys
// revised and reviewed, by day and workflow run.
source: set_events is {db}.sql(\"\"\"{set_events}\"\"\") extend {{
  primary_key: event_key
  view: by_day is {{
    select: on_day, workflow_run_id, what, `source`, n
    order_by: on_day desc, what
    limit: 2000
  }}
}}

// How many questions each workflow run measured.
source: set_measured is {db}.sql(\"\"\"{set_measured}\"\"\") extend {{
  primary_key: workflow_run_id
  view: by_run is {{
    select: workflow_run_id, `at`, questions, scorable
    order_by: `at` desc
    limit: 2000
  }}
}}






// What one answer searched for and got back (search_rows.py), each filtered
// by run_id, qid and attempt. Ranks are positions, never scores.
//
// Every MCP call the answerer made, in order.
source: tool_calls is {db}.sql(\"\"\"{tool_call}\"\"\") extend {{
  primary_key: `key`
  // The answer's own golden (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  measure:
    call_count is count()
    search_count is count() {{ where: tool = 'get_context' }}
    error_count is count() {{ where: error is not null and error != '' }}
  view: of_answer is {{
    select: seq, tool, `mode`, arguments, error, retrieval_mode, entities_returned, unmeasured
    order_by: seq
    limit: 500
  }}
  // How each run's ranked searches were ranked: by meaning (semantic) or by
  // words (lexical). A listing ranks nothing, so it has no mode and is left
  // out. A run whose searches fell back to lexical is not comparable with a
  // fully semantic one.
  view: by_mode is {{
    where: tool = 'get_context' and `mode` = 'ranked'
    group_by: workflow_run_id, run_id, search_mode is coalesce(nullif(retrieval_mode, ''), 'unreported')
    aggregate: searches is count()
    order_by: run_id
    limit: 5000
  }}
}}

// Each search target of each get_context call, kept when it got nothing.
source: search_targets is {db}.sql(\"\"\"{search_target}\"\"\") extend {{
  primary_key: `key`
  // The answer's own golden (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  view: of_answer is {{
    select: seq, target_index, target_type, search_text, example_values, entities_returned,
      required_returned, attribution
    order_by: seq, target_index
    limit: 1000
  }}
}}

// Each entity a call returned, under the target it came back for (target
// 0: it matched no target; `matched` says so directly, null on a row stored
// before it was). Sources in the order they arrived; within one,
// the target's entities best first.
source: search_hits is {db}.sql(\"\"\"{search_hit}\"\"\") extend {{
  primary_key: `key`
  // The answer's own golden (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  view: of_answer is {{
    select: seq, target_index, matched, source_rank, `source`, entity_rank_in_target, entity_id, entity_kind,
      is_required, `position`
    order_by: seq, target_index, source_rank, entity_rank_in_target
    limit: 5000
  }}
}}


// One answer's transcript, as the answerer saw it (message_rows.py): each
// block in order, a long one in pieces (`part` of `parts`) to join in order.
source: messages is {db}.sql(\"\"\"{message}\"\"\") extend {{
  primary_key: `key`
  // The answer's own golden (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  view: of_answer is {{
    select: seq, part, parts, role, kind, tool, tool_use_id, is_error, text
    order_by: seq, part
    limit: 5000
  }}
}}



// What the set's questions need from the model: the sources, dimensions,
// measures and views each question's key requires, and how often retrieval
// delivered each to the answerer.
source: needs is {db}.sql(\"\"\"{entity_needs}\"\"\") extend {{
  primary_key: need_key
  dimension: kind_label is pick 'Dimension' when kind = 'dimension' pick 'Measure' when kind = 'measure'
    pick 'View' when kind = 'view' pick 'Source' when kind = 'source' pick 'Join' when kind = 'join' else kind
  measure:
    question_count is count(qid)
    # percent
    delivered_share is delivered.sum() / nullif(answered.sum(), 0)
  view: totals is {{
    aggregate:
      questions is question_count
      sources is count(source_name)
      dimensions is count(entity) {{ where: kind = 'dimension' }}
      measures is count(entity) {{ where: kind = 'measure' }}
      views is count(entity) {{ where: kind = 'view' }}
  }}
  view: by_source is {{
    group_by: source_name
    aggregate:
      questions is question_count
      dimensions is count(entity) {{ where: kind = 'dimension' }}
      measures is count(entity) {{ where: kind = 'measure' }}
      views is count(entity) {{ where: kind = 'view' }}
      delivered_share
    order_by: questions desc
    limit: 200
  }}
  // What search missed most first: the answers that needed it and did not get it.
  view: by_entity is {{
    group_by: entity, kind, kind_label, source_name, field
    aggregate: questions is question_count, delivered_share, times_missed is answered.sum() - delivered.sum()
    order_by: times_missed desc, questions desc, entity
    limit: 1000
  }}
}}


// A sample of one run's answers judged again, once per set version and judge
// (R judge-check): how often a verdict the judge was sure of came out
// differently. Counts only; no verdict text.
source: judge_checks is {db}.sql(\"\"\"{judge_check}\"\"\") extend {{
  primary_key: `key`
  measure:
    sampled_total is sum(sampled)
    sure_total is sum(sure)
    sure_changed_total is sum(sure_changed)
  view: by_set_version is {{
    select: workflow_run_id, run_id, set_sha, judge_version, `at`, judge_model, `repeat`, sampled, sure,
      sure_changed, changed, unstable
    order_by: `at` desc
    limit: 200
  }}
}}


// ---- Before and after, defined once ----
// "Before" is the first measurement of the model people use, "after" the
// latest. A kept change's own check or replay is the model people use from
// then on; a change that was not kept never is.





// Each check on the questions people asked in the week before it: the
// stored questions with an ask in that window that the check scored, a
// question passed when every try of the check that scored it passed. The
// headline is over holdout and test only, with its 95% range; beside it the
// same over every split and over test, the share of the window's asks the
// headline's questions hold, and a pass rate weighted by people (a point
// estimate, no range). Two windows hold different questions: compare two
// checks only by whether their ranges overlap.
source: recently_asked is {db}.sql(\"\"\"{recently_asked}\"\"\") extend {{
  primary_key: recent_key
  view: by_check is {{
    select: workflow_run_id, check_n, role, candidate_id, verdict, `at`, in_use, window_start, window_end, window_days,
      n, passed, low, high, all_n, all_passed, all_low, all_high, test_n, test_passed, test_low, test_high,
      asks_covered, window_asks, share_of_window_asks, users_rate
    order_by: `at`
    limit: 5000
  }}
}}




// The keep rule's evidence: for a candidate and a question, failures out of
// attempts on the base and on the candidate, pooled over every run of each.
source: candidate_evidence is {db}.sql(\"\"\"{candidate_evidence}\"\"\") extend {{
  primary_key: evidence_key
  // One candidate's targets, regressions, lost questions and every question
  // that failed on it, filtered by candidate_id.
  view: by_question is {{
    where: is_target or regression or lost or candidate_failed > 0
    select: qid, question, split, role, is_target, regression, moved, flip, flip_title, base_failed, base_fails,
      base_attempts, candidate_failed, candidate_fails, candidate_attempts, failed_answer_key, failed_judge_reason,
      decision_statistic
    order_by: is_target desc, regression desc, candidate_failed desc, qid
    limit: 2000
  }}
  // How many questions of each split one candidate's decision compared,
  // filtered by candidate_id: the split the keep rule ran on, which a later
  // rescore of the runs does not change.
  view: splits is {{
    group_by: split
    aggregate: questions is count()
    order_by: split
  }}
  // Every candidate's targets, regressions and lost questions, with its
  // decision's gained, lost and net and the conductor's explanation: what
  // the candidates list writes its "why" from.
  view: story is {{
    where: is_target or regression or lost
    select: candidate_id, qid, question, is_target, regression, lost, flip, flip_title, base_failed, base_fails,
      base_attempts, candidate_failed, candidate_fails, candidate_attempts, decision_statistic, decision_result, decision_gained, decision_lost,
      decision_net, decision_triggers, decision_explanation
    order_by: candidate_id, qid
    limit: 5000
  }}
  // Every question the keep rule read for one candidate, with how it
  // changed, filtered by candidate_id.
  view: by_change is {{
    where: role != 'held' and role != 'set_aside'
    select: qid, change
    order_by: qid
    limit: 5000
  }}
  // The candidates that targeted one question, filtered by qid.
  view: by_candidate is {{
    where: is_target
    select: candidate_id, base_failed, base_attempts, candidate_failed, candidate_attempts
    order_by: candidate_id
  }}
}}



source: candidate_targets is {db}.sql(\"\"\"{candidate_target}\"\"\") extend {{
  primary_key: `key`
}}

source: candidates is {db}.sql(\"\"\"{candidate}\"\"\") extend {{
  primary_key: candidate_id
  join_one: candidate_status on candidate_id = candidate_status.candidate_id
  dimension:
    status is candidate_status.status
  measure:
    candidate_count is count()
  // What the app calls each candidate: its title.
  view: labels is {{
    group_by: candidate_id, workflow_run_id, candidate_status.title
    limit: 5000
  }}
  view: candidate_row is {{
    group_by: candidate_id, workflow_run_id, kind, target, base_version, base_candidate_id, option_id,
      target_qids, status, summary, gates, why, run_caveat,
      candidate_status.title, candidate_status.titled, candidate_status.n,
      candidate_status.undecided, candidate_status.stop_reason_label,
      candidate_status.base_a, candidate_status.base_b, candidate_status.cand_a, candidate_status.cand_b,
      candidate_status.out_of, candidate_status.screened_on_focus,
      candidate_status.status_label, candidate_status.kind_label, candidate_status.pr_number,
      candidate_status.pr_url, candidate_status.version, candidate_status.reason,
      candidate_status.reason_words, candidate_status.last_event_at,
      candidate_status.predicted_basis, candidate_status.predicted_metric,
      candidate_status.effect_kind, candidate_status.effect_from, candidate_status.effect_unit,
      candidate_status.effect_before, candidate_status.effect_before_of,
      candidate_status.effect_after, candidate_status.effect_after_of,
      candidate_status.baseline_p50_ms, candidate_status.baseline_p95_ms,
      candidate_status.confirm_p50_ms, candidate_status.confirm_p95_ms,
      candidate_status.confirm_test_package_words, candidate_status.confirm_run_id,
      candidate_status.side_baseline_run_id, candidate_status.baseline_basis,
      candidate_status.latency_band, candidate_status.min_delta_ms,
      candidate_status.baseline_tokens_per_answer, candidate_status.candidate_tokens_per_answer,
      candidate_status.token_change, candidate_status.token_rise_large
    order_by: last_event_at desc, candidate_id desc
    // The newest candidates: the app says how many of status_counts' total it lists.
    limit: 500
  }}
  // Every candidate counted by where it got to, for a headline that never
  // depends on how many rows candidate_row lists. `kept` is kept or further
  // (a pull request, merged, published, confirmed); `predicted` is proposed.
  view: status_counts is {{
    aggregate:
      candidate_total is candidate_count
      kept_total is count() {{ where: status = 'kept' or status = 'pr_opened' or status = 'merged'
        or status = 'published' }}
      proposed_total is count() {{ where: status = 'predicted' }}
      dropped_total is count() {{ where: status = 'dropped' }}
      undecided_total is count() {{ where: candidate_status.undecided or status = 'undecided' }}
  }}
  // Candidates tried and not kept, with the rules or reason that stopped
  // them, for the next agent. Their notes are in each workflow's notes folder.
  view: dropped_candidates is {{
    where: status = 'dropped'
    group_by: candidate_id, target, kind, option_id, target_qids, candidate_status.reason, base_version
    order_by: candidate_id desc
  }}
}}







// Each target's prices: its newest price card (`basis` price_card), the
// set's [performance] prices as a run last priced its options, else public
// list prices (`basis` list_price) for a target with history and no card.
// cost.malloy prices from it; no view the app runs reads it.
source: prices is {db}.sql(\"\"\"{prices}\"\"\") extend {{
  primary_key: target
}}



// What the app calls each run, measurement, question and candidate, in one answer.
source: names is {db}.sql(\"\"\"{names}\"\"\") extend {{
  primary_key: name_key
  view: every is {{
    select: what, id, label, workflow_run_id, kind, `at`, target
    limit: 50000
  }}
}}

source: log_samples is {db}.sql(\"\"\"{log_samples}\"\"\") extend {{
  primary_key: `key`
  # percent
  dimension: share_covered_by_set is asks_covered_by_set / nullif(asks, 0)
  // Where the next sample for a target starts: the end of its last window.
  view: last_window is {{
    group_by: target, log_kind
    aggregate: window_end is window_end.max()
  }}
  // Every read of the logs for questions, newest first: how many asks it
  // read, how many questions the set already held, and the asks it stored
  // for questions in the set.
  view: by_window is {{
    where: log_kind = 'questions'
    select: sample_id, workflow_run_id, window_start, window_end, texts_read, asks, question_groups,
      asks_covered_by_set, share_covered_by_set, new_groups, sampled, stored_questions_asked, stored_asks
    order_by: window_end desc
    limit: 500
  }}
  // One workflow run's log samples, filtered by workflow_run_id.
  view: in_run is {{
    select: log_kind, question_source, window_start, window_end, texts_read, asks, question_groups,
      share_covered_by_set, new_groups, sampled, sampled_asks
    order_by: window_start
    limit: 200
  }}
}}


// Each measurement voided with `R void --run`: who voided it, when and why.
// The measurement's own rows stay; every number leaves it out.
source: measurement_voids is {db}.sql(\"\"\"{measurement_void}\"\"\") extend {{
  primary_key: run_id
}}

// The boxes' values (eval-loop/reference/boxes.md), one source per stored
// table, each row naming the ids it came from. No app page reads them yet.
source: workloads is {db}.sql(\"\"\"{workload}\"\"\") extend {{
  primary_key: workload_id
}}

source: workload_items is {db}.sql(\"\"\"{workload_item}\"\"\") extend {{
  primary_key: `key`
}}

source: subjects is {db}.sql(\"\"\"{subject}\"\"\") extend {{
  primary_key: subject_id
}}

// The served model's fields when a Subject was pinned: each with whether it
// has a description of its own and whether its values are in value search
// (boxes/pin.py).
source: subject_fields is {db}.sql(\"\"\"{subject_field}\"\"\") extend {{
  primary_key: `key`
  join_one: subjects on subject_id = subjects.subject_id
}}

source: measurement_items is {db}.sql(\"\"\"{measurement_item}\"\"\") extend {{
  primary_key: `key`
}}

source: scorecards is {db}.sql(\"\"\"{scorecard}\"\"\") extend {{
  primary_key: scorecard_id
}}

// How far two Scorecards of the same items agree (boxes/agree.py), and
// each item's reading on both sides. It decides nothing, and no quality or
// latency number reads it.
source: agreements is {db}.sql(\"\"\"{agreement}\"\"\") extend {{
  primary_key: agreement_id
}}

source: agreement_items is {db}.sql(\"\"\"{agreement_item}\"\"\") extend {{
  primary_key: `key`
}}

// How each Scorecard's verdicts were made (boxes/values.Scorer): the judge,
// the routes credited, the simulation's method, and every setting as JSON.
source: scorers is {db}.sql(\"\"\"{scorer}\"\"\") extend {{
  primary_key: scorer_id
}}


source: comparisons is {db}.sql(\"\"\"{comparison}\"\"\") extend {{
  primary_key: comparison_id
}}

source: comparison_items is {db}.sql(\"\"\"{comparison_item}\"\"\") extend {{
  primary_key: `key`
}}

// The search loop (boxes/, reference/boxes.md): the free search check, run
// before any paid answer run. None of it is in a quality number above.
//
// Each search Scorecard over time: the share of items search finds (ready
// or shaky), over every item and over the working ones, and exact recall.
source: search_scorecards is {db}.sql(\"\"\"{search_scorecards}\"\"\") extend {{
  primary_key: scorecard_id
  view: over_time is {{
    select: `at`, scorecard_id, subject_id, content_hash, items, ready, shaky, miss, undecided, found,
      found_share, working_items, working_found, working_found_share, recall_exact
    order_by: `at`
    limit: 1000
  }}
}}

// Each search Comparison and the Decision made on it: what the candidate
// changed, item by item, and why it was kept or dropped.
source: search_comparisons is {db}.sql(\"\"\"{search_comparisons}\"\"\") extend {{
  primary_key: comparison_id
  view: every is {{
    select: compared_at, comparison_id, candidate_id, candidate_title, result, reason, items_gained, items_lost,
      items_same, items_undecided, base_found_share, candidate_found_share, base_recall_exact,
      candidate_recall_exact, base_scorecard_id, candidate_scorecard_id, decision_id
    order_by: compared_at
    limit: 1000
  }}
}}

// Each Finding of a search Scorecard (boxes/diagnose_search.py): items that
// miss or are shaky on one needed field for one cause, with its owner.
source: findings is {db}.sql(\"\"\"{finding}\"\"\") extend {{
  primary_key: finding_id
  // One scorecard's, filtered by scorecard_id: the largest first.
  view: of_scorecard is {{
    select: finding_id, need, cause, code, owner, items, qids
    order_by: items desc, need
    limit: 500
  }}
}}

// Each need of a search Scorecard, delivered or not (search_rows.py's rules).
source: search_needs is {db}.sql(\"\"\"{search_need}\"\"\") extend {{
  primary_key: `key`
}}

// Every box verdict, of all four instruments (boxes/store.py), with its
// Scorecard: its status, its score (higher is better), its flags (`doubted`)
// and the rest of the verdict as JSON. None of it is in a quality or latency
// number above: R's own rows are those.
source: verdicts is {db}.sql(\"\"\"{verdict}\"\"\") extend {{
  primary_key: `key`
  join_one: scorecards on scorecard_id = scorecards.scorecard_id
}}

source: kind_status is {db}.sql(\"\"\"{kind_status_labelled}\"\"\") extend {{
  primary_key: kind_key
}}

// The kinds of work, in the runs table's column order, with their words.
source: kinds is {db}.sql(\"\"\"{kinds}\"\"\") extend {{
  primary_key: kind
  view: columns is {{
    where: is_column
    group_by: kind, kind_label, ord
    order_by: ord
  }}
}}

// One workflow run as a timeline: each step, each check as it was compared
// and each move of a candidate, in plain words, with the page a row opens.
source: timeline is {db}.sql(\"\"\"{timeline}\"\"\") extend {{
  primary_key: timeline_key
  // Filtered by workflow_run_id.
  view: by_time is {{
    select: `at`, ended_at, what, seq, label, detail, p50_ms, p95_ms, queries, failed, status, status_label,
      reason, opens, opens_id, unnamed, check_n, side, part, parts, try_passed, try_questions,
      measurement_label
    order_by: `at`, seq
    limit: 2000
  }}
}}

// The targets: the listed ones and every package with stored history. A
// scheduled run that names no target takes the first row of next_quality or
// next_latency: a listed target with that loop on, not running now, never run
// or run longest ago. The app's target picker reads picker.
source: targets is {db}.sql(\"\"\"{targets}\"\"\") extend {{
  primary_key: target_key
  view: picker is {{
    select: target, listed, last_run_at
    order_by: last_run_at desc, target
    limit: 500
  }}
  view: listed_targets is {{
    where: listed
    select: environment, target, quality_on, latency_on, last_quality_run_at, last_latency_run_at,
      quality_running, latency_running, changed_by, changed_at
    order_by: target
    limit: 500
  }}
  view: next_quality is {{
    where: quality_on and not quality_running
    select: environment, target, last_quality_run_at, quality_turn_at
    order_by: quality_turn_at, target
    limit: 1
  }}
  view: next_latency is {{
    where: latency_on and not latency_running
    select: environment, target, last_latency_run_at, latency_turn_at
    order_by: latency_turn_at, target
    limit: 1
  }}
  // The improve runs still running, the one that started first first. Their
  // publishes take turns in this order: a run publishes its draft only when
  // its own target is the first row, so two publishes never move main under
  // each other's drafts. A run that started more than LOST_AFTER_HOURS ago
  // and never ended is lost, and leaves the queue.
  view: publish_queue is {{
    where: improve_running_since is not null
    select: environment, target, improve_running_since
    order_by: improve_running_since, target
    limit: 500
  }}
}}

// What needs a person, counted, with the page that lists each.
source: attention is {db}.sql(\"\"\"{attention}\"\"\") extend {{
  primary_key: attention_key
  view: needs_person is {{
    select: what, label, todo, loop, opens, n
  }}
}}

// Every number the runs table shows for one workflow run.
source: run_facts is {db}.sql(\"\"\"{run_facts}\"\"\") extend {{
  primary_key: workflow_run_id
}}

source: workflows is {db}.sql(\"\"\"{workflow_named}\"\"\") extend {{
  primary_key: workflow_run_id
  join_one: facts is run_facts on workflow_run_id = facts.workflow_run_id
  join_many: steps on workflow_run_id = steps.workflow_run_id
  join_many: kind_status on workflow_run_id = kind_status.workflow_run_id
  join_many: measurements on workflow_run_id = measurements.workflow_run_id
  join_many: checks on workflow_run_id = checks.workflow_run_id
  join_many: check_splits on workflow_run_id = check_splits.workflow_run_id
  join_many: candidates on workflow_run_id = candidates.workflow_run_id
  join_many: flips on workflow_run_id = flips.workflow_run_id
  join_many: log_samples on workflow_run_id = log_samples.workflow_run_id
  measure:
    workflow_count is count()
  // What the app calls each workflow run: what it ran, and when.
  view: run_labels is {{
    select: workflow_run_id, title, started_at, target
    limit: 5000
  }}
  // Workflow runs started in the last 30 days, counted by kind of work.
  view: work_by_kind is {{
    where: started_at > now - 30 days
    group_by: kind_status.kind, kind_status.kind_label
    aggregate: runs is count()
    order_by: runs desc
  }}
  // The runs table: one row per workflow run, with its numbers (the source's
  // SQL computes them once a run) and one status per step kind.
  view: run_row is {{
    group_by: workflow_run_id, title, target, origin, started_at, ended_at, base_version, request, agents_version,
      caveat, facts.quality_low, facts.quality_high, facts.quality_out_of, facts.checks_valid, facts.checks_invalid,
      facts.checks_unverified, facts.checks_total,
      facts.baseline_low, facts.baseline_high, facts.baseline_out_of, facts.baseline_valid, facts.baseline_checks,
      facts.latency_total_ms, facts.latency_queries, facts.latency_p50_ms, facts.latency_p95_ms,
      facts.latency_run_id, facts.measured_hosts,
      facts.measurements_taken, facts.flip_total, facts.steps_stopped, facts.steps_running,
      facts.workflows_done, facts.samples, facts.questions_sampled, facts.options_scored,
      facts.options_faster, facts.options_over_budget
    nest: kinds is {{
      group_by: kind_status.kind, kind_status.kind_label, kind_status.status, kind_status.status_label,
        kind_status.reason, kind_status.reason_label
    }}
    nest: candidates is {{
      group_by: candidates.candidate_id, candidates.kind, candidates.status, candidates.option_id,
        candidates.target_qids, candidates.base_candidate_id, candidates.summary,
        candidates.candidate_status.title, candidates.candidate_status.titled, candidates.candidate_status.n,
        candidates.candidate_status.undecided, candidates.candidate_status.stop_reason_label,
        candidates.candidate_status.base_a, candidates.candidate_status.base_b,
        candidates.candidate_status.cand_a, candidates.candidate_status.cand_b,
        candidates.candidate_status.out_of, candidates.candidate_status.screened_on_focus,
        candidates.candidate_status.status_label, candidates.candidate_status.kind_label,
        candidates.candidate_status.pr_number, candidates.candidate_status.pr_url,
        candidates.candidate_status.version, candidates.candidate_status.reason,
        candidates.candidate_status.reason_words,
        candidates.candidate_status.effect_kind, candidates.candidate_status.effect_from,
        candidates.candidate_status.effect_unit, candidates.candidate_status.effect_before,
        candidates.candidate_status.effect_before_of, candidates.candidate_status.effect_after,
        candidates.candidate_status.effect_after_of, candidates.candidate_status.predicted_metric,
        candidates.candidate_status.baseline_p50_ms, candidates.candidate_status.baseline_p95_ms,
        candidates.candidate_status.confirm_p50_ms, candidates.candidate_status.confirm_p95_ms,
        candidates.candidate_status.confirm_test_package_words,
        candidates.candidate_status.confirm_run_id, candidates.candidate_status.side_baseline_run_id,
        candidates.candidate_status.baseline_basis,
        candidates.candidate_status.baseline_tokens_per_answer,
        candidates.candidate_status.candidate_tokens_per_answer,
        candidates.candidate_status.token_change, candidates.candidate_status.token_rise_large
      order_by: candidate_id
    }}
    order_by: started_at desc
    // The newest runs: the app says how many of `run_total` it lists.
    limit: 500
  }}
  // How many workflow runs there are, beside run_row's newest 500.
  view: run_total is {{
    aggregate: runs is workflow_count
  }}
  // One workflow run in full, in one answer. It joins every table of the run
  // at once, so it is slow on a run with many measurements and flips: the
  // app's run page asks for each part on its own instead (run_row, and the
  // in_run view of measurements, checks, check_splits, flips and log_samples).
  view: run_detail is {{
    nest: run is run_row
    nest: steps is {{
      group_by: steps.seq, steps.task, steps.kind, steps.kind_label, steps.status, steps.status_label,
        steps.reason, steps.reason_label, steps.run_id, steps.started_at, steps.ended_at, steps.label,
        steps.command
      order_by: seq
    }}
    nest: measurements is {{
      group_by: measurements.run_id, measurements.label, measurements.seq, measurements.kind,
        measurements.kind_label,
        measurements.role, measurements.candidate_id, measurements.check_n, measurements.side,
        measurements.slice, measurements.part, measurements.parts, measurements.draft, measurements.base_version, measurements.content_hash,
        measurements.started_at, measurements.status, measurements.rerun, measurements.selection,
        measurements.selection_reason, measurements.passed, measurements.decided,
        measurements.questions, measurements.total_ms, measurements.queries, measurements.failed,
        measurements.p50_ms, measurements.p95_ms,
        measurements.`seconds`
      order_by: seq, started_at
    }}
    nest: checks is {{
      group_by: checks.check_n, checks.role, checks.candidate_id, checks.run_a, checks.run_b,
        checks.verdict, checks.failed_test, checks.cases, checks.unscored, checks.no_golden, checks.doubted,
        checks.compared, checks.flips, checks.flip_low, checks.flip_high, checks.run_failed_flips, checks.passed_a, checks.passed_b
      order_by: check_n
    }}
    nest: check_splits is {{
      group_by: check_splits.check_n, check_splits.side, check_splits.split, check_splits.passed,
        check_splits.scored, check_splits.low, check_splits.high
      order_by: check_n, side, split
    }}
    nest: samples is {{
      group_by: log_samples.log_kind, log_samples.question_source, log_samples.window_start,
        log_samples.window_end, log_samples.texts_read, log_samples.asks, log_samples.question_groups,
        log_samples.share_covered_by_set, log_samples.new_groups, log_samples.sampled,
        log_samples.sampled_asks,
        log_samples.no_text, log_samples.label, log_samples.instruction, log_samples.discovery,
        log_samples.follow_up
    }}
    nest: flip_classes is {{
      group_by: flips.check_n, flips.cause, flips.owner
      aggregate: flips is flips.flip_count
      order_by: check_n, flips desc
    }}
    nest: flips is {{
      group_by: flips.check_n, flips.run_a, flips.run_b, flips.qid, flips.split, flips.verdict_a,
        flips.verdict_b, flips.cause, flips.dimension, flips.owner
    }}
  }}
}}
"""


# The sources `--materialize` marks `#(materialize)`: each stored table read
# whole, one row per key, and each measurement's totals, which the app reads
# on almost every page. Every app query deduplicates these live otherwise, so
# pages slow down as the history grows. A built table is as old as its last
# build: rebuild after every load (record.py's [storage] rebuild).
MATERIALIZED = ("goldens", "golden_reviews", "set_meta", "case_asks", "set_members", "judge_checks",
                "candidate_targets")


def build(form: str, materialize: bool = False) -> str:
    """history.malloy over the record file of `form` (local or hosted)."""
    db, refs = record_refs(form)
    sql = sources(refs)
    head = ["// Written by eval-loop/scripts/history_model.py from record.py's SCHEMA.",
            f"// Do not edit: write it again. It reads the {form} record (record.{form}.malloy)."]
    body = MALLOY.format(db=db, **{k: "\n    " + v + "\n  " for k, v in sql.items()})
    if materialize:
        for name in MATERIALIZED:
            decl = f"\nsource: {name} is {db}.sql("
            if body.count(decl) != 1:
                raise SystemExit(f"--materialize: the model declares no source {name!r} once.")
            body = body.replace(decl, f"\n#(materialize)\nsource: {name} is {db}.sql(")
    return "\n".join(head) + "\n" + body


# The model files the template ships as they are: every one but the record,
# which is laid down in one of its two forms (place_record).
STATIC_MODELS = ("set.malloy", "search.malloy", "measurements.malloy", "candidates.malloy", "checks.malloy",
                 "answers.malloy", "steps.malloy", "replays.malloy", "measured.malloy", "changes.malloy",
                 "latency.malloy")


def form_of(set_dir: pathlib.Path | None) -> str | None:
    """The record form a set's [storage] kind reads (record.RECORD_OF_KIND), or None when it names none."""
    if not set_dir:
        return None
    import config
    kind = (config.load(set_dir).data.get("storage") or {}).get("kind")
    return RECORD_OF_KIND.get(kind)


def place_record(home: pathlib.Path, form: str) -> str:
    """Lay the record file of `form` down as <home>/record.malloy. Returns what it says."""
    shutil.copyfile(record.RECORD_FILES[form], home / "record.malloy")
    return (f"record.malloy: the {form} record, " + ("each table a Parquet file in rows/" if form == "local"
            else f"each table a keyed table in the hosted database {record.hosted_database()}"))


def model_text(form: str = "local") -> str:
    """Every model file of the package, one after another: history.malloy,
    the record file and the template's static files. What a test reads when it
    looks for a source or a column by name."""
    return "\n".join([build(form), record.RECORD_FILES[form].read_text(),
                      *((PACKAGE_TEMPLATE / n).read_text() for n in STATIC_MODELS)])


def place_models(home: pathlib.Path, form: str) -> str:
    """Beside history.malloy: record.malloy in `form`, and the template's static model files."""
    for name in STATIC_MODELS:
        shutil.copyfile(PACKAGE_TEMPLATE / name, home / name)
    return place_record(home, form)


CTE = "h_{}"  # a part of the model, read once in a statement and named so the others can use it


def sources(refs: dict[str, str]) -> dict[str, str]:
    """The SQL of every source the model reads, by name: what `build` puts in
    each `.sql(...)`, and what a test runs in DuckDB.

    A source is built from parts: the stored tables, and views over them
    (steps, a measurement's totals, a candidate's status). One statement used
    to hold a copy of a part's SQL for every place that read it, so the
    status of a candidate read some stored tables a dozen times, and each
    read is a round trip to storage. Now every part a source needs is a
    named, materialized CTE at the top of its statement, read once, and the
    parts below it select from that name. `refs` names each stored table as
    the SQL reads it (record_refs)."""
    body: dict[str, str] = {t: table_sql(t, refs[t]) for t in SCHEMA}
    body["golden_all"] = table_sql("golden", refs["golden"], every_revision=True)
    body["case_all"] = table_sql("case", refs["case"], every_revision=True)
    body["case_every"] = table_sql("case", refs["case"], every_content=True)
    body["golden_every"] = table_sql("golden", refs["golden"], every_content=True)
    body["kinds"] = KIND_ROWS
    # A check with the runs it compared, as a person reads them (run_a,
    # run_b), and its first run, which names its selection: from check_run,
    # never split. A candidate with its targets, comma-joined for a person
    # to read: from candidate_target.
    body["check_value"], body["candidate_stored"] = body["check"], body["candidate"]
    body["measurement_stored"] = body["measurement"]
    for t in ("tool_call", "search_target", "search_hit"):
        body[f"{t}_stored"] = body[t]
    needs: dict[str, list[str]] = {}

    def part(name: str, template: str, reads: str, **words: str) -> None:
        """`template` with each part it reads (`reads`, space-separated)
        as a select from that part's name, and `words` filled in."""
        needs[name] = reads.split()
        body[name] = template.format(**{r: "select * from " + CTE.format(r) for r in needs[name]},
                                     scored=SCORED, scored_a="a." + SCORED, **words)

    part("check_stored", CHECK_FROM_VALUES, "check_value")
    part("check_run", CHECK_RUN_FROM_VALUES, "check_try_run")
    part("flip", FLIP_FROM_VALUES, "finding finding_item")
    part("check", CHECK_WITH_RUNS, "check_stored check_run measurement_void")
    part("box_runs", BOX_RUNS, "measurement_stored")
    for t in ("tool_call", "search_target", "search_hit"):
        part(t, NOT_A_BOX_RUN.replace("{stored}", "{" + t + "_stored}"), f"{t}_stored box_runs")
    part("measurement", MEASUREMENT_READ, "measurement_stored measurement_void", complete=complete("m.status"),
         full_instrument=FULL_INSTRUMENT_SQL)
    part("workflow_scorecards", WORKFLOW_SCORECARDS, "scorecard measurement_stored")
    part("answer_stored", answer_from_values(), "workflow_scorecards verdict measurement_stored measurement_item")
    part("answer", ANSWER_WITH_OVERRIDE, "answer_stored answer_override")
    part("timing", TIMING, "measurement_item measurement_stored")
    part("candidate", CANDIDATE_WITH_TARGETS, "candidate_stored candidate_target workflow candidate_run")
    part("steps", STEPS, "step")
    part("kind_status", KIND_STATUS, "steps")
    part("steps_labelled", STEPS_LABELLED, "steps")
    part("kind_status_labelled", KIND_STATUS_LABELLED, "kind_status")
    part("question_status", QUESTION_STATUS,
         "set_version set_member case case_every golden golden_every review answer_counted case_ask",
         effective_label=label("q.effective_status", EFFECTIVE_STATUS_LABEL))
    part("golden_history", GOLDEN_HISTORY, "golden_all review")
    part("set_versions", SET_VERSIONS, "set_version measurement")
    part("set_noise", SET_NOISE, "check check_run measurement", unedited_c=unedited("c.role"))
    part("measurement_labelled", MEASUREMENT_LABELLED, "measurement candidate candidate_run workflow",
         kind_label=label("'measure_' || m.kind", KIND_LABEL), version_words=VERSION_WORDS,
         test_package=TEST_PACKAGE_WORDS, candidate_number=CANDIDATE_NUMBER,
         selection_label=label("coalesce(nullif(m.selection, ''), 'all')", SELECTION_LABEL),
         reason_label=label("nullif(m.selection_reason, '')", FALLBACK_LABEL))
    part("measurement_totals", MEASUREMENT_TOTALS, "measurement_labelled answer timing", usable=USABLE_REPLAY)
    part("entity_needs", ENTITY_NEEDS, "answer_counted case")
    part("set_events", SET_EVENTS, "case_all golden_all review")
    part("set_measured", SET_MEASURED, "check")
    part("measurement_counted", MEASUREMENT_COUNTED, "measurement_totals")
    part("answer_counted", ANSWER_COUNTED, "answer measurement_void")
    part("candidate_status", CANDIDATE_STATUS, "candidate_event candidate_run answer measurement_counted candidate steps",
         rank=EVENT_RANK, is_outcome=IS_OUTCOME, is_release=IS_RELEASE,
         reason_label=label("outcome_reason", REASON_WORDS),
         stop_reason_label=step_reason_sql("stop_reason"),
         status_label=label("coalesce(status, 'open')", STATUS_LABEL),
         kind_label=label("'improve_' || kind", KIND_LABEL), candidate_title=CANDIDATE_TITLE,
         kept_replayed=KEPT_REPLAYED_WORDS,
         token_rise=str(TOKEN_RISE))
    part("check_labelled", CHECK_LABELLED, "check measurement_labelled",
         test_words=words_sql("k.failed_test", TEST_LABEL))
    kept_words = ", ".join(f"'{k}'" for k in KEPT)
    all_low, all_high = wilson_sql("all_passed", "all_n")
    test_low, test_high = wilson_sql("test_passed", "test_n")
    part("recently_asked", RECENTLY_ASKED, "check check_run answer case_ask log_sample candidate_status",
         in_use_k=in_use("k"),
         days=str(RECENT_DAYS), low=wilson_sql("passed", "n")[0], high=wilson_sql("passed", "n")[1],
         all_low=all_low, all_high=all_high, test_low=test_low, test_high=test_high)
    part("log_samples", LOG_SAMPLES, "log_sample case_ask")
    part("decision_question", DECISION_QUESTION_FROM_VALUES, "decision comparison_item")
    part("candidate_evidence", CANDIDATE_EVIDENCE, "decision_question decision candidate_run answer case",
         stable_tries=REGRESSION_ATTEMPTS)
    part("workflow_named", WORKFLOW_NAMED, "workflow steps", task_label=label("task", TASK_LABEL))
    part("run_facts", RUN_FACTS, "workflow check_labelled measurement_counted flip steps log_sample option")
    part("names", NAMES, "workflow_named measurement_labelled case candidate", candidate_title=CANDIDATE_TITLE)
    part("timeline", TIMELINE, "steps_labelled measurement_totals check candidate_event candidate candidate_run workflow",
         task_label=label("s.task", TASK_LABEL), event_label=label("e.event", STATUS_LABEL),
         reason_words=label("nullif(e.reason, '')", REASON_WORDS),
         next_reason_words=label("nullif(e.next_reason, '')", REASON_WORDS),
         test_words=words_sql("k.failed_test", TEST_LABEL),
         candidate_number=CANDIDATE_NUMBER, is_outcome=IS_OUTCOME)
    part("targets", TARGETS, "workflow case steps target")
    part("attention", ATTENTION, "workflow case question_status check kind_status candidate_status")
    part("search_scorecards", SEARCH_SCORECARDS, "scorecard verdict workload_item subject",
         held_out=", ".join(f"'{x}'" for x in HELD_OUT_SPLITS))
    part("search_comparisons", SEARCH_COMPARISONS, "comparison decision candidate_stored search_scorecards")
    part("prices", PRICES, "price_card workflow timing option", list_prices=", ".join(
        (f"'{v}'" if isinstance(v, str) else f"{v!r}::double") + f' as "{k}"'
        for k, v in costmodel.LIST_PRICES.items()))

    def whole(name: str) -> str:
        order: list[str] = []

        def visit(n: str) -> None:
            for d in needs.get(n, ()):
                if d not in order:
                    visit(d)
                    order.append(d)
        visit(name)
        if not order:
            return body[name]
        ctes = ",\n    ".join(f"{CTE.format(d)} as materialized (\n    {body[d]}\n    )" for d in order)
        return f"with {ctes}\n    select * from (\n    {body[name]}\n    )"
    return {name: whole(name) for name in body}


SEMVER = re.compile(r"(\d+)\.(\d+)\.(\d+)")


def semver(v) -> tuple[int, int, int] | None:
    m = SEMVER.fullmatch(str(v or ""))
    return (int(m[1]), int(m[2]), int(m[3])) if m else None


def highest_published(base: str, environment: str, package: str) -> str | None:
    """The highest published version of `package`, or None when it has none.

    A hosted Publisher may name only `latest`, and list no versions. A
    version whose search index failed to build is published but never made
    latest, so the newest can sit above it: from latest, try the next patch
    and the next minor version until neither exists."""
    import urllib.error
    import urllib.parse
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
    import publisher_rest
    root = f"api/v0/environments/{urllib.parse.quote(environment)}/packages/{urllib.parse.quote(package)}"

    def exists(v: str | None) -> dict | None:
        try:
            d = publisher_rest.get_json(base, root + publisher_rest.version_query(v))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise
        return d if isinstance(d, dict) else {}
    try:
        latest = exists(None)
    except urllib.error.HTTPError as exc:
        # A host may answer 403, not 404, for a package that does not exist.
        raise SystemExit(f"Cannot read {package} in {environment} (HTTP {exc.code}), so its highest published "
                         f"version is not known.\nFix: if it was never published, pass --new-package; else "
                         f"--published-version <v>.") from None
    found = semver((latest or {}).get("versionId"))
    if not found:
        return None
    for _ in range(200):
        a, b, c = found
        nxt = next((v for v in ((a, b, c + 1), (a, b + 1, 0)) if exists(".".join(map(str, v))) is not None), None)
        if not nxt:
            break
        found = nxt
    return ".".join(map(str, found))


def next_version(publisher_json: pathlib.Path, published: str | None = None, new: bool = False) -> str:
    """Bump the copy's version in place, above both its own version and the
    highest published one: a published version never changes, and a draft's
    publisher.json can lack the version its package already published.
    With neither, only a package never published (`new`) starts at 0.1.0."""
    # A copy with no manifest starts from the template's name and description;
    # its version is the copy's own, never the template's.
    meta = (json.loads(publisher_json.read_text()) if publisher_json.is_file()
            else {k: v for k, v in json.loads(MANIFEST.read_text()).items() if k != "version"})
    have = [v for v in (semver(meta.get("version")), semver(published)) if v]
    if have:
        a, b, c = max(have)
        meta["version"] = f"{a}.{b}.{c + 1}"
    elif new:
        meta["version"] = "0.1.0"
    else:
        raise SystemExit(f"Refused: {publisher_json} names no version and no published version was given, so "
                         f"the next one is not known.\nFix: pass --publisher <url> --environment <env> "
                         f"to read the highest published version, or --published-version <v>; or --new-package "
                         f"for a package never published.")
    publisher_json.write_text(json.dumps(meta, indent=2) + "\n")
    return meta["version"]


TRUTH_NOTE = """# Truth models

One folder per quality target, `truth/<target>/`, holding that target's frozen
truth model: the copy every golden is derived on, never the package being
optimized. A latency target has no folder. Folder names keep the model paths
apart, so two targets may each declare a source of the same name.

The answering agent never reads these files. The conductor may: a truth
model is how the goldens were derived, not a golden.
"""


def place_files(copy: pathlib.Path, db: str) -> None:
    """The history package's files beside the model and the app: cost.malloy
    (the dollar views over each target's price card, written on every build:
    it holds no price of its own, so there is nothing in it to keep), and
    truth/ with its note on where each quality target's truth model goes."""
    (copy / "cost.malloy").write_text((PACKAGE_TEMPLATE / "cost.malloy.tmpl").read_text())
    (copy / "truth").mkdir(exist_ok=True)
    note = copy / "truth" / "README.md"
    if not note.is_file():
        note.write_text(TRUTH_NOTE)


def place_app(copy: pathlib.Path, run: str | None, target: str | None = None, recording: bool = False,
              cfg: object = None) -> str:
    """The app into <copy>/public: the template's own files and the data app
    kit it is built on (copied whole from the malloy-html-data-apps skill,
    never edited). One page, index.html: a console lists every .html file
    under public/ as a data app of its own, so a second page for the run
    showed there as a second app. With `run`, index.html's <html> names the
    workflow run this version was built after, and the Overview leads with a
    link to that run's page (no script is added). With `target`, it names
    the target too, so the app shows whose history it is before it has asked
    the model for anything. With `recording`, it marks the app as a recording:
    every page then says so in a banner, dated from the runs' own rows. A
    live install is never marked. `cfg` is the set's config: the rule
    numbers a set may change are written as it uses them."""
    public = copy / "public"
    public.mkdir(parents=True, exist_ok=True)
    if not (KIT / "kit.js").is_file():
        raise SystemExit(f"The data app kit is not at {KIT}: the app cannot be written without it.\n"
                         f"Fix: run this from a whole skills/ folder that holds malloy-html-data-apps.")
    for f in TEMPLATE.iterdir():
        if f.is_file() and not f.name.endswith(".test.mjs"):
            shutil.copyfile(f, public / f.name)
    # The rule numbers and outcome words the app shows, as the rules' homes
    # say them now (boxes/decide_rules.py app_rules): the app retypes none.
    from boxes import decide_rules
    (public / decide_rules.APP_RULES_FILE).write_text(decide_rules.app_rules_text(cfg))
    shutil.rmtree(public / "kit", ignore_errors=True)  # a file an older kit had and this one lacks goes
    shutil.copytree(KIT, public / "kit")
    (public / "run.html").unlink(missing_ok=True)  # what an older version of this script wrote
    if run and not SAFE_RUN.match(run):
        raise SystemExit(f"Invalid --run {run!r}: expected a workflow run id.")
    if target and not SAFE_TARGET.match(target):
        raise SystemExit(f"Invalid --target {target!r}: expected a package name (letters, digits, - _ .).")
    if not (run or target or recording):
        return "index.html"
    html = (TEMPLATE / "index.html").read_text()
    anchor = '<html lang="en">'
    if anchor not in html:
        raise SystemExit(f"The template's index.html has no {anchor}; the page cannot name the run.")
    names = ((f' data-run="{run}"' if run else "") + (f' data-target="{target}"' if target else "")
             + (' data-recording="yes"' if recording else ""))
    (public / "index.html").write_text(html.replace(anchor, f'<html lang="en"{names}>', 1))
    return f"index.html#/run/{run}" if run else "index.html"


def refuse_dangling(folder: pathlib.Path | None, target: str | None) -> None:
    """Refuse to model a record whose set members or answers name a case or
    golden row no stored row has (set_store.dangling_hashes): the app would
    show those questions as missing from the set. Reads the local store in
    `folder`. Rows in a database are not read here, so they are not checked:
    it says so. R publish-recording checks a run's own references before it
    builds."""
    if folder is None:
        print("# the record's hashes were not checked: its rows are in a database this script does not read",
              file=sys.stderr)
        return
    import pull_set
    import set_store
    rows = pull_set.from_csv([folder], tables={t: None for t in ("case", "golden", "set_member")})
    if target:
        rows = {t: [r for r in rs if r.get("target") == target] for t, rs in rows.items()}
    missing = set_store.dangling_hashes(rows)
    if missing:
        lines = set_store.dangling_lines(missing)
        raise SystemExit(f"Refused: the record in {folder} is incomplete: {len(lines)} question(s) name a case or "
                         f"golden row that is not stored, so the app would lose them:\n  " + "\n  ".join(lines)
                         + "\nFix: store the rows of the set those runs measured (R set-rows --from <that set>), "
                           "or load the batches that hold them, then build again.")


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--record", choices=("local", "hosted"), default=None,
                    help="which record file to lay down as record.malloy: local (Parquet files in the package's "
                         "rows/) or hosted (keyed tables in the hosted database). Default: the one --set's "
                         "[storage] kind reads (local for local, hosted for command and manual)")
    ap.add_argument("--target", default=None, help="the target the app shows first (its page names it)")
    ap.add_argument("--materialize", action="store_true",
                    help="mark the stored tables' sources and measurements #(materialize); rebuild after "
                         "every load ([storage] rebuild in eval.toml), or the app reads old rows")
    ap.add_argument("--out", type=pathlib.Path, default=pathlib.Path("history.malloy"))
    ap.add_argument("--package", type=pathlib.Path, default=None,
                    help="the editable copy of the history package: write the whole app there and bump its version")
    ap.add_argument("--recording", action="store_true",
                    help="with --package: the copy is a recording kept to read, such as a worked example; every "
                         "page says that nothing in it runs live")
    ap.add_argument("--run", default=None,
                    help="with --package: the workflow run this version is built after; the Runs page links to it first")
    ap.add_argument("--publisher", default=None,
                    help="with --package: the Publisher that publishes the copy, to read its highest "
                         "published version")
    ap.add_argument("--environment", default=None, help="with --publisher: the copy's environment")
    ap.add_argument("--published-version", default=None,
                    help="with --package: the highest published version of the copy, when it is known")
    ap.add_argument("--package-name", default=None,
                    help="with --publisher: the copy's package name, if not its directory's name")
    ap.add_argument("--new-package", action="store_true",
                    help="with --package: the copy was never published, so it may start at 0.1.0")
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, default=None,
                    help="the run's set: its [storage] kind chooses the record file, and its config the rule "
                         "numbers the app shows")
    ap.add_argument("--published-version-of", default=None, metavar="PACKAGE",
                    help="only print this package's highest published version (with --publisher)")
    a = ap.parse_args(argv)
    if a.published_version_of:
        if not (a.publisher and a.environment):
            ap.error("--published-version-of needs --publisher and --environment")
        print(f"highest published {highest_published(a.publisher, a.environment, a.published_version_of) or 'none'}")
        return 0
    if a.recording and not a.package:
        raise SystemExit("--recording needs --package: the banner is written into the app's page.")
    if a.run and not a.package:
        raise SystemExit("--run needs --package: the run is named in the app's page.")
    if a.run and not SAFE_RUN.match(a.run):
        raise SystemExit(f"Invalid --run {a.run!r}: expected a workflow run id (lowercase letters, digits, _).")
    if a.target and not SAFE_TARGET.match(a.target):
        raise SystemExit(f"Invalid --target {a.target!r}: expected a package name (letters, digits, - _ .).")
    if a.package:
        a.out = a.package / "history.malloy"
    home = a.out.resolve().parent
    form = a.record or form_of(a.set_dir)
    if not form:
        raise SystemExit("Refused: which record the model reads is not known: --set names no set with a [storage] "
                         "kind, and --record is not given.\nFix: --set <the set>, whose eval.toml says [storage] "
                         "kind, or --record local (Parquet files in the package's rows/) or --record hosted.")
    rows = home / "rows"
    if form == "local":
        if a.set_dir:
            import config
            cfg = config.load(a.set_dir)
            if (cfg.data.get("storage") or {}).get("kind") == "local":
                d = cfg.get("storage", "dir") or (pathlib.Path(cfg.get("truth", "package_dir") or "") / "rows")
                if pathlib.Path(d).resolve() != rows:
                    print(f"# the set stores its rows in {pathlib.Path(d).resolve()}, and this package's "
                          f"record.malloy reads {rows}: a run's new rows will not show here until they are "
                          f"stored there", file=sys.stderr)
        # Every table the model reads is a file, an empty one where nothing is stored yet.
        record.local_load(rows, [])
    refuse_dangling(rows if form == "local" else None, a.target)
    published = a.published_version
    if a.package and a.publisher and not published:
        if not a.environment:
            raise SystemExit("--publisher needs --environment.")
        published = highest_published(a.publisher, a.environment, a.package_name or a.package.name)
        print(f"highest published {published or 'none'}")
    a.out.write_text(build(form, a.materialize))
    said = place_models(home, form)
    print(f"{a.out}: over the {form} record")
    print(said)
    if a.package:
        cfg = None
        if a.set_dir:
            import config
            cfg = config.load(a.set_dir)
        page = place_app(a.package, a.run, a.target, a.recording, cfg)
        place_files(a.package, record_refs(form)[0])
        version = next_version(a.package / "publisher.json", published,
                               new=a.new_package or bool(a.publisher and not published))
        print(f"version {version}")
        print(f"page {page}")
        env = "<the truth environment>"
        if a.set_dir:
            try:
                import config
                env = config.load(a.set_dir).get("truth", "environment") or env
            except (SystemExit, Exception):  # noqa: BLE001 -- the note only names the environment
                pass
        print(f"# the app shows this version only on a server that watches its folder: start it once with "
              f"eval.py serve truth --set <set> --watch-env {env} --reinit (reference/optimizing-locally.md); a "
              f"server started without --watch-env keeps serving the version it published", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
