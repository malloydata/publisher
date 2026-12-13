#!/usr/bin/env python3
"""Write history.malloy, the model over the optimize history that `record.py`
writes. Stdlib only.

  python3 history_model.py --tables tables.txt --database DB [--target T] [--out history.malloy]
  python3 history_model.py --csv /tmp/opt [--target T] [--out history.malloy]   # read the CSVs directly
  python3 history_model.py --tables tables.txt --database DB --target T \
    --package <copy> [--run W]       # the whole app: model, page, next version

With --package (the history package, `optimization`, one per environment),
the model goes to <copy>/history.malloy, the template page to <copy>/public/,
the dollar views over each target's price card to cost.malloy, truth/ gets
its note, and the copy's
publisher.json gets the next patch version (a published version never
changes, so every rebuild is a new one). Leave --target out for a store that
holds more than one target: the one model reads every target, and the app
shows one at a time. --target keeps only that target's rows and names it on
the page (the FeederWatch recording, one target, is built so). The app is one
page, index.html. With --run, that page names the workflow run it was
built after, and its Overview leads with a link to that run. It prints the
version and the page.

`tables.txt` holds table names, one a line, as the database lists them. Two
kinds are read, for a table in record.py's SCHEMA:

- `opt_<table>__<batch>`: one batch, loaded as a table of its own;
- `opt.<table>`: the keyed table every batch is appended to, once storage can
  append (record.py's LOAD_KEYS). Both are read together, so a database that
  holds old batches and a keyed table reads as one.

When every table read is keyed, the model names no batch and does not change
from run to run: it prints `static yes`, and a run need not rebuild the
history package
when the published model's `Tables read:` line is the same.

The tables, their columns, types and keys come from `record.py`'s SCHEMA, the
one declaration both the writer and this model read. A source here is the
union of every batch and keyed table of that table, cast once, with one row
per key: the highest `revision` where the table has one, then the batch read
last.
Every row carries its target. With no `--target` the model reads every
target's rows, and every source has a `target` column to filter on: a
question id is a target's own, so every join and window on one also matches
the target. `--target` keeps one target's rows in every source.

No view the app runs carries a dollar figure. What a run took is in time,
turns and tokens; what a replay or a build costs the warehouse is in time and
bytes read.

Every status, number and label is defined here, once. The app runs the named
views and lays out what they return:

  names -> every                    what the app calls each run, measurement, question and
                                    candidate, in one answer
  workflows -> run_row, run_total, run_detail, work_by_kind
                                    each workflow run: the runs table (its numbers are the
                                    run_facts source, computed once a run), one run in full
  timeline -> by_time               one run's steps, checks and candidate moves, in plain words
  measurements -> labels, one, latency_trend; measurement_splits -> by_split
                                    one measurement, and its pass rate per split with a 95% range
  answers -> by_question, by_run, one
                                    a measurement's answers, a question's answers, one answer in full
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
                                    commits, branch and pull request
  quality_points -> trend           the quality number over time
  recently_asked -> by_check        each check on the questions people asked in the week before it
  log_samples -> by_window          each read of the logs, and the asks of stored questions in it
  timings -> by_query, latest_replay, query_history, traffic_by_source, traffic_by_query;
  timing_calls -> of_query          every call a replay sent for one query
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
                                    and the questions each change moved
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
from record import (EVENTS, OUTCOMES, RELEASE_EVENTS, KEYED_SCHEMA, KIND_LABEL, KINDS, KINDS_NO_COLUMN, PREFIX,  # noqa: E402
                    FALLBACK_LABEL, FLIP_LABEL, SCHEMA, SELECTION_LABEL, STATUS_LABEL, STEP_REASON_LABEL, TASK_LABEL,
                    TEST_LABEL, WILSON_Z)
from boxes.compare_rules import REGRESSION_TRIES as REGRESSION_ATTEMPTS  # noqa: E402
from boxes import decide_rules, loop_rules  # noqa: E402
from boxes.decide_rules import KEPT_REPLAYED_WORDS, REASON_WORDS  # noqa: E402
from boxes.diagnose_rules import FLIP_OWNER as FLIP_OWNER_OF  # noqa: E402
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
from boxes import score_rules  # noqa: E402
from boxes.score_rules import NOT_CHECKABLE, NOT_SCORED, SEARCH_SPLIT as SPLIT  # noqa: E402
from ledger import HELD_OUT_SPLITS  # noqa: E402
import costmodel  # noqa: E402
import rules  # noqa: E402

SAFE = re.compile(r"^[a-z_][a-z0-9_]{0,62}(\.[a-z_][a-z0-9_]{0,62})?$")
SAFE_TARGET = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
SCHEMA_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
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


def raw_sql(table: str, batches: list[str], target: str | None, every_revision: bool = False,
            every_content: bool = False) -> str:
    """Every batch of one table, cast to the declared types, one row per key,
    and only the target's rows when one is named. A typed empty first row
    names every column, so a batch written before a column existed reads it
    as null instead of failing the union. `every_revision` keeps one row per
    key and revision instead: a golden's history. `every_content` keeps one row
    per key and content hash (the set's tables, record.CONTENT_TABLES): every
    content ever stored, even two at one revision, for a reader that finds a
    row by the hash another row names."""
    _, cols = SCHEMA[table]
    names = ["key", *(c for c, _, _ in cols)]
    empty = ", ".join(f'null::varchar as "{c}"' for c in names)
    # `__part` is the order a batch was read in: the tie-break after revision.
    # A part that is already a select (local storage's glob, `local_part`)
    # brings its own order: the file it was read from.
    parts = [f"select {empty}, null::bigint as \"__part\" where false",
             *(b if b.startswith("select ") else f"select *, {i} as \"__part\" from {b}"
               for i, b in enumerate(batches))]
    union = "\n        union all by name\n        ".join(parts)
    casts = ['"key"::varchar as "key"'] + [
        f'try_cast("{c}" as {t}) as "{c}"' if t != "varchar" else f'"{c}"::varchar as "{c}"'
        for c, t, _ in cols]
    where = f"\n    where \"target\" = '{target}'" if target else ""
    # Revision first, then the row written later, then the batch read later:
    # two rows of one golden and revision (the set's tables keep both contents,
    # record.CONTENT_TABLES) are decided by when they were written, never by
    # the order they were loaded in.
    order = (('try_cast("revision" as integer) desc nulls last, ' if "revision" in names else "")
             + ('try_cast("at" as timestamp) desc nulls last, ' if "at" in names else "") + '"__part" desc')
    # One row per declared key (the key's columns, not the `key` text, which
    # also carries a content hash in the set's tables).
    part = ", ".join(f'"{k}"' for k in SCHEMA[table][0])
    return ("select * exclude (\"__part\") from (\n    select " + ",\n      ".join(casts) + ', "__part"'
            f"\n    from (\n        {union}\n    ){where}"
            f"\n    qualify row_number() over (partition by {part}"
            + (', "revision"' if every_revision else "") + (', "content_sha"' if every_content else "")
            + f" order by {order}) = 1\n    )")


def local_part(folder: pathlib.Path | str) -> str:
    """Every file of one table in local storage (record.py's local loader),
    as one part. A file's name starts with the order it was loaded in, so a
    later file's row wins a tie, as a later batch's does."""
    return (f"select * exclude (\"filename\"), "
            f"try_cast(regexp_extract(\"filename\", '([0-9]+)__[^/]*$', 1) as bigint) as \"__part\" "
            f"from read_csv('{folder}/*.csv', all_varchar = true, union_by_name = true, filename = true)")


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

# A candidate's measurements, the baseline replayed beside each confirm
# included: record.py links it as `beside_confirm`, naming the confirm in
# `paired_with`.
CANDIDATE_RUNS_ALL = """select * from ({candidate_run})"""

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
# `base_b` to `cand_b`, of `out_of` scored): a try that measured the set in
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
        sum(m.passed) as passed, sum(m.decided) as out_of, sum(m.total_ms) as total_ms,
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
        count(*) filter (where a.outcome = 'pass'), count(*) filter (where {scored_a}), null, null, null,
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
      select cr.candidate_id, 'baseline_every', coalesce(nullif(m.side, ''), 'a'), sum(m.passed), sum(m.decided), null,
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
# separate runs, so `attempt` is 0. An empty text is null, as a stored
# empty column reads.
def _j(doc: str, path: str) -> str:
    return f"nullif(json_extract_string({doc}, '$.{path}'), '')"


def _sum(doc: str, *paths: str) -> str:
    """The sum of the numbers that are there; null when none is (record.total)."""
    xs = [f"try_cast({_j(d, p)} as double)" for d, p in ((doc, x) if isinstance(x, str) else x for x in paths)]
    return f"(case when {' and '.join(f'{x} is null' for x in xs)} then null else {' + '.join(f'coalesce({x}, 0)' for x in xs)} end)"


_D, _E = "v.detail_json", "i.event_json"
ANSWER_FACTS = {
    "split": _j(_D, "split"), "verdict": _j(_D, "verdict"),
    "passed": (f"(case when {_j(_D, 'counts')} = 'false' then null else "
               f"(case {_j(_D, 'outcome')} when 'pass' then true when 'fail' then false end) end)"),
    "outcome": _j(_D, "outcome"), "golden_revision": _j(_D, "golden_revision"),
    "doubted": "coalesce(v.flags, '') like '%doubted%'", "no_golden": _j(_D, "no_golden"),
    "final_query": _j(_E, "final_query"), "answer_text": _j(_E, "answer_text"), "judge_reason": _j(_D, "reason"),
    "seconds": _j(_E, "wall_seconds"), "turns": _j(_E, "num_turns"),
    "tool_calls": (f"coalesce(try_cast({_j(_E, 'host_tool_uses')} as integer), "
                   f"{_sum(_E, 'n_get_context', 'n_execute')})"),
    "cost_usd": f"round({_sum(_E, 'cost_usd', (_D, 'judge.judge_cost_usd'))}, 6)",
    "input_tokens": _sum(_E, "input_tokens", "cache_read_tokens", "cache_write_tokens"),
    "output_tokens": _sum(_E, "output_tokens"),
    **{c: _j(_D, "search." + c) for c in ("entities_required", "entities_delivered", "retrieval",
                                         "retrieval_recall", "retrieval_recall_exact", "retrieval_needed",
                                         "retrieval_found")},
    "model_gap": f"nullif(array_to_string(json_extract_string({_D}, '$.judge.model_gap[*]'), '; '), '')",
    "scorer": (f"coalesce({_j(_D, 'judge.scorer')}, "
               f"case when {_j(_D, 'verdict')} is not null then 'llm' else '' end)"),
    "judge_votes": _j(_D, "judge.judge_votes"), "judge_agree": _j(_D, "judge.judge_agree"),
    "counts": _j(_D, "counts")}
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
    ("case_sha", "varchar"), ("counts", "boolean"))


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


# Each need of an answer run's answers, read from its Scorecard's needs.
RETRIEVAL_NEED_FROM_VALUES = """select s.named_run || '|' || n.qid || '|0|' || n.need as "key",
      s.named_run as run_id, m.workflow_run_id, m.target, n.qid, 0 as attempt, n.need, n.kind, n.found, n.delivery,
      n.miss_reason, n.unmeasured
    from ({workflow_scorecards}) s
    join ({search_need}) n on n.scorecard_id = s.scorecard_id
    join ({measurement_stored}) m on m.run_id = s.named_run"""

# A latency replay's queries, read from its values: each item of the
# Measurement the workflow named (R's, whose run_id is the run's name), its
# replay row whole in event_json. One row per query, in the columns the
# timing table had, so every latency view reads them unchanged. Where it ran
# (`ran_on`) and each call's id and round trip were read by Measure
# (boxes/measure_replay.measure_run). An error reads on one line, as it did.
TIMING_COLUMNS = (
    ("run_id", "varchar"), ("workflow_run_id", "varchar"), ("target", "varchar"), ("query_id", "varchar"),
    ("source_name", "varchar"), ("median_ms", "double"), ("max_ms", "double"), ("served_from", "varchar"),
    ("bytes", "bigint"), ("rows_sha", "varchar"), ("stable", "boolean"), ("error", "varchar"),
    ("min_ms", "double"), ("query_text", "varchar"), ("times_run", "double"), ("table_id", "varchar"),
    ("engine", "varchar"), ("tags", "varchar"), ("served_tier", "varchar"), ("served_mode", "varchar"),
    ("measured_on", "varchar"), ("served_by_stable", "boolean"), ("as_of_form", "varchar"),
    ("skipped", "varchar"), ("data_as_of", "varchar"), ("error_reason", "varchar"))
_R = "i.event_json"


def _list(doc: str, path: str) -> str:
    return f"nullif(array_to_string(json_extract_string({doc}, '$.{path}[*]'), ','), '')"


def _one_line(x: str) -> str:
    return f"nullif(trim(regexp_replace({x}, '\\s+', ' ', 'g')), '')"


TIMING_FACTS = {
    "source_name": _j(_R, "source"), "median_ms": _j(_R, "median_ms"), "max_ms": _j(_R, "max_ms"),
    "min_ms": _j(_R, "min_ms"),
    # The retired name for an extract read as `extract`, with no lambda (DuckDB 1.5 warns the arrow goes).
    "served_from": (f"nullif(trim(replace(regexp_replace(',' || array_to_string(json_extract_string({_R}, "
                    f"'$.served_from[*]'), ',,') || ',', ',{rules.RETIRED_EXTRACT},', ',{rules.EXTRACT},', 'g'), "
                    f"',,', ','), ','), '')"),
    "bytes": _j(_R, "query_cost_bytes"), "rows_sha": _j(_R, "rows_sha"),
    "stable": f"not coalesce(try_cast({_j(_R, 'unstable_rows')} as boolean), false)",
    "error": _one_line(f"json_extract_string({_R}, '$.error')"),
    # The replay row keeps the text under a key a managed database refuses to
    # see written in raw SQL (SchemaTest), so the path is spelled from parts.
    "query_text": f"nullif(trim(json_extract_string({_R}, '$.' || chr(113) || 'uery')), '')",
    "times_run": _j(_R, "count"),
    "table_id": _j(_R, "served_by.tableId"), "engine": _j(_R, "ran_on"),
    "tags": (f"coalesce({_list(_R, 'tags')}, nullif(array_to_string(list_sort(json_keys({_R}, '$.surfaces')), ','), ''), "
             f"{_j(_R, 'surface')})"),
    "served_tier": _j(_R, "served_by.tier"), "served_mode": _j(_R, "served_by.mode"),
    "measured_on": _j(_R, "served_by.measuredOn"), "served_by_stable": _j(_R, "served_by_stable"),
    "as_of_form": _j(_R, "as_of_form"),
    "skipped": (f"case when json_array_length(json_extract({_R}, '$.skipped')) > 0 "
                f"then json_extract({_R}, '$.skipped')::varchar end"),
    "data_as_of": _j(_R, "served_by.dataAsOf"), "error_reason": _j(_R, "error_reason")}
# The measurements a timing row is read from: the replays the workflow named.
REPLAY_ITEMS = """select i.*, m.workflow_run_id as m_workflow_run_id, m.target as m_target
    from ({measurement_item}) i join ({measurement_stored}) m on m.run_id = i.run_id
    where m.instrument = 'replay' and coalesce(m.measurement_id, '') <> m.run_id"""


def timing_from_values() -> str:
    own = {"run_id": "i.run_id", "workflow_run_id": "i.m_workflow_run_id", "target": "i.m_target",
           "query_id": "i.qid"}
    exprs = ["i.run_id || '|' || i.qid as \"key\""] + [
        f'try_cast({own.get(c, TIMING_FACTS.get(c))} as {t}) as "{c}"' for c, t in TIMING_COLUMNS]
    return "select " + ",\n      ".join(exprs) + "\n    from ({replay_items}) i"


# Each call a replay sent for a query, in order (`seq` from 0), from the
# query's call log in its Measurement item.
TIMING_CALL_FROM_VALUES = """select run_id || '|' || query_id || '|' || seq as "key", *
    from (select i.run_id, i.m_workflow_run_id as workflow_run_id, i.m_target as target, i.qid as query_id,
        c.seq::integer as seq, json_extract_string(c.c, '$.role') as role,
        try_cast(json_extract_string(c.c, '$.start') as timestamp) as started_at,
        try_cast(json_extract_string(c.c, '$.end') as timestamp) as ended_at,
        try_cast(json_extract_string(c.c, '$.ms') as double) as ms,
        try_cast(json_extract_string(c.c, '$.round_trip_ms') as double) as round_trip_ms,
        nullif(json_extract_string(c.c, '$.correlation_id'), '') as correlation_id,
        try_cast(json_extract_string(c.c, '$.bytes') as bigint) as bytes,
        coalesce(nullif(trim(json_extract_string(c.c, '$.error_text')), ''),
                 case when json_extract_string(c.c, '$.error') = 'true' then 'the call failed' end) as error,
        nullif(json_extract_string(c.c, '$.table_id'), '') as table_id,
        nullif(json_extract_string(c.c, '$.tier'), '') as tier
      from ({replay_items}) i, (select unnest(json_extract(i.event_json, '$.call_log[*]')) as c,
                                       generate_subscripts(json_extract(i.event_json, '$.call_log[*]'), 1) - 1 as seq) c)"""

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


def state_sql(template: str, alias: str) -> str:
    """STATE_N or STATE_LABEL for the measurement `alias`, reading the parts `kept_changes` and `kept_models`."""
    out = template.replace("{alias}", alias)
    for name in ("kept_changes", "kept_models"):
        out = out.replace("{" + name + "}", "select * from " + CTE.format(name))
    return out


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

# Each question's stability over every run of the model people use now: the
# model (content hash, else version) and set version of the latest
# measurement of the model in use (`in_use`: a baseline, a plain measure, or
# a kept change's own check), and every such measurement of that same model
# and set. Only runs that completed (`complete`). `always_pass` passed every scored try, `always_fail` failed every
# one, `unstable` did both; `held` has no scored try or a golden the judge doubted. With no minimum of tries, so
# always_pass is not the keep rule's stable pass (boxes/compare_rules.py stable_pass), which needs three.
QUESTION_STABILITY = """with m as (
      select m.run_id, m.target, coalesce(nullif(m.content_hash, ''), m.base_version) as model_key, m.set_sha,
        m.started_at
      from ({measurement}) m where m.kind = 'quality' and not m.voided and {in_use_m} and {complete}),
    -- each target's own latest model and set: two targets are never compared
    latest as (select target, model_key, set_sha from m
               qualify row_number() over (partition by target order by started_at desc nulls last, run_id desc) = 1),
    a as (select a.target, a.qid, a.outcome, a.doubted, m.model_key, m.run_id
          from ({answer}) a join m using (run_id)
          join latest l on l.target = m.target and l.model_key = m.model_key
            and l.set_sha is not distinct from m.set_sha)
    select s.*, s.target || '|' || s.qid as stability_key, c.question,
      case when s.tries = 0 or s.doubted then 'held' when s.passes = s.tries then 'always_pass'
           when s.passes = 0 then 'always_fail' else 'unstable' end as stability
    from (select target, qid, max(model_key) as model_key, count(distinct run_id) as runs,
                 count(*) filter (where {scored}) as tries, count(*) filter (where outcome = 'pass') as passes,
                 coalesce(bool_or(doubted), false) as doubted
          from a group by target, qid) s
    left join ({case}) c on c.target = s.target and c.qid = s.qid"""

# One row per answer, with what a page of it shows: the question's text, the
# measurement it belongs to, and the class of its flip when the two runs of
# its check disagreed on it.
ANSWER_DETAIL = """select a.* exclude (outcome), a.outcome as outcome_code, c.question, m.label as measurement_label, m.started_at as measured_at,
      m.role as measurement_role, m.rerun as measurement_rerun, m.candidate_id as measurement_candidate, m.check_n, m.base_version, m.draft,
      f.cause as flip_cause, {flip_owner} as flip_owner, {cause_label} as flip_cause_label,
      -- `unsure` (`needs_human`): neither right nor wrong. The judges disagreed, or were not sure
      -- enough, and left it to a person. judge_agree says which; it is null for one vote, and then
      -- neither is said.
      case when a.outcome = 'unsure' then
             case try_cast(a.judge_agree as boolean) when false then 'judges disagreed'
                  when true then 'judges not sure' else 'left for a person' end
           when a.outcome = 'pass' then 'right' when a.outcome = 'fail' then 'wrong'
           when a.outcome = 'near' then 'near match'
           when a.outcome = 'not_counted' then 'not counted: key judged wrong' else 'no verdict' end as outcome
    from ({answer_retrieval}) a
    left join ({case}) c on c.target = a.target and c.qid = a.qid
    left join ({measurement_labelled}) m on m.run_id = a.run_id
    left join (select qid, run_id, max(cause) as cause
               from (select qid, unnest(string_split(run_a || ',' || run_b, ',')) as run_id, cause
                     from ({flip}))
               group by qid, run_id) f on f.qid = a.qid and f.run_id = a.run_id"""

# Each answer's search split (score_rules.search_group): whether search found
# everything its golden needs, and whether the answer was right, wrong or
# neither. `retrieval_state` is what record.py stored (`complete`, `short`,
# `not_checkable`), with `recall`, the share of the needed entities delivered
# (credited), and `recall_exact` (the field itself only). A golden that names
# no entity is `not_checkable`, never found. `retrieval_group` is one of the
# six, or `not_checkable`, or `not_scored` (no verdict, or `not_counted`:
# outside the split). `entities_needed` and `entities_found` count the same
# needs as `recall` (a group of alternatives is one), for "k of n entities found".
ANSWER_RETRIEVAL = """select x.*, {group} as retrieval_group
    from (select a.*, coalesce(nullif(a.retrieval, ''), '{not_checkable}') as retrieval_state,
            a.retrieval_recall as recall, a.retrieval_recall_exact as recall_exact,
            a.retrieval_needed as entities_needed, a.retrieval_found as entities_found
          from ({answer}) a) x"""
# The stored answer outcome as search_group reads it: a near match and an
# unsure answer are neither (score_rules.NEITHER).
SEARCH_GROUP = score_rules.search_group_sql(
    "case retrieval_state when 'complete' then true when 'short' then false end",
    "case when outcome in ('pass', 'fail') then outcome when outcome in ('near', 'unsure') then 'neither' end")

# The search split over time: one row per try (a measurement, or every
# part of a try measured in parts), with each group's count, `found` (the
# three found groups), `checked` (all six), the mean recall over the checked
# answers, and the pass rate over the same answers the history scores. An
# answer in no group was not checked (`not_checkable`) or has no verdict
# (`not_scored`). `near` and `unsure` count the answers that were neither,
# checked or not.
# `entity_share` is the headline: entities search found out of the entities
# the checked answers needed, pooled (`entities_found` / `entities_needed`).
# `in_use`: a try of a model people use, over the whole set (never the draft
# of a candidate that was not kept, a rerun of chosen questions, focus
# questions, or a run that did not complete); only
# those make the trend. `is_latest`: a target's newest such try. `run_id` is its
# first part, the page a link opens; `run_ids` is every part's, comma-joined,
# for what was stored per part (its misses, its issues).
RETRIEVAL_POINTS = """select p.*, p.found * 1.0 / nullif(p.checked, 0) as found_share,
      p.entities_found * 1.0 / nullif(p.entities_needed, 0) as entity_share,
      p.passed * 1.0 / nullif(p.scored, 0) as pass_rate,
      p.in_use and row_number() over (partition by p.target, p.in_use order by p.started_at desc, p.point_key desc) = 1
        as is_latest
    from (select coalesce(m.workflow_run_id || '|' || m.check_n::varchar || '|' || nullif(m.side, ''), m.run_id) as point_key,
            max(m.target) as target, max(m.workflow_run_id) as workflow_run_id, max(m.check_n) as check_n,
            max(m.side) as side, min(m.run_id) as run_id, count(distinct m.run_id) as parts,
            string_agg(distinct m.run_id, ',' order by m.run_id) as run_ids,
            min(m.started_at) as started_at, min(m.label) as label, max(m.role) as role,
            max(m.candidate_id) as candidate_id, max(m.base_version) as base_version,
            bool_and({in_use_m} and m."full") as in_use,
            bool_and(m.role = 'candidate' and m."full") as full_candidate,
            count(*) as answers,
            count(*) filter (where a.outcome = 'pass') as passed,
            count(*) filter (where a.{scored}) as scored,
            {group_counts},
            count(*) filter (where a.retrieval_group = '{not_checkable}') as not_checkable,
            count(*) filter (where a.outcome = 'near') as near,
            count(*) filter (where a.outcome = 'unsure') as unsure,
            count(*) filter (where a.retrieval_group = '{not_scored}') as not_scored,
            count(*) filter (where a.retrieval_group in ({groups})) as checked,
            count(*) filter (where a.retrieval_group like 'found_%') as found,
            avg(a.recall) filter (where a.retrieval_group in ({groups})) as mean_recall,
            coalesce(sum(a.entities_needed) filter (where a.retrieval_group in ({groups})), 0) as entities_needed,
            coalesce(sum(a.entities_found) filter (where a.retrieval_group in ({groups})), 0) as entities_found
          from ({measurement_labelled}) m
          join ({answer_retrieval}) a on a.run_id = m.run_id
          where m.kind = 'quality' and not m.voided
          group by 1) p"""

# One measurement's pass rate per split (`all` is every question it
# answered), with the 95% Wilson range.
MEASUREMENT_SPLITS = """select run_id, target, split, run_id || '|' || split as split_key, passed, scored, questions,
      questions - scored as not_scored, {low} as low, {high} as high
    from (select run_id, max(target) as target, coalesce(nullif(split, ''), 'none') as split,
                 count(*) filter (where outcome = 'pass') as passed,
                 count(*) filter (where {scored}) as scored, count(*) as questions
          from ({answer}) group by all
          union all
          select run_id, max(target), 'all', count(*) filter (where outcome = 'pass'),
                 count(*) filter (where {scored}), count(*)
          from ({answer}) group by run_id)"""

# The quality number over time: one row per VALID check of a model people
# use, and split: a baseline, a plain measure, a confirm, or the check of a
# candidate that was kept (`in_use`: after a kept change, its check measured
# the model people use). A candidate that was not kept is never a point.
# The two runs of a check are pooled: `passed` of `scored` over both, with
# the 95% Wilson range of that pooled rate.
QUALITY_POINTS = """select workflow_run_id, target, check_n, split, workflow_run_id || '|' || check_n || '|' || split as point_key,
      "at", role, candidate_id, passed, scored, questions, passed * 1.0 / nullif(scored, 0) as rate, {low} as low, {high} as high
    from (select s.workflow_run_id, max(k.target) as target, s.check_n, s.split, max(k."at") as "at", max(k.role) as role,
                 max(k.candidate_id) as candidate_id,
                 sum(s.passed) as passed, sum(s.scored) as scored, max(s.scored) as questions
          from ({check_split}) s
          join ({check}) k on k.workflow_run_id = s.workflow_run_id and k.check_n = s.check_n
          where k.verdict = 'VALID' and not k.voided and {in_use_k}
          group by all)"""
# ---- Before and after, defined once ----
# "Before" is the first measurement in the record of the model people use,
# "after" the latest. The three parts below give the app that, for quality
# and for query time, with no arithmetic left to the page.

# Each kept change, numbered across the record in the order it was first
# measured (`change_n`: change 1, change 2, ... whatever its kind). A
# quality change is first measured by its candidate's own check, a latency
# change by its confirm replay. `kept_at` is when it was first marked kept;
# `measured_run_id` is the measurement that shows it (the page a marker on a
# chart opens). `title` is the candidate's own title, `candidate_name` the
# name the app uses for it elsewhere ("Quality change 1: ...").
KEPT_CHANGES = """with k as (
      select candidate_id, min("at") as kept_at from ({candidate_event})
      where event in ({kept}) group by candidate_id),
    m as (select candidate_id, min(started_at) as measured_at, min(run_id) filter (where started_at = mt) as first_run_id
          from (select *, min(started_at) over (partition by candidate_id) as mt from ({measurement_counted})
                where nullif(candidate_id, '') is not null and "full" and role in ('candidate', 'confirm'))
          group by candidate_id)
    select c.candidate_id, c.target, c.workflow_run_id, c.kind, nullif(c.title, '') as title,
      s.title as candidate_name, s.status, s.status_label, k.kept_at,
      coalesce(m.measured_at, k.kept_at) as measured_at,
      case when c.kind = 'latency' then coalesce(s.confirm_run_id, m.first_run_id) else m.first_run_id end
        as measured_run_id,
      row_number() over (partition by c.target order by coalesce(m.measured_at, k.kept_at), c.candidate_id)
        as change_n
    from ({candidate}) c
    join ({candidate_status}) s on s.candidate_id = c.candidate_id
    join k on k.candidate_id = c.candidate_id
    left join m on m.candidate_id = c.candidate_id
    where s.status in ({kept})"""

# The model each kept change was measured on: one row per measurement of
# its candidate (its own check, or a latency candidate's confirm replay), with
# the package and the two hashes it recorded. `package` is the target when a
# row did not record one.
KEPT_MODELS = """select x.candidate_id, x.target, x.change_n,
      coalesce(nullif(m.package, ''), m.target) as package, nullif(m.model_sha, '') as model_sha,
      nullif(m.content_hash, '') as content_hash
    from ({kept_changes}) x
    join ({measurement}) m on m.candidate_id = x.candidate_id and m.role in ('candidate', 'confirm')
    where not m.voided"""

# Which model a measurement measured, from the kept changes: for a kept
# candidate's own check or replay, that change; else the kept change measured
# on the same model: the same package and `model_sha` when both rows have
# one, else the same package and `content_hash`; else, when no hash matches
# (a row with no hash), the newest change kept before it started. A new run's
# baseline of a model a change was kept on is that change, though another
# target package's change was kept earlier. `{alias}` is the measurement,
# with `package`, `model_sha` and `content_hash` as KEPT_MODELS gives them;
# `in_use` its column saying it measured the model people use. In words
# (STATE_LABEL, joined to that change as `x`): "Before any change", "With
# Quality change 2" (the change's name as the app gives it, CANDIDATE_TITLE),
# or "Not kept: ...".
STATE_N = """(case when {alias}.in_use and {alias}.candidate_id in (select candidate_id from ({kept_changes}))
            then (select max(change_n) from ({kept_changes}) x where x.candidate_id = {alias}.candidate_id)
           when {alias}.in_use
            then coalesce(
              (select max(x.change_n) from ({kept_models}) x where x.target = {alias}.target
                 and x.package = {alias}.package and x.model_sha = {alias}.model_sha),
              (select max(x.change_n) from ({kept_models}) x where x.target = {alias}.target
                 and x.package = {alias}.package and x.content_hash = {alias}.content_hash),
              (select max(change_n) from ({kept_changes}) x
                  where x.target = {alias}.target and x.kept_at <= {alias}.started_at)) end)"""
STATE_LABEL = """(case when not {alias}.in_use
            then 'Not kept: ' || coalesce(regexp_extract({alias}.candidate_name, '^[^:]*'), 'a change')
           when {alias}.state_n is null then 'Before any change'
           else 'With ' || coalesce(nullif(regexp_extract(x.candidate_name, '^[^:]*'), ''),
                                     'change ' || {alias}.state_n) end)"""

# One row per try of a full quality measurement: every question of the set,
# not a rerun of chosen questions, not focus questions, run to the end. A
# try measured in parts is one row (`run_ids` lists the parts, `run_id` is
# the first). Its answers split into right, near match, unsure, wrong and no
# verdict, which add up to `answers`; a near match and an unsure answer are
# neither right nor wrong (score_rules.NEITHER). The same for
# the working (dev) and holdout questions.
QUALITY_TRIES = """select coalesce(m.workflow_run_id || '|' || m.check_n::varchar || '|' || nullif(m.side, ''), m.run_id)
        as try_key,
      coalesce(m.workflow_run_id || '|' || m.check_n::varchar, m.run_id) as check_key,
      max(m.target) as target, max(m.workflow_run_id) as workflow_run_id, max(m.check_n) as check_n,
      max(nullif(m.side, '')) as side, min(m.run_id) as run_id,
      string_agg(distinct m.run_id, ',' order by m.run_id) as run_ids,
      min(m.started_at) as started_at, max(m.ended_at) as ended_at, max(m.role) as role,
      max(nullif(m.candidate_id, '')) as candidate_id,
      max(coalesce(nullif(m.package, ''), m.target)) as package, max(nullif(m.model_sha, '')) as model_sha,
      max(nullif(m.content_hash, '')) as content_hash,
      count(*) as answers,
      count(*) filter (where a.outcome = 'pass') as right_answers,
      count(*) filter (where a.outcome = 'near') as near_answers,
      count(*) filter (where a.outcome = 'unsure') as unsure_answers,
      count(*) filter (where a.outcome = 'fail') as wrong_answers,
      count(*) filter (where coalesce(a.outcome, 'none') not in ('pass', 'near', 'unsure', 'fail')) as no_verdict_answers,
      count(*) filter (where a.split = 'dev') as working_answers,
      count(*) filter (where a.split = 'dev' and a.outcome = 'pass') as working_right,
      count(*) filter (where a.split = 'holdout') as holdout_answers,
      count(*) filter (where a.split = 'holdout' and a.outcome = 'pass') as holdout_right
    from ({measurement_labelled}) m
    join ({answer}) a on a.run_id = m.run_id
    where m.kind = 'quality' and m."full" and not m.voided
    group by 1, 2"""

# One row per full quality measurement (a check: its tries together), with
# each number averaged over its tries and the tries listed ("81, 74", try 1
# first). A check the harness stored as not VALID, or one with a voided try,
# is left out. `in_use`: it
# measured the model people use (not a candidate that was not kept).
# `is_first` and `is_latest`: the target's first and latest such
# measurement: "before" and "after". `measured_again`: the same model as the
# point before it, measured again (a new run's baseline). `state_n` and `state_label` say which
# model it measured ("Before any change", "With Quality change 1"); `open_run_id` is
# the page a click on it opens (its first try).
QUALITY_HISTORY = """with t as (select * from ({quality_tries})),
    c as (select t.check_key, max(t.target) as target, max(t.workflow_run_id) as workflow_run_id,
            max(t.check_n) as check_n, min(t.started_at) as started_at, max(t.ended_at) as ended_at,
            max(t.role) as role, max(t.candidate_id) as candidate_id, count(*) as tries,
            max(t.package) as package, max(t.model_sha) as model_sha, max(t.content_hash) as content_hash,
            max(t.answers) as answers,
            avg(t.right_answers) as right_avg, avg(t.near_answers) as near_avg, avg(t.wrong_answers) as wrong_avg,
            avg(t.unsure_answers) as unsure_avg, avg(t.right_answers + t.wrong_answers) as decided_avg,
            avg(t.no_verdict_answers) as no_verdict_avg,
            -- added up over the tries, in whole answers: what a number averaged over them left out of the rate
            sum(t.near_answers) as near_total, sum(t.unsure_answers) as unsure_total,
            string_agg(t.right_answers::varchar, ', ' order by t.side, t.started_at) as right_tries,
            max(t.working_answers) as working_answers, avg(t.working_right) as working_right_avg,
            string_agg(t.working_right::varchar, ', ' order by t.side, t.started_at) as working_tries,
            max(t.holdout_answers) as holdout_answers, avg(t.holdout_right) as holdout_right_avg,
            string_agg(t.holdout_right::varchar, ', ' order by t.side, t.started_at) as holdout_tries,
            arg_min(t.run_id, coalesce(t.side, '') || t.started_at::varchar) as open_run_id,
            string_agg(t.run_id, ',' order by t.side, t.started_at) as try_run_ids
          from t
          left join ({check}) k on k.workflow_run_id = t.workflow_run_id and k.check_n = t.check_n
          -- a check one of whose tries was voided is no measurement: its verdict was of both tries
          where coalesce(k.verdict, 'VALID') = 'VALID' and not coalesce(k.voided, false)
          group by t.check_key),
    u as (select c.*, {in_use_c} as in_use, s.title as candidate_name from c
          left join ({candidate_status}) s on s.candidate_id = c.candidate_id),
    n as (select u.*, {state_n} as state_n from u)
    select n.*, {state_label} as state_label, x.title as state_change_title,
      n.right_avg * 1.0 / nullif(n.answers, 0) as right_share,
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at, n.check_key) = 1
        as is_first,
      -- the same model as the point before it on the line, measured again
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at, n.check_key) > 1
        and n.state_n is not distinct from lag(n.state_n) over (partition by n.target, n.in_use order by n.started_at, n.check_key)
        as measured_again,
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at desc, n.check_key desc) = 1
        as is_latest
    from n left join ({kept_changes}) x on x.target = n.target and x.change_n = n.state_n"""

# One row per usable replay (USABLE_REPLAY), the latency twin of
# quality_history: `in_use` (not the replay of a candidate that was not
# kept: a rejected change's replay is never a point on the model's line),
# `is_first` and `is_latest` among those, which model it measured, and the
# typical query (`p50_ms`) and the slowest 5% (`p95_ms`).
LATENCY_HISTORY = """with u as (select m.run_id, m.target, m.workflow_run_id, m.started_at, m.role,
            nullif(m.candidate_id, '') as candidate_id, m.label, m.p50_ms, m.p95_ms, m.total_ms, m.queries,
            coalesce(nullif(m.package, ''), m.target) as package, nullif(m.model_sha, '') as model_sha,
            nullif(m.content_hash, '') as content_hash,
            m.share_instant, m.share_slow, {in_use_m} as in_use, s.title as candidate_name,
            s.status_label as candidate_status_label
          from ({measurement_counted}) m
          left join ({candidate_status}) s on s.candidate_id = m.candidate_id
          where m.kind = 'latency' and m.usable_replay),
    n as (select u.*, {state_n} as state_n from u)
    select n.*, {state_label} as state_label, x.title as state_change_title, n.run_id as open_run_id,
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at, n.run_id) = 1
        as is_first,
      -- the same model as the point before it on the line, measured again
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at, n.run_id) > 1
        and n.state_n is not distinct from lag(n.state_n) over (partition by n.target, n.in_use order by n.started_at, n.run_id)
        as measured_again,
      n.in_use and row_number() over (partition by n.target, n.in_use order by n.started_at desc, n.run_id desc) = 1
        as is_latest
    from n left join ({kept_changes}) x on x.target = n.target and x.change_n = n.state_n"""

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

# Each read of the logs, with the asks it stored for questions the set holds:
# new questions and, since optimize-agents 0.0.34, questions already in it.
# Each change to the model's files (record.py's model_edit), with the
# candidate whose change undoes it (`undone_by`), so a candidate's page shows
# the change it undoes beside its own.
# Each table a replay built for a candidate, with the queries that replay answered from it (a timing row whose
# table_id is the table's): the latency candidate page's "What was built".
# A local build stores its table id short and prefixed ("local-8e7375eae1dd"); a timing stores the path report's
# whole id ("8e7375eae1dd24…"). The two match on the build's id without its prefix leading the timing's.
BUILT_TABLES = """select b.*, q.queries_answered, q.query_ids
    from ({build}) b
    left join lateral (select count(*) as queries_answered, string_agg(t.query_id, ',' order by t.query_id) as query_ids
               from ({timing}) t where t.run_id = b.run_id and t.table_id is not null
                 and (t.table_id = b.table_id or starts_with(t.table_id, regexp_replace(b.table_id, '^[a-z]+-', '')))) q
      on true"""

# A change a box candidate made is left out until it is a candidate here
# (CANDIDATE_WITH_TARGETS): every edit row whose candidate is a stored one the
# `candidate` part does not show.
MODEL_EDITS = """select e.*, u.candidate_id as undone_by
    from ({model_edit}) e
    left join (select undoes, target, min(candidate_id) as candidate_id from ({model_edit})
               where undoes is not null group by all) u on u.undoes = e.edit_id and u.target = e.target
    where coalesce(e.candidate_id, '') not in (
      select candidate_id from ({candidate_stored}) where candidate_id not in (select candidate_id from ({candidate})))"""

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
        case when o.outcome is null then a.scorer else 'person' end as scorer),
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
# Each side's runs of a check, in order (`position`), from the Check's runs_json.
CHECK_RUN_FROM_VALUES = """select k.workflow_run_id || '|' || k.check_n || '|' || u.run_id as "key", k.workflow_run_id,
      k.target, k.check_n, u.side, u.position::integer as "position", u.run_id
    from ({check_value}) k, (
      select 'a' as side, unnest(json_extract_string(k.runs_json, '$.a[*]')) as run_id,
             unnest(range(coalesce(json_array_length(k.runs_json, '$.a'), 0)::bigint)) as "position"
      union all by name
      select 'b' as side, unnest(json_extract_string(k.runs_json, '$.b[*]')) as run_id,
             unnest(range(coalesce(json_array_length(k.runs_json, '$.b'), 0)::bigint)) as "position") u
    where nullif(k.runs_json, '') is not null"""
# A check's pass rate per side and split, from the Check's splits_json.
CHECK_SPLIT_FROM_VALUES = """select k.workflow_run_id || '|' || k.check_n || '|' || u.side || '|' || u.split as "key",
      k.workflow_run_id, k.target, k.check_n, u.side, u.split,
      json_extract(k.splits_json, '$.' || u.side || '.' || u.split || '.passed')::integer as passed,
      json_extract(k.splits_json, '$.' || u.side || '.' || u.split || '.scored')::integer as scored,
      try_cast(json_extract_string(k.splits_json, '$.' || u.side || '.' || u.split || '.low') as double) as low,
      try_cast(json_extract_string(k.splits_json, '$.' || u.side || '.' || u.split || '.high') as double) as high
    from ({check_value}) k, (
      select 'a' as side, unnest(json_keys(k.splits_json, '$.a')) as split
      union all by name
      select 'b' as side, unnest(json_keys(k.splits_json, '$.b')) as split) u
    where nullif(k.splits_json, '') is not null"""
# A flip with its class: the flip classifier's Finding about one pair (code
# `flip`), whose one item names both tries, their verdicts and the check.
FLIP_FROM_VALUES = """select f.run_a || '|' || f.run_b || '|' || f.qid as "key", f.* from (
    select x.workflow_run_id, x.target, json_extract(x.i, '$.check_n')::integer as check_n,
           json_extract_string(x.i, '$.run_a') as run_a, json_extract_string(x.i, '$.run_b') as run_b,
           json_extract_string(x.i, '$.qid') as qid, json_extract_string(x.i, '$.split') as split,
           json_extract_string(x.i, '$.verdict_a') as verdict_a, json_extract_string(x.i, '$.verdict_b') as verdict_b,
           x.cause, coalesce(json_extract_string(x.i, '$.dimension'), '') as dimension
    from (select d.workflow_run_id, d.target, d.cause, json_extract(d.items_json, '$[0]') as i
          from ({finding}) d where d.code = 'flip') x) f"""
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

# A check with why it failed in words, and a flip with its class in words.
# A check's selection is its first measurement's: run a and run b answer the
# same questions. An old check reads as `all`.
CHECK_LABELLED = """select k.*, {test_words} as failed_test_words, coalesce(m.selection, 'all') as selection
    from ({check}) k
    left join (select run_id, selection from ({measurement_labelled})) m on m.run_id = k.first_run"""
# A flip's owner follows from its cause (diagnose_rules.FLIP_OWNER).
FLIP_LABELLED = """select f.*, {cause_label} as cause_label, {owner} as owner from ({flip}) f"""

# One row per replayed query, with where the time goes: `weighted_ms` is its
# median time by how often the workload says it runs (once, when a replay
# stored no count), `share` is that out of its replay's total, `bytes` is
# what the warehouse read to answer it once (empty when the warehouse
# reported none) and `weighted_bytes` that as often as it runs, and
# `stored_table` names the built table that answered it (null: the warehouse
# answered, live).
TIMING_DETAIL = """select t.*, t.median_ms * coalesce(t.times_run, 1) as weighted_ms,
      -- the bytes the warehouse read for it as the workload runs it; empty when none was recorded
      t."bytes" * coalesce(t.times_run, 1) as weighted_bytes,
      t.median_ms * coalesce(t.times_run, 1)
        / nullif(sum(t.median_ms * coalesce(t.times_run, 1)) over (partition by t.run_id), 0) as share,
      case when nullif(t.served_from, '') is null or t.served_from = 'none' then null else t.served_from end
        as stored_table,
      m.started_at as measured_at, m.label as measurement_label,
      m.host as measured_host, m.environment as measured_environment,
      -- the target's latest replay of the model people use (latency_history's is_latest): what the
      -- Latency page opens on. A target with no usable replay of it falls back to its newest replay.
      case when bool_or(coalesce(lh.is_latest, false)) over (partition by t.target) then coalesce(lh.is_latest, false)
           else m.started_at is not distinct from max(m.started_at) over (partition by t.target) end
        as in_latest_replay,
      -- its first: "before" on the Latency page
      coalesce(lh.is_first, false) as in_first_replay,
      -- the named view it runs (`run: src -> by_day`), else empty when it names none
      nullif(regexp_extract(t.query_text, '->\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*$', 1), '') as view_name
    from ({timing}) t
    left join ({measurement_labelled}) m on m.run_id = t.run_id
    left join (select run_id, is_first, is_latest from ({latency_history})) lh on lh.run_id = t.run_id"""

# A latency candidate's effect per query: each confirm replay against the
# base replayed beside it (record.py names it after the confirm, with `b`),
# else a replay in the confirm's own workflow run that no candidate measured
# its tables on (the same server; the run's own baseline counts), else the candidate's own baseline (`base_kind` says
# which: beside, same_run or baseline). One row per
# query either side ran. `saved_ms` is the base's typical time less the
# candidate's (negative: slower). `move`: faster, slower or within, by the
# keep rule's band and floor (decide_rules.move_sql), the ones the
# candidate's replay recorded, else the built-in.
# `*_min_ms` and `*_max_ms` are the range of a side's timed runs: shown, and
# decide nothing.
# `compared`: both sides timed the query; a query that failed on either side
# (no time, no rows) is not compared, and every total reads compared pairs
# only. `same_rows`: both sides returned the same rows; null when not compared.
QUERY_PAIRS = """with bl as (select candidate_id, max(run_id) as run_id from ({candidate_run})
          where role = 'baseline' group by candidate_id),
    sr as (select c.run_id as confirm_run_id, max(t.run_id) as run_id
          from ({candidate_run}) c join ({timing}) t on t.workflow_run_id = c.workflow_run_id
            and t.run_id <> c.run_id
            and t.run_id not in (select run_id from ({candidate_run}) where role <> 'baseline')
          where c.role = 'confirm' group by c.run_id),
    p as (select c.candidate_id, c.target, c.run_id as candidate_run_id,
            coalesce(b.run_id, sr.run_id, bl.run_id) as base_run_id,
            case when b.run_id is not null then 'beside' when sr.run_id is not null then 'same_run'
                 when bl.run_id is not null then 'baseline' end as base_kind
          from ({candidate_run}) c
          left join ({candidate_run}) b on b.candidate_id = c.candidate_id and b.role = 'beside_confirm'
            and b.paired_with = c.run_id
          left join sr on sr.confirm_run_id = c.run_id
          left join bl on bl.candidate_id = c.candidate_id
          where c.role = 'confirm'),
    q as (select distinct p.*, t.query_id from p
          join ({timing}) t on t.run_id = p.candidate_run_id or t.run_id = p.base_run_id)
    select q.*, q.candidate_run_id || '|' || q.query_id as pair_key,
      coalesce(ct.source_name, bt.source_name) as source_name,
      coalesce(ct.query_text, bt.query_text) as query_text,
      coalesce(ct.times_run, bt.times_run) as times_run,
      bt.median_ms as base_ms, bt.min_ms as base_min_ms, bt.max_ms as base_max_ms,
      bt.served_from as base_served_from, bt.table_id as base_table_id, bt.error as base_error,
      ct.median_ms as candidate_ms, ct.min_ms as candidate_min_ms, ct.max_ms as candidate_max_ms,
      ct.served_from as candidate_served_from, ct.table_id as candidate_table_id,
      ct.served_tier as candidate_tier, ct.measured_on as candidate_measured_on,
      ct.served_by_stable as candidate_served_by_stable, ct.skipped as candidate_skipped,
      ct.error as candidate_error,
      bt.median_ms - ct.median_ms as saved_ms,
      (bt.median_ms - ct.median_ms) * coalesce(ct.times_run, bt.times_run, 1) as weighted_saved_ms,
      {move} as move,
      bt.median_ms is not null and ct.median_ms is not null as compared,
      case when bt.rows_sha is null or ct.rows_sha is null then null
        else bt.rows_sha = ct.rows_sha end as same_rows
    from q
    left join ({timing}) ct on ct.run_id = q.candidate_run_id and ct.query_id = q.query_id
    left join ({timing}) bt on bt.run_id = q.base_run_id and bt.query_id = q.query_id
    left join ({measurement}) cm on cm.run_id = q.candidate_run_id"""

# The simulator's forecast for a candidate's option, per query, beside what
# its confirm replay measured (QUERY_PAIRS). `forecast_saves_ms` is what the
# forecast said the option takes off one run; `measured_saves_ms` what the
# replays measured; `miss_ms` the candidate's measured time less its
# forecast (positive: slower than forecast). `forecast_covered`: the
# forecast said a stored table answers it; `answered_by_table`: one did.
FORECAST_MEASURED = """select o.target, o.candidate_id, o.simulation_id, o."option", o.query_id, o.source_name,
      o.before_ms as forecast_before_ms, o.predicted_ms as forecast_ms,
      o.before_ms - o.predicted_ms as forecast_saves_ms, o.covered as forecast_covered,
      o.stored_table as forecast_table, o.missed_because as forecast_missed_because,
      p.candidate_run_id, p.base_run_id, p.base_kind, p.base_ms, p.candidate_ms, p.saved_ms as measured_saves_ms,
      p.candidate_ms - o.predicted_ms as miss_ms, p.candidate_table_id is not null as answered_by_table,
      p.candidate_tier, p.candidate_skipped, p.same_rows, p.move,
      coalesce(p.times_run, o.times_run) as times_run, p.query_text,
      o.candidate_id || '|' || o.simulation_id || '|' || o."option" || '|' || o.query_id
        || '|' || coalesce(p.candidate_run_id, '') as forecast_key
    from ({option_rows}) o
    join ({query_pairs}) p on p.candidate_id = o.candidate_id and p.query_id = o.query_id
    where o.candidate_id is not null"""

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

# One row per simulated option, with the candidate that wrote it, if one did.
# Several candidates can choose one option (a try that was not kept, then
# another that was): the option is still one row. `candidate_id` and its
# status are the kept one's, else the newest's; `candidates` counts them and
# `candidates_words` names each with its status, oldest first ("Latency change 2:
# tried, not kept; Latency change 3: kept").
OPTION_CHOSEN = """with ch as (
      select c.target, c.option_id, c.simulation_id,
        arg_max(c.candidate_id, (case when s.status in ({kept}) then '1' else '0' end) || c.candidate_id) as candidate_id,
        count(*) as candidates,
        string_agg(regexp_extract(s.title, '^[^:]*') || ': ' || s.status_label, '; ' order by c.candidate_id)
          as candidates_words
      from ({candidate}) c left join ({candidate_status}) s on s.candidate_id = c.candidate_id
      where c.kind = 'latency' and nullif(c.option_id, '') is not null
      group by all)
    select o.*, ch.candidate_id, s.status as candidate_status, s.status_label as candidate_status_label,
      coalesce(ch.candidates, 0) as candidates, ch.candidates_words,
      ch.candidate_id is not null as chosen, w.started_at as simulated_at
    from ({option}) o
    left join ({workflow}) w on w.workflow_run_id = o.workflow_run_id
    left join ch on ch.target = o.target and ch.option_id = o.option and ch.simulation_id = o.simulation_id
    left join ({candidate_status}) s on s.candidate_id = ch.candidate_id"""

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

# One option's forecast for one replayed row, with the option's own facts:
# what a page of one replayed row reads to say whether it can get faster.
# `saves_ms` is the time the option is forecast to take off one run of it.
OPTION_ROWS = """select p.*, p.before_ms - p.predicted_ms as saves_ms,
      o."key" as option_key, o.kind as option_kind, o."source" as option_source, o.grain as option_grain,
      o.chosen, o.candidate_id, o.candidate_status_label, o.feasible, o.infeasible_because as option_infeasible_because,
      o.build_ms, o.build_ms_per_day, o.max_build_ms_per_day, o.refreshes_per_day, o.build_bytes,
      o.stored_bytes, o.simulated_at
    from ({option_query}) p
    left join ({option_chosen}) o on o.target = p.target and p."option" = o."option"
      and p.simulation_id = o.simulation_id"""

# Each option's result per domain (record.py's `domain_result`), the
# forecast with what a replay of the same option measured beside it, and
# whether it is from the target's newest simulation (`newest`).
DOMAIN_RESULTS = """with d as (select r.*, w.started_at as simulated_at, o.build_ms_per_day, o.warehouse_bytes_per_day,
        o.warehouse_ms_per_day, o.stored_bytes
      from ({domain_result}) r
      left join ({workflow}) w on w.workflow_run_id = r.workflow_run_id
      left join ({option}) o on o.simulation_id = r.simulation_id and o."option" = r."option"),
    m as (select simulation_id, "option", "domain", p95_ms as measured_p95_ms,
      report_load_ms as measured_report_load_ms, meets as measured_meets, run_id as measured_run_id
      from d where recorded_from = 'replay')
    select f.*, m.measured_p95_ms, m.measured_report_load_ms, m.measured_meets, m.measured_run_id,
      coalesce(f.simulated_at = max(f.simulated_at) over (partition by f.target), false) as newest
    from (select * from d where recorded_from = 'forecast') f
    left join m on m.simulation_id = f.simulation_id and m."option" = f."option" and m."domain" = f."domain"
"""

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

# The search check as the app shows it (the history app's Search page, each
# change's page, the found-over-time chart). One row per search check a
# workflow measured: the base's, or a change's, with its found counts, and
# for a change the counts of the check it was compared with and the search
# rule's decision. `state` says where the change stands: dropped at the
# search check (no answer run was paid for it), waiting for its answer check
# (kept at search, no answer check measured since), answer_checked, or
# answer_dropped (kept at search, then dropped at its answer check). A
# search decision and an answer decision share a candidate id, so only
# decisions with instrument `search` are read. `is_current` marks each
# target's newest check of the model in use: a base, or a change kept at
# search.
SEARCH_CHECKS = """with m as (
      select run_id, workflow_run_id, target, started_at, nullif(candidate_id, '') as candidate_id, measurement_id
      from ({measurement_stored}) where instrument = 'search'),
    s as (select * exclude (k) from (select s.*, row_number() over (partition by s.measurement_id order by s."at") as k
                                     from ({search_scorecards}) s) where k = 1),
    c as (select * from ({comparison}) where instrument = 'search'),
    d as (select * exclude (k) from (select d.*, row_number() over (partition by d.comparison_id order by d."at" desc) as k
                                     from ({decision}) d where d.instrument = 'search') where k = 1),
    -- an answer check: a full answer measurement (not a search check)
    paid as (select nullif(candidate_id, '') as candidate_id, coalesce(selection_params, '') as selection_params
             from ({measurement_stored})
             where kind = 'quality' and coalesce(instrument, '') in ('', 'answer')
               and coalesce(measurement_id, '') <> run_id),
    x as (
      select m.run_id, m.workflow_run_id, m.target, m.started_at, m.candidate_id, m.candidate_id is null as is_base,
        s.scorecard_id, s.items, s.ready, s.shaky, s.miss, s.undecided, s.found, s.working_items, s.working_found,
        s.working_found_share, s.recall_exact,
        c.comparison_id, c.base_scorecard_id, c.gained as items_gained, c.lost as items_lost,
        b.working_found as base_working_found, b.working_items as base_working_items, b.ready as base_ready,
        b.shaky as base_shaky, b.miss as base_miss, b.undecided as base_undecided,
        b.working_found_share as base_working_found_share,
        d.decision_id, d."at" as decided_at, d.result, d.reason as reason_code, d.explanation, d.failed_rules,
        d.regressions as items_lost_list,
        -- a change's answer runs come after its search check: its own, or the confirm check that names it
        exists (select 1 from paid p
                where p.candidate_id = m.candidate_id or p.selection_params like ('%"' || m.candidate_id || '"%'))
          as answer_checked,
        -- the change's newest outcome: a change kept at search may be dropped at its answer check
        -- (in the same second, the drop came after the keep)
        (select e.event from ({candidate_event}) e where e.candidate_id = m.candidate_id
         order by e."at" desc, e.event = 'dropped' desc limit 1) as last_event,
        (select e.reason from ({candidate_event}) e where e.candidate_id = m.candidate_id
         order by e."at" desc, e.event = 'dropped' desc limit 1) as last_reason
      from m
      left join s on s.measurement_id = m.measurement_id
      left join c on c.candidate_scorecard_id = s.scorecard_id and c.workflow_run_id = m.workflow_run_id
      left join d on d.comparison_id = c.comparison_id
      left join ({search_scorecards}) b on b.scorecard_id = c.base_scorecard_id),
    -- a change kept at search, against its loop's base (the newest base check before it): whether the gain
    -- reached the bar that sends the loop to its answer check (boxes/loop_rules.search_gain_reached)
    lb as (select x.run_id, (select b.scorecard_id from x b where b.is_base and b.workflow_run_id = x.workflow_run_id
                                and b.started_at <= x.started_at order by b.started_at desc limit 1) as loop_base_id
           from x where x.result = 'kept'),
    lost as (select l.run_id, count(distinct vb.qid) as lost from lb l
      join x on x.run_id = l.run_id
      join (select scorecard_id, workload_id from ({search_scorecards})) bk on bk.scorecard_id = l.loop_base_id
      join ({verdict}) vb on vb.scorecard_id = l.loop_base_id and vb.instrument = 'search'
                          and vb.status in ('ready', 'shaky')
      join ({verdict}) va on va.scorecard_id = x.scorecard_id and va.qid = vb.qid and va.instrument = 'search'
                          and va.status not in ('ready', 'shaky')
      left join ({workload_item}) i on i.workload_id = bk.workload_id and i.qid = vb.qid
      where coalesce(json_extract_string(i.item_json, '$.split'), '') not in ({held_out})
      group by l.run_id),
    bar as (select l.run_id, lbs.working_found as loop_base_found, lbs.working_items as loop_base_items,
                   coalesce(lost.lost, 0) as loop_lost
            from lb l join ({search_scorecards}) lbs on lbs.scorecard_id = l.loop_base_id
            left join lost using (run_id))
    select x.*, {reason_words} as reason_words, {answer_reason_words} as answer_reason_words, bar.loop_base_found, bar.loop_base_items, bar.loop_lost,
      coalesce({gain_reached}, false) as bar_reached,
      (case when x.is_base then 'base' when x.result = 'dropped' then 'dropped'
            when x.result = 'kept' and x.last_event = 'dropped' then 'answer_dropped'
            when x.result = 'kept' and x.answer_checked then 'answer_checked'
            when x.result = 'kept' then 'waiting' else 'undecided' end) as state,
      coalesce(x.is_base or x.result = 'kept', false)
        and row_number() over (partition by x.target, coalesce(x.is_base or x.result = 'kept', false)
                               order by x.started_at desc, x.run_id desc) = 1 as is_current
    from x left join bar using (run_id)"""
# Each question at each search check: its status, the searches that were
# sent for it, the first three fields that came back, and for a question not
# found the causes and owners Diagnose stored (findings).
SEARCH_ITEMS = """with k as (select run_id, workflow_run_id, target, started_at, candidate_id, is_base, scorecard_id, is_current
               from ({search_checks})),
    v as (select scorecard_id, qid, status from ({verdict}) where instrument = 'search'),
    i as (select * from ({measurement_item}) where run_id in (select run_id from k)),
    sent as (select i.run_id, i.qid,
        string_agg(coalesce(json_extract_string(t.t, '$.target_type'), '?')
                   || coalesce(': ' || json_extract_string(t.t, '$.search_text'), ''), '; ' order by t.n) as searches,
        count(*) as searches_sent
      from i, (select unnest(json_extract(i.request_json, '$.search_targets[*]')) as t,
                      generate_subscripts(json_extract(i.request_json, '$.search_targets[*]'), 1) as n) t
      group by all),
    -- the first three fields that came back, in rank order (a source card is not a field)
    ids as (select i.run_id, i.qid, e.id, e.n
      from i, (select unnest(json_extract_string(i.event_json, '$.rankedSummary.entityIds[*]')) as id,
                      generate_subscripts(json_extract(i.event_json, '$.rankedSummary.entityIds[*]'), 1) as n) e
      where e.id not like 'source:%'),
    hits as (select run_id, qid, string_agg(id, ', ' order by n) as first_hits
      from (select *, row_number() over (partition by run_id, qid order by n) as r from ids) where r <= 3
      group by all),
    f as (select f.scorecard_id, trim(u.qid) as qid, string_agg(distinct f.cause, '; ' order by f.cause) as causes,
                 string_agg(distinct f.owner, ',' order by f.owner) as owners
          from ({finding}) f, unnest(string_split(f.qids, ',')) as u(qid)
          where f.instrument = 'search' group by all)
    select k.run_id || '|' || v.qid as "key", k.*, v.qid, v.status, v.status in ('ready', 'shaky') as found,
      s.searches, coalesce(s.searches_sent, 0) as searches_sent, h.first_hits, nullif(e.error, '') as error,
      f.causes, f.owners
    from k join v using (scorecard_id)
    left join sent s on s.run_id = k.run_id and s.qid = v.qid
    left join hits h on h.run_id = k.run_id and h.qid = v.qid
    left join i e on e.run_id = k.run_id and e.qid = v.qid
    left join f on f.scorecard_id = k.scorecard_id and f.qid = v.qid"""
# Each question a change's search check compared, before and with it.
SEARCH_MOVES = """select k.candidate_id, k.workflow_run_id, k.target, k.run_id, i.comparison_id || '|' || i.qid as "key", i.qid,
      i.base_status, i.candidate_status, i.moved, i.seq
    from ({comparison_item}) i join (select * from ({search_checks}) where comparison_id is not null) k
      on k.comparison_id = i.comparison_id"""

MALLOY = """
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
source: question_stability is {db}.sql(\"\"\"{question_stability}\"\"\") extend {{
  primary_key: stability_key
  measure:
    question_count is count()
    always_pass_count is count() {{ where: stability = 'always_pass' }}
    always_fail_count is count() {{ where: stability = 'always_fail' }}
    unstable_count is count() {{ where: stability = 'unstable' }}
    held_count is count() {{ where: stability = 'held' }}
  view: totals is {{
    aggregate: question_count, always_pass_count, always_fail_count, unstable_count, held_count, runs is max(runs)
  }}
  view: by_question is {{
    select: qid, question, stability, passes, tries, runs, doubted
    order_by: stability, qid
    limit: 5000
  }}
}}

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

source: answers is {db}.sql(\"\"\"{answer_detail}\"\"\") extend {{
  primary_key: `key`
  measure:
    answer_count is count()
    passed_count is count() {{ where: outcome_code = 'pass' }}
    // Scored: pass or fail (score_rules.pass_rate); a near match and judges not sure are neither.
    decided_count is count() {{ where: outcome_code ? 'pass' | 'fail' }}
    # percent
    pass_rate is count() {{ where: outcome_code = 'pass' }} / nullif(count() {{ where: outcome_code ? 'pass' | 'fail' }}, 0)
  // One question across every measurement, newest first, filtered by qid. A rerun of chosen questions names its
  // round (measurement_rerun), so a page can tell it from a measurement of every question.
  view: by_run is {{
    select: `key`, run_id, workflow_run_id, measurement_label, measured_at, measurement_role, measurement_rerun, measurement_candidate,
      split, verdict, passed, outcome, no_golden, flip_cause, flip_cause_label, `seconds`, turns,
      retrieval_group, entities_needed, entities_found
    order_by: measured_at desc, run_id
    limit: 2000
  }}
  // One measurement's answers, filtered by run_id.
  view: by_question is {{
    select: `key`, qid, question, split, verdict, passed, outcome, flip_cause, flip_cause_label, doubted, no_golden, `seconds`,
      turns, tool_calls, input_tokens, output_tokens, retrieval_group, recall, entities_needed,
      entities_found
    order_by: split, qid
    limit: 5000
  }}
  // One answer in full, filtered by key: what the answerer did and why the
  // judge gave its verdict. The golden's value is not here.
  view: one is {{
    select: `key`, run_id, workflow_run_id, qid, attempt, question, split, verdict, passed, outcome,
      golden_revision, doubted, no_golden, flip_cause, flip_cause_label, flip_owner, measurement_label, measured_at,
      measurement_role, base_version, draft, final_query, answer_text, judge_reason, `seconds`, turns,
      tool_calls, input_tokens, output_tokens, entities_required, entities_delivered, retrieval_state, recall,
      entities_needed, entities_found, retrieval_group, scorer, judge_votes, judge_agree
  }}
  // One measurement's answers that were not right, filtered by run_id: each with the judge's reason, for
  // the Quality page's "why not all of them".
  view: misses is {{
    where: outcome_code != 'pass'
    select: `key`, qid, question, split, outcome, outcome_code, doubted, no_golden, flip_cause, flip_owner, judge_reason
    order_by: split, qid
    limit: 1000
  }}
  view: question_total is {{
    aggregate: passed is passed_count, decided is decided_count
  }}
  view: by_split is {{
    group_by: split
    aggregate:
      passed is passed_count
      decided is decided_count
      questions is count(qid)
      not_scored is count(qid) - decided_count
    order_by: split
  }}
}}

// One measurement's pass rate per split (`all` is every question it
// answered), with its 95% Wilson range.
source: measurement_splits is {db}.sql(\"\"\"{measurement_splits}\"\"\") extend {{
  primary_key: split_key
  // Filtered by run_id.
  view: by_split is {{
    select: split, passed, scored, questions, not_scored, low, high
    order_by: split
  }}
}}

// Did search find what each answer needed (score_rules.SEARCH_SPLIT), per try:
// how many answers it found everything for, and how many it missed something
// for, each by right, wrong or neither. Counts only.
source: retrieval_points is {db}.sql(\"\"\"{retrieval_points}\"\"\") extend {{
  primary_key: point_key
  // Every try of a model people use, oldest first: retrieval over time,
  // beside the pass rate, so an edit's effect on each shows apart.
  // A candidate's check of every question rides along (`full_candidate`), so the app can plot a kept edit's
  // score after the baseline it beat; every other reader keeps to `in_use`.
  view: trend is {{
    where: in_use = true or full_candidate = true
    select: point_key, target, workflow_run_id, check_n, side, run_id, run_ids, parts, started_at, label, role, candidate_id,
      base_version, in_use, full_candidate, answers, passed, scored, found_right, found_wrong, found_neither, missed_right,
      missed_wrong, missed_neither,
      not_checkable, near, unsure, not_scored, checked, found, mean_recall, found_share, entities_needed, entities_found,
      entity_share, pass_rate
    order_by: started_at
    limit: 5000
  }}
  // Every try of one workflow run, filtered by workflow_run_id.
  view: in_run is {{
    select: point_key, target, workflow_run_id, check_n, side, run_id, run_ids, parts, started_at, label, role, candidate_id,
      base_version, in_use, answers, passed, scored, found_right, found_wrong, found_neither, missed_right,
      missed_wrong, missed_neither,
      not_checkable, near, unsure, not_scored, checked, found, mean_recall, found_share, entities_needed, entities_found,
      entity_share, pass_rate
    order_by: started_at
    limit: 2000
  }}
  // Each target's newest try of a model people use.
  view: by_target is {{
    where: is_latest = true
    select: point_key, target, workflow_run_id, check_n, side, run_id, run_ids, parts, started_at, label, role, candidate_id,
      base_version, in_use, answers, passed, scored, found_right, found_wrong, found_neither, missed_right,
      missed_wrong, missed_neither,
      not_checkable, near, unsure, not_scored, checked, found, mean_recall, found_share, entities_needed, entities_found,
      entity_share, pass_rate
    order_by: target
    limit: 5000
  }}
}}

source: timings is {db}.sql(\"\"\"{timing_detail}\"\"\") extend {{
  primary_key: `key`
  measure:
    query_count is count()
    total_ms is median_ms.sum()
    slowest_ms is median_ms.max()
    failed_count is count() {{ where: error is not null and error != '' }}
  // One measurement's queries, filtered by run_id, the one that takes the
  // largest share of the replay's time first. min_ms to max_ms is the query's
  // noise band over its repeats.
  view: by_query is {{
    select: query_id, source_name, median_ms, min_ms, max_ms, stored_table, stable, error, times_run,
      weighted_ms, share, `bytes`, weighted_bytes, query_text
    order_by: weighted_ms desc
    limit: 5000
  }}
  // The latest replay of the model people use, the same columns as by_query:
  // what the Latency page opens on, with no replay to look up first.
  view: latest_replay is {{
    where: in_latest_replay
    select: run_id, query_id, source_name, median_ms, min_ms, max_ms, stored_table, stable, error, times_run,
      weighted_ms, share, `bytes`, weighted_bytes, query_text
    order_by: weighted_ms desc
    limit: 5000
  }}
  // What people run, from the latest replay's workload (the queries the logs
  // held, each with how often it ran): one row per source.
  view: traffic_by_source is {{
    where: in_latest_replay
    group_by: source_name
    aggregate:
      queries is query_count
      runs is times_run.sum()
      views is count(view_name)
    order_by: runs desc
    limit: 200
  }}
  // The same workload, one row per query, the most run first.
  view: traffic_by_query is {{
    where: in_latest_replay
    select: query_id, source_name, view_name, times_run, median_ms, stored_table, query_text
    order_by: times_run desc, median_ms desc
    limit: 500
  }}
  #(doc) The workload before and after, one row per query: its typical time at the first replay of the model people use (first_ms) and at the latest (latest_ms), and the same times how often it runs a day (first_day_ms, latest_day_ms). A query only one of the two replays ran has the other side null.
  view: workload_before_after is {{
    where: in_first_replay or in_latest_replay
    group_by: query_id, source_name
    aggregate:
      times_run_a_day is times_run.max()
      first_ms is median_ms.max() {{ where: in_first_replay }}
      latest_ms is median_ms.max() {{ where: in_latest_replay }}
      first_day_ms is weighted_ms.max() {{ where: in_first_replay }}
      latest_day_ms is weighted_ms.max() {{ where: in_latest_replay }}
      latest_stored_table is stored_table.max() {{ where: in_latest_replay }}
    order_by: first_day_ms desc
    limit: 5000
  }}
  // One query in every replay that ran it, filtered by query_id.
  view: query_history is {{
    select: run_id, workflow_run_id, query_id, source_name, median_ms, min_ms, max_ms, stored_table, stable,
      error, times_run, weighted_ms, share, `bytes`, weighted_bytes, query_text, measured_at, measurement_label,
      measured_host, measured_environment
    order_by: measured_at, run_id
    limit: 2000
  }}
}}

// Every call each replay sent for one query, in order, filtered by
// query_id (and run_id for one replay): the warm-up, each timed call, and any sent again. `ms` is the
// server's time (null: a replay that did not keep it); `round_trip_ms` the
// whole call.
source: timing_calls is {db}.sql(\"\"\"{timing_call}\"\"\") extend {{
  primary_key: `key`
  view: of_query is {{
    select: seq, role, started_at, ended_at, ms, round_trip_ms, correlation_id, `bytes`, error, table_id, tier,
      run_id, query_id
    order_by: started_at, seq
    limit: 500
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

// Each need the golden names, delivered or not. A miss is `never_asked` (no
// target of its kind was sent), `no_coverage` (search measurably does not
// cover it) or `undecided` (one was sent, and it did not come back: the docs
// or the wording, for a person to judge). Filter by run_id,
// qid and attempt for one answer; unfiltered, the reasons across runs.
source: retrieval_needs is {db}.sql(\"\"\"{retrieval_need}\"\"\") extend {{
  primary_key: `key`
  // The answer's own golden (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  measure:
    need_count is count()
    found_count is count() {{ where: found }}
    never_asked_count is count() {{ where: miss_reason = 'never_asked' }}
    no_coverage_count is count() {{ where: miss_reason = 'no_coverage' }}
    undecided_count is count() {{ where: miss_reason = 'undecided' }}
  view: of_answer is {{
    select: need, kind, found, delivery, miss_reason, unmeasured
    order_by: found, need
    limit: 500
  }}
  view: by_reason is {{
    group_by: miss_reason
    aggregate: need_count
    order_by: need_count desc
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

// A latency candidate's effect per query: each confirm replay against the
// base replayed beside it, else the candidate's own baseline. Filter by
// candidate_id (and candidate_run_id for one confirm).
source: query_pairs is {db}.sql(\"\"\"{query_pairs}\"\"\") extend {{
  primary_key: pair_key
  measure:
    query_count is count()
    compared_count is count() {{ where: compared }}
    // Failed on either side: no time and no rows to compare.
    failed_count is count() {{ where: not compared }}
    // Faster or slower by the keep rule's band and floor (`move`).
    faster_count is count() {{ where: compared and move = 'faster' }}
    slower_count is count() {{ where: compared and move = 'slower' }}
    rows_changed_count is count() {{ where: same_rows = false }}
  // The totals read the compared pairs only, so both sides sum the same queries.
  view: totals is {{
    group_by: candidate_id, candidate_run_id, base_run_id, base_kind
    aggregate:
      queries is query_count
      queries_compared is compared_count
      queries_failed is failed_count
      faster is faster_count
      slower is slower_count
      within_noise is count() {{ where: compared and move = 'within' }}
      rows_changed is rows_changed_count
      base_total_ms is base_ms.sum() {{ where: compared }}
      candidate_total_ms is candidate_ms.sum() {{ where: compared }}
      weighted_saved_total_ms is weighted_saved_ms.sum() {{ where: compared }}
    order_by: candidate_run_id desc
  }}
  // One row per query, the one that lost the most time first.
  view: by_query is {{
    select: candidate_id, candidate_run_id, base_run_id, base_kind, query_id, source_name, times_run,
      base_ms, base_min_ms, base_max_ms, candidate_ms, candidate_min_ms, candidate_max_ms, saved_ms,
      weighted_saved_ms, compared, move, same_rows, base_served_from, candidate_served_from, candidate_tier,
      candidate_measured_on, candidate_served_by_stable, candidate_table_id, base_table_id, candidate_skipped,
      base_error, candidate_error, query_text
    order_by: weighted_saved_ms asc
    limit: 5000
  }}
}}

// The simulator's forecast for a candidate's option, per query, beside what
// its confirm replay measured. Filter by candidate_id.
source: forecast_measured is {db}.sql(\"\"\"{forecast_measured}\"\"\") extend {{
  primary_key: forecast_key
  view: by_query is {{
    select: candidate_id, simulation_id, `option`, candidate_run_id, query_id, source_name, times_run,
      forecast_before_ms, forecast_ms, forecast_saves_ms, base_ms, candidate_ms, measured_saves_ms, miss_ms,
      forecast_covered, answered_by_table, forecast_table, forecast_missed_because, candidate_tier, candidate_skipped,
      same_rows, move, query_text
    order_by: miss_ms desc
    limit: 5000
  }}
  view: totals is {{
    group_by: candidate_id, simulation_id, `option`, candidate_run_id
    aggregate:
      queries is count()
      forecast_total_ms is forecast_ms.sum()
      candidate_total_ms is candidate_ms.sum()
      forecast_saves_total_ms is forecast_saves_ms.sum()
      measured_saves_total_ms is measured_saves_ms.sum()
      covered_not_answered is count() {{ where: forecast_covered and not answered_by_table }}
    order_by: candidate_run_id desc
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

source: issues is {db}.sql(\"\"\"{issue}\"\"\") extend {{
  primary_key: `key`
  measure:
    issue_count is count(issue_id)
    question_count is count(qid)
  // One measurement's diagnosis, filtered by run_id: each issue and the
  // questions it explains.
  view: by_issue is {{
    select: issue_id, qid, code, owner, component
    order_by: issue_id, qid
    limit: 2000
  }}
  // The issues that name one question, filtered by qid.
  view: by_question is {{
    select: run_id, issue_id, code, owner, component
    order_by: run_id
    limit: 500
  }}
}}

// A sample of one run's answers judged again, once per set version
// (R judge-check): how often a verdict the judge was sure of came out
// differently. Counts only; no verdict text.
source: judge_checks is {db}.sql(\"\"\"{judge_check}\"\"\") extend {{
  primary_key: `key`
  measure:
    sampled_total is sum(sampled)
    sure_total is sum(sure)
    sure_changed_total is sum(sure_changed)
  view: by_set_version is {{
    select: workflow_run_id, run_id, set_sha, `at`, judge_model, `repeat`, sampled, sure,
      sure_changed, changed, unstable
    order_by: `at` desc
    limit: 200
  }}
}}

source: measurements is {db}.sql(\"\"\"{measurement_totals}\"\"\") extend {{
  primary_key: run_id
  join_many: answers on run_id = answers.run_id
  join_many: timings on run_id = timings.run_id
  join_many: issues on run_id = issues.run_id
  measure:
    measurement_count is count()
  // What the app calls each measurement.
  view: labels is {{
    select: run_id, label, workflow_run_id, kind, started_at
    limit: 5000
  }}
  // One measurement, filtered by run_id.
  view: one is {{
    select: run_id, label, workflow_run_id, kind, kind_label, role, candidate_id, check_n, side, slice, part,
      parts, rerun, selection, selection_label, selection_requested, selection_reason, selection_reason_label,
      selection_members, confirms_kept,
      base_version, draft, content_hash, retrieval_mode, started_at, ended_at, `seconds`, status,
      answerer_model, judge_model, max_turns, questions, passed, decided, not_scored, near, unsure, try_passed,
      try_questions, turns_total, input_tokens, output_tokens, answers_with_tokens, queries,
      total_ms, failed, p50_ms, p95_ms, share_instant, share_slow, bytes_once, bytes_weighted, bytes_recorded,
      `package`, host, environment, published, test_package_words, from_storage, usable_replay,
      voided, void_why, voided_at, voided_by
  }}
  // One workflow run's measurements, filtered by workflow_run_id.
  view: in_run is {{
    select: run_id, label, seq, kind, kind_label, role, candidate_id, check_n, side, slice, part, parts, draft,
      base_version, started_at, status, rerun, selection, selection_label, selection_requested,
      selection_reason_label, selection_members, confirms_kept,
      passed, decided, near, unsure, questions, try_passed, try_questions, turns_total, input_tokens, output_tokens,
      total_ms, queries, failed, p50_ms, p95_ms, bytes_weighted, bytes_recorded, `seconds`, usable_replay,
      voided, void_why
    order_by: seq, started_at
    limit: 2000
  }}
  // Every replay, oldest first: the latency total over time. A voided one is no point.
  view: latency_trend is {{
    where: kind = 'latency' and not voided
    select: run_id, label, workflow_run_id, role, candidate_id, base_version, started_at, total_ms, queries,
      failed, p50_ms, p95_ms, share_instant, share_slow, bytes_once, bytes_weighted, bytes_recorded, usable_replay
    order_by: started_at
    limit: 2000
  }}
}}

source: checks is {db}.sql(\"\"\"{check_labelled}\"\"\") extend {{
  primary_key: `key`
  dimension:
    passed_low is least(passed_a, passed_b)
    passed_high is greatest(passed_a, passed_b)
  measure: check_count is count()
  // One row per check: two runs of one model, and whether the number counts.
  view: by_check is {{
    group_by: workflow_run_id, check_n, role, candidate_id, run_a, run_b, verdict, failed_test,
      cases, unscored, no_golden, doubted, compared, flips, flip_low, flip_high, run_failed_flips,
      passed_a, passed_b, `at`
    order_by: `at` desc
  }}
  // One workflow run's checks, filtered by workflow_run_id.
  view: in_run is {{
    select: check_n, role, candidate_id, selection, run_a, run_b, verdict, failed_test, failed_test_words, cases, unscored,
      no_golden, doubted, compared, flips, flip_low, flip_high, run_failed_flips, passed_a, passed_b
    order_by: check_n
    limit: 500
  }}
}}

// Each check's pass rate per run and split (`all` is the whole set), with the
// 95% Wilson range record.py stored: the range the true rate plausibly lies in.
// Two ranges that overlap are not shown to differ.
source: check_splits is {db}.sql(\"\"\"{check_split}\"\"\") extend {{
  primary_key: `key`
  view: by_check_split is {{
    group_by: workflow_run_id, check_n, side, split, passed, scored, low, high
    order_by: workflow_run_id, check_n, side, split
  }}
  // One workflow run's rates per check, try and split, filtered by workflow_run_id.
  view: in_run is {{
    select: check_n, side, split, passed, scored, low, high
    order_by: check_n, side, split
    limit: 2000
  }}
}}

// The quality number over time: one row per VALID check of a model people
// use (a kept candidate's check included; never one that was not kept) and
// split, its two runs pooled, with the 95% Wilson range of the pooled rate.
source: quality_points is {db}.sql(\"\"\"{quality_points}\"\"\") extend {{
  primary_key: point_key
  view: trend is {{
    select: workflow_run_id, check_n, split, `at`, role, candidate_id, passed, scored, questions, rate, low, high
    order_by: `at`
    limit: 5000
  }}
}}

// ---- Before and after, defined once ----
// "Before" is the first measurement of the model people use, "after" the
// latest. A kept change's own check or replay is the model people use from
// then on; a change that was not kept never is.

#(doc) Each change the loop kept, numbered across the record in the order it was first measured (change 1, change 2, whatever its kind). measured_run_id is the measurement that shows it: what a marker on a chart opens.
source: kept_changes is {db}.sql(\"\"\"{kept_changes}\"\"\") extend {{
  primary_key: candidate_id
  #(doc) Every kept change, oldest first: the markers on the quality and latency charts. kind says which chart (quality or latency).
  view: markers is {{
    select: change_n, candidate_id, kind, title, candidate_name, workflow_run_id, measured_at, kept_at,
      measured_run_id, status, status_label
    order_by: change_n
    limit: 1000
  }}
}}

#(doc) One row per full quality measurement (a check: its tries together), each number averaged over its tries, with the tries listed ("81, 74", try 1 first). in_use: it measured the model people use. is_first and is_latest mark "before" and "after". state_label says which model it measured; open_run_id is the measurement a click opens.
source: quality_history is {db}.sql(\"\"\"{quality_history}\"\"\") extend {{
  primary_key: check_key
  #(doc) Before and after: the first and the latest full measurement of the model people use, one row each (one row with both flags when there is only one). right_avg of answers, right_tries per try; near_avg, unsure_avg and wrong_avg make up the rest (decided_avg is right and wrong: the pass rate's whole), and near_total and unsure_total add the tries up in whole answers; working_ and holdout_ the same split by question group.
  view: first_and_latest is {{
    where: is_first or is_latest
    select: check_key, is_first, is_latest, started_at, ended_at, workflow_run_id, check_n, role, candidate_id,
      state_n, state_label, state_change_title, tries, answers, right_avg, right_tries, right_share, near_avg,
      near_total, unsure_total,
      unsure_avg, decided_avg, wrong_avg, no_verdict_avg, working_answers, working_right_avg, working_tries, holdout_answers,
      holdout_right_avg, holdout_tries, open_run_id, try_run_ids
    order_by: started_at
  }}
  #(doc) Answers right over time: every full measurement of the model people use, oldest first. Each point says which model it measured (state_label; measured_again when it is the model of the point before) and what a click opens (open_run_id).
  view: over_time is {{
    where: in_use
    select: check_key, started_at, workflow_run_id, check_n, role, candidate_id, state_n, state_label,
      state_change_title, measured_again, tries, answers, right_avg, right_tries, right_share, near_avg, wrong_avg,
      near_total, unsure_total,
      unsure_avg, decided_avg, no_verdict_avg, working_answers, working_right_avg, working_tries, holdout_answers, holdout_right_avg,
      holdout_tries, is_first, is_latest, open_run_id, try_run_ids
    order_by: started_at
    limit: 5000
  }}
  #(doc) Full measurements of a change that was not kept: never a point on the model's line. A chart may mark them as tries that were not kept.
  view: not_kept is {{
    where: not in_use
    select: check_key, started_at, workflow_run_id, check_n, candidate_id, candidate_name, state_label, tries,
      answers, right_avg, right_tries, open_run_id
    order_by: started_at
    limit: 5000
  }}
}}

#(doc) One row per try of a full quality measurement (every question of the set; not a rerun of chosen questions). right_answers + near_answers + unsure_answers + wrong_answers + no_verdict_answers = answers. near_answers are the near matches and unsure_answers the answers the judges were not sure of: neither right nor wrong, so outside the share right.
source: quality_tries is {db}.sql(\"\"\"{quality_tries}\"\"\") extend {{
  primary_key: try_key
  join_one: quality_history on check_key = quality_history.check_key
  #(doc) Each try's answers, split into right, near match, wrong and no verdict, which add up to answers; and the same right count for the working and holdout questions; which model it measured (state_label) and whether that is the model people use (in_use). Filter by run_id for one measurement, or by check_key for the tries of one check.
  view: outcomes is {{
    select: try_key, check_key, run_id, run_ids, workflow_run_id, check_n, side, started_at, role, candidate_id,
      answers, right_answers, near_answers, unsure_answers, wrong_answers, no_verdict_answers,
      working_answers, working_right, holdout_answers, holdout_right,
      state_label is quality_history.state_label, in_use is quality_history.in_use,
      tries is quality_history.tries
    order_by: started_at
    limit: 5000
  }}
}}

#(doc) One row per usable latency replay: the typical query (p50_ms) and the slowest 5% (p95_ms), each query counted as often as the workload runs it. in_use: it replayed the model people use (a replay of a change that was not kept never is). is_first and is_latest mark "before" and "after".
source: latency_history is {db}.sql(\"\"\"{latency_history}\"\"\") extend {{
  primary_key: run_id
  #(doc) Before and after: the first and the latest replay of the model people use, one row each (one row with both flags when there is only one).
  view: first_and_latest is {{
    where: is_first or is_latest
    select: run_id, is_first, is_latest, started_at, workflow_run_id, role, candidate_id, state_n, state_label,
      state_change_title, p50_ms, p95_ms, total_ms, queries, share_instant, share_slow, open_run_id
    order_by: started_at
  }}
  #(doc) Query time over time: every usable replay of the model people use, oldest first, with which model it measured (state_label; measured_again when it is the model of the point before) and what a click opens (open_run_id).
  view: over_time is {{
    where: in_use
    select: run_id, started_at, workflow_run_id, role, candidate_id, state_n, state_label, state_change_title,
      measured_again, p50_ms, p95_ms, total_ms, queries, share_instant, share_slow, is_first, is_latest, open_run_id
    order_by: started_at
    limit: 5000
  }}
  #(doc) Replays of a change that was not kept: never a point on the model's line. A chart may mark them as tries that were not kept.
  view: not_kept is {{
    where: not in_use
    select: run_id, started_at, workflow_run_id, candidate_id, candidate_name, candidate_status_label, state_label,
      p50_ms, p95_ms, total_ms, queries, open_run_id
    order_by: started_at
    limit: 5000
  }}
}}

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

source: candidate_runs is {db}.sql(\"\"\"{candidate_runs_all}\"\"\") extend {{
  primary_key: `key`
  join_one: measurement is measurements on run_id = measurement.run_id
  // One candidate's measurements, oldest first, filtered by candidate_id; a
  // baseline replayed beside a confirm names that confirm in paired_with.
  view: of_candidate is {{
    group_by: role, run_id, paired_with, measurement.label, measurement.started_at, measurement.rerun, measurement.passed,
      measurement.questions, measurement.total_ms, measurement.queries, measurement.p50_ms, measurement.p95_ms,
      measurement.kind, measurement.failed, measurement.usable_replay
    order_by: started_at, run_id
    limit: 500
  }}
}}

source: candidate_events is {db}.sql(\"\"\"{candidate_event}\"\"\") extend {{
  primary_key: `key`
  // Why it was dropped or left undecided, in words (decide_rules.REASONS).
  dimension: reason_words is {reason_words}
  // One candidate's life, oldest first, filtered by candidate_id.
  view: life is {{
    select: event, `at`, reason, reason_words, metric, `before`, `after`, basis, pr_number, pr_url, version
    order_by: `at`
  }}
}}

source: candidate_status is {db}.sql(\"\"\"{candidate_status}\"\"\") extend {{
  primary_key: candidate_id
}}

// The keep rule's evidence: for a candidate and a question, failures out of
// attempts on the base and on the candidate, pooled over every run of each.
source: candidate_evidence is {db}.sql(\"\"\"{candidate_evidence}\"\"\") extend {{
  primary_key: evidence_key
  // One candidate's targets, regressions, lost questions and every question
  // that failed on it, filtered by candidate_id.
  view: by_question is {{
    where: is_target or regression or lost or candidate_failed > 0
    select: qid, question, split, role, is_target, regression, moved, flip, flip_title, base_failed, base_attempts,
      candidate_failed, candidate_attempts, failed_answer_key, failed_judge_reason, decision_statistic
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
    select: candidate_id, qid, question, is_target, regression, lost, flip, flip_title, base_failed, base_attempts,
      candidate_failed, candidate_attempts, decision_statistic, decision_result, decision_gained, decision_lost,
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

// Each time the keep rule read a candidate's runs, in order: a `more_runs`
// round asked for reruns, and the last round is the decision.
// What each change did to the model's files: a candidate's edit, or a change
// the run did not make and a reader must know about (a flaw planted for a
// demo, with the run's caveat). The diff is the model's files only, cut at
// record.DIFF_CAP bytes (`truncated`); files, added and removed count it whole.
source: model_edits is {db}.sql(\"\"\"{model_edits}\"\"\") extend {{
  primary_key: edit_id
  // Filtered by candidate_id (with undone_by, the change it undoes), or by workflow_run_id.
  view: every is {{
    select: edit_id, candidate_id, workflow_run_id, kind, `at`, base_commit, `commit`, branch, pr_url, undoes,
      undone_by, caveat, files, added, removed, diff, diff_bytes, truncated
    order_by: `at`
    // One row a candidate: small enough to read whole.
    limit: 2000
  }}
}}

// The answer rule's and the search check's decisions: a latency confirm's
// are read through its Comparison (query_pairs).
source: decisions is {db}.sql(\"\"\"{rule_decision}\"\"\") extend {{
  primary_key: `key`
  // One candidate's rounds, filtered by candidate_id.
  view: by_round is {{
    select: `round`, `at`, result, statistic, failed_rules, base_failed, base_attempts, candidate_failed,
      candidate_attempts, gained, lost, net, regressions, explain_triggers, explanation
    order_by: `round`
  }}
}}

// The runs each check compared, by side and order, and each quality
// candidate's targets: read by `R begin --resume` (record.RESUME_TABLES).
source: check_runs is {db}.sql(\"\"\"{check_run}\"\"\") extend {{
  primary_key: `key`
}}

source: candidate_targets is {db}.sql(\"\"\"{candidate_target}\"\"\") extend {{
  primary_key: `key`
}}

source: candidates is {db}.sql(\"\"\"{candidate}\"\"\") extend {{
  primary_key: candidate_id
  join_one: candidate_status on candidate_id = candidate_status.candidate_id
  join_many: candidate_runs on candidate_id = candidate_runs.candidate_id
  join_many: candidate_events on candidate_id = candidate_events.candidate_id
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

source: flips is {db}.sql(\"\"\"{flip_labelled}\"\"\") extend {{
  primary_key: `key`
  measure: flip_count is count()
  // Each check's flips by class: who fixes them (concepts.md's flip table).
  view: by_class is {{
    group_by: workflow_run_id, check_n, cause, owner
    aggregate: flips is flip_count
    order_by: workflow_run_id, check_n, flips desc
  }}
  // One workflow run's flips, filtered by workflow_run_id.
  view: in_run is {{
    select: check_n, run_a, run_b, qid, split, verdict_a, verdict_b, cause, cause_label, dimension, owner
    order_by: check_n, qid
    limit: 2000
  }}
  // The checks one question flipped in, filtered by qid.
  view: by_question is {{
    select: workflow_run_id, check_n, run_a, run_b, verdict_a, verdict_b, cause, cause_label, dimension, owner
    order_by: workflow_run_id, check_n
    limit: 500
  }}
}}

// Each option the latency simulator scored, and the candidate that wrote it
// (`chosen`), if one did.
source: options is {db}.sql(\"\"\"{option_chosen}\"\"\") extend {{
  primary_key: `key`
  measure: option_count is count()
  view: by_option is {{
    select: workflow_run_id, run_id, simulation_id, option, kind, `source`, grain, measures, covered,
      objective_before, objective_after, p50_before_ms, p50_after_ms, p95_before_ms, p95_after_ms,
      slow_share_before, slow_share_after, slow_query_ms, faster_queries,
      build_ms, refreshes_per_day, build_ms_per_day, max_build_ms_per_day, stored_bytes, build_bytes,
      warehouse_bytes_per_day, warehouse_ms_per_day, feasible, infeasible_because, chosen,
      candidate_id, candidate_status, candidate_status_label, candidates, candidates_words, simulated_at, `key`
    order_by: simulated_at desc, chosen desc, slow_share_after, p95_after_ms, objective_after
    limit: 2000
  }}
}}

// Each option's forecast for each replayed row: its time before and with the
// option, whether a table of the option answers it, and why not when none does.
source: option_rows is {db}.sql(\"\"\"{option_rows}\"\"\") extend {{
  primary_key: `key`
  // Every option's forecast for one replayed row, filtered by query_id: the
  // newest simulation first, the option a candidate wrote first in it.
  view: for_row is {{
    select: workflow_run_id, simulation_id, simulated_at, `option`, option_key, option_kind, option_source,
      option_grain, before_ms, predicted_ms, saves_ms, covered, stored_table, missed_because, missed_code, `bytes`,
      chosen, candidate_id, candidate_status_label, feasible, option_infeasible_because, build_ms, build_ms_per_day,
      max_build_ms_per_day, refreshes_per_day, build_bytes, stored_bytes
    order_by: simulated_at desc, simulation_id desc, chosen desc, predicted_ms
    limit: 2000
  }}
  // One option's forecast for every replayed row, filtered by option_key.
  view: for_option is {{
    select: query_id, source_name, times_run, before_ms, predicted_ms, saves_ms, covered, stored_table,
      missed_because, missed_code, `bytes`
    order_by: saves_ms desc, before_ms desc
    limit: 5000
  }}
}}

// Each table a replayed package had built, one row per table (record.py's
// `build`): what it cost to build, where it is stored and whether it serves.
// A number the server did not report is null; a build with no time is
// `unknown` (reference/latency-data.md).
source: builds is {db}.sql(\"\"\"{build}\"\"\") extend {{
  primary_key: build_id
  measure:
    build_count is count()
    total_build_ms is build_ms.sum()
    unreported_build_ms is count() {{ where: build_ms is null }}
  // One replay's tables, filtered by run_id.
  view: by_run is {{
    select: build_id, recorded_from, `source`, kind, grain, physical_table, table_id, storage_destination,
      ended_at, build_ms, `rows`, scanned_bytes, stored_bytes, status, error, refresh, serving_state, data_as_of
    order_by: `source`, physical_table
    limit: 2000
  }}
}}

// The tables built for a candidate, filtered by candidate_id: each with the
// queries its replay answered from it.
source: built_tables is {db}.sql(\"\"\"{built_tables}\"\"\") extend {{
  primary_key: build_id
  view: by_candidate is {{
    select: build_id, run_id, workflow_run_id, recorded_from, `source`, kind, grain, physical_table, table_id,
      started_at, ended_at, build_ms, `rows`, scanned_bytes, stored_bytes, status, error, serving_state, data_as_of,
      queries_answered, query_ids
    order_by: ended_at, `source`
    limit: 2000
  }}
}}

// The builds a hosted package ran, per replay (host_build_rows.py): each build
// run, newest first, with what it built, reused, failed or skipped, and
// `overlaps_replay` when it ran while the replay did. Filtered by run_id.
source: host_builds is {db}.sql(\"\"\"{host_build}\"\"\") extend {{
  primary_key: `key`
  measure: overlapping_count is count() {{ where: overlaps_replay }}
  view: by_run is {{
    select: build_id, build_number, `trigger`, status, version, started_at, ended_at, build_ms, overlaps_replay,
      partial_failure, error, has_plan, sources_built, sources_reused, sources_failed, sources_refused,
      indexes_built, indexes_reused, indexes_failed, indexes_skipped, run_id
    order_by: started_at desc
    limit: 500
  }}
}}

// Each source and index a host build named, with what happened to it and why.
// Filtered by run_id and build_id. A refused, failed or skipped one first.
source: host_build_units is {db}.sql(\"\"\"{host_build_unit}\"\"\") extend {{
  primary_key: `key`
  dimension: settled is pick 0 when outcome = 'built' or outcome = 'reused' else 1
  view: by_build is {{
    select: unit_kind, name, outcome, reason, message, settled, build_id, run_id
    order_by: settled desc, unit_kind, name
    limit: 2000
  }}
}}

// Each target's prices: its newest price card (`basis` price_card), the
// set's [performance] prices as a run last priced its options, else public
// list prices (`basis` list_price) for a target with history and no card.
// cost.malloy prices from it; no view the app runs reads it.
source: prices is {db}.sql(\"\"\"{prices}\"\"\") extend {{
  primary_key: target
}}

// How large each source, or one of its tables, was each time it was measured
// (record.py's `source_size`). `grain` is `all` for every row.
source: source_sizes is {db}.sql(\"\"\"{source_size}\"\"\") extend {{
  primary_key: `key`
  // Every measurement, the newest first; filter by `source`.
  view: by_source is {{
    select: `source`, kind, grain, measured_at, `rows`, `bytes`, method, error, run_id, simulation_id,
      counted_at, as_of
    order_by: measured_at desc, `source`
    limit: 2000
  }}
}}

// Each option's result per analytical domain (record.py's `domain_result`,
// domains.py): the domain's targets, what the option delivers, and whether
// it meets them. A report's load time is an estimate. `measured_*` is what a
// replay of the same option measured, when one did.
source: domain_results is {db}.sql(\"\"\"{domain_results}\"\"\") extend {{
  primary_key: `key`
  // Per domain, the option the newest simulation picked: the target and the
  // result side by side, its cost a day in time and bytes, and where it
  // serves from. Its price is in cost.malloy's domain_costs, not here.
  view: by_domain is {{
    where: newest and chosen
    select: `domain`, serving, `option`, closest, freshness_hours, staleness_hours, refreshes_per_day,
      tail_ms, p95_ms, p95_basis, slowest_tile, slowest_tile_ms, slowest_report, report_load_ms, report_tiles,
      report_load_basis, build_ms_per_day, warehouse_bytes_per_day, warehouse_ms_per_day, stored_bytes,
      meets, target_missed_because, measured_p95_ms,
      measured_report_load_ms, measured_meets, measured_run_id, simulation_id, simulated_at
    order_by: meets, `domain`
    limit: 2000
  }}
  // Every option of the newest simulation, per domain: what each would do.
  view: by_option is {{
    where: newest
    select: `option`, `domain`, serving, chosen, closest, p95_ms, report_load_ms, staleness_hours,
      build_ms_per_day, warehouse_bytes_per_day, meets, target_missed_because
    order_by: `domain`, chosen desc, `option`
    limit: 5000
  }}
  // The picked option's result per domain in each simulation, oldest first.
  view: over_time is {{
    where: chosen
    select: simulated_at, simulation_id, `domain`, p95_ms, report_load_ms, build_ms_per_day, meets,
      measured_p95_ms, serving
    order_by: simulated_at, `domain`
    limit: 5000
  }}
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

source: steps is {db}.sql(\"\"\"{steps_labelled}\"\"\") extend {{
  primary_key: step_key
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

#(doc) Each search check a workflow measured, the base's or a change's: how many working questions search found, and for a change the check it was compared with and the search rule's decision.
source: search_checks is {db}.sql(\"\"\"{search_checks}\"\"\") extend {{
  primary_key: run_id
  #(doc) Changes dropped at the search check with no answer check after them: the answer checks not paid for.
  measure: dropped_free is count() {{ where: state = 'dropped' and not answer_checked }}
  #(doc) Changes the search check measured.
  measure: changes_checked is count(candidate_id)
  #(doc) Changes kept at the search check that no answer check has measured yet.
  measure: waiting is count() {{ where: state = 'waiting' }}
  #(doc) Every search check, oldest first: the points of the found-over-time chart.
  view: over_time is {{
    select: run_id, workflow_run_id, started_at, candidate_id, is_base, state, is_current, scorecard_id,
      items, ready, shaky, miss, undecided, found, working_items, working_found, working_found_share, recall_exact,
      base_scorecard_id, base_working_found, base_working_items, base_ready, base_shaky, base_miss, base_undecided,
      items_gained, items_lost, items_lost_list, result, reason_code, reason_words, explanation, failed_rules,
      decided_at, answer_checked, answer_reason_words, bar_reached, loop_base_found, loop_base_items, loop_lost
    order_by: started_at, run_id
    limit: 5000
  }}
  #(doc) Per workflow run: changes checked, dropped for free, and waiting for their answer check.
  view: by_run is {{
    group_by: workflow_run_id
    aggregate: changes_checked, dropped_free, waiting, checks is count()
    limit: 5000
  }}
}}

#(doc) Each question at each search check: found, shaky or missed, the searches sent, what came back first, and for one not found the causes and owners Diagnose named.
source: search_items is {db}.sql(\"\"\"{search_items}\"\"\") extend {{
  primary_key: `key`
  #(doc) Each question at the newest search check of the model in use, missed first.
  view: current is {{
    where: is_current
    select: `key`, qid, status, found, searches, searches_sent, first_hits, error, causes, owners, run_id,
      workflow_run_id, started_at, candidate_id
    order_by: found, status, qid
    limit: 5000
  }}
  #(doc) Each question at every search check, for one question's history (filter by qid).
  view: by_check is {{
    select: `key`, qid, status, found, searches, first_hits, causes, owners, run_id, workflow_run_id, started_at,
      candidate_id, is_base
    order_by: started_at, run_id
    limit: 5000
  }}
}}

#(doc) Each question a change's search check compared, with its status before and with the change, and whether it was gained, lost or the same.
source: search_moves is {db}.sql(\"\"\"{search_moves}\"\"\") extend {{
  primary_key: `key`
  #(doc) One change's questions (filter by candidate_id): those that moved first.
  view: of_candidate is {{
    select: qid, base_status, candidate_status, moved, run_id, seq
    order_by: moved, seq
    limit: 5000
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
        checks.verdict, checks.failed_test, checks.failed_test_words, checks.cases, checks.unscored, checks.no_golden, checks.doubted,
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
        flips.verdict_b, flips.cause, flips.cause_label, flips.dimension, flips.owner
    }}
  }}
}}
"""


# The sources `--materialize` marks `#(materialize)`: each stored table read
# whole, one row per key, and each measurement's totals, which the app reads
# on almost every page. Every app query deduplicates these live otherwise, so
# pages slow down as the history grows. A built table is as old as its last
# build: rebuild after every load (record.py's [storage] rebuild).
MATERIALIZED = ("goldens", "golden_reviews", "set_meta", "case_asks", "set_members", "issues", "judge_checks",
                "check_splits", "candidate_events", "decisions", "check_runs", "candidate_targets", "measurements")


def build(batches: dict[str, list[str]], db: str, target: str | None = None, materialize: bool = False) -> str:
    sql = sources(batches, target)
    names = sorted(b for v in batches.values() for b in v)
    head = ["// Written by eval-loop/scripts/history_model.py from record.py's SCHEMA.",
            "// Do not edit: write it again." + (f" Target: {target}." if target else "")
            + " Batches read: " + ", ".join(f"{t} {len(batches.get(t, []))}" for t in SCHEMA) + ".",
            "// Tables read: " + hashlib.sha256("\n".join(names).encode()).hexdigest()[:16] + "."]
    reason_words = "reason ? " + " ".join(f"pick '{v}' when '{k}'" for k, v in REASON_WORDS.items()) + " else null"
    body = MALLOY.format(db=db, reason_words=reason_words, **{k: "\n    " + v + "\n  " for k, v in sql.items()})
    if materialize:
        for name in MATERIALIZED:
            decl = f"\nsource: {name} is {db}.sql("
            if body.count(decl) != 1:
                raise SystemExit(f"--materialize: the model declares no source {name!r} once.")
            body = body.replace(decl, f"\n#(materialize)\nsource: {name} is {db}.sql(")
    return "\n".join(head) + "\n" + body


CTE = "h_{}"  # a part of the model, read once in a statement and named so the others can use it


def sources(batches: dict[str, list[str]], target: str | None = None) -> dict[str, str]:
    """The SQL of every source the model reads, by name: what `build` puts in
    each `.sql(...)`, and what a test runs in DuckDB.

    A source is built from parts: the stored tables, and views over them
    (steps, a measurement's totals, a candidate's status). One statement used
    to hold a copy of a part's SQL for every place that read it, so the
    status of a candidate read some stored tables a dozen times, and each
    read is a round trip to storage. Now every part a source needs is a
    named, materialized CTE at the top of its statement, read once, and the
    parts below it select from that name."""
    if target and not SAFE_TARGET.match(target):
        raise SystemExit(f"Invalid --target {target!r}: expected a package name (letters, digits, - _ .).")
    body: dict[str, str] = {t: raw_sql(t, batches.get(t, []), target) for t in SCHEMA}
    body["golden_all"] = raw_sql("golden", batches.get("golden", []), target, every_revision=True)
    body["case_all"] = raw_sql("case", batches.get("case", []), target, every_revision=True)
    body["case_every"] = raw_sql("case", batches.get("case", []), target, every_content=True)
    body["golden_every"] = raw_sql("golden", batches.get("golden", []), target, every_content=True)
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
    part("check_run", CHECK_RUN_FROM_VALUES, "check_value")
    part("check_split", CHECK_SPLIT_FROM_VALUES, "check_value")
    part("flip", FLIP_FROM_VALUES, "finding")
    part("check", CHECK_WITH_RUNS, "check_stored check_run measurement_void")
    part("box_runs", BOX_RUNS, "measurement_stored")
    for t in ("tool_call", "search_target", "search_hit"):
        part(t, NOT_A_BOX_RUN.replace("{stored}", "{" + t + "_stored}"), f"{t}_stored box_runs")
    part("measurement", MEASUREMENT_READ, "measurement_stored measurement_void", complete=complete("m.status"),
         full_instrument=FULL_INSTRUMENT_SQL)
    part("workflow_scorecards", WORKFLOW_SCORECARDS, "scorecard measurement_stored")
    part("answer_stored", answer_from_values(), "workflow_scorecards verdict measurement_stored measurement_item")
    part("retrieval_need", RETRIEVAL_NEED_FROM_VALUES, "workflow_scorecards search_need measurement_stored")
    part("answer", ANSWER_WITH_OVERRIDE, "answer_stored answer_override")
    part("replay_items", REPLAY_ITEMS, "measurement_item measurement_stored")
    part("timing", timing_from_values(), "replay_items")
    part("timing_call", TIMING_CALL_FROM_VALUES, "replay_items")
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
    part("question_stability", QUESTION_STABILITY, "measurement answer case candidate_status",
         in_use_m=in_use("m"), complete=complete("m.status"))
    part("set_noise", SET_NOISE, "check check_run measurement", unedited_c=unedited("c.role"))
    part("measurement_labelled", MEASUREMENT_LABELLED, "measurement candidate candidate_run workflow",
         kind_label=label("'measure_' || m.kind", KIND_LABEL), version_words=VERSION_WORDS,
         test_package=TEST_PACKAGE_WORDS, candidate_number=CANDIDATE_NUMBER,
         selection_label=label("coalesce(nullif(m.selection, ''), 'all')", SELECTION_LABEL),
         reason_label=label("nullif(m.selection_reason, '')", FALLBACK_LABEL))
    part("measurement_totals", MEASUREMENT_TOTALS, "measurement_labelled answer timing", usable=USABLE_REPLAY)
    part("timing_detail", TIMING_DETAIL, "timing measurement_labelled latency_history")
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
    low, high = wilson_sql("passed", "scored")
    part("answer_retrieval", ANSWER_RETRIEVAL, "answer", group=SEARCH_GROUP, not_checkable=NOT_CHECKABLE)
    part("answer_detail", ANSWER_DETAIL, "answer_retrieval case flip measurement_labelled",
         cause_label=label("f.cause", FLIP_LABEL), flip_owner=label("f.cause", FLIP_OWNER_OF))
    part("retrieval_points", RETRIEVAL_POINTS, "measurement_labelled answer_retrieval candidate_status",
         not_scored=NOT_SCORED, not_checkable=NOT_CHECKABLE, groups=", ".join(f"'{g}'" for g in SPLIT),
         group_counts=",\n            ".join(f"count(*) filter (where a.retrieval_group = '{g}') as {g}" for g in SPLIT),
         in_use_m=in_use("m"))
    part("check_labelled", CHECK_LABELLED, "check measurement_labelled",
         test_words=words_sql("k.failed_test", TEST_LABEL))
    part("flip_labelled", FLIP_LABELLED, "flip", cause_label=label("f.cause", FLIP_LABEL),
         owner=label("f.cause", FLIP_OWNER_OF))
    part("measurement_splits", MEASUREMENT_SPLITS, "answer", low=low, high=high)
    kept_words = ", ".join(f"'{k}'" for k in KEPT)
    part("kept_changes", KEPT_CHANGES, "candidate_event measurement_counted candidate candidate_status",
         kept=kept_words)
    part("quality_tries", QUALITY_TRIES, "measurement_labelled answer")
    part("kept_models", KEPT_MODELS, "kept_changes measurement")
    part("quality_history", QUALITY_HISTORY, "quality_tries check candidate_status kept_changes kept_models",
         in_use_c=in_use("c"), state_n=state_sql(STATE_N, "u"), state_label=state_sql(STATE_LABEL, "n"))
    part("latency_history", LATENCY_HISTORY, "measurement_counted candidate_status kept_changes kept_models",
         in_use_m=in_use("m"), state_n=state_sql(STATE_N, "u"), state_label=state_sql(STATE_LABEL, "n"))
    part("quality_points", QUALITY_POINTS, "check_split check candidate_status", low=low, high=high,
         in_use_k=in_use("k"))
    all_low, all_high = wilson_sql("all_passed", "all_n")
    test_low, test_high = wilson_sql("test_passed", "test_n")
    part("recently_asked", RECENTLY_ASKED, "check check_run answer case_ask log_sample candidate_status",
         in_use_k=in_use("k"),
         days=str(RECENT_DAYS), low=wilson_sql("passed", "n")[0], high=wilson_sql("passed", "n")[1],
         all_low=all_low, all_high=all_high, test_low=test_low, test_high=test_high)
    part("log_samples", LOG_SAMPLES, "log_sample case_ask")
    part("model_edits", MODEL_EDITS, "model_edit candidate_stored candidate")
    part("built_tables", BUILT_TABLES, "build timing")
    part("candidate_runs_all", CANDIDATE_RUNS_ALL, "candidate_run measurement")
    part("decision_question", DECISION_QUESTION_FROM_VALUES, "decision comparison_item")
    part("rule_decision", "select * from ({decision}) where instrument in ('answer', 'search')", "decision")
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
    part("option_chosen", OPTION_CHOSEN, "option candidate candidate_status workflow",
         kept=", ".join(f"'{k}'" for k in KEPT))
    part("option_rows", OPTION_ROWS, "option_query option_chosen")
    part("query_pairs", QUERY_PAIRS, "candidate_run timing measurement",
         move=decide_rules.move_sql("bt.median_ms", "ct.median_ms",
                                     f"coalesce(try_cast(cm.latency_band as double), {decide_rules.LATENCY_BAND})",
                                     f"coalesce(try_cast(cm.min_delta_ms as double), {decide_rules.MIN_DELTA_MS})"))
    part("forecast_measured", FORECAST_MEASURED, "option_rows query_pairs")
    part("domain_results", DOMAIN_RESULTS, "domain_result workflow option")
    part("search_scorecards", SEARCH_SCORECARDS, "scorecard verdict workload_item subject",
         held_out=", ".join(f"'{x}'" for x in HELD_OUT_SPLITS))
    part("search_comparisons", SEARCH_COMPARISONS, "comparison decision candidate_stored search_scorecards")
    part("search_checks", SEARCH_CHECKS, "measurement_stored search_scorecards comparison decision verdict workload_item candidate_event",
         reason_words=label("x.reason_code", REASON_WORDS),
         answer_reason_words=label("nullif(x.last_reason, '')", REASON_WORDS), held_out=", ".join(f"'{x}'" for x in HELD_OUT_SPLITS),
         gain_reached=loop_rules.search_gain_sql("bar.loop_base_found", "bar.loop_base_items", "x.working_found",
                                                 "x.working_items", "bar.loop_lost"))
    part("search_items", SEARCH_ITEMS, "search_checks verdict measurement_item finding")
    part("search_moves", SEARCH_MOVES, "comparison_item search_checks")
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


def is_static(batches: dict[str, list[str]], schema: str = KEYED_SCHEMA) -> bool:
    """Every table read is keyed: the model names no batch, so it does not
    change when a run appends rows."""
    names = [b for v in batches.values() for b in v]
    return bool(names) and all(b.startswith((schema + ".", "select ")) for b in names)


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


def read_tables(model: str, schema: str = KEYED_SCHEMA) -> set[str]:
    """The stored tables a model reads: its batches, and its keyed tables in `schema`."""
    return set(re.findall(rf"\bfrom ((?:{PREFIX}[a-z0-9_]+__[a-z0-9_]+)|{re.escape(schema)}\.[a-z_]+)\b", model))


def dropped_tables(old_model: str, batches: dict[str, list[str]], schema: str = KEYED_SCHEMA) -> list[str]:
    """Tables the model being replaced read that the new one would not. A
    stored table is never deleted, so a missing one means the listing was
    incomplete (for example, only the `main` schema was listed, without the
    keyed tables in `opt`)."""
    new = {b for v in batches.values() for b in v}
    return sorted(read_tables(old_model, schema) - new)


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
    show those questions as missing from the set. Reads the rows in `folder`
    (local storage, or a folder of record.py's CSVs). Rows in a database are
    not read here, so they are not checked: it says so. R publish-recording
    checks a run's own references before it builds."""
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
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--tables", type=pathlib.Path, help="table names, one a line, as the database lists them")
    src.add_argument("--csv", type=pathlib.Path, help="a folder of record.py CSVs, read with DuckDB")
    src.add_argument("--local", type=pathlib.Path,
                     help="local storage (record.py's [storage] kind = \"local\"): a folder per table, each "
                          "read whole; inside the package, so its server may read it")
    ap.add_argument("--database", help="with --tables: the connection that holds the tables")
    ap.add_argument("--schema", default=KEYED_SCHEMA,
                    help=f"with --tables: the schema whose keyed tables the model reads (default {KEYED_SCHEMA}, "
                         f"where R loads). Any other schema is read alone: a batch table in the listing is "
                         f"ignored, so a model over made-up rows never reads a real run's")
    ap.add_argument("--target", default=None, help="keep only this target's rows in every source")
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
                    help="the run's set (pull_set.py's folder): when it holds questions, the tables must "
                         "include the set's")
    ap.add_argument("--published-version-of", default=None, metavar="PACKAGE",
                    help="only print this package's highest published version (with --publisher)")
    a = ap.parse_args(argv)
    if a.published_version_of:
        if not (a.publisher and a.environment):
            ap.error("--published-version-of needs --publisher and --environment")
        print(f"highest published {highest_published(a.publisher, a.environment, a.published_version_of) or 'none'}")
        return 0
    if not (a.tables or a.csv or a.local) or (a.tables and not a.database):
        ap.error("name the tables: --tables FILE with --database, --local DIR, or --csv DIR")
    if not SCHEMA_NAME.match(a.schema):
        raise SystemExit(f"Invalid --schema {a.schema!r}: expected a schema name (lowercase letters, digits, _).")
    if a.recording and not a.package:
        raise SystemExit("--recording needs --package: the banner is written into the app's page.")
    if a.run and not a.package:
        raise SystemExit("--run needs --package: the run is named in the app's page.")
    if a.run and not SAFE_RUN.match(a.run):
        raise SystemExit(f"Invalid --run {a.run!r}: expected a workflow run id (lowercase letters, digits, _).")
    if a.package:
        a.out = a.package / "history.malloy"
    batches: dict[str, list[str]] = {t: [] for t in SCHEMA}
    if a.local:
        from record import init_local_store
        db = "duckdb"
        store = a.local.resolve()
        init_local_store(store)
        home = a.out.resolve().parent
        if not store.is_relative_to(home):
            print(f"# {store} is outside {home}: a server that serves only the package's own files "
                  f"cannot read it", file=sys.stderr)
        rel = store.relative_to(home) if store.is_relative_to(home) else store
        for t in SCHEMA:
            batches[t].append(local_part(f"{rel}/{t}"))
    elif a.csv:
        db = "duckdb"
        home = a.out.resolve().parent
        for f in sorted(a.csv.resolve().glob(f"{PREFIX}*__*.csv")):
            t = f.stem[len(PREFIX):].split("__", 1)[0]
            # A served package reads only its own files, by a path relative to the model.
            path = f.relative_to(home) if f.is_relative_to(home) else f
            if t in SCHEMA:
                batches[t].append(f"read_csv('{path}', all_varchar = true)")
    else:
        db = a.database
        names = sorted({l.strip() for l in a.tables.read_text().splitlines() if l.strip()})
        bad = [n for n in names if not SAFE.match(n)]
        if bad:
            raise SystemExit(f"Not a table name: {', '.join(bad)}. Expected lowercase letters, digits "
                             f"and _, as the database lists them.")
        for n in names if a.schema == KEYED_SCHEMA else ():
            if n.startswith(PREFIX) and "__" in n:
                t = n[len(PREFIX):].split("__", 1)[0]
                if t in SCHEMA:
                    batches[t].append(n)
        # A keyed table is read after the batches: its rows win a tie.
        for n in names:
            if n.startswith(a.schema + ".") and n.split(".", 1)[1] in SCHEMA:
                batches[n.split(".", 1)[1]].append(n)
    old = a.out.read_text() if a.out.is_file() else ""
    lost = dropped_tables(old, batches, a.schema)
    if lost:
        raise SystemExit(f"Refused: {a.out} reads {len(lost)} stored table(s) the listing lacks: "
                         f"{', '.join(lost[:8])}{' ...' if len(lost) > 8 else ''}. A stored table is never "
                         f"deleted, so the listing is incomplete, and the model written from it would lose "
                         f"their rows (the set's, for opt.case and opt.golden: the next pull_set.py fails).\n"
                         f"Fix: list every table of the database, the keyed tables in the `{a.schema}` "
                         f"schema as `{a.schema}.<table>` as well as the `main` schema, and run this again.")
    has_cases = bool(a.set_dir and (a.set_dir / "cases.jsonl").is_file()
                     and (a.set_dir / "cases.jsonl").read_text().strip())
    if has_cases and not (batches["case"] and batches["golden"]):
        raise SystemExit(f"Refused: {a.set_dir} holds questions, but the listing names no "
                         f"{'case' if not batches['case'] else 'golden'} table, so the app and the next set "
                         f"pull would read none.\nFix: list the keyed tables in the `{a.schema}` schema "
                         f"(`{a.schema}.case`, `{a.schema}.golden`, ...) with the rest, and run this again.")
    refuse_dangling(a.local.resolve() if a.local else a.csv.resolve() if a.csv else None, a.target)
    # Checked against every table listed; then only this target's batches are read.
    published = a.published_version
    if a.package and a.publisher and not published:
        if not a.environment:
            raise SystemExit("--publisher needs --environment.")
        published = highest_published(a.publisher, a.environment, a.package_name or a.package.name)
        print(f"highest published {published or 'none'}")
    a.out.write_text(build(batches, db, a.target, a.materialize))
    print(f"{a.out}: " + ", ".join(f"{t} {len(v)}" for t, v in batches.items()))
    print("static " + ("yes" if is_static(batches, a.schema) else "no"))
    if a.package:
        cfg = None
        if a.set_dir:
            import config
            cfg = config.load(a.set_dir)
        page = place_app(a.package, a.run, a.target, a.recording, cfg)
        place_files(a.package, db)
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
