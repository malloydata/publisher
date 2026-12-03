#!/usr/bin/env python3
"""Write history.malloy, the model over the optimize history that `record.py`
writes. Stdlib only.

  python3 history_model.py --tables tables.txt --database DB [--target T] [--out history.malloy]
  python3 history_model.py --csv /tmp/opt [--target T] [--out history.malloy]   # read the CSVs directly
  python3 history_model.py --tables tables.txt --database DB --target T \
    --package <copy> [--run W]       # the whole app: model, page, next version

With --package, the model goes to <copy>/history.malloy, the template page to
<copy>/public/, and the copy's publisher.json gets the next patch version (a
published version never changes, so every rebuild is a new one). The app is
one page, index.html. With --run, that page names the workflow run it was
built after, and its Overview leads with a link to that run. It prints the
version and the page.

`tables.txt` holds table names, one a line, as the database lists them. Two
kinds are read, for a table in record.py's SCHEMA:

- `opt_<table>__<batch>`: one batch, loaded as a table of its own;
- `opt.<table>`: the keyed table every batch is appended to, once storage can
  append (record.py's LOAD_KEYS). Both are read together, so a database that
  holds old batches and a keyed table reads as one.

When every table read is keyed, the model names no batch and does not change
from run to run: it prints `static yes`, and a run need not rebuild `-opt`
when the published model's `Tables read:` line is the same.

The tables, their columns, types and keys come from `record.py`'s SCHEMA, the
one declaration both the writer and this model read. A source here is the
union of every batch and keyed table of that table, cast once, with one row
per key: the highest `revision` where the table has one, then the batch read
last.
Every row carries its target, so `--target` keeps one target's rows in every
source: the app is built for one target.

Every status, number and label is defined here, once. The app runs the named
views and lays out what they return:

  workflows -> run_labels, run_row, run_detail, work_by_kind
                                    each workflow run: its title, the runs table, one run in full
  timeline -> by_time               one run's steps, checks and candidate moves, in plain words
  measurements -> labels, one, latency_trend; measurement_splits -> by_split
                                    one measurement, and its pass rate per split with a 95% range
  answers -> by_question, by_run, one
                                    a measurement's answers, a question's answers, one answer in full
  questions -> labels, by_question, one; key_history -> revisions
                                    every question and its key's status; each revision of a key,
                                    with its value and both derivation queries, for the person
  set_events -> by_day; set_measured -> by_run
                                    the set over time, and how many questions each run measured
  candidates -> labels, candidate_row; candidate_evidence -> by_question, by_candidate;
  candidate_events -> life          each candidate, the keep rule's evidence, and its life
  quality_points -> trend           the quality number over time
  recently_asked -> by_check        each check on the questions people asked in the week before it
  log_samples -> by_window          each read of the logs, and the asks of stored questions in it
  timings -> by_query, query_history; options -> by_option
                                    each replayed query with its noise band; each simulated option
  issues -> by_issue, by_question; flips -> by_question; attention -> needs_person

Views other scripts and agents read: candidates -> rejected_candidates,
checks -> by_check, check_splits -> by_check_split, flips -> by_class,
log_samples -> last_window, questions -> review_queue, kinds -> columns.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import shutil
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from record import (EVENTS, KEYED_SCHEMA, KIND_LABEL, KINDS, KINDS_NO_COLUMN, PREFIX,  # noqa: E402
                    FALLBACK_LABEL, FLIP_LABEL, REASON_LABEL, SCHEMA, SELECTION_LABEL, STATUS_LABEL, STEP_REASON_LABEL, TASK_LABEL,
                    TEST_LABEL, WILSON_Z)

SAFE = re.compile(r"^[a-z_][a-z0-9_]{0,62}(\.[a-z_][a-z0-9_]{0,62})?$")
SAFE_TARGET = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
SAFE_RUN = re.compile(r"^[a-z0-9_]{1,128}$")  # a workflow run id, as record.py writes it
TEMPLATE = pathlib.Path(__file__).resolve().parent.parent / "templates" / "history-package" / "public"
# The data app kit the app is built on: the malloy-html-data-apps skill's.
# It sits beside eval-loop in skills/, or in publisher-skills/ beside skills/
# when a package keeps its copy of the malloy-* skills there.
_SKILLS = pathlib.Path(__file__).resolve().parent.parent.parent
KIT = next((d / "malloy-html-data-apps" / "assets" / "data-app" / "kit"
            for d in (_SKILLS, _SKILLS.parent / "publisher-skills")
            if (d / "malloy-html-data-apps" / "assets" / "data-app" / "kit" / "kit.js").is_file()),
           _SKILLS / "malloy-html-data-apps" / "assets" / "data-app" / "kit")
LOST_AFTER_HOURS = 2  # a step started and never ended this long ago is lost, not running
RECENT_DAYS = 7  # "recently asked": asked in this many days before a check


def raw_sql(table: str, batches: list[str], target: str | None, every_revision: bool = False) -> str:
    """Every batch of one table, cast to the declared types, one row per key,
    and only the target's rows when one is named. A typed empty first row
    names every column, so a batch written before a column existed reads it
    as null instead of failing the union. `every_revision` keeps one row per
    key and revision instead: a key's history."""
    _, cols = SCHEMA[table]
    names = ["key", *(c for c, _, _ in cols)]
    empty = ", ".join(f'null::varchar as "{c}"' for c in names)
    # `__part` is the order a batch was read in: the tie-break after revision.
    parts = [f"select {empty}, null::integer as \"__part\" where false",
             *(f"select *, {i} as \"__part\" from {b}" for i, b in enumerate(batches))]
    union = "\n        union all by name\n        ".join(parts)
    casts = ['"key"::varchar as "key"'] + [
        f'try_cast("{c}" as {t}) as "{c}"' if t != "varchar" else f'"{c}"::varchar as "{c}"'
        for c, t, _ in cols]
    where = f"\n    where \"target\" = '{target}'" if target else ""
    order = ('try_cast("revision" as integer) desc nulls last, ' if "revision" in names else "") + '"__part" desc'
    return ("select * exclude (\"__part\") from (\n    select " + ",\n      ".join(casts) + ', "__part"'
            f"\n    from (\n        {union}\n    ){where}"
            f"\n    qualify row_number() over (partition by \"key\""
            + (', "revision"' if every_revision else "") + f" order by {order}) = 1\n    )")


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
# more than LOST_AFTER_HOURS ago; else `running`. `command` is null on rows
# written before record.py stored it: such a step counts as a workflow step.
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
        max(nullif(label, '')) as label
      from ({{step}}) group by workflow_run_id, seq),
    -- A step stored before `command` existed counts as a command when the
    -- step before it has the same task: only the first step of a task is
    -- the workflow step R begin opened.
    g as (select *, coalesce(command_stored,
                   lag(task) over (partition by workflow_run_id order by seq) is not distinct from task) as command
          from g0)
    select workflow_run_id, seq, step_key, target, task, kind, command, started_at, ended_at, label,
      date_diff('second', started_at, ended_at) as seconds,
      coalesce(ended_status,
               case when exists (select 1 from g later where later.workflow_run_id = g.workflow_run_id
                                   and later.seq > g.seq and (g.command or later.task <> g.task))
                    then 'done'
                    when last_at < now() - interval {LOST_AFTER_HOURS} hour then 'lost'
                    else 'running' end) as status,
      reason, run_id
    from g"""
STEPS_LABELLED = """select s.*, {kind} as kind_label, {status} as status_label, {reason} as reason_label
    from ({{steps}}) s""".format(
    kind=label("s.kind", KIND_LABEL), status=label("s.status", STATUS_LABEL), reason=step_reason_sql("s.reason"))

# One row per workflow run and step kind: the worst status of its steps wins:
# stopped, lost, running, skipped, done.
KIND_STATUS = """select workflow_run_id, kind,
      workflow_run_id || '|' || kind as kind_key,
      count(*) as steps,
      min(seq) as first_seq,
      case max(case status when 'stopped' then 5 when 'lost' then 4 when 'running' then 3
                           when 'skipped' then 2 else 1 end)
        when 5 then 'stopped' when 4 then 'lost' when 3 then 'running' when 2 then 'skipped' else 'done' end
        as status,
      max(case when status in ('stopped', 'lost', 'skipped') then nullif(reason, '') end) as reason
    from ({steps}) group by workflow_run_id, kind"""
KIND_STATUS_LABELLED = """select k.*, {kind} as kind_label, {status} as status_label, {reason} as reason_label
    from ({{kind_status}}) k""".format(
    kind=label("k.kind", KIND_LABEL), status=label("k.status", STATUS_LABEL), reason=step_reason_sql("k.reason"))

# An event's place in a candidate's life: the latest one reached is its status.
EVENT_RANK = "case event " + " ".join(f"when '{e}' then {i}" for i, e in enumerate(EVENTS)) + " end"

# One row per candidate: where it got to, and its effect. Effect, defined
# once: measured when a candidate or confirm run is linked (confirm wins: it
# measured the published version), else the prediction. Quality in questions
# passed over the whole set, for each of the two tries (`base_a` to `cand_a`,
# `base_b` to `cand_b`, of `out_of` scored): a try that measured the set in
# parts is the sum of its parts. Latency in total milliseconds.
# `undecided`: still open although its run is no longer running, so the run
# stopped before the keep rule decided it; `stop_reason_label` says why, when
# the run stored a reason. Its status stays `open`.
CANDIDATE_STATUS = """with ev as (
      select candidate_id,
        arg_max(event, {rank}) as status,
        arg_max(metric, "at") filter (where event = 'predicted') as predicted_metric,
        arg_max("before", "at") filter (where event = 'predicted') as predicted_before,
        arg_max("after", "at") filter (where event = 'predicted') as predicted_after,
        arg_max(basis, "at") filter (where event = 'predicted') as predicted_basis,
        max(pr_number) as pr_number,
        max(nullif(pr_url, '')) as pr_url,
        arg_max(nullif(version, ''), "at") filter (where nullif(version, '') is not null) as version,
        arg_max(nullif(reason, ''), "at") filter (where event = 'rejected') as rejected_because,
        max("at") as last_event_at
      from ({candidate_event}) group by candidate_id),
    -- the questions a candidate screened on `focus` answered: its effect is
    -- counted on those alone, on the base and with it, so both sides are the
    -- same questions
    fm as (select cr.candidate_id, a.qid
           from ({candidate_run}) cr
           join (select run_id from ({measurement_totals}) where rerun is null and selection = 'focus') m
             using (run_id)
           join ({answer}) a on a.run_id = cr.run_id
           where cr.role = 'candidate' group by all),
    -- one row per candidate, role and try: a try that measured the set in parts is their sum.
    -- `kept_confirm` is the confirm check of the kept edits: a draft, on every question.
    t as (
      select cr.candidate_id, case when cr.role = 'confirm' and m.draft then 'kept_confirm' else cr.role end as role,
        coalesce(nullif(m.side, ''), 'a') as side,
        sum(m.passed) as passed, sum(m.decided) as out_of, sum(m.total_ms) as total_ms
      from ({candidate_run}) cr
      -- a rerun answers a few chosen questions, not the set: not an effect
      join (select * from ({measurement_totals}) where rerun is null) m using (run_id)
      where cr.role not in ('baseline', 'candidate') or cr.candidate_id not in (select candidate_id from fm)
      group by all
      union all
      select cr.candidate_id, cr.role, coalesce(nullif(m.side, ''), 'a'),
        count(*) filter (where a.passed), count(*) filter (where a.passed is not null), null
      from ({candidate_run}) cr
      join (select * from ({measurement_totals}) where rerun is null) m using (run_id)
      join ({answer}) a on a.run_id = cr.run_id
      join fm on fm.candidate_id = cr.candidate_id and fm.qid = a.qid
      where cr.role in ('baseline', 'candidate')
      group by all
      -- the base on every question it answered: what a confirm is compared with
      union all
      select cr.candidate_id, 'baseline_every', coalesce(nullif(m.side, ''), 'a'), sum(m.passed), sum(m.decided), null
      from ({candidate_run}) cr
      join (select * from ({measurement_totals}) where rerun is null) m using (run_id)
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
        max(case when role = 'confirm' then total_ms end) as confirm_total_ms
      from t group by candidate_id),
    -- whether a candidate's run is still going, and the last reason a step of it stored
    w as (select workflow_run_id, bool_or(status = 'running') as running,
            -- why the run stopped: the code its last workflow step was ended
            -- with (R end --reason). A command's own exit is not that.
            (list(nullif(reason, '') order by seq desc) filter (where not command))[1] as stop_reason
          from ({steps}) group by workflow_run_id),
    c as (select candidate_id, workflow_run_id, kind, string_split(candidate_id, '_c')[-1] as n,
            nullif(title, '') as title
          from ({candidate})),
    j as (select c.*, ev.* exclude (candidate_id), r.* exclude (candidate_id),
            c.candidate_id in (select candidate_id from fm) as screened_on_focus,
            (coalesce(ev.status, 'open') = 'open' and not coalesce(w.running, false)) as undecided,
            w.stop_reason
          from c left join ev using (candidate_id) left join r using (candidate_id)
          left join w using (workflow_run_id)),
    e as (select *,
      case when kind = 'quality' and coalesce(confirm_passed, candidate_passed) is not null then 'measured'
           when kind = 'latency' and confirm_total_ms is not null then 'measured'
           when predicted_after is not null then 'predicted' end as effect_kind
      from j)
    select candidate_id, coalesce(status, 'open') as status,
      case when undecided then 'stopped before it was decided' else {status_label} end as status_label,
      undecided, case when undecided then {stop_reason_label} end as stop_reason_label,
      -- the number is only a prefix: "Candidate 1: season doc"
      {kind_label} as kind_label, n, 'Candidate ' || n || coalesce(': ' || title, '') as title,
      title is not null as titled,
      base_a, base_b, cand_a, cand_b,
      greatest(baseline_out_of, candidate_out_of) as out_of,
      {reason_words} as rejected_because_words,
      predicted_metric, predicted_before, predicted_after, predicted_basis,
      pr_number, pr_url, version, rejected_because, last_event_at,
      baseline_passed, baseline_out_of, candidate_passed, candidate_out_of, confirm_passed, confirm_out_of,
      baseline_total_ms, candidate_total_ms, confirm_total_ms,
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
# person reads: "published 1.0.1 (before any edit) · try 1 of 2", "with
# candidate 1: season doc · try 2 of 2". The app writes the time before it.
# The storage words (check, run a and b, the slice) are columns of their own,
# for the measurement's page; they are not in the label. `part` and `parts`
# number a try that measured the set in several sittings.
MEASUREMENT_TOTALS = """select m.* replace (coalesce(nullif(m.selection, ''), 'all') as selection), {kind_label} as kind_label,
      {selection_label} as selection_label,
      -- from selection_params, which record.py writes with sorted keys: what
      -- was asked for, why it fell back, and how many questions it named
      nullif(regexp_extract(m.selection_params, '"requested": "([a-z]+)"', 1), '') as selection_requested,
      nullif(regexp_extract(m.selection_params, '"reason": "([a-z_]+)"', 1), '') as selection_reason,
      {reason_label} as selection_reason_label,
      try_cast(nullif(regexp_extract(m.selection_params, '"members": ([0-9]+)', 1), '') as integer) as selection_members,
      -- the confirm check of the kept edits: a draft measured on every
      -- question, linked to the newest kept candidate as its confirm
      cf.confirm_run_id is not null as confirms_kept,
      (case when cf.confirm_run_id is not null then
              'every kept edit (through candidate ' || string_split(m.candidate_id, '_c')[-1] || ') on every question'
            when m.role = 'candidate' then
              'with candidate ' || string_split(m.candidate_id, '_c')[-1] || coalesce(': ' || nullif(k.title, ''), '')
            when m.role = 'confirm' then
              'published ' || coalesce(nullif(m.base_version, ''), 'version') || ' (after candidate '
              || string_split(m.candidate_id, '_c')[-1] || ' was merged)'
            when m.rerun is not null then
              'the model candidate ' || string_split(m.candidate_id, '_c')[-1] || ' started from'
            when m.role = 'baseline' then
              'published ' || coalesce(nullif(m.base_version, ''), 'model') || ' (before any edit)'
            else 'published ' || coalesce(nullif(m.base_version, ''), 'model') end)
      || (case when m.kind = 'latency' then ' · replay'
               when m.rerun is not null then ' · rerun of chosen questions, round ' || m.rerun
               when m.side = 'a' then ' · try 1 of ' || (1 + max(case when m.side = 'b' then 1 else 0 end)
                                                           over (partition by m.workflow_run_id, m.check_n))
               when m.side = 'b' then ' · try 2 of 2'
               else '' end)
      || (case when m.selection = 'focus' then ' · focus questions' else '' end) as label,
      case when nullif(m.slice, '') is not null then
        dense_rank() over (partition by m.workflow_run_id, m.check_n, m.side order by m.slice) end as part,
      case when nullif(m.slice, '') is not null then
        count(*) over (partition by m.workflow_run_id, m.check_n, m.side) end as parts,
      date_diff('second', m.started_at, m.ended_at) as seconds,
      a.questions, a.passed, a.decided, a.questions - a.decided as not_scored,
      t.queries, t.total_ms, t.failed, t.p50_ms, t.p95_ms, t.share_instant, t.share_slow
    from ({measurement}) m
    left join ({candidate}) k on k.candidate_id = m.candidate_id
    left join (select distinct run_id as confirm_run_id from ({candidate_run}) where role = 'confirm') cf
      on cf.confirm_run_id = m.run_id and m.role = 'candidate'
    left join (select run_id, count(distinct qid) as questions,
                      count(*) filter (where passed) as passed,
                      count(*) filter (where passed is not null) as decided
               from ({answer}) group by run_id) a using (run_id)
    left join (select run_id, count(*) as queries, sum(median_ms) as total_ms,
                      count(*) filter (where nullif(error, '') is not null) as failed,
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

# One row per case: its golden's kind and status, never its value. Status,
# defined once for the app (set_store.effective_status is the same rule for a
# run): a key that needs review is verified by an `accept` review of that
# revision, and invalid after a `reject`.
# `key_status` is the same status with `no_key` for a question that has no
# golden, and its words; `answers_right` and `answers_scored` count the
# question's answers over every measurement.
QUESTION_STATUS = """select q.*, {key_label} as key_status_label from (
    select c.*, g.kind as golden_kind, g.revision as golden_revision, g.agree as golden_agree,
      g.derived_at as golden_derived_at,
      case when g.status = 'needs_review' and r.decision = 'accept' then 'verified'
           when g.status = 'needs_review' and r.decision = 'reject' then 'invalid'
           else g.status end as golden_status,
      case when g.qid is null then 'no_key'
           when g.status = 'needs_review' and r.decision = 'accept' then 'verified'
           when g.status = 'needs_review' and r.decision = 'reject' then 'invalid'
           else coalesce(nullif(g.status, ''), 'no_key') end as key_status,
      coalesce(a.answers_right, 0) as answers_right, coalesce(a.answers_scored, 0) as answers_scored,
      coalesce(k.asks, 0) as asks, k.users, k.first_seen, k.last_seen
    from ({case}) c
    left join ({golden}) g on g.target = c.target and g.qid = c.qid
    left join ({review}) r on r.target = g.target and r.qid = g.qid and r.revision = g.revision
    left join (select qid, count(*) filter (where passed) as answers_right,
                      count(*) filter (where passed is not null) as answers_scored
               from ({answer}) group by qid) a on a.qid = c.qid
    left join (select qid, sum(asks) as asks, max(users) as users, min(first_seen) as first_seen,
                      max(last_seen) as last_seen
               from ({case_ask}) group by qid) k on k.qid = c.qid) q"""
KEY_STATUS_LABEL = {"verified": "Verified", "needs_review": "Needs review", "provisional": "Provisional",
                    "invalid": "Rejected in review", "no_key": "No key"}

# Every revision of every golden, with the review of it and the key itself:
# its value, both derivation queries and what each returned. The app shows
# these to the person; only modelers can read this package. No script prints
# them, and an agent that edits the model never queries this source
# (concepts.md, the blind rule).
KEY_HISTORY = """select g.target, g.qid, g.revision, g.target || '|' || g.qid || '|' || g.revision as revision_key,
      g.kind, g.status, g.agree, g.derived_at, g.data_as_of, g."at" as stored_at, g.workflow_run_id,
      g.value_json, g.canonical_query, g.verify_query, g.agreement_note, g.truth_package, g.golden_json,
      g.record_json,
      r.decision as review_decision, r.reviewer, r."at" as reviewed_at
    from ({golden_all}) g
    left join ({review}) r on r.target = g.target and r.qid = g.qid and r.revision = g.revision"""

# One row per answer, with what a page of it shows: the question's text, the
# measurement it belongs to, and the class of its flip when the two runs of
# its check disagreed on it.
ANSWER_DETAIL = """select a.*, c.question, m.label as measurement_label, m.started_at as measured_at,
      m.role as measurement_role, m.check_n, m.base_version, m.draft,
      f.cause as flip_cause, f.owner as flip_owner, {cause_label} as flip_cause_label,
      case when a.passed then 'right' when a.passed = false then 'wrong'
           when a.verdict is null then 'no verdict' else 'not counted' end as outcome
    from ({answer}) a
    left join ({case}) c on c.target = a.target and c.qid = a.qid
    left join ({measurement_totals}) m on m.run_id = a.run_id
    left join (select qid, run_id, max(cause) as cause, max(owner) as owner
               from (select qid, unnest(string_split(run_a || ',' || run_b, ',')) as run_id, cause, owner
                     from ({flip}))
               group by qid, run_id) f on f.qid = a.qid and f.run_id = a.run_id"""

# One measurement's pass rate per split (`all` is every question it
# answered), with the 95% Wilson range.
MEASUREMENT_SPLITS = """select run_id, split, run_id || '|' || split as split_key, passed, scored, questions,
      questions - scored as not_scored, {low} as low, {high} as high
    from (select run_id, coalesce(nullif(split, ''), 'none') as split,
                 count(*) filter (where passed) as passed,
                 count(*) filter (where verdict is not null) as scored, count(*) as questions
          from ({answer}) group by all
          union all
          select run_id, 'all', count(*) filter (where passed),
                 count(*) filter (where verdict is not null), count(*)
          from ({answer}) group by run_id)"""

# The quality number over time: one row per VALID check of a model people
# use (a baseline, a plain measure or a confirm; never a candidate's draft)
# and split. The two runs of a check are pooled: `passed` of `scored` over
# both, with the 95% Wilson range of that pooled rate.
QUALITY_POINTS = """select workflow_run_id, check_n, split, workflow_run_id || '|' || check_n || '|' || split as point_key,
      "at", role, passed, scored, passed * 1.0 / nullif(scored, 0) as rate, {low} as low, {high} as high
    from (select s.workflow_run_id, s.check_n, s.split, max(k."at") as "at", max(k.role) as role,
                 sum(s.passed) as passed, sum(s.scored) as scored
          from ({check_split}) s
          join ({check}) k on k.workflow_run_id = s.workflow_run_id and k.check_n = s.check_n
          where k.verdict = 'VALID' and coalesce(k.role, '') <> 'candidate'
          group by all)"""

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
RECENTLY_ASKED = """with k as (select workflow_run_id, check_n, role, candidate_id, verdict, "at", run_a, run_b
               from ({check})),
    r as (select workflow_run_id, check_n, unnest(string_split(run_a || ',' || run_b, ',')) as run_id from k),
    q as (select r.workflow_run_id, r.check_n, a.qid, max(coalesce(nullif(a.split, ''), 'none')) as split,
            bool_and(coalesce(a.passed, false)) as passed
          from r join ({answer}) a on a.run_id = r.run_id
          where a.verdict is not null group by all),
    asked as (select k.workflow_run_id, k.check_n, ca.qid, sum(ca.asks)::bigint as asks, max(ca.users) as users
              from k join ({case_ask}) ca
                on ca.last_seen >= k."at" - interval {days} day and ca.first_seen <= k."at"
              group by all),
    win as (select k.workflow_run_id, k.check_n, sum(ls.asks)::bigint as window_asks
            from k join ({log_sample}) ls on ls.log_kind = 'questions'
              and ls.window_end >= k."at" - interval {days} day and ls.window_start <= k."at"
            group by all),
    j as (select asked.*, q.split, q.passed from asked join q using (workflow_run_id, check_n, qid)),
    t as (select k.workflow_run_id, k.check_n, k.role, k.candidate_id, k.verdict, k."at",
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
LOG_SAMPLES = """select ls.*, coalesce(c.questions, 0) as stored_questions_asked, coalesce(c.asks, 0) as stored_asks
    from ({log_sample}) ls
    left join (select sample_id, count(distinct qid) as questions, sum(asks)::bigint as asks
               from ({case_ask}) group by sample_id) c using (sample_id)"""

# For each candidate and question: failures out of attempts on the base and
# on the candidate, pooled over every run of each (the keep rule's evidence).
# A failure is an answer with a verdict that did not pass. `regression`: it
# passed every base attempt and failed 2 or more on the candidate.
CANDIDATE_EVIDENCE = """select e.*, e.candidate_id || '|' || e.qid as evidence_key, c.question,
      (e.base_attempts > 0 and e.base_failed = 0 and e.candidate_failed >= 2 and not e.is_target) as regression
    from (select cr.candidate_id, a.qid, max(a.target) as target, max(a.split) as split,
            bool_or(list_contains(string_split(k.target_qids, ','), a.qid)) as is_target,
            count(*) filter (where cr.role = 'baseline' and a.verdict is not null) as base_attempts,
            count(*) filter (where cr.role = 'baseline' and a.verdict is not null and a.passed is distinct from true) as base_failed,
            count(*) filter (where cr.role = 'candidate' and a.verdict is not null) as candidate_attempts,
            count(*) filter (where cr.role = 'candidate' and a.verdict is not null and a.passed is distinct from true) as candidate_failed,
            arg_max(a."key", a.run_id) filter (where cr.role = 'candidate' and a.verdict is not null
                                                 and a.passed is distinct from true) as failed_answer_key,
            arg_max(a.judge_reason, a.run_id) filter (where cr.role = 'candidate' and a.verdict is not null
                                                        and a.passed is distinct from true) as failed_judge_reason
          from ({candidate_run}) cr
          join ({answer}) a on a.run_id = cr.run_id
          join ({candidate}) k on k.candidate_id = cr.candidate_id
          group by cr.candidate_id, a.qid) e
    left join ({case}) c on c.qid = e.qid and c.target = e.target"""

# One row per workflow run, with its title: the workflows it ran, in order.
WORKFLOW_TITLED = """select w.*, coalesce(t.title, 'Run') as title, e.ended_at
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

# One workflow run as a timeline, oldest first: each step, each check as it
# was compared and each move of a candidate, in plain words, and the page a
# row opens. A step's label is the one record.py stored; a step stored before
# labels existed takes its measurement's label, or says it has none.
TIMELINE = """select t.*, t.workflow_run_id || '|' || t.what || '|' || t.row_id as timeline_key from (
    select s.workflow_run_id, s.started_at as "at", s.ended_at,
      case when s.command then 'step' else 'stage' end as what, s.seq::varchar as row_id, s.seq as seq,
      -- a measurement's step takes the measurement's label, so the storage
      -- words in the label R stored for it do not show
      case when m.run_id is not null then 'Measured ' || m.label
           else coalesce(s.label, case when not s.command then {task_label}
                                       else 'A command (this run did not store which)' end) end as label,
      case when m.kind = 'quality' and m.questions is not null
             then m.passed || ' of ' || m.questions || ' right'
                  || (case when m.parts > 1 then ' (part ' || m.part || ' of ' || m.parts || ' of the set)' else '' end)
           end as detail,
      -- a replay's numbers, for the app to write its detail from
      m.p50_ms, m.p95_ms, m.queries, m.failed,
      s.status, s.status_label, s.reason_label as reason,
      case when m.run_id is not null then 'measurement' end as opens, m.run_id as opens_id
    from ({steps_labelled}) s
    left join ({measurement_totals}) m on m.run_id = s.run_id
    union all
    select k.workflow_run_id, k."at", null, 'check', k.check_n::varchar, null,
      'Compared the two tries on ' || (case when cf.run_id is not null then
            'every kept edit, on every question (the confirm check)' else (case coalesce(k.role, '')
          when 'baseline' then 'the published model'
          when 'candidate' then 'candidate ' || string_split(k.candidate_id, '_c')[-1]
          when 'confirm' then 'the published version' else 'the model' end) end),
      coalesce(k.passed_a::varchar, '?') || ' and ' || coalesce(k.passed_b::varchar, '?') || ' of '
        || coalesce(k.cases::varchar, '?') || ' right'
        || (case when coalesce(k.flips, 0) > 0 then ', ' || k.flips || ' flipped' else '' end)
        || (case when nullif(k.failed_test, '') is not null then '; not a valid number: ' || {test_words} else '' end),
      null, null, null, null,
      k.verdict, k.verdict, null, 'measurement', string_split(k.run_a, ',')[1]
    from ({check}) k
    left join (select distinct run_id from ({candidate_run}) where role = 'confirm') cf
      on cf.run_id = string_split(k.run_a, ',')[1]
    union all
    select e.workflow_run_id, e."at", null, 'candidate', e.candidate_id || ' ' || e.event, null,
      'Candidate ' || string_split(e.candidate_id, '_c')[-1] || ' ' || (case e.event
          when 'open' then 'opened' when 'kept' then 'kept by the keep rule' when 'rejected' then 'rejected'
          when 'inconclusive' then 'inconclusive: its targets never failed, but the runs allowed could not show a fix'
          when 'predicted' then 'predicted' when 'pr_opened' then 'in a pull request'
          when 'merged' then 'merged' when 'published' then 'published'
          when 'confirmed' then 'confirmed by a replay' else e.event end),
      case e.event when 'open' then c.title when 'rejected' then {reason_words}
                   when 'pr_opened' then e.pr_url when 'published' then nullif(e.version, '') end,
      null, null, null, null,
      e.event, {event_label}, null, 'candidate', e.candidate_id
    from ({candidate_event}) e
    left join ({candidate}) c on c.candidate_id = e.candidate_id) t"""

# A check with why it failed in words, and a flip with its class in words.
# A check's selection is its first measurement's: run a and run b answer the
# same questions. An old check reads as `all`.
CHECK_LABELLED = """select k.*, {test_words} as failed_test_words, coalesce(m.selection, 'all') as selection
    from ({check}) k
    left join (select run_id, selection from ({measurement_totals})) m on m.run_id = string_split(k.run_a, ',')[1]"""
FLIP_LABELLED = """select f.*, {cause_label} as cause_label from ({flip}) f"""

# One row per replayed query, with where the time goes: `weighted_ms` is its
# median time by how often the workload says it runs (once, when a replay
# stored no count), `share` is that out of its replay's total, and
# `stored_table` names the built table that answered it (null: the warehouse
# answered, live).
TIMING_DETAIL = """select t.*, t.median_ms * coalesce(t.times_run, 1) as weighted_ms,
      t.median_ms * coalesce(t.times_run, 1)
        / nullif(sum(t.median_ms * coalesce(t.times_run, 1)) over (partition by t.run_id), 0) as share,
      case when nullif(t.served_from, '') is null or t.served_from = 'none' then null else t.served_from end
        as stored_table,
      m.started_at as measured_at, m.label as measurement_label
    from ({timing}) t
    left join ({measurement_totals}) m on m.run_id = t.run_id"""

# What needs a person, counted: one row per kind of thing, with the page that lists it.
ATTENTION = """select 'keys' as what, 'Answer keys that need review' as label, 'questions' as opens,
      (select count(*) from ({question_status}) where key_status = 'needs_review' and state = 'selected') as n
    union all
    select 'no_key', 'Selected questions with no usable key', 'questions',
      (select count(*) from ({question_status}) where key_status in ('no_key', 'provisional', 'invalid')
         and state = 'selected')
    union all
    select 'invalid_checks', 'Checks that came out invalid', 'runs',
      (select count(*) from ({check}) where verdict = 'INVALID')
    union all
    select 'stopped', 'Steps that stopped, or never recorded an end', 'runs',
      (select count(*) from ({steps}) where status in ('stopped', 'lost'))
    union all
    select 'open_candidates', 'Candidates a run stopped before deciding', 'candidates',
      (select count(*) from ({candidate_status}) where undecided)"""

# The set over time: one row per day, workflow run and kind of change.
# `added`: questions stored for the first time (their first revision);
# `retired` and `selected_again`: a later revision of a question that changed
# its state; `key_revised`: a key stored again with a higher revision;
# `key_accepted` and `key_rejected`: a person's review.
SET_EVENTS = """select e.*, e.on_day::varchar || '|' || coalesce(e.workflow_run_id, '') || '|' || e.what || '|'
      || coalesce(e.source, '') as event_key
    from (
    select "at"::date as on_day, workflow_run_id, 'added' as what, max(source) as source, count(*) as n
    from ({case_all}) where revision = 1 or revision is null group by "at"::date, workflow_run_id,
      coalesce(source, '')
    union all
    select "at"::date, workflow_run_id, case when state = 'retired' then 'retired' else 'selected_again' end,
      null, count(*)
    from (select *, lag(state) over (partition by qid order by revision) as before from ({case_all}))
    where revision > 1 and before is distinct from state group by all
    union all
    select "at"::date, workflow_run_id, 'key_revised', null, count(*)
    from ({golden_all}) where revision > 1 group by all
    union all
    select "at"::date, workflow_run_id, case decision when 'accept' then 'key_accepted' else 'key_rejected' end,
      null, count(*)
    from ({review}) group by all) e"""

# How many questions each workflow run measured: the most any one of its
# checks compared, so a change in the score can be told from a change in the set.
SET_MEASURED = """select k.workflow_run_id, min(k."at") as "at", max(k.cases) as questions,
      max(k.cases) - max(coalesce(k.no_golden, 0)) as scorable
    from ({check}) k group by k.workflow_run_id"""

# One row per simulated option, with the candidate that wrote it, if one did.
OPTION_CHOSEN = """select o.*, c.candidate_id, s.status as candidate_status, s.status_label as candidate_status_label,
      c.candidate_id is not null as chosen
    from ({option}) o
    left join ({candidate}) c on c.option_id = o.option and c.kind = 'latency'
      and c.workflow_run_id = o.workflow_run_id
    left join ({candidate_status}) s on s.candidate_id = c.candidate_id"""

MALLOY = """
// The eval set. Only modelers can read this package: `goldens` holds every
// answer key, and pull_set.py reads it to build a run's set. No column here
// carries an index tag: a question's or a key's text never goes to a value index.
// The app reads `questions` (no key value) and `key_history` (the keys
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
  // Every question, with its key's status and never its value.
  view: by_question is {{
    select: qid, question, split, state, `source`, golden_kind, golden_status, key_status, key_status_label,
      golden_revision, golden_agree, golden_derived_at, answers_right, answers_scored, asks
    order_by: qid
    limit: 5000
  }}
  // One question, filtered by qid.
  view: one is {{
    select: qid, question, split, state, `source`, golden_kind, key_status, key_status_label,
      golden_revision, golden_agree, golden_derived_at, answers_right, answers_scored, asks, users,
      first_seen, last_seen
  }}
  // Keys a person must review before they are scored: the two derivations
  // disagreed on the truth model, or no truth model checked them.
  view: review_queue is {{
    where: golden_status = 'needs_review'
    group_by: qid, question, split, golden_kind, golden_revision, golden_agree, golden_derived_at
    order_by: qid
  }}
}}

// Every revision of every key, the review of it, and the key itself: its
// value, the canonical and verify queries, and what each returned. For the
// person who reads the app. An agent that edits the model never queries it.
source: key_history is {db}.sql(\"\"\"{key_history}\"\"\") extend {{
  primary_key: revision_key
  // One question's key, newest revision first, filtered by qid.
  view: revisions is {{
    select: revision, kind, status, agree, derived_at, data_as_of, stored_at, workflow_run_id,
      review_decision, reviewer, reviewed_at, value_json, canonical_query, verify_query, agreement_note,
      truth_package, golden_json, record_json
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
    passed_count is count() {{ where: passed = true }}
    decided_count is count() {{ where: passed is not null }}
    # percent
    pass_rate is count() {{ where: passed = true }} / nullif(count() {{ where: passed is not null }}, 0)
  // One question across every measurement, newest first, filtered by qid.
  view: by_run is {{
    select: `key`, run_id, workflow_run_id, measurement_label, measured_at, measurement_role, split, verdict,
      passed, outcome, no_golden, flip_cause, flip_cause_label, `seconds`, turns, cost_usd
    order_by: measured_at desc, run_id
    limit: 2000
  }}
  // One measurement's answers, filtered by run_id.
  view: by_question is {{
    select: `key`, qid, question, split, verdict, passed, outcome, flip_cause, flip_cause_label, doubted, no_golden, `seconds`,
      turns, tool_calls, cost_usd
    order_by: split, qid
    limit: 5000
  }}
  // One answer in full, filtered by key: what the answerer did and why the
  // judge gave its verdict. The golden's value is not here.
  view: one is {{
    select: `key`, run_id, workflow_run_id, qid, attempt, question, split, verdict, passed, outcome,
      golden_revision, doubted, no_golden, flip_cause, flip_cause_label, flip_owner, measurement_label, measured_at,
      measurement_role, base_version, draft, final_query, answer_text, judge_reason, `seconds`, turns,
      tool_calls, cost_usd, entities_required, entities_delivered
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
      weighted_ms, share, query_text
    order_by: weighted_ms desc
    limit: 5000
  }}
  // One query in every replay that ran it, filtered by query_id.
  view: query_history is {{
    select: run_id, workflow_run_id, query_id, source_name, median_ms, min_ms, max_ms, stored_table, stable,
      error, times_run, weighted_ms, share, query_text, measured_at, measurement_label
    order_by: measured_at, run_id
    limit: 2000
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
      answerer_model, judge_model, max_turns, cost_usd, questions, passed, decided, not_scored, queries,
      total_ms, failed, p50_ms, p95_ms, share_instant, share_slow
  }}
  // One workflow run's measurements, filtered by workflow_run_id.
  view: in_run is {{
    select: run_id, label, seq, kind, kind_label, role, candidate_id, check_n, side, slice, part, parts, draft,
      base_version, started_at, status, rerun, selection, selection_label, selection_requested,
      selection_reason_label, selection_members, confirms_kept,
      passed, decided, questions, total_ms, queries, failed, p50_ms,
      p95_ms, cost_usd, `seconds`
    order_by: seq, started_at
    limit: 2000
  }}
  // Every replay, oldest first: the latency total over time.
  view: latency_trend is {{
    where: kind = 'latency'
    select: run_id, label, workflow_run_id, role, candidate_id, base_version, started_at, total_ms, queries,
      failed, p50_ms, p95_ms, share_instant, share_slow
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
// use (never a candidate's draft) and split, its two runs pooled, with the
// 95% Wilson range of the pooled rate.
source: quality_points is {db}.sql(\"\"\"{quality_points}\"\"\") extend {{
  primary_key: point_key
  view: trend is {{
    select: workflow_run_id, check_n, split, `at`, role, passed, scored, rate, low, high
    order_by: `at`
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
    select: workflow_run_id, check_n, role, candidate_id, verdict, `at`, window_start, window_end, window_days,
      n, passed, low, high, all_n, all_passed, all_low, all_high, test_n, test_passed, test_low, test_high,
      asks_covered, window_asks, share_of_window_asks, users_rate
    order_by: `at`
    limit: 5000
  }}
}}

source: candidate_runs is {db}.sql(\"\"\"{candidate_run}\"\"\") extend {{
  primary_key: `key`
  join_one: measurement is measurements on run_id = measurement.run_id
}}

source: candidate_events is {db}.sql(\"\"\"{candidate_event}\"\"\") extend {{
  primary_key: `key`
  // One candidate's life, oldest first, filtered by candidate_id.
  view: life is {{
    select: event, `at`, reason, metric, `before`, `after`, basis, pr_number, pr_url, version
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
  // One candidate's targets, regressions and every question that failed on
  // it, filtered by candidate_id.
  view: by_question is {{
    where: is_target or regression or candidate_failed > 0
    select: qid, question, split, is_target, regression, base_failed, base_attempts, candidate_failed,
      candidate_attempts, failed_answer_key, failed_judge_reason
    order_by: is_target desc, regression desc, candidate_failed desc, qid
    limit: 2000
  }}
  // Every candidate's targets and regressions: what the candidates list
  // writes its "why" from.
  view: story is {{
    where: is_target or regression
    select: candidate_id, qid, question, is_target, regression, base_failed, base_attempts, candidate_failed,
      candidate_attempts
    order_by: candidate_id, qid
    limit: 5000
  }}
  // The candidates that targeted one question, filtered by qid.
  view: by_candidate is {{
    where: is_target
    select: candidate_id, base_failed, base_attempts, candidate_failed, candidate_attempts
    order_by: candidate_id
  }}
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
      target_qids, status, summary,
      candidate_status.title, candidate_status.titled, candidate_status.n,
      candidate_status.undecided, candidate_status.stop_reason_label,
      candidate_status.base_a, candidate_status.base_b, candidate_status.cand_a, candidate_status.cand_b,
      candidate_status.out_of, candidate_status.screened_on_focus,
      candidate_status.status_label, candidate_status.kind_label, candidate_status.pr_number,
      candidate_status.pr_url, candidate_status.version, candidate_status.rejected_because,
      candidate_status.rejected_because_words, candidate_status.last_event_at,
      candidate_status.predicted_basis, candidate_status.predicted_metric,
      candidate_status.effect_kind, candidate_status.effect_from, candidate_status.effect_unit,
      candidate_status.effect_before, candidate_status.effect_before_of,
      candidate_status.effect_after, candidate_status.effect_after_of
    nest: runs is {{
      group_by: candidate_runs.role, candidate_runs.run_id, candidate_runs.measurement.label,
        candidate_runs.measurement.started_at, candidate_runs.measurement.rerun,
        candidate_runs.measurement.passed, candidate_runs.measurement.questions,
        candidate_runs.measurement.total_ms, candidate_runs.measurement.queries,
        candidate_runs.measurement.p50_ms, candidate_runs.measurement.p95_ms
      order_by: started_at, run_id
    }}
    order_by: last_event_at desc, candidate_id desc
  }}
  // Candidates tried and not kept, with the rules or reason that stopped
  // them, for the next agent. Their notes are in each workflow's notes folder.
  view: rejected_candidates is {{
    where: status = 'rejected'
    group_by: candidate_id, target, kind, option_id, target_qids, candidate_status.rejected_because, base_version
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
      build_ms, refreshes_per_day, build_ms_per_day, max_build_ms_per_day, stored_bytes, usd_per_day,
      warehouse_usd_per_day, build_usd_per_day, storage_usd_per_day, feasible, why_not, chosen,
      candidate_id, candidate_status, candidate_status_label
    order_by: chosen desc, slow_share_after, p95_after_ms, objective_after
    limit: 2000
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
      reason, opens, opens_id
    order_by: `at`, seq
    limit: 2000
  }}
}}

// What needs a person, counted, with the page that lists each.
source: attention is {db}.sql(\"\"\"{attention}\"\"\") extend {{
  primary_key: what
  view: needs_person is {{
    select: what, label, opens, n
  }}
}}

source: workflows is {db}.sql(\"\"\"{workflow_titled}\"\"\") extend {{
  primary_key: workflow_run_id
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
    // A quality number counts only from a VALID check of every question: its
    // runs' passed. A focus check answered fewer, so it is not one.
    quality_low is checks.passed_low.min() {{ where: checks.verdict = 'VALID' and checks.selection = 'all' }}
    quality_high is checks.passed_high.max() {{ where: checks.verdict = 'VALID' and checks.selection = 'all' }}
    quality_out_of is checks.cases.max() {{ where: checks.verdict = 'VALID' and checks.selection = 'all' }}
    checks_valid is checks.count() {{ where: checks.verdict = 'VALID' }}
    checks_invalid is checks.count() {{ where: checks.verdict = 'INVALID' }}
    checks_unverified is checks.count() {{ where: checks.verdict = 'unverified' }}
    // The baseline check of an improve run, whatever its verdict: an INVALID
    // one is shown marked, never used as the quality number.
    baseline_low is checks.passed_low.min() {{ where: checks.role = 'baseline' }}
    baseline_high is checks.passed_high.max() {{ where: checks.role = 'baseline' }}
    baseline_out_of is checks.cases.max() {{ where: checks.role = 'baseline' }}
    baseline_valid is checks.count() {{ where: checks.role = 'baseline' and checks.verdict = 'VALID' }}
    baseline_checks is checks.count() {{ where: checks.role = 'baseline' }}
    latency_total_ms is measurements.total_ms.min() {{ where: measurements.kind = 'latency' }}
    latency_queries is measurements.queries.max() {{ where: measurements.kind = 'latency' }}
    // The run's replay in per-query numbers; the lowest when it replayed more than once.
    latency_p50_ms is measurements.p50_ms.min() {{ where: measurements.kind = 'latency' }}
    latency_p95_ms is measurements.p95_ms.min() {{ where: measurements.kind = 'latency' }}
    flip_total is flips.count()
    steps_stopped is steps.count() {{ where: steps.status = 'stopped' or steps.status = 'lost' }}
    steps_running is steps.count() {{ where: steps.status = 'running' }}
    cost_usd is measurements.cost_usd.sum()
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
  // The runs table: one row per workflow run, one status per step kind.
  view: run_row is {{
    group_by: workflow_run_id, title, target, origin, started_at, ended_at, base_version, request, agents_version
    aggregate: quality_low, quality_high, quality_out_of, checks_valid, checks_invalid, checks_unverified,
      baseline_low, baseline_high, baseline_out_of, baseline_valid, baseline_checks,
      latency_total_ms, latency_queries, latency_p50_ms, latency_p95_ms, flip_total, steps_stopped,
      steps_running, cost_usd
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
        candidates.candidate_status.version, candidates.candidate_status.rejected_because,
        candidates.candidate_status.rejected_because_words,
        candidates.candidate_status.effect_kind, candidates.candidate_status.effect_from,
        candidates.candidate_status.effect_unit, candidates.candidate_status.effect_before,
        candidates.candidate_status.effect_before_of, candidates.candidate_status.effect_after,
        candidates.candidate_status.effect_after_of
      order_by: candidate_id
    }}
    order_by: started_at desc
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
        measurements.cost_usd, measurements.`seconds`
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


def build(batches: dict[str, list[str]], db: str, target: str | None = None) -> str:
    sql = sources(batches, target)
    names = sorted(b for v in batches.values() for b in v)
    head = ["// Written by eval-loop/scripts/history_model.py from record.py's SCHEMA.",
            "// Do not edit: write it again." + (f" Target: {target}." if target else "")
            + " Batches read: " + ", ".join(f"{t} {len(batches.get(t, []))}" for t in SCHEMA) + ".",
            "// Tables read: " + hashlib.sha256("\n".join(names).encode()).hexdigest()[:16] + "."]
    body = MALLOY.format(db=db, **{k: "\n    " + v + "\n  " for k, v in sql.items()})
    return "\n".join(head) + "\n" + body


def sources(batches: dict[str, list[str]], target: str | None = None) -> dict[str, str]:
    """The SQL of every source the model reads, by name: what `build` puts in
    each `.sql(...)`, and what a test runs in DuckDB."""
    if target and not SAFE_TARGET.match(target):
        raise SystemExit(f"Invalid --target {target!r}: expected a package name (letters, digits, - _ .).")
    sql = {t: raw_sql(t, batches.get(t, []), target) for t in SCHEMA}
    sql["golden_all"] = raw_sql("golden", batches.get("golden", []), target, every_revision=True)
    sql["case_all"] = raw_sql("case", batches.get("case", []), target, every_revision=True)
    sql["steps"] = STEPS.format(step=sql["step"])
    sql["kind_status"] = KIND_STATUS.format(steps=sql["steps"])
    sql["steps_labelled"] = STEPS_LABELLED.format(steps=sql["steps"])
    sql["kind_status_labelled"] = KIND_STATUS_LABELLED.format(kind_status=sql["kind_status"])
    sql["kinds"] = KIND_ROWS
    sql["question_status"] = QUESTION_STATUS.format(
        case=sql["case"], golden=sql["golden"], review=sql["review"], answer=sql["answer"],
        case_ask=sql["case_ask"], key_label=label("q.key_status", KEY_STATUS_LABEL))
    sql["key_history"] = KEY_HISTORY.format(golden_all=sql["golden_all"], review=sql["review"])
    sql["measurement_totals"] = MEASUREMENT_TOTALS.format(
        measurement=sql["measurement"], answer=sql["answer"], timing=sql["timing"], candidate=sql["candidate"],
        candidate_run=sql["candidate_run"], kind_label=label("'measure_' || m.kind", KIND_LABEL),
        selection_label=label("coalesce(nullif(m.selection, ''), 'all')", SELECTION_LABEL),
        reason_label=label("nullif(regexp_extract(m.selection_params, '\"reason\": \"([a-z_]+)\"', 1), '')",
                           FALLBACK_LABEL))
    sql["timing_detail"] = TIMING_DETAIL.format(timing=sql["timing"], measurement_totals=sql["measurement_totals"])
    sql["set_events"] = SET_EVENTS.format(case_all=sql["case_all"], golden_all=sql["golden_all"],
                                          review=sql["review"])
    sql["set_measured"] = SET_MEASURED.format(check=sql["check"])
    sql["candidate_status"] = CANDIDATE_STATUS.format(
        candidate_event=sql["candidate_event"], candidate_run=sql["candidate_run"], answer=sql["answer"],
        measurement_totals=sql["measurement_totals"], candidate=sql["candidate"], rank=EVENT_RANK,
        steps=sql["steps"], stop_reason_label=step_reason_sql("stop_reason"),
        status_label=label("coalesce(status, 'open')", STATUS_LABEL),
        kind_label=label("'improve_' || kind", KIND_LABEL),
        reason_words=words_sql("rejected_because", REASON_LABEL))
    low, high = wilson_sql("passed", "scored")
    sql["answer_detail"] = ANSWER_DETAIL.format(answer=sql["answer"], case=sql["case"], flip=sql["flip"],
                                                measurement_totals=sql["measurement_totals"],
                                                cause_label=label("f.cause", FLIP_LABEL))
    sql["check_labelled"] = CHECK_LABELLED.format(check=sql["check"], measurement_totals=sql["measurement_totals"],
                                                  test_words=words_sql("k.failed_test", TEST_LABEL))
    sql["flip_labelled"] = FLIP_LABELLED.format(flip=sql["flip"], cause_label=label("f.cause", FLIP_LABEL))
    sql["measurement_splits"] = MEASUREMENT_SPLITS.format(answer=sql["answer"], low=low, high=high)
    sql["quality_points"] = QUALITY_POINTS.format(check_split=sql["check_split"], check=sql["check"],
                                                  low=low, high=high)
    all_low, all_high = wilson_sql("all_passed", "all_n")
    test_low, test_high = wilson_sql("test_passed", "test_n")
    sql["recently_asked"] = RECENTLY_ASKED.format(
        check=sql["check"], answer=sql["answer"], case_ask=sql["case_ask"], log_sample=sql["log_sample"],
        days=RECENT_DAYS, low=wilson_sql("passed", "n")[0], high=wilson_sql("passed", "n")[1],
        all_low=all_low, all_high=all_high, test_low=test_low, test_high=test_high)
    sql["log_samples"] = LOG_SAMPLES.format(log_sample=sql["log_sample"], case_ask=sql["case_ask"])
    sql["candidate_evidence"] = CANDIDATE_EVIDENCE.format(
        candidate_run=sql["candidate_run"], answer=sql["answer"], candidate=sql["candidate"], case=sql["case"])
    sql["workflow_titled"] = WORKFLOW_TITLED.format(workflow=sql["workflow"], steps=sql["steps"],
                                                    task_label=label("task", TASK_LABEL))
    sql["timeline"] = TIMELINE.format(
        steps_labelled=sql["steps_labelled"], measurement_totals=sql["measurement_totals"],
        check=sql["check"], candidate_event=sql["candidate_event"], candidate=sql["candidate"],
        candidate_run=sql["candidate_run"],
        task_label=label("s.task", TASK_LABEL), event_label=label("e.event", STATUS_LABEL),
        reason_words=words_sql("e.reason", REASON_LABEL), test_words=words_sql("k.failed_test", TEST_LABEL))
    sql["attention"] = ATTENTION.format(question_status=sql["question_status"], check=sql["check"],
                                        steps=sql["steps"], candidate_status=sql["candidate_status"])
    sql["option_chosen"] = OPTION_CHOSEN.format(option=sql["option"], candidate=sql["candidate"],
                                                candidate_status=sql["candidate_status"])
    return sql


def is_static(batches: dict[str, list[str]]) -> bool:
    """Every table read is keyed: the model names no batch, so it does not
    change when a run appends rows."""
    names = [b for v in batches.values() for b in v]
    return bool(names) and all(b.startswith(KEYED_SCHEMA + ".") for b in names)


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
    meta = json.loads(publisher_json.read_text()) if publisher_json.is_file() else {}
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


# A stored table a model reads: a batch, or a keyed table.
READ_TABLE = re.compile(rf"\bfrom ((?:{PREFIX}[a-z0-9_]+__[a-z0-9_]+)|{KEYED_SCHEMA}\.[a-z_]+)\b")


def dropped_tables(old_model: str, batches: dict[str, list[str]]) -> list[str]:
    """Tables the model being replaced read that the new one would not. A
    stored table is never deleted, so a missing one means the listing was
    incomplete (for example, only the `main` schema was listed, without the
    keyed tables in `opt`)."""
    new = {b for v in batches.values() for b in v}
    return sorted(set(READ_TABLE.findall(old_model)) - new)


def place_app(copy: pathlib.Path, run: str | None) -> str:
    """The app into <copy>/public: the template's own files and the data app
    kit it is built on (copied whole from the malloy-html-data-apps skill,
    never edited). One page, index.html: a console lists every .html file
    under public/ as a data app of its own, so a second page for the run
    showed there as a second app. With `run`, index.html's <html> names the
    workflow run this version was built after, and the Overview leads with a
    link to that run's page (no script is added)."""
    public = copy / "public"
    public.mkdir(parents=True, exist_ok=True)
    if not (KIT / "kit.js").is_file():
        raise SystemExit(f"The data app kit is not at {KIT}: the app cannot be written without it.\n"
                         f"Fix: run this from a whole skills/ folder that holds malloy-html-data-apps.")
    for f in TEMPLATE.iterdir():
        if f.is_file() and not f.name.endswith(".test.mjs"):
            shutil.copyfile(f, public / f.name)
    shutil.rmtree(public / "kit", ignore_errors=True)  # a file an older kit had and this one lacks goes
    shutil.copytree(KIT, public / "kit")
    (public / "run.html").unlink(missing_ok=True)  # what an older version of this script wrote
    if not run:
        return "index.html"
    if not SAFE_RUN.match(run):
        raise SystemExit(f"Invalid --run {run!r}: expected a workflow run id.")
    html = (TEMPLATE / "index.html").read_text()
    anchor = '<html lang="en">'
    if anchor not in html:
        raise SystemExit(f"The template's index.html has no {anchor}; the page cannot name the run.")
    (public / "index.html").write_text(html.replace(anchor, f'<html lang="en" data-run="{run}">', 1))
    return f"index.html#/run/{run}"


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--tables", type=pathlib.Path, help="table names, one a line, as the database lists them")
    src.add_argument("--csv", type=pathlib.Path, help="a folder of record.py CSVs, read with DuckDB")
    ap.add_argument("--database", help="the connection that holds the tables")
    ap.add_argument("--target", default=None, help="keep only this target's rows in every source")
    ap.add_argument("--out", type=pathlib.Path, default=pathlib.Path("history.malloy"))
    ap.add_argument("--package", type=pathlib.Path, default=None,
                    help="the editable copy of <target>-opt: write the whole app there and bump its version")
    ap.add_argument("--run", default=None,
                    help="with --package: the workflow run this version is built after; the Overview links to it")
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
    if not (a.tables or a.csv) or not a.database:
        ap.error("name the tables (--tables FILE or --csv DIR) and --database")
    if a.run and not a.package:
        raise SystemExit("--run needs --package: the run is named in the app's page.")
    if a.run and not SAFE_RUN.match(a.run):
        raise SystemExit(f"Invalid --run {a.run!r}: expected a workflow run id (lowercase letters, digits, _).")
    if a.package:
        a.out = a.package / "history.malloy"
    batches: dict[str, list[str]] = {t: [] for t in SCHEMA}
    if a.csv:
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
        for n in names:
            if n.startswith(PREFIX) and "__" in n:
                t = n[len(PREFIX):].split("__", 1)[0]
                if t in SCHEMA:
                    batches[t].append(n)
        # A keyed table is read after the batches: its rows win a tie.
        for n in names:
            if n.startswith(KEYED_SCHEMA + ".") and n.split(".", 1)[1] in SCHEMA:
                batches[n.split(".", 1)[1]].append(n)
    old = a.out.read_text() if a.out.is_file() else ""
    lost = dropped_tables(old, batches)
    if lost:
        raise SystemExit(f"Refused: {a.out} reads {len(lost)} stored table(s) the listing lacks: "
                         f"{', '.join(lost[:8])}{' ...' if len(lost) > 8 else ''}. A stored table is never "
                         f"deleted, so the listing is incomplete, and the model written from it would lose "
                         f"their rows (the set's, for opt.case and opt.golden: the next pull_set.py fails).\n"
                         f"Fix: list every table of the database, the keyed tables in the `{KEYED_SCHEMA}` "
                         f"schema as `{KEYED_SCHEMA}.<table>` as well as the `main` schema, and run this again.")
    has_cases = bool(a.set_dir and (a.set_dir / "cases.jsonl").is_file()
                     and (a.set_dir / "cases.jsonl").read_text().strip())
    if has_cases and not (batches["case"] and batches["golden"]):
        raise SystemExit(f"Refused: {a.set_dir} holds questions, but the listing names no "
                         f"{'case' if not batches['case'] else 'golden'} table, so the app and the next set "
                         f"pull would read none.\nFix: list the keyed tables in the `{KEYED_SCHEMA}` schema "
                         f"(`{KEYED_SCHEMA}.case`, `{KEYED_SCHEMA}.golden`, ...) with the rest, and run this again.")
    published = a.published_version
    if a.package and a.publisher and not published:
        if not a.environment:
            raise SystemExit("--publisher needs --environment.")
        published = highest_published(a.publisher, a.environment, a.package_name or a.package.name)
        print(f"highest published {published or 'none'}")
    a.out.write_text(build(batches, db, a.target))
    print(f"{a.out}: " + ", ".join(f"{t} {len(v)}" for t, v in batches.items()))
    print("static " + ("yes" if is_static(batches) else "no"))
    if a.package:
        page = place_app(a.package, a.run)
        version = next_version(a.package / "publisher.json", published,
                               new=a.new_package or bool(a.publisher and not published))
        print(f"version {version}")
        print(f"page {page}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
