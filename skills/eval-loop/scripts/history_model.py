#!/usr/bin/env python3
"""Lay the history package down: the template's static Malloy files, the
record file the set's storage reads, history.malloy, which imports them
and holds the few sources still written as SQL, and index.malloy, which
publishes the sources something reads (PUBLISHED). Stdlib only, apart from
DuckDB to give a local store an empty file for each table it lacks.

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

The two differ only in each source's table line. Every other model file is
static Malloy in the template, the same local and hosted, copied as it is
(STATIC_MODELS): every source the app, the scripts and the agents read, each
with its doc. history.malloy imports them all. It still holds, as SQL over
the same tables (named as record.malloy names them, record_refs), the sources
that read the search tables and the answer verdict's columns:
tool_calls, search_targets, search_hits, needs, search_scorecards and
search_comparisons. Another change is
reshaping those tables; they move to static Malloy with it, and then this
script writes no model at all.

With --package (the history package, `optimization`, one per environment),
the model goes to <copy>/history.malloy and the package's surface to
<copy>/index.malloy, the template page to <copy>/public/,
the dollar views over each target's price card to cost.malloy, truth/ gets
its note, and the copy's publisher.json gets the next patch version (a
published version never changes, so every rebuild is a new one). The model
reads every target's rows; the app shows one at a time, and --target names the
one it shows first (the FeederWatch recording, one target, is built so). The
app is one page, index.html. With --run, that page names the workflow run it
was built after, and its Overview leads with a link to that run. It prints the
version and the page.

The tables, their columns, types and keys come from `record.py`'s SCHEMA, the
one declaration both the writer and the record files read. The writer stores
one row per key, typed; a revisioned table keeps every revision, and a
source that wants one row per question picks its newest.

No view the app runs carries a dollar figure. Which file defines each source
the app reads (workflows/build-history-app.md lists the views it runs):

  set.malloy        the set's stored rows: goldens, golden_reviews, set_meta (as set_meta_now), set_audits,
                    golden_history, set_events
  questions.malloy  questions, set_versions, set_noise, set_measured, recently_asked, log_samples
  runs.malloy       kind_status, run_facts, workflows, timeline, names
  targets.malloy    targets (picker, listed_targets, next_quality, next_latency, publish_queue), attention
  boxes.malloy      the boxes' tables a view still reads here, messages, prices (a stored table as stored is
                    stored_<table>, below)
  steps.malloy, measurements.malloy, measured.malloy, candidates.malloy, checks.malloy, answers.malloy,
  replays.malloy, changes.malloy, evidence.malloy, latency.malloy, search.malloy
                    steps, measurements, checks, answers, replays, candidates and their evidence, the quality
                    and latency histories, and the search check (stages 1 to 5)
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import shutil
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import record_schema  # noqa: E402
from record_schema import SCHEMA, RECORD_OF_KIND, record_tables  # noqa: E402
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
from ledger import HELD_OUT_SPLITS  # noqa: E402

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

def table_sql(table: str, ref: str, every_revision: bool = False, every_content: bool = False) -> str:
    """One stored table as its sources read it. The writer keeps one row per
    key (record_schema.LOAD_KEYS), typed, so a table with no revision is read as
    stored. A revisioned table keeps every revision: its newest revision per
    declared key is read (the newest written at that revision breaks a tie),
    `every_revision` keeps one row per key and revision (a golden's history),
    and `every_content` one per key and content hash (the set's tables,
    record_io.CONTENT_TABLES): every content ever stored, for a reader that finds a
    row by the hash another row names."""
    names = {c for c, _, _ in record_schema.kind_of(table)[1]}
    if "revision" not in names:
        return f"select * from {ref}"
    part = ", ".join(f'"{k}"' for k in record_schema.kind_of(table)[0])
    order = '"revision" desc nulls last' + (', "at" desc nulls last' if "at" in names else "")
    return (f"select * from {ref}\n    qualify row_number() over (partition by {part}"
            + (', "revision"' if every_revision else "") + (', "content_sha"' if every_content else "")
            + f" order by {order}) = 1")


def record_refs(form: str) -> tuple[str, dict[str, str]]:
    """The connection the record file of `form` reads, and each stored table
    as the SQL sources name it: a Parquet file's path as a quoted string
    (DuckDB reads the file), a database table by its name. Read from the
    record file (record_schema.record_tables), so where a table is lives in one place."""
    tables = record_tables(form)
    conns = {conn for _, conn, _ in tables.values()}
    if len(conns) != 1 or set(tables) != set(SCHEMA):
        raise SystemExit(f"{record_schema.RECORD_FILES[form]} must read every table of record_schema.SCHEMA through one "
                         f"connection; it reads {sorted(tables)} through {sorted(conns)}.")
    return conns.pop(), {t: ("'" + ref + "'" if ref.endswith(".parquet") else ref) for t, (_, _, ref) in tables.items()}


def kind_refs(refs: dict[str, str]) -> dict[str, str]:
    """`refs` (each stored table as the SQL reads it) with each kind of a shared table (record_schema.ROW_KINDS) as
    that table's rows of the kind, as the kind holds them."""
    out = dict(refs)
    for k, t in record_schema.MERGED_INTO.items():
        cols = ", ".join(f'"{c}"' for c, _, _ in record_schema.ROW_KINDS[k][1])
        out[k] = f"(select kind_key as \"key\", {cols} from {refs[t]} where from_table = '{k}')"
    return out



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



# The answers every count over questions reads: none of a voided measurement.
ANSWER_COUNTED = """select a.* from ({answer}) a
    where a.run_id not in (select run_id from ({measurement_void}))"""


# An answer is scored when its outcome is pass or fail (score_rules.ANSWER_OUTCOMES):
# the pass rate is passes over these, as score_rules.pass_rate says. "Judges
# not sure" (`unsure`) and an answer whose golden the judge says is wrong
# (`not_counted`) are neither. Every count of scored answers here
# uses this, and record.split_counts the same.
SCORED = "outcome in ('pass', 'fail')"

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
# What the set's questions need from the model: one row per question and entity
# its golden requires (`answer.entities_required`, `kind:source:field`), with how
# often retrieval delivered it to the answerer. Only questions still measured.
# A need read off a query's own fields has the kind `field` (score_rules.same_field): its kind is the model's,
# looked up in the fields Pin stored for the target (subject_field), and stays `field` only for a column the
# model does not list.
ENTITY_NEEDS = """select n.target, n.qid, n.entity, coalesce(f.kind, n.kind) as kind, n.source_name, n.field,
      n.answered, n.delivered, c.split, c.question, n.target || '|' || n.qid || '|' || n.entity as need_key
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
    left join (select target, "source" as source_name, name, min(kind) as kind from ({subject_field})
               group by all) f
      on n.kind = 'field' and f.target = n.target and f.source_name = n.source_name and f.name = n.field
    left join ({case}) c on c.target = n.target and c.qid = n.qid
    where coalesce(c.state, 'selected') = 'selected'"""

# The search loop (boxes/, reference/boxes.md). Its measurements are left out
# of every quality number (measurements.malloy measurement_named); these read them on their own.
#
# Each search Scorecard with its found share: an item is found when the first
# search of every stored try put every field of one route on one source
# (boxes/score_rules.SEARCH_FOUND). The share is over the items with one of the
# four ranked search outcomes: one with no route, or not judged, is in neither number. Over
# every item and over the working items, the ones not held out.
SEARCH_SCORECARDS = """select s.* exclude (working_items, working_found), s.first_search as found,
      s.first_search * 1.0 / nullif(s.first_search + s.later_search + s.listing + s.never, 0) as found_share,
      w.working_items, w.working_found, w.working_found * 1.0 / nullif(w.working_items, 0) as working_found_share,
      b.content_hash
    from ({scorecard}) s
    left join (select v.scorecard_id,
                      count(*) filter (where v.status in ('first_search', 'later_search', 'listing', 'never')) as working_items,
                      count(*) filter (where v.status = 'first_search') as working_found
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
      try_cast(json_extract(c.base_totals_json, '$.search_outcome_score') as double) as base_search_outcome_score,
      try_cast(json_extract(c.candidate_totals_json, '$.search_outcome_score') as double) as candidate_search_outcome_score,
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
import "set.malloy"
import "search.malloy"
import "measurements.malloy"
import "candidates.malloy"
import "checks.malloy"
import "answers.malloy"
import "steps.malloy"
import "replays.malloy"
import "measured.malloy"
import "changes.malloy"
import "evidence.malloy"
import "latency.malloy"
import "questions.malloy"
import "runs.malloy"
import "targets.malloy"
import "boxes.malloy"

// Every stored table as stored: the record file's own source for it, one source a table, exported under
// stored_<table> (record_schema.stored_source). A reader that rebuilds state in Python from rows reads these and no
// derived source: a resume from another machine (R begin --resume W --print-queries) and pull_set.py.
import {{
{stored}
}} from "record.malloy"

// What a resume reads of a stored table that also holds a golden's content: the named columns, each row as
// stored (record_schema.RESUME_COLUMNS). The rows of a resume's queries land in a folder the conductor's session
// reads, so they never hold a golden's value, query or rows.
{resume}

// Every source the app, the scripts and the agents read is in the template's static files, imported above, apart
// from the ones below. The app reads the set's newest settings as `set_meta`; set.malloy names it set_meta_now,
// because record.malloy's stored table is set_meta (which pull_set.py reads, as stored_set_meta).
source: set_meta is set_meta_now

// ---- Still SQL: the searches an answer made, what the set's questions need, and the search loop ----
// These read the search tables (tool_call, search_target, search_hit, search_need), the answer verdict's columns
// and the findings, which another change is reshaping. They move to static Malloy with it.

// What one answer searched for and got back (search_rows.py), each filtered
// by run_id, qid and attempt. Ranks are positions, never scores.
//
// Every MCP call the answerer made, in order.
source: tool_calls is {db}.sql(\"\"\"{tool_call}\"\"\") extend {{
  primary_key: `key`
  // The answer's own key (answers.key), to open one answer's rows.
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
  // The answer's own key (answers.key), to open one answer's rows.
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
  // The answer's own key (answers.key), to open one answer's rows.
  dimension: answer_key is concat(run_id, '|', qid, '|', attempt::string)
  view: of_answer is {{
    select: seq, target_index, matched, source_rank, `source`, entity_rank_in_target, entity_id, entity_kind,
      is_required, `position`
    order_by: seq, target_index, source_rank, entity_rank_in_target
    limit: 5000
  }}
}}

// What the set's questions need from the model: the sources, dimensions,
// measures and views each question's key requires, and how often retrieval
// delivered each to the answerer.
source: needs is {db}.sql(\"\"\"{entity_needs}\"\"\") extend {{
  primary_key: need_key
  dimension: kind_label is pick 'Dimension' when kind = 'dimension' pick 'Measure' when kind = 'measure'
    pick 'View' when kind = 'view' pick 'Source' when kind = 'source' pick 'Join' when kind = 'join'
    pick 'Field' when kind = 'field' else kind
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

// The search loop (boxes/, reference/boxes.md): the search check, run
// before any paid answer run. None of it is in a quality number above.
//
// Each search Scorecard over time: the share of items the first search finds on every
// stored try, over every item and over the working ones, and the items by search outcome.
source: search_scorecards is {db}.sql(\"\"\"{search_scorecards}\"\"\") extend {{
  primary_key: scorecard_id
  view: over_time is {{
    select: `at`, scorecard_id, subject_id, content_hash, items, first_search, later_search, listing, never,
      no_route, undecided, found, found_share, working_items, working_found, working_found_share, search_outcome_score, ranked_by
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
      items_same, items_undecided, base_found_share, candidate_found_share, base_search_outcome_score,
      candidate_search_outcome_score, base_scorecard_id, candidate_scorecard_id, decision_id
    order_by: compared_at
    limit: 1000
  }}
}}
"""


HISTORY = "history.malloy"

# The model files the template ships as they are: every one but the record,
# which is laid down in one of its two forms (place_record).
STATIC_MODELS = ('set.malloy',
                 'search.malloy',
                 'measurements.malloy',
                 'candidates.malloy',
                 'checks.malloy',
                 'answers.malloy',
                 'steps.malloy',
                 'replays.malloy',
                 'measured.malloy',
                 'changes.malloy',
                 'evidence.malloy',
                 'latency.malloy',
                 'questions.malloy',
                 'runs.malloy',
                 'targets.malloy',
                 'boxes.malloy')


# What a source of the history model must not do, so that a person can join any two of its sources in a query
# of their own (inline_filters says why).
FILTER_RULE = ("a where: is never written inside an inline `X extend { ... }` that a `-> { ... }` follows. Write "
               "it in the query stage (`X extend { joins } -> { where: ... }`), or name the filtered source "
               "(`source: y is X extend { where: ... }`) and build on `y`")


# What index.malloy publishes: every source a reader names, and no other. This is the list's one home. A reader
# queries the package through index.malloy (record_schema.HISTORY_INDEX), so a source it starts to read is added here;
# history_index_test.py reads the app, the scripts and the pages and names one that is missing, and one that
# nothing reads any more.
#
# The sources the app's queries name (public/app.js).
APP_SOURCES = (
    "answer_queries", "answer_routes", "answers", "attention", "built_tables", "candidate_events",
    "candidate_evidence", "candidate_routes", "candidate_runs", "candidates", "check_splits", "checks", "decisions",
    "domain_results", "flips", "forecast_measured", "golden_authority", "golden_history", "host_build_units",
    "host_builds", "issues", "kept_changes", "latency_history", "log_samples", "measurement_splits", "measurements",
    "messages", "model_edits", "model_findings", "names", "needs", "option_rows", "options", "quality_history",
    "quality_points", "query_pairs", "question_routes", "questions", "recently_asked", "retrieval_needs",
    "retrieval_points", "run_model_findings", "search_answers", "search_candidates", "search_checks", "search_hits",
    "search_items", "search_moves", "search_targets", "search_tries", "set_audits", "set_events", "set_meta",
    "targets", "timeline", "timing_calls", "timings", "tool_calls", "workflows")
# The sources only a page sends a person or an agent to (reference/, workflows/).
PAGE_SOURCES = (
    "candidate_status", "goldens", "measurement_totals", "question_stability", "search_calls", "search_cards",
    "search_comparisons", "search_scorecards", "search_try_pairs", "set_measured", "try_fields")
# The stored tables no reader reads as stored (the transcripts are read through `messages`). Every other one is
# published as stored_<table>: a run that resumes on another machine reads each of its rows back.
UNREAD_TABLES = ("message",)
PUBLISHED = (*APP_SOURCES, *PAGE_SOURCES, *record_schema.RESUME_SOURCES.values(),
             *(record_schema.stored_source(t) for t in record_schema.SCHEMA if t not in UNREAD_TABLES))


def index_text(form: str) -> str:
    """index.malloy, the package's surface: each PUBLISHED source, imported by name from the file that declares
    it. A file hands an importer only what it declares itself, never what it imports, so history.malloy alone
    would not do."""
    homes = {s: n for n, text in ((HISTORY, build(form)),
                                  *((n, (PACKAGE_TEMPLATE / n).read_text()) for n in STATIC_MODELS))
             for s in re.findall(r"^source: (\w+) is", text, re.M)}
    stored = {record_schema.stored_source(t): s for t, s in record_sources(form).items()}
    takes: dict[str, list[str]] = {}
    for s in PUBLISHED:
        if s in stored:
            takes.setdefault("record.malloy", []).append(f"{s} is {stored[s]}")
        elif s in homes:
            takes.setdefault(homes[s], []).append(s)
        else:
            raise ValueError(f"No model file declares the published source {s!r}. Fix: take it out of "
                             f"history_model.PUBLISHED, or give the model a source of that name.")
    imports = "\n".join(f"import {{\n  {(',' + chr(10) + '  ').join(names)}\n}} from \"{home}\""
                        for home, names in takes.items())
    return f"""// Written by eval-loop/scripts/history_model.py from its PUBLISHED list. Do not edit: write it again.
// What this package publishes: the sources the app, the scripts and the pages read. Query them here.
// Every other source is a building block, in the file that declares it.
{imports}

export {{
  {(',' + chr(10) + '  ').join(PUBLISHED)}
}}
"""


def keep_hidden_queryable(publisher_json: pathlib.Path) -> None:
    """index.malloy decides what the package lists. By default it also decides what answers a query, and that
    would refuse the truth models, which this package holds and goldens are derived and checked on by path
    (truth/<target>/). `"queryableSources": "all"` keeps a file that is not listed answering by its path. It is
    deprecated and goes at Publisher 1.0: before then the truth models need a package of their own."""
    if not publisher_json.is_file():
        return
    meta = json.loads(publisher_json.read_text())
    if meta.get("queryableSources") != "all":
        publisher_json.write_text(json.dumps({**meta, "queryableSources": "all"}, indent=2) + "\n")


def inline_filters(text: str) -> list[tuple[int, str]]:
    """Each where: that breaks FILTER_RULE in `text` (Malloy source), as (line, the source it is in). Publisher
    checks that a filter a query inherits still reads the fields it was written against. It finds a filter by
    the source that declares it, and an inline extend that feeds a query has no name to find: the check passes
    when the source is queried alone and refuses (403, INHERITED_FILTER_UNVERIFIED, unresolved_declaration)
    when a request joins it to another source or extends it."""
    def blank(m: re.Match) -> str:
        return re.sub(r"[^\n]", " ", m.group(0))
    clean = text
    for pattern in (r'"""[\s\S]*?"""', r"//[^\n]*", r"#[^\n]*", r"'(?:[^'\\\n]|\\.)*'", r'"(?:[^"\\\n]|\\.)*"'):
        clean = re.sub(pattern, blank, clean)
    out, opens = [], []
    for m in re.finditer(r"[{}]", clean):
        if m.group(0) == "{":
            opens.append((clean[:m.start()].rstrip().endswith("extend"), m.start()))
            continue
        if not opens:
            continue
        extend, start = opens.pop()
        if not (extend and clean[m.end():].lstrip().startswith("->")):
            continue
        depth = 0
        for w in re.finditer(r"[{}]|\bwhere\s*:", clean[start + 1:m.start()]):
            if w.group(0) == "{":
                depth += 1
            elif w.group(0) == "}":
                depth -= 1
            elif depth == 0:
                named = re.findall(r"^\s*(?:source|query)\s*:\s*(\w+)", clean[:start], re.M)
                out.append((clean[:start + 1 + w.start()].count("\n") + 1, named[-1] if named else "?"))
    return out


def record_sources(form: str) -> dict[str, str]:
    """The record file's source for each stored table, by table: named for the table, except where the
    table's name is a word Malloy keeps (`case` is `case_row`). Read from the file's own table lines."""
    text = record_schema.RECORD_FILES[form].read_text()
    named = {t: s for s, t in re.findall(r"^source: (\w+) is \w+\.table\('(?:rows/|\w+\.)(\w+?)(?:\.parquet)?'\)", text, re.M)}
    missing = [t for t in record_schema.SCHEMA if t not in named]
    if missing:
        raise ValueError(f"record.{form}.malloy has no source for the stored table(s) {', '.join(missing)}. "
                         f"Fix: add one source a table, as the file's other tables have.")
    return named


def build(form: str) -> str:
    """history.malloy over the record file of `form` (local or hosted): the
    static files' imports and the sources still written as SQL."""
    db, refs = record_refs(form)
    sql = sources(refs)
    head = ["// Written by eval-loop/scripts/history_model.py from record_schema.SCHEMA.",
            f"// Do not edit: write it again. It reads the {form} record (record.{form}.malloy)."]
    named = record_sources(form)
    stored = ",\n".join(f"  {record_schema.stored_source(t)} is {named[t]}" for t in record_schema.SCHEMA)
    resume = "\n".join(f"source: {record_schema.resume_source(t)} is {record_schema.stored_source(t)} -> {{ select: {', '.join(cols)} }}"
                       for t, cols in record_schema.RESUME_COLUMNS.items())
    body = MALLOY.format(db=db, stored=stored, resume=resume, **{k: "\n    " + v + "\n  " for k, v in sql.items()})
    return "\n".join(head) + "\n" + body


def form_of(set_dir: pathlib.Path | None) -> str | None:
    """The record form a set's [storage] kind reads (record_schema.RECORD_OF_KIND), or None when it names none."""
    if not set_dir:
        return None
    import config
    kind = (config.load(set_dir).data.get("storage") or {}).get("kind")
    return RECORD_OF_KIND.get(kind)


def place_record(home: pathlib.Path, form: str) -> str:
    """Lay the record file of `form` down as <home>/record.malloy. Returns what it says."""
    shutil.copyfile(record_schema.RECORD_FILES[form], home / "record.malloy")
    return (f"record.malloy: the {form} record, " + ("each table a Parquet file in rows/" if form == "local"
            else f"each table a keyed table in the hosted database {record_schema.hosted_database()}"))


def model_text(form: str = "local") -> str:
    """Every model file of the package, one after another: history.malloy,
    the record file and the template's static files. What a test reads when it
    looks for a source or a column by name."""
    return "\n".join([build(form), record_schema.RECORD_FILES[form].read_text(),
                      *((PACKAGE_TEMPLATE / n).read_text() for n in STATIC_MODELS)])


def place_models(home: pathlib.Path, form: str) -> str:
    """Beside history.malloy: record.malloy in `form`, the template's static model files, and index.malloy."""
    (home / record_schema.HISTORY_INDEX).write_text(index_text(form))
    for name in STATIC_MODELS:
        shutil.copyfile(PACKAGE_TEMPLATE / name, home / name)
    return place_record(home, form)


CTE = "h_{}"  # a part of the model, read once in a statement and named so the others can use it


def sources(refs: dict[str, str]) -> dict[str, str]:
    """The SQL of every source still written as SQL, by name: what `build`
    puts in each `.sql(...)`. Each is built from parts: the stored tables, and
    views over them (an answer as the history reads it). Every part a source
    needs is a named, materialized CTE at the top of its statement, read once,
    and the parts below it select from that name. `refs` names each stored
    table as the SQL reads it (record_refs)."""
    refs = kind_refs(refs)
    body: dict[str, str] = {t: table_sql(t, refs[t]) for t in (*SCHEMA, *record_schema.ROW_KINDS)}
    body["measurement_stored"], body["candidate_stored"] = body["measurement"], body["candidate"]
    for t in ("tool_call", "search_target", "search_hit"):
        body[f"{t}_stored"] = body[t]
    needs: dict[str, list[str]] = {}

    def part(name: str, template: str, reads: str, **words: str) -> None:
        """`template` with each part it reads (`reads`, space-separated)
        as a select from that part's name, and `words` filled in."""
        needs[name] = reads.split()
        body[name] = template.format(**{r: "select * from " + CTE.format(r) for r in needs[name]},
                                     scored=SCORED, **words)

    part("box_runs", BOX_RUNS, "measurement_stored")
    for t in ("tool_call", "search_target", "search_hit"):
        part(t, NOT_A_BOX_RUN.replace("{stored}", "{" + t + "_stored}"), f"{t}_stored box_runs")
    part("workflow_scorecards", WORKFLOW_SCORECARDS, "scorecard measurement_stored")
    part("answer_stored", answer_from_values(), "workflow_scorecards verdict measurement_stored measurement_item")
    part("answer", ANSWER_WITH_OVERRIDE, "answer_stored answer_override")
    part("answer_counted", ANSWER_COUNTED, "answer measurement_void")
    part("entity_needs", ENTITY_NEEDS, "answer_counted case subject_field")
    part("search_scorecards", SEARCH_SCORECARDS, "scorecard verdict workload_item subject",
         held_out=", ".join(f"'{x}'" for x in HELD_OUT_SPLITS))
    part("search_comparisons", SEARCH_COMPARISONS, "comparison decision candidate_stored search_scorecards")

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
        import record  # here: only this path writes a store
        record.local_load(rows, [])
    refuse_dangling(rows if form == "local" else None, a.target)
    published = a.published_version
    if a.package and a.publisher and not published:
        if not a.environment:
            raise SystemExit("--publisher needs --environment.")
        published = highest_published(a.publisher, a.environment, a.package_name or a.package.name)
        print(f"highest published {published or 'none'}")
    a.out.write_text(build(form))
    said = place_models(home, form)
    print(f"{a.out}: over the {form} record")
    print(f"{record_schema.HISTORY_INDEX}: publishes {len(PUBLISHED)} sources")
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
              f"eval.py serve truth --set <set> --watch-env {env}, adding --reinit on a release before 0.28.0 "
              f"(reference/optimizing-locally.md); a "
              f"server started without --watch-env keeps serving the version it published", file=sys.stderr)
    keep_hidden_queryable(home / "publisher.json")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
