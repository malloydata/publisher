#!/usr/bin/env python3
"""The eval ledger in code: the one writer and validator for run records.

`reference/ledger-schema.md` is the human-readable rendering of this module;
this module is the contract. Every script that writes `run.json` or
`events.jsonl` builds its lines through `event()` / `run_config()`, so a field
rename that reaches only one writer fails at write time instead of producing a
ledger the readers silently misread. Stdlib only, like everything else here.

Validate a run directory (or several) from a shell:

  python ledger.py validate <runDir> [<runDir> ...]

Exit 1 on any error. Old runs written before a field existed validate clean:
required fields are the run's identity, everything since is optional, and the
pins an A/B needs are WARNED about when absent rather than failed, because a
run that cannot take part in a comparison is still a run.

Events are FLAT: `kind` plus the fields, one JSON object per line. An earlier
draft of the schema nested fields under `payload` with a `caseId`; no writer
ever did that, and 23 run directories exist in the flat shape, so the flat
shape is the contract and the draft was the bug.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse
from typing import Any, Callable, Iterable

# --- field specs -------------------------------------------------------------
#
# required: the key must be PRESENT (None is a legal value where the schema
# says "null when unknown" -- absence and null are different claims).
# optional: may be present. Anything else is a write error.

_CASE = {"qid", "sample", "phase"}


def is_contaminated(event: dict) -> bool:
    """Whether an `attempt` or `score` event is contaminated.

    The contract is `bool or "unknown"` (an old run's "true"/"false" strings
    are refused: start a new run). "unknown" (no host log,
    so contamination could not be determined) is not clean: it is treated as
    contaminated, the same as a positive.
    """
    v = event.get("contaminated")
    if v not in (True, False, None, "unknown"):
        raise ValueError(f"Invalid contaminated on {event.get('kind')} {event.get('qid')!r}: expected a bool or "
                         f"\"unknown\", got {v!r}. Fix: start a new run; an older run's ledger is not converted.")
    return v in (True, "unknown")


EVENTS: dict[str, dict[str, set[str]]] = {
    "attempt": {
        "required": _CASE | {"submitted", "final_query", "answer_text",
                             "transcriptPath"},
        "optional": {"question_sha", "servedRevision", "n_get_context",
                     "n_execute", "n_execute_errors", "host_tool_uses",
                     "mcp_tool_uses", "final_query_source",
                     "final_givens", "final_model_path",
                     "reported_calls", "contaminated", "contamination_reasons",
                     "input_tokens", "output_tokens", "cache_read_tokens",
                     "cache_write_tokens", "skills_invoked",
                     "cost_usd", "num_turns", "wall_seconds", "run_error",
                     # How much of cost_usd is an estimate: a call that was
                     # cut off reports no cost (agent_harness.run_cli).
                     "cost_estimated_usd",
                     "recovered_from",
                     # The turn ended on a promise to answer (measure_rules.unfinished).
                     "unfinished",
                     # The earlier turns of a follow-up (1-based) that hit the
                     # turn cap. They are never judged, but the judged turn
                     # resumed a session one of them left unfinished.
                     "prior_truncated",
                     # False when the SOURCE of this attempt could not carry
                     # the agent's prose at all -- a transcript rebuilt from a
                     # host's request logs, where only the tool calls were
                     # logged. That is not the same fact as an empty
                     # `answer_text`, which says the agent produced no prose,
                     # and the two must not be confused: one is a limit of the
                     # measurement and the other is a result. Absent means the
                     # source could carry prose, which is every spawned run.
                     "answer_captured",
                     # The packages this attempt's answered queries ran
                     # against, as `environment/package@version` (no `@` when
                     # the call named no version). Written from the calls, so a
                     # logged session that used three packages says three, and
                     # a run's own --scope cannot stand in for it.
                     "queriedPackages", "at"},
    },
    "tool_call": {
        "required": _CASE | {"tool"},
        # `retrieval_mode` is get_context's own `retrieval` field: "semantic",
        # "indexing" or "error" when a provider is configured (an old server
        # may also send "lexical"), or absent. Absent means the call did not RANK -- an
        # enumeration or a targeted lookup -- or that the server has no
        # embedding provider at all, so it is not on its own evidence of
        # either. Which retriever answered decides whether two runs are
        # comparable at all, and it is only knowable from the response that
        # answered.
        # `query`, `modelPath`, `givens` and `filterParams` are one fact about
        # one call: the text that ran, the file it was written against, and
        # the runtime parameter values it ran under (`givens` is what the
        # harness captures from the answerer's call; `filterParams` is the
        # legacy `#(filter)` mechanism). Recorded apart they drift, and two of
        # the three drift SILENTLY -- a replay against the wrong file at least
        # errors, while a replay under another report's filter values returns
        # real rows for the wrong population. Keeping all three on the event
        # is what lets a re-execution be audited from the ledger at all.
        # `target_shapes` is one row per search target -- its type, and whether
        # it carried search text -- beside `targets`, which is the terms
        # searched for and drops a target that carried none. Without it the
        # bare-target rate is not recomputable from a run directory, only from
        # transcripts, and transcripts get pruned.
        # `search_targets` is the request's targets as sent -- type, text and
        # any example_values, one row each. `targets` and `target_shapes`
        # each keep half.
        "optional": {"targets", "target_shapes", "search_targets", "scopes",
                     "rankedSummary",
                     "error", "traceId",
                     "query", "modelPath", "givens", "filterParams",
                     "retrieval_mode",
                     # get_context's `retrieval_model` (the embedding model
                     # and its width) and `judge_model` (the retrieval
                     # judge's), sent only when the server has an embedding
                     # provider. run_baseline copies both onto the call, and
                     # models_of_run reads them back into run.json.
                     "retrieval_model", "judge_model",
                     # Who picked the fields of the answer, read from the answer
                     # itself (eval-loop measure_rules.picked: model, none or
                     # degraded), and its `ranking` as returned.
                     "picked", "ranking",
                     # The server's own trace of a ranked answer, when it sent one
                     # (eval-loop measure_rules.trace_of): each target's candidates
                     # with their scores, and what was served or cut.
                     "trace", "model_use",
                     # get_context's own `warnings`, as returned. A replay reads
                     # them to check that a target with no result was told so.
                     "warnings",
                     # get_context's `returned` and `total_available`, when the
                     # host reports both. A replay reads them to check that a
                     # cut response said so.
                     "paging",
                     # Where an execute_query ran, from its own arguments.
                     "environment", "package", "version",
                     "at"},
    },
    "score": {
        "required": _CASE | {"verdict", "reason"},
        # `judge_verdict` keeps what the judge said when a mechanical veto
        # (`must_not_use_hits`) overrode it, so a veto is auditable and the
        # judge's own agreement rate stays measurable.
        "optional": {"judge_version", "rubric_sha", "golden_revision",
                     "artifactPath", "confidence", "column_pairing",
                     "contaminated", "judge_doubt", "judge_doubt_note",
                     "must_not_use_hits", "judge_verdict",
                     # What this case's judge call cost. Collected per case and
                     # discarded on the write path until now, so the run could
                     # report what judging cost in total and never which case
                     # was expensive -- and a case that spent its whole turn
                     # budget without producing a verdict is the one worth
                     # finding.
                     # How much of it is an estimate (a judge call cut off).
                     "judge_cost_estimated_usd",
                     "judge_cost_usd", "at",
                     # Which earlier messages of the conversation the question
                     # needs (1-based), when the case carried any.
                     "depends_on",
                     # Terms the answer depended on that the model does not
                     # define, or defines in competing versions (eval-judge
                     # rule 15). Names only, never a golden's value.
                     "model_gap",
                     # Who scored it (`llm` or `code`), every judge vote in
                     # order, whether they agreed, and why the judge was asked
                     # again (`contradicted`, `low_confidence` or `verdict_changed`).
                     "scorer", "judge_votes", "judge_agree", "rejudge_reason",
                     # The golden's own status as the set states it, apart from
                     # the judge's word about the golden (`judge_doubt`); and a
                     # `judge_doubt` word outside the judge's four, dropped
                     # from `judge_doubt` and kept here so it is reported.
                     "golden_status", "judge_doubt_unknown",
                     # The judge's words for how a wrong answer was wrong
                     # (score_rules.WRONG_TAGS), and whether an unclear
                     # question was handled as the set's policy asks
                     # (score_rules.POLICY_REPLIES). Score reads both for the
                     # try's outcome (score_rules.try_outcome).
                     "wrong_tag", "policy"},
    },
    "retrieval_score": {
        "required": {"intentId", "term"},
        "optional": {"entityType", "in_scope", "coverage", "returned",
                     "resultCount", "judgments", "error", "judge_version",
                     "rubric_sha", "traceId", "at", "servedVersion"},
    },
    # A get_context contract test: one request, one or more assertions over the
    # response, no LLM anywhere. `bugRef` ties it to the register entry it came
    # from, which is what lets a run say "these bugs still reproduce".
    "probe": {
        "required": {"probeId", "bugRef", "passed", "assertions"},
        "optional": {"request", "status", "failures", "responseSummary",
                     "error", "wall_seconds", "at", "inconclusive"},
    },
    "issue": {
        "required": {"issue_id", "qids", "primary_code", "component",
                     "owner", "diagnosis"},
        "optional": {"contributing_codes", "severity", "confidence",
                     "sufficiency", "traceIds", "evidence", "diagnosedBy",
                     "clusteredBy", "subject", "standing", "at",
                     # `passing`: every question it names was answered right. `sameAs`: the issue that
                     # covers it. What eval-improve leaves out for them: diagnose_rules.to_improve.
                     "passing", "sameAs"},
    },
    "issue_status": {
        "required": {"issue_id", "status"},
        "optional": {"at"},
    },
    # One per diagnosis pass of a run, in its findings.jsonl: the model that
    # diagnosed it, the skills it held, and what the pass cost.
    "diagnoser": {
        "required": {"model"},
        "optional": {"manifest", "cost_usd", "at"},
    },
    "candidate": {
        "required": {"issue_ids", "files", "diffSummary", "probes", "edit"},
        "optional": {"qids", "editTier", "disagreement", "compiled",
                     "patchPath", "meaningChanged", "goldenSuspect",
                     "improvedBy", "at",
                     # The kind of edit its author stated (describe, define, curate) and the
                     # source it named for a definition.
                     "editKind", "attestedBy"},
    },
    "acceptance_check": {
        "required": {"decision", "baselineRunId", "finalRunIds",
                     "regressions", "reason"},
        "optional": {"issue_ids", "class", "holdoutDelta", "at"},
    },
    "checkpoint": {
        "required": {"action", "modelGitSha"},
        "optional": {"label", "issueIds", "at"},
    },
}

ISSUE_STATUSES = {"open", "batched", "fixed", "rejected", "deferred"}
VERDICTS = {"match", "no_match", "needs_human", None}

# run.json. Required is the run's identity -- the oldest runs on disk carry
# these. Recommended are the pins two runs must share (or differ in exactly
# one of) to be comparable; their absence is a warning, not an error.
RUN_REQUIRED = {"runId", "target", "answererModel", "phase", "started"}
# `answererManifest` is recommended because a run that cannot say which skills
# the answerer held cannot be compared with one that held different skills --
# and, before 2026-09-01, every run held none while `skillsVersion` (the eval
# harness's own sha) made it look otherwise.
RUN_RECOMMENDED = {"judgeModel", "judgeVersion", "datasetVersion", "modelSha",
                   "skillsVersion", "answererManifest"}
RUN_OPTIONAL = {"label", "effort", "environment", "package", "modelPath",
                "modelGitSha", "modelDir", "mcpUrl", "publisher", "publisherVersion", "predictionsReExecuted",
                # Which server publisherVersion is (`local`, or `host` behind
                # a proxy), and the local Publisher's own release.
                "publisherVersionOf", "localPublisherVersion",
                # The eval.toml the servers and names were read from, and what
                # it said, so a run shows where its settings came from.
                "evalConfig",
                # Who signs off a change to a golden's fixed part: eval.toml
                # [signoff] as eval-loop's golden_rules.signoff reads it.
                "signoff",
                "serverVersion",
                # The state of the search index the run answered on, as the
                # server gave it when the run began (eval-loop's
                # pin_rules.index_state): its counts and one line.
                "searchIndex",
                # The cases judging failed on (a judge error or an unreadable
                # reply): no verdict, counted with the voided cases.
                "judgeErrors",
                "rubricSha",
                # The prompt the judge was SHOWN, hashed. `rubricSha` covers
                # the judge's skill file and not the harness's own prompt
                # template, so two runs whose prompts differed compared as the
                # same judge -- the blind spot that let a golden-rendering
                # defect run for three arms with every test passing.
                "judgePromptSha", "setName", "targetVersion", "scope", "mode",
                # A query replay's server: `simulated` when it simulates
                # materialization, so a table's time is never read off live.
                "materializationMode",
                "traceMode",
                # The answerer's cap and timeout, as the run actually ran them.
                # `eval-loop` step 6 lists "call budget" among the pins to
                # freeze for a whole arm, and nothing wrote one, so no two runs
                # could be compared on the setting that decides whether a case
                # got to finish at all. `callBudget` stays for runs written
                # before this, and is not the same field: it was never
                # populated by this harness.
                "maxTurns", "answererTimeout",
                # The questions left out because their golden cannot be scored.
                "skippedUnscorable",
                # How many attempts never reached a verdict for a reason that
                # is the HARNESS's, not the model's. Both leave the denominator
                # and both suppress the pass rate (`incomplete` below).
                "truncated", "contaminated",
                # Answers whose environment failed under them (an error, or
                # the server not there): void like the two above, never
                # called contaminated (eval-loop's boxes/measure_rules.py).
                "failed",
                # An answer run's cost cap and how many answered at once.
                "maxCostUsd", "parallel",
                # The cases answered a second time because the first attempt
                # was truncated, contaminated or failed (`run --recover`). A run that
                # still lists a case above after that is `complete` with the
                # case left out of its rate, when at most half are voided.
                "recovered",
                # Why an `aborted` run stopped: `four_strikes` (four
                # consecutive attempts errored or found the server dead) or
                # `max_cost` (answerers reached --max-cost-usd).
                "abortReason",
                # Where this run's attempts CAME FROM. `spawned` is an
                # answerer this harness ran; `logs` is a transcript rebuilt
                # from a host's request logs for a session that ran elsewhere.
                # `sourceTier` says how much that source could carry: `T1`
                # tool calls only, `T2` plus the agent's prose, `T3` plus the
                # host-side tool log that makes contamination decidable. A run
                # that cannot say which it was cannot be compared with one that
                # can, and a T1 run has no pass rate to quote at all.
                "source", "sourceTier", "queriedPackages",
                # The cases this run was limited to, when it was: the slice's
                # name, its tags, and the qids it resolved to on the day, so a
                # later edit to slices.json cannot change what this run meant.
                "slice",
                # Which package version answered, the same shape for a local
                # Publisher and a host: {id, contentHash, latest, served,
                # baseVersion}. `id` null is an unpublished working copy.
                # `packageVersionMovedTo` names the version that took over as
                # latest mid-run, which leaves the run `incomplete`.
                "packageVersion", "packageVersionMovedTo",
                "callBudget", "status", "answererSkills",
                # The models the CLI said the answerers ran on, beside
                # `answererModel`, which is the one asked for.
                "answererModelsReported",
                "answererCostUsd", "judgeCostUsd", "goldenCheck",
                # The run whose attempts this run's answerer cost was COPIED
                # from, when it did not spawn an answerer at all (a re-judge, a
                # rebuild, a `--from`). Null when this run paid. Summing
                # `answererCostUsd` across run files double-counts without it:
                # one re-judge reported $17.56 of answering that never happened.
                "answererCostCopiedFrom",
                # Set when a rebuild reused saved verdicts, so `judgeCostUsd`
                # is the ORIGINAL judging spend rather than this run's zero.
                "judgeCostCopiedFrom",
                "skillsRoot", "harnessVersion",
                "judgeSkills",
                "doubtedGoldens",
                "packageSha", "servedRevision", "datasetSha", "heldOut",
                # Which start of the server answered (GET /api/v0/status).
                "bootId",
                # A latency replay's workload file, hashed: what it timed.
                "workloadSha",
                # A replay that was stopped and gone on with: each time it was
                # taken up again, and how many queries were timed by then.
                "continued",
                # The stored tables built again while it ran, a second time: some of its timings are of the older ones.
                "rebuilt",
                # The model files whose descriptions, and nothing else, differed
                # from the published version when a replay timed a draft, or
                # the skill sets when nothing else was seen to, with "hidden
                # model files, not compared".
                "onlyDescribed",
                # The questions with no usable route on the served model
                # version, from the answer run's routes lint. `staleEntityNames`
                # is what a run before the routes wrote in its place; no run
                # writes it now.
                "questionsWithoutRoutes", "staleEntityNames",
                "retrievalMode", "retrievalCalls", "retrievalGate", "retrievalSplit",
                # The models get_context reported making its answers.
                "retrievalModel", "retrievalJudgeModel", "serverRelease",
                # How many answers fell back to search's order, and which
                # model version's routes a replay read, or why it read none.
                "rankingFallback", "routesModel", "routeScoring",
                "reExecution",
                "modelRepo",
                # How the package's own skills reached the answerer, and a hash
                # of the tree they came from. Two runs can differ ONLY in
                # guidance, and without these the ledger cannot tell them apart.
                "packageSkillsMode", "packageSkillsSha",
                # A set published as a versioned bundle: the version it was
                # published under and the sha256 of that bundle's manifest
                # file, so a run names the exact copy it read. Written by
                # retrieval_replay.py when given. `mcpHeaderNames` are the
                # names (never the values) of extra headers the requests
                # carried, since a header can change what the server returns.
                "setVersion", "setManifestSha256", "mcpHeaderNames",
                # A replay sent to a REST get_context instead of an MCP server,
                # and one whose cases each carried their own scope.
                "getContextUrl", "caseScopes",
                # A query replay (eval-loop's query_replay.py): the run its
                # queries came from, how it timed them, what the package
                # persisted and had built when it ran, the sources the edit
                # touched (a cut-off result is judged by them), the replay
                # it was compared with and the callers rewritten on purpose.
                "fromRun", "repeats", "cold", "asOf", "budgetMs", "latencyBand",
                "minDeltaMs", "materialization", "touched", "baselineRun", "rewritten"} | RUN_RECOMMENDED


# The hashes a set read back from storage names its stored rows by. They say where a row is, not what it holds.
STAMP_FIELDS = ("caseSha", "goldenSha")
# What a case field left out means, so writing it out changes nothing. A golden with no status is `provisional`.
DEFAULTS = {"state": "selected", "caseRevision": 1, "goldenRevision": 1}


def filled(fields: dict[str, Any]) -> dict[str, Any]:
    """`fields` without the empty ones, which storage does not keep apart from a field left out. 0 and false are values."""
    return {k: v for k, v in fields.items() if v not in (None, "", [], {})}


# Starts every hash of a set, so one made another way (a bare hash: of the files' bytes) is told from the hash
# of a set that changed. Change it when dataset_sha reads a set differently.
SET_HASHING = "v2-"
HASHING_CHANGED = "the way sets are hashed changed"


def same_hashing(a: str | None, b: str | None) -> bool:
    """Whether two set hashes were made the same way, so that a difference between them means the set changed.
    A missing hash says nothing against it."""
    return not a or not b or a.startswith(SET_HASHING) == b.startswith(SET_HASHING)


def dataset_sha(set_dir: pathlib.Path) -> str | None:
    """Content hash of the set: `cases.jsonl` plus `set.json`, with the sealed
    held-out goldens read back in.

    Of the content, not the file: the order of the lines and fields, and the
    stamps a set read back from storage carries (STAMP_FIELDS), a default
    written out (DEFAULTS), and an empty field of a case, its golden or its
    verification, are left out. A golden's `value` is dropped only when null:
    an empty list is the answer "no rows". A set written again by another script or on
    another machine is the same set, and a run resumed there must not record a
    second version of it.

    Rows a golden keeps in a file (`path`) are part of it, so a changed file is
    a changed set. One that cannot be read is said so here and refused where
    the set is pinned (boxes/pin.workload).

    Separate from the model's sha ON PURPOSE. A golden repair is not a model
    change, and one pin covering both would make every answer-key fix read as an
    edit to the model -- which is exactly the distinction an A/B rests on.

    Automatic, so nobody has to remember it. `datasetVersion` stays beside it as
    the human-readable sequence, and `goldenRevision` stays per case, because a
    score event has to be able to say WHICH key it compared against in a form a
    person can talk about.
    """
    import golden_rows  # it imports this module
    f = set_dir / "set.json"
    meta = json.loads(f.read_text()) if f.exists() else None
    cases = []
    for c in read_cases(set_dir):
        case = filled({k: v for k, v in c.items() if k not in STAMP_FIELDS and v != DEFAULTS.get(k)})
        if isinstance(case.get("golden"), dict):
            g = dict(case["golden"])
            if isinstance(g.get("verification"), dict):
                g["verification"] = filled(g["verification"])
            if g.get("status") == "provisional":
                del g["status"]
            try:
                rows = golden_rows.rows_sha(g, set_dir, str(c.get("qid")))
            except golden_rows.GoldenRowsError:
                rows = "unreadable"
            if rows:
                g["rowsSha"] = rows
            case["golden"] = {**filled(g), **({"value": g["value"]} if g.get("value") is not None else {})}
        cases.append(case)
    cases.sort(key=lambda c: str(c.get("qid")))
    text = json.dumps([meta, cases], sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return SET_HASHING + hashlib.sha256(text.encode()).hexdigest()


def now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _check(kind: str, fields: dict[str, Any]) -> list[str]:
    spec = EVENTS.get(kind)
    if spec is None:
        return [f"unknown event kind {kind!r}"]
    problems = [f"{kind}: missing required field {f!r}"
                for f in sorted(spec["required"] - fields.keys())]
    problems += [f"{kind}: unknown field {f!r}"
                 for f in sorted(fields.keys() - spec["required"]
                                 - spec["optional"] - {"kind"})]
    if kind == "issue_status" and fields.get("status") not in ISSUE_STATUSES:
        problems.append(f"issue_status: bad status {fields.get('status')!r}")
    if kind == "score" and fields.get("verdict") not in VERDICTS:
        problems.append(f"score: bad verdict {fields.get('verdict')!r}")
    # `contaminated` is `bool or "unknown"`: a string "false" read as a bool
    # is True, which voids a clean answer.
    if "contaminated" in fields:
        v = fields["contaminated"]
        if not isinstance(v, bool) and v != "unknown":
            problems.append(f'{kind}: contaminated={v!r}; expected bool or "unknown"')
    return problems


def event(kind: str, **fields: Any) -> dict[str, Any]:
    """Build one ledger event, or raise on a field the schema does not know."""
    problems = _check(kind, fields)
    if problems:
        raise ValueError("; ".join(problems))
    return {"kind": kind, **fields}


def run_config(**fields: Any) -> dict[str, Any]:
    """Build run.json content; raises on missing identity or unknown fields."""
    missing = sorted(RUN_REQUIRED - fields.keys())
    unknown = sorted(fields.keys() - RUN_REQUIRED - RUN_OPTIONAL)
    if missing or unknown:
        raise ValueError(
            "; ".join([f"run.json missing {f!r}" for f in missing]
                      + [f"run.json unknown field {f!r}" for f in unknown]))
    return dict(fields)


# --- io -----------------------------------------------------------------------

def read_jsonl(p: pathlib.Path) -> list[dict[str, Any]]:
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]


# --- the sealed held-out goldens -------------------------------------------------
#
# A set's working copy (`cases.jsonl`, `gold/`) holds every question, and the
# keys of its dev questions only. The goldens of the holdout and test questions
# are kept in `<set>/held-out/`: its `cases.jsonl` holds each question's key
# fields and nothing else, and its `gold/` the derivation records. The
# conductor may read the working copy and never the sealed folder
# (eval-loop's concepts.md, "Who reads which golden"). Every script that scores or
# checks a golden reads the set through `read_cases` and `gold_record`, which put
# the sealed goldens back.
#
# A working line that carries a golden wins over the seal: a writer that read the
# set through `read_cases` and wrote it back whole puts held-out goldens in the
# working file again, and `seal_set` moves them out the next time it runs.

SEALED = "held-out"
HELD_OUT_SPLITS = ("holdout", "test")
# A case's key fields, in the order set_store.to_case writes them (last).
KEY_FIELDS = ("golden", "goldenRevision", "goldenSha")


def is_held_out(case: dict[str, Any]) -> bool:
    return str(case.get("split") or "") in HELD_OUT_SPLITS


def sealed_keys(set_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    f = set_dir / SEALED / "cases.jsonl"
    return {c["qid"]: c for c in read_jsonl(f) if c.get("qid")} if f.is_file() else {}


def unseal(case: dict[str, Any], sealed: dict[str, dict[str, Any]]) -> dict[str, Any]:
    if not case.get("keySealed"):
        return case
    out = {k: v for k, v in case.items() if k != "keySealed"}
    if not any(k in case for k in KEY_FIELDS):
        key = sealed.get(case.get("qid")) or {}
        out.update({k: key[k] for k in KEY_FIELDS if k in key})
    return out


def read_cases(set_dir: pathlib.Path) -> list[dict[str, Any]]:
    """The set's cases with every golden in place, the sealed ones included. For
    scripts only: what a script prints about a held-out case is a status."""
    f = set_dir / "cases.jsonl"
    if not f.is_file():
        return []
    sealed = sealed_keys(set_dir)
    return [unseal(c, sealed) for c in read_jsonl(f)]


# A name that becomes one file or directory name: a qid (gold/<qid>.json,
# artifacts/<qid>/) or a run id (runs/<run>). No path separator, no control
# character, and no leading dot, which also refuses `..` and the dot names a
# pull or push copies under. Every script that turns such a name into a path
# checks it here, so `../../x` from a set or a store never writes outside.
SAFE_NAME = re.compile(r"(?!\.)[^/\\\x00-\x1f]{1,200}")


def safe_name(value: Any, what: str) -> str:
    """`value` when it is safe as one path segment; otherwise ValueError."""
    if isinstance(value, str) and SAFE_NAME.fullmatch(value):
        return value
    raise ValueError(f"Invalid {what} {value!r}: expected one file name (no '/', '\\', "
                     f"leading '.', or control character, at most 200 characters). "
                     f"Fix: rename it, e.g. 'orders-by-month'")


def public_url(url: str | None) -> str | None:
    """A URL as a run file may record it: no user, password, query string or
    fragment, where a token rides. run.json is shared through the run store."""
    if not url:
        return url
    p = urllib.parse.urlsplit(url)
    if not p.scheme or not p.netloc:
        return url.split("?", 1)[0].split("#", 1)[0]
    host = p.hostname or ""
    host = f"[{host}]" if ":" in host else host
    return urllib.parse.urlunsplit((p.scheme, host + (f":{p.port}" if p.port else ""), p.path, "", ""))


def gold_record(set_dir: pathlib.Path, qid: str) -> pathlib.Path:
    """Where a question's derivation record is: `gold/<qid>.json`, else the
    sealed `held-out/gold/<qid>.json`. The path may not exist: a first record
    of a question whose golden is sealed goes to the sealed folder."""
    work = set_dir / "gold" / f"{qid}.json"
    sealed = set_dir / SEALED / "gold" / f"{qid}.json"
    return sealed if not work.is_file() and (sealed.is_file() or qid in sealed_keys(set_dir)) else work


def write_gold_record(set_dir: pathlib.Path, qid: str, **fields: Any) -> None:
    """Set `fields` in a question's derivation record, and keep the rest of it."""
    f = gold_record(set_dir, qid)
    f.parent.mkdir(parents=True, exist_ok=True)
    write_whole(f, json.dumps({**(read_gold_record(set_dir, qid) or {}), **fields}, indent=1, ensure_ascii=False,
                              default=str) + "\n")


def read_gold_record(set_dir: pathlib.Path, qid: str) -> dict[str, Any] | None:
    """A question's derivation record, or None when it has none. A damaged one is refused: it may hold what a paid
    call said. A held-out question's file is not named, since its name is the question's id."""
    f = gold_record(set_dir, qid)
    if not f.is_file():
        return None
    try:
        rec = json.loads(f.read_text())
    except ValueError:
        rec = None
    if isinstance(rec, dict):
        return rec
    held = f.parent.parent.name == SEALED
    raise SystemExit(f"Refused: {f'a held-out record in {f.parent}' if held else f} is damaged: it is not whole JSON.\n"
                     f"Fix: restore it from git or a backup. With no copy of it, delete it: what an agent said of that "
                     f"golden is lost with it, and confirming the golden again is a new paid call")


def write_whole(path: pathlib.Path, text: str) -> None:
    """Replace a file whole, by a rename: a kill while it writes leaves the file as it was."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        tmp.write_text(text)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def line_sha(line: str) -> str:
    return hashlib.sha256(line.encode()).hexdigest()


def unsealed_line(line: str, c: dict[str, Any], sealed: dict[str, dict[str, Any]]) -> str:
    """A sealed working line as it read before it was sealed. The sealed
    record keeps that line (`line`) and the sha of the line sealing wrote
    (`sealedSha`): while the working line is still that one, the original
    comes back byte for byte. A line edited since, or sealed before the
    record kept it, is rebuilt from its fields."""
    key = sealed.get(c.get("qid")) or {}
    if isinstance(key.get("line"), str) and key.get("sealedSha") == line_sha(line):
        return key["line"]
    return json.dumps(unseal(c, sealed), ensure_ascii=False) + "\n"


# The line that keeps git from printing the sealed folder's text, in the set's own .gitattributes.
GIT_HIDES_SEALED = f"{SEALED}/** -diff"


def hide_sealed_from_git(set_dir: pathlib.Path) -> bool:
    """Tell git never to print the text of a file in the set's sealed folder: the line GIT_HIDES_SEALED in
    `<set>/.gitattributes`, added when it is not there. True when it wrote the line.

    The sealed folder is tracked in the model's repository with the rest of the set, and scripts write to
    it (a search check writes the routes of held-out questions there). Without this, any command that
    prints a change (`git diff`, `git show`, `git log -p`, `git status -v`, `git add -p`, `git stash show
    -p`) prints the held-out goldens' lines to whoever runs it. With `-diff`, git says only that the file
    differs. It is the set's own file, so it is in force as soon as it is written, before any commit, and
    it travels with the set. It does not stop a command that names the file (`git show HEAD:<path>`) or
    asks for text outright (`--text`): the golden audit counts those. Merges are untouched."""
    if not (set_dir / SEALED).is_dir():
        return False
    f = set_dir / ".gitattributes"
    have = f.read_text() if f.is_file() else ""
    if GIT_HIDES_SEALED in have.splitlines():
        return False
    f.write_text(have + ("" if not have or have.endswith("\n") else "\n") + GIT_HIDES_SEALED + "\n")
    return True


def sealed_line(c: dict[str, Any], original: str | None) -> tuple[str, dict[str, Any]]:
    """A held-out question's line in the working file, and its golden's in the sealed one. `original`: the line as it
    read with the golden in it, kept with the golden; None when it is not known."""
    new = json.dumps({**{k: v for k, v in c.items() if k not in KEY_FIELDS and k != "keySealed"}, "keySealed": True},
                     ensure_ascii=False) + "\n"
    return new, {"qid": c["qid"], **{k: c[k] for k in KEY_FIELDS if k in c},
                 **({"line": original, "sealedSha": line_sha(new)} if original else {})}


def write_sealed(set_dir: pathlib.Path, sealed: dict[str, dict[str, Any]]) -> None:
    (set_dir / SEALED).mkdir(exist_ok=True)
    write_whole(set_dir / SEALED / "cases.jsonl",
                "".join(json.dumps(k, ensure_ascii=False) + "\n" for k in sealed.values()))


def rewrite_goldens(set_dir: pathlib.Path, changed: dict[str, dict[str, Any]]) -> None:
    """Write the cases `changed` ({qid: the whole case}) into the set, each other line as it is now. A held-out
    question's golden goes straight to the sealed folder: it is never in the working file, not for a moment."""
    f, sealed = set_dir / "cases.jsonl", sealed_keys(set_dir)
    lines, held = [], False
    for line in f.read_text().splitlines(keepends=True):
        c = json.loads(line) if line.strip() else None
        if isinstance(c, dict) and c.get("qid") in changed:
            full = changed[c["qid"]]
            line = json.dumps(full, ensure_ascii=False) + "\n"
            if is_held_out(full):
                line, sealed[c["qid"]] = sealed_line(full, line)
                held = True
        lines.append(line)
    if held:
        write_sealed(set_dir, sealed)   # first: until the working line says it is sealed, the golden there counts
    write_whole(f, "".join(lines))
    seal_set(set_dir)


def seal_set(set_dir: pathlib.Path) -> int:
    """Move the goldens of the holdout and test questions out of the working
    copy into `<set>/held-out/`. Idempotent; a line it does not change keeps
    its bytes. Returns how many goldens and records it moved; prints nothing.

    A question whose split moved from held out to dev gets its golden back: the
    sealed golden returns to its working line, and its derivation record and
    rows file return to `gold/` and their path. A sealed golden a working line
    still points to is never dropped."""
    work = set_dir / "cases.jsonl"
    if not work.is_file():
        return 0
    old = sealed_keys(set_dir)
    sealed: dict[str, dict[str, Any]] = {}
    lines, moved, held, released = [], 0, set(), set()
    for line in work.read_text().splitlines(keepends=True):
        c = json.loads(line) if line.strip() else None
        if isinstance(c, dict) and c.get("qid") and c.get("keySealed") and not is_held_out(c):
            qid = c["qid"]
            if qid in old and not any(k in c for k in KEY_FIELDS):
                lines.append(unsealed_line(line, c, old))
                released.add(qid)
                moved += 1
                rel = (old[qid].get("golden") or {}).get("path") \
                    if isinstance(old[qid].get("golden"), dict) else None
                src = (set_dir / SEALED / rel).resolve() if isinstance(rel, str) and rel else None
                if src and src.is_file() and src.is_relative_to((set_dir / SEALED).resolve()):
                    dst = set_dir / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    src.replace(dst)
            else:
                # Nothing to put back: keep the line, and any sealed golden it
                # names, as they are.
                lines.append(line)
                if qid in old:
                    sealed[qid] = old[qid]
            continue
        if not isinstance(c, dict) or not c.get("qid") or not is_held_out(c):
            lines.append(line)
            continue
        qid = c["qid"]
        held.add(qid)
        if any(k in c for k in KEY_FIELDS):
            key = {k: c[k] for k in KEY_FIELDS if k in c}
            moved += 1
            # A long rows key keeps its rows in a file the golden names by a
            # path under the set (golden_rows.py): that file is sealed too,
            # at the same path under the sealed folder.
            rel = (c.get("golden") or {}).get("path") if isinstance(c.get("golden"), dict) else None
            src = (set_dir / rel).resolve() if isinstance(rel, str) and rel else None
            if src and src.is_file() and src.is_relative_to(set_dir.resolve()):
                dst = set_dir / SEALED / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                src.replace(dst)
            original = line if line.endswith("\n") else line + "\n"
        elif c.get("keySealed") and qid in old:
            key = {k: old[qid][k] for k in KEY_FIELDS if k in old[qid]}
            # Still the line sealing wrote: keep it, and the original it came from.
            original = old[qid].get("line") if old[qid].get("sealedSha") == line_sha(line) else None
            if original is not None:
                sealed[qid] = old[qid]
                lines.append(line)
                continue
        else:
            lines.append(line)  # a held-out question with no golden: nothing to seal
            continue
        new, sealed[qid] = sealed_line({**c, **key}, original)
        lines.append(new)
    gold, sgold = set_dir / "gold", set_dir / SEALED / "gold"
    for qid in sorted(held):
        g = gold / f"{qid}.json"
        if g.is_file():
            sgold.mkdir(parents=True, exist_ok=True)
            g.replace(sgold / g.name)
            moved += 1
    if sgold.is_dir():
        for g in sgold.glob("*.json"):
            if g.stem in released and not (gold / g.name).exists():
                gold.mkdir(parents=True, exist_ok=True)
                g.replace(gold / g.name)
                moved += 1
            elif g.stem not in held and g.stem not in sealed:
                g.unlink()
    if sealed or old:
        write_sealed(set_dir, sealed)
    # Whatever is sealed, git prints none of it (hide_sealed_from_git): asked on every call, so a set sealed
    # before this line existed gets it the next time anything seals it (R begin does).
    hide_sealed_from_git(set_dir)
    if moved:
        write_whole(work, "".join(lines))
    return moved


def write_events(path: pathlib.Path, events: Iterable[dict[str, Any]]) -> None:
    """Replace the ledger whole: written to a temporary file beside it, then
    renamed over it, so a crash mid-write leaves the old ledger intact."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w") as fh:
            for e in events:
                fh.write(json.dumps(e) + "\n")
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def append_events(path: pathlib.Path, events: Iterable[dict[str, Any]]) -> None:
    with path.open("a") as fh:
        for e in events:
            fh.write(json.dumps(e) + "\n")


def replace_events(path: pathlib.Path,
                   keep: Callable[[dict[str, Any]], bool],
                   new: Iterable[dict[str, Any]]) -> None:
    """Keyed replace for re-runnable stages (diagnose, improve): keep every
    line `keep` approves, then append `new`. The append-only rule is about
    stages not rewriting EACH OTHER's fields; a stage replacing its own prior
    output after a crash is the sanctioned exception, and it goes through here
    so the pattern exists once."""
    fresh = [e for e in read_jsonl(path) if keep(e)] if path.exists() else []
    write_events(path, list(fresh) + list(new))


# --- findings -------------------------------------------------------------------
#
# What Diagnose wrote about a run lives in the run's own findings.jsonl: its
# `issue` and `issue_status` events and one `diagnoser` event per pass.
# events.jsonl holds only what Measure and Score wrote, and run.json nothing
# Diagnose wrote. Every writer and reader of findings goes through these.

FINDINGS = "findings.jsonl"
FINDING_KINDS = ("issue", "issue_status", "diagnoser")


def findings_path(run_dir: pathlib.Path) -> pathlib.Path:
    return pathlib.Path(run_dir) / FINDINGS


def _findings_only(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    wrong = sorted({str(e.get("kind")) for e in events} - set(FINDING_KINDS))
    if wrong:
        raise ValueError(f"findings.jsonl holds only {', '.join(FINDING_KINDS)} events, "
                         f"not {', '.join(wrong)}")
    return events


def read_findings(run_dir: pathlib.Path) -> list[dict[str, Any]]:
    """A run's findings, in the order written; empty when it has none."""
    p = findings_path(run_dir)
    return read_jsonl(p) if p.is_file() else []


def append_findings(run_dir: pathlib.Path, events: Iterable[dict[str, Any]]) -> None:
    append_events(findings_path(run_dir), _findings_only(list(events)))


def replace_findings(run_dir: pathlib.Path, keep: Callable[[dict[str, Any]], bool],
                     new: Iterable[dict[str, Any]]) -> None:
    """A diagnosis pass replacing its own earlier findings (replace_events)."""
    replace_events(findings_path(run_dir), keep, _findings_only(list(new)))


def diagnoser(run_dir: pathlib.Path) -> dict[str, Any]:
    """The run's latest `diagnoser` event, or {} when nobody diagnosed it."""
    got = [e for e in read_findings(run_dir) if e.get("kind") == "diagnoser"]
    return got[-1] if got else {}


def update_run(run_dir: pathlib.Path, **pins: Any) -> dict[str, Any]:
    """Merge pins into run.json -- the one mutable file. Measure and Score
    write it; Diagnose never does (its model and cost go in findings.jsonl)."""
    unknown = sorted(pins.keys() - RUN_REQUIRED - RUN_OPTIONAL)
    if unknown:
        raise ValueError(f"run.json unknown fields {unknown}")
    p = run_dir / "run.json"
    cfg = json.loads(p.read_text()) if p.exists() else {}
    cfg.update(pins)
    p.write_text(json.dumps(cfg, indent=2))
    return cfg


def skills_git_sha(root: pathlib.Path | None = None) -> str | None:
    """HEAD of the repo holding the skills the agents loaded, dirty-marked --
    the `skillsVersion` pin. Defaults to this checkout; pass the external
    --skills-root when the doctrine came from elsewhere (a Publisher checkout).
    The skills ARE the doctrine the agents load, so a run that cannot name
    their version cannot take part in a comparison.

    `-dirty` is decided over the SKILLS PATH, not the whole repository. It used
    to be the whole tree, so every run ever taken read `-dirty` -- including
    runs taken before anything was edited -- because a checkout picks up stray
    untracked files as a matter of course. A marker that cannot distinguish
    "someone left a scratch file in the repo root" from "the judge prompt was
    rewritten between these two arms" is not a pin, and the runs that carry it
    cannot be told apart on the one thing it exists to record."""
    # Resolved, always: the path is used BOTH as git's working directory and as
    # its pathspec, and a relative one means different things in those two
    # positions. Passed `skills`, git ran in `skills/` and then looked for
    # `skills/skills`, which matches nothing -- so every tree read clean and
    # the marker silently stopped working in the other direction.
    d = (pathlib.Path(root) if root
         else pathlib.Path(__file__).resolve().parent).resolve()
    try:
        head = subprocess.run(["git", "-C", str(d), "rev-parse", "HEAD"],
                              capture_output=True, text=True, timeout=10)
        if head.returncode != 0:
            return None
        dirty = subprocess.run(["git", "-C", str(d), "status", "--porcelain",
                                "--", str(d)],
                               capture_output=True, text=True, timeout=10)
        return head.stdout.strip() + ("-dirty" if dirty.stdout.strip() else "")
    except Exception:  # noqa: BLE001
        return None


# --- validation ---------------------------------------------------------------

def validate_run(run_dir: pathlib.Path) -> tuple[list[str], list[str]]:
    """(errors, warnings) for one run directory."""
    errors: list[str] = []
    warnings: list[str] = []

    rj = run_dir / "run.json"
    if not rj.exists():
        errors.append("run.json missing")
    else:
        try:
            cfg = json.loads(rj.read_text())
        except json.JSONDecodeError as e:
            errors.append(f"run.json unparseable: {e}")
            cfg = {}
        for f in sorted(RUN_REQUIRED - cfg.keys()):
            errors.append(f"run.json: missing {f!r}")
        # A probe run or a retrieval replay has no judge, no answerer and no
        # re-executed predictions, so the judge and model pins can never be
        # filled for it. Warning about them anyway is noise that teaches
        # readers to skip warnings, which is worse than not checking. A replay
        # loads no skills either, so it has no skills version to pin.
        recommended = RUN_RECOMMENDED
        if cfg.get("phase") in ("probe", "replay"):
            recommended = recommended - {"judgeModel", "judgeVersion",
                                         "modelSha", "answererManifest"}
        if cfg.get("phase") == "replay":
            recommended = recommended - {"skillsVersion"}
        for f in sorted(recommended - cfg.keys()):
            warnings.append(f"run.json: no {f!r} -- this run cannot anchor "
                            f"a comparison on that pin")
        for f in sorted(cfg.keys() - RUN_REQUIRED - RUN_OPTIONAL):
            warnings.append(f"run.json: unknown field {f!r}")
        sha = cfg.get("modelGitSha") or ""
        if isinstance(sha, str) and sha.endswith("-dirty"):
            warnings.append("run.json: modelGitSha is -dirty; fine for a "
                            "band measurement, not for an A/B pin")

    ev = run_dir / "events.jsonl"
    if not ev.exists():
        errors.append("events.jsonl missing")
        return errors, warnings

    seen_scores: set[tuple[Any, Any, Any]] = set()
    for n, line in enumerate(ev.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            errors.append(f"events.jsonl:{n}: unparseable line")
            continue
        kind = e.get("kind")
        for p in _check(kind, {k: v for k, v in e.items() if k != "kind"}):
            # An unknown field on an existing file is a warning; a missing
            # required field or a wrong value is an error.
            (warnings if "unknown field" in p else errors).append(
                f"events.jsonl:{n}: {p}")
        # The under-report floor from skill:eval-answer's contamination
        # checklist: the answerer cannot have made more MCP calls than the host
        # saw tool uses in total. Written into the ledger by every run and
        # applied nowhere until now, so an under-reporting answerer passed.
        # `host_tool_uses` counts EVERY tool use, MCP included -- it counted
        # only the non-MCP ones until 2026-09-03, which made the comparison
        # true of almost every clean attempt and unusable as a signal.
        #
        # The floor consults `reported_calls` and `host_tool_uses` only.
        # `mcp_tool_uses` was bound and conjoined here without being compared,
        # and it is OPTIONAL on an attempt event, so the floor silently skipped
        # every attempt that omitted it -- a check applied to exactly the
        # attempts that carried a field it never read.
        if kind == "attempt":
            rep, host = e.get("reported_calls"), e.get("host_tool_uses")
            if (isinstance(rep, int) and isinstance(host, int)
                    and rep > host):
                warnings.append(
                    f"events.jsonl:{n}: {e.get('qid')}: reported_calls {rep} > "
                    f"host_tool_uses {host} -- the answerer claims more calls "
                    f"than the host logged; treat the attempt as contaminated")

        if kind == "score":
            key = (e.get("qid"), e.get("sample"), e.get("phase"))
            if key in seen_scores:
                errors.append(f"events.jsonl:{n}: second score for {key} -- "
                              f"every attempt gets exactly one")
            seen_scores.add(key)
        if kind in FINDING_KINDS:
            errors.append(f"events.jsonl:{n}: a {kind} event belongs in {FINDINGS} "
                          f"(an older run's ledger is not converted: start a new run)")
    fp = findings_path(run_dir)
    for n, line in enumerate(fp.read_text().splitlines() if fp.is_file() else [], 1):
        if not line.strip():
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            errors.append(f"{FINDINGS}:{n}: unparseable line")
            continue
        if e.get("kind") not in FINDING_KINDS:
            errors.append(f"{FINDINGS}:{n}: a {e.get('kind')} event does not belong here")
            continue
        errors += [f"{FINDINGS}:{n}: {p}" for p in _check(e["kind"], {k: v for k, v in e.items() if k != "kind"})]
    return errors, warnings


def main(argv: list[str]) -> int:
    if len(argv) < 2 or argv[0] != "validate":
        print(__doc__)
        return 2
    bad = False
    for arg in argv[1:]:
        run_dir = pathlib.Path(arg)
        errors, warnings = validate_run(run_dir)
        status = "FAIL" if errors else "ok"
        print(f"{status}  {run_dir}  ({len(errors)} errors, "
              f"{len(warnings)} warnings)")
        for e in errors:
            print(f"  error: {e}")
        for w in warnings:
            print(f"  warn:  {w}")
        bad = bad or bool(errors)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
