#!/usr/bin/env python3
"""Diagnose a run's failures with agents, in two tiers. Stdlib only.

  python diagnose.py --run <workdir>/runs/<label> --set <set-dir>
  # the model directory comes from [model] repo in the set's eval.toml

Tier 1 spawns one agent per failed case. Tier 2 spawns one agent over all of
tier 1's diagnoses to cluster them. Both load `skill:eval-diagnose` natively.
The findings go in the run's own `findings.jsonl` (ledger.py owns the file),
never in its `events.jsonl` or `run.json`, which are Measure's and Score's.

WHAT THIS SCRIPT DOES NOT DO

It does not diagnose. Every judgement -- which component, which cause code,
who owns it, what clusters with what -- belongs to `skill:eval-diagnose`, and
this file deliberately contains none of it. An earlier version pasted the skill
into a prompt and then restated its rules in Python around it; the two copies
drift, and the Python copy wins by accident because it is the one that runs.

So the split is: Python assembles evidence and writes events, the skill decides.
The exceptions are Diagnose's rules, which live in
`eval-loop/scripts/boxes/diagnose_rules.py` and are asked here, never
restated: `validate()`, which checks a reply stayed inside the skill's
vocabulary (the codes parsed out of `SKILL.md`, so the skill stays the single
source of truth), and `check_groups()`, which makes the grouping hold its two
rules (each question in exactly one group; a group's owner one its members
hold). A reply that breaks the vocabulary is not grouped.

TWO TIERS, AND WHY NOT ONE

Diagnosis is per-case and deep: it wants the model source, the full call log for
that attempt, and freedom to probe with new queries before committing to a code.
Clustering is per-run and global: it must see every diagnosis at once to notice
that six cases share one undocumented convention. Different context shapes, and
one agent doing both either truncates the per-case evidence or clusters from
summaries of summaries. Tier 1 also parallelises; tier 2 cannot.

WHY THE AGENT MAY READ THE MODEL

The answerer in `run_baseline.py` is isolated because a case is only evidence
about the model if the answer came through the model. Diagnosis measures
nothing, so the same isolation would only blind it. It gets Read over the model
directory and the Publisher MCP tools because the skill requires probing --
"search a distinctive phrase from the entity's own doc", "probe the claim before
writing the issue" -- and a diagnosis that cannot run a query is guessing at
exactly the point the skill says not to. It still may not edit, and it may not
read the set's folder (`set_denied`): a set usually sits under the model
package, and every other case's key is in it.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import concurrent.futures as futures
import json
import pathlib
import re
import sys
import threading
import time
from collections.abc import Iterable
from typing import Any, Iterable

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-loop" / "scripts"))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
from agent_harness import (NO_EDITS, NO_SHELL, set_denied, manifest_skills,  # noqa: E402
                           role_files, skills_roots, spawn_agent)
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-improve" / "scripts"))
import config  # noqa: E402
import golden_leak  # noqa: E402
import ledger  # noqa: E402
import slices  # noqa: E402
import cluster_failures  # noqa: E402
import golden_rows  # noqa: E402
from boxes import decide_rules, diagnose_rules, golden_rules, measure_rules  # noqa: E402
import score_retrieval  # noqa: E402
from ledger import read_jsonl  # noqa: E402

SKILLS_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
DIAGNOSE_TOOLS = ("mcp__publisher__get_context",
                  "mcp__publisher__execute_query",
                  "mcp__publisher__compile_model",
                  "Read", "Grep", "Glob")
# The platform target: a hosted MCP server. Its NAME has to match the one
# run_baseline.py's answerer used, because that name is the OAuth cache key --
# probe through a differently-named server and this agent finds no token.
HOSTED_DIAGNOSE_TOOLS = ("get_context", "execute_query", "search_malloy_docs")


def hosted_diagnose_tools(server: str) -> tuple[str, ...]:
    return tuple(f"mcp__{server}__{t}" for t in HOSTED_DIAGNOSE_TOOLS) + (
        "Read", "Grep", "Glob")
# `NO_EDITS` and `NO_SHELL` come from agent_harness; neither agent here
# writes or runs anything, and blocking the edit tools while leaving
# `Bash` granted only looks like a fence.
READ_ONLY = (*NO_EDITS, *NO_SHELL)

# Diagnose's vocabulary and its checks, asked from their one home. `worst`
# survives an off-list value (one agent typing "partial" must not cost the
# whole run after every call is paid for).
COMPONENTS = diagnose_rules.COMPONENTS
OWNERS = diagnose_rules.OWNERS
SUFFICIENCY = diagnose_rules.SUFFICIENCY
SEVERITY = diagnose_rules.SEVERITY
worst = diagnose_rules.worst


def skill_codes() -> set[str]:
    """The codes a quality case may carry (the skill's tables, outside
    `### performance`)."""
    return {c for c, kind in diagnose_rules.CODES.items() if kind == "quality"}


def evidence_for(qid: str, case: dict[str, Any],
                 events: list[dict[str, Any]],
                 passed_elsewhere: dict[str, Any] | None = None,
                 set_dir: pathlib.Path | None = None,
                 run_dir: pathlib.Path | None = None) -> dict[str, Any]:
    """Everything Step 1 of the diagnosis asks for: asked, returned, used.

    Assembled here rather than letting the agent read the ledger, for two
    reasons: `cases.jsonl` carries the goldens for every OTHER case, and a
    diagnosing agent that browses it has seen answers it will later be asked
    to judge the model on.
    """
    attempt = next((e for e in events
                    if e.get("kind") == "attempt" and e.get("qid") == qid), {})
    score = next((e for e in events
                  if e.get("kind") == "score" and e.get("qid") == qid), {})
    calls = [e for e in events
             if e.get("kind") == "tool_call" and e.get("qid") == qid]

    asked = []
    for c in calls:
        if c.get("tool") != "get_context":
            continue
        # None means the response was never logged: not measured, which is
        # different from a search that returned nothing.
        measured = c.get("rankedSummary") is not None
        summary = c.get("rankedSummary") or {}
        asked.append({"targets": c.get("targets"),
                      # Without this a narrow scope is invisible, and a miss it
                      # fully explains reads as a retrieval failure. One
                      # diagnosis asserted "a single unscoped get_context call"
                      # about a call scoped to one source, and charged the miss
                      # to retrieval on that premise.
                      "scopes": c.get("scopes"),
                      "returnedInRankOrder": (summary.get("entityIds") or []) if measured else None,
                      "resultCount": summary.get("resultCount"),
                      "error": c.get("error")})

    golden = case.get("golden") or {}
    return {
        "qid": qid,
        "question": case.get("question"),
        # A rows golden may keep its rows in `golden.path`; read as `value`
        # alone it looked keyless.
        "golden": {"kind": golden.get("kind"),
                   "value": golden_rows.key_value_or_note(golden, set_dir, qid),
                   "rubric": golden_rules.rubric_text(golden),
                   "status": golden.get("status")},
        "coverage": case.get("coverage") or golden.get("coverage"),
        "expectedEntities": case.get("expectedEntities"),
        "modelQuery": case.get("modelQuery"),
        "verdict": score.get("verdict"),
        "judgeReasoning": score.get("reason"),
        "judgeConfidence": score.get("confidence"),
        "answerText": (attempt.get("answer_text") or "")[:4000],
        # Each query that was run, with the source it entered, the fields it read, and whether it failed
        # (Measure's records, boxes/measure_rules.query_record): the evidence to read first.
        "queryRecords": query_records(run_dir, qid),
        "queriesRun": attempt.get("queries") or
        ([attempt["final_query"]] if attempt.get("final_query") else []),
        # The runtime parameters the final query ran under. The text alone
        # reads as an unfiltered query beside rows the givens filtered.
        "finalGivens": attempt.get("final_givens"),
        # The matched pair, when another arm of the SAME model answered this
        # question correctly. Same question, same model, one right answer and
        # one wrong one: the diff between the two queries isolates the cause,
        # and it is the cheapest evidence in the whole run. Absent unless
        # --compare-run named an arm.
        "passedInAnotherArm": passed_elsewhere,
        "getContextCalls": asked,
        "nGetContext": attempt.get("n_get_context"),
        "nExecute": attempt.get("n_execute"),
        "nExecuteErrors": attempt.get("n_execute_errors"),
        "runError": attempt.get("run_error"),
        "retrievalMode": attempt.get("retrieval_mode"),
    }


def query_records(run_dir: pathlib.Path | None, qid: str) -> list[dict[str, Any]] | None:
    """The records Measure kept for this attempt's queries (boxes/measure_answer.QUERIES_FILE, beside its
    transcript), each without its query text, which `queriesRun` holds. None when Measure kept none."""
    try:
        recs = json.loads((pathlib.Path(run_dir) / "artifacts" / qid / "queries.json").read_text()).get("records")
    except (OSError, ValueError, AttributeError, TypeError):
        return None
    return [{k: v for k, v in r.items() if k != "query"} for r in recs if isinstance(r, dict)] \
        if isinstance(recs, list) else None


def golden_case(case: dict[str, Any], set_dir: pathlib.Path | None) -> tuple[Any, str]:
    """A case's golden as `golden_leak.redact` takes it: (its golden, the text
    its rubric accepts)."""
    g = case.get("golden") or {}
    try:
        key = golden_rows.key_value(g, set_dir, case.get("qid") or "")
    except golden_rows.GoldenRowsError:
        key = g.get("value")
    return key, golden_leak.accepted_text(g)


def redacted(obj: Any, cases: list[dict[str, Any]], set_dir: pathlib.Path | None) -> Any:
    """What this script writes for a reader who must not see goldens (the
    conductor of an improve loop): every golden value of `cases` replaced. The
    transcripts under artifacts/ keep everything, and are not for that reader.
    Publisher's tool names and the component values are never rewritten: a
    golden may hold a tool name as a value, and `get_context/model` read as
    `[golden]/model`. A golden whose value is a tool name is the cost: that
    name stays visible."""
    from run_baseline import PUBLISHER_MCP_TOOLS
    return golden_leak.redact_obj(obj, [golden_case(c, set_dir) for c in cases],
                                  keep=(*PUBLISHER_MCP_TOOLS, *COMPONENTS))


# Thin on purpose. The skill says how to diagnose; this says what to look at and
# what shape to answer in. Anything here that explains the components is a second
# copy of the skill, so there is nothing here that explains them.
DIAGNOSE_PROMPT = """Apply the eval-diagnose skill to ONE failed case.

Environment: {environment}
Package: {package}

The model source is the current directory; read it. The answerer could not.
You have the {tools_name} MCP tools for the probes the skill requires. You may
not edit anything.{scope_line}

EVIDENCE FROM THE RUN
{evidence}

In `getContextCalls`, `targets` is what the agent searched for, `scopes` the
scope it searched under, and `returnedInRankOrder` what came back. A null
`returnedInRankOrder` means the response was not logged, not that it returned
nothing. `passedInAnotherArm`, when present, is a run of the same model that
answered this question right.

Emit the object under `## Per case` in the eval-diagnose skill's
`reference/output-contract.md` as the LAST thing in your reply. The object
under `## Per run` belongs to the clustering agent; emitting it here is
dropped.
"""


def estimate(questions: int, events: list[dict[str, Any]]) -> tuple[float, float]:
    """(expected dollars, default cost cap): one agent per question to
    diagnose and one for the grouping agent, priced from what one answer of
    the run cost (measure_rules.diagnose_cost)."""
    from boxes import measure_rules
    costs = [float(e.get("cost_usd") or 0) for e in events if e.get("kind") == "attempt"]
    costs = [x for x in costs if x > 0]
    return measure_rules.diagnose_cost(questions, sum(costs) / len(costs) if costs else None)


def diagnose_one(qid: str, case: dict[str, Any], events: list[dict[str, Any]],
                 a: argparse.Namespace, art: pathlib.Path, *,
                 answered_correctly: bool = False,
                 effort: dict[str, Any] | None = None,
                 passed_elsewhere: dict[str, Any] | None = None) -> dict[str, Any]:
    d = art / qid
    out = d / "diagnosis.json"
    if out.exists() and not a.force:
        return {**redacted(json.loads(out.read_text()), [case], a.set_dir), "qid": qid, "_cached": True}

    # Said up front, because the evidence would otherwise read as a wrong
    # answer and the diagnosis would go looking for one. The finding here is
    # narrower: a required entity never reached the answerer, and the answer
    # was right anyway -- by another route, which is worth naming.
    correct_line = ("\nTHIS ANSWER WAS CORRECT. Diagnose the RETRIEVAL miss "
                    "only: a required entity never reached the answerer and "
                    "the answer was right without it. Say by what route it "
                    "was right (a rebuilt measure, a sibling field, the "
                    "source docs), and do NOT look for a wrong number. An "
                    "answer that is right without the model's own entity is "
                    "right for now, not right by design.\n"
                    if answered_correctly else "")
    if effort:
        correct_line = (f"\nTHIS ANSWER WAS CORRECT, but it took {effort['calls']} tool "
                        f"calls (against {effort['median']} for the yardstick: the same "
                        f"case in --compare-run, else this run's median) and {effort['errors']} failed queries. Diagnose the "
                        f"EFFORT only: what sent the agent the wrong way before it found "
                        f"the answer. Quote the doc, skill instruction or name that misled "
                        f"it (code MISLED, owner where that text lives), or say nothing "
                        f"misled it (code STUMBLED). Do NOT look for a wrong number.\n")
    platform = a.target == "platform"
    scope_line = ""
    if platform and a.scope:
        env, pkg = a.scope.split("/", 1)
        ver = getattr(a, "scope_version", None)
        vscope = f', "version": "{ver}"' if ver else ""
        vquery = f' and version="{ver}"' if ver else ""
        scope_line = (f"\nThe run under diagnosis was scoped to environment "
                      f'"{env}", package "{pkg}"'
                      + (f", version \"{ver}\"" if ver else "")
                      + f'. Pass scopes=[{{"environment": '
                      f'"{env}", "package": "{pkg}"{vscope}}}] on get_context and '
                      f'environment="{env}", package="{pkg}"{vquery} on execute_query, '
                      f"so your probes hit the same model the answerer did.")
        if ver:
            scope_line += (f" Do not omit the version: without it you probe "
                           f"whatever is latest, and a finding about a model "
                           f"the run never measured is not a finding.")
    r = spawn_agent(
        DIAGNOSE_PROMPT.format(
            environment=a.environment, package=a.package,
            tools_name="the hosted platform" if platform else "Publisher",
            scope_line=scope_line + correct_line,
            evidence=json.dumps(evidence_for(qid, case, events,
                                             passed_elsewhere, a.set_dir, getattr(a, "run", None)),
                                indent=2)[:14000]),
        skills=[], files=role_files("diagnoser", a.role_skills, getattr(a, "no_role_skills", False)), skills_root=a.roots,
        model=a.model,
        mcp_url=a.mcp_url,
        tools=hosted_diagnose_tools(a.hosted_mcp_server) if platform
        else DIAGNOSE_TOOLS,
        blocked=(*READ_ONLY, *set_denied(a.set_dir)),
        cwd=a.model_dir, turns=a.max_turns, timeout=a.timeout,
        retries=a.retries, save_transcript=d / "diagnosis.jsonl",
        mcp_server=a.hosted_mcp_server if platform else "publisher")

    d.mkdir(parents=True, exist_ok=True)
    (d / "diagnosis.md").write_text(redacted(r.text or "", [case], a.set_dir))
    if r.json is None:
        return {"qid": qid, "error": r.error or "unparseable",
                "cost_usd": r.cost_usd}
    body = r.json
    lifted = salvage_cluster_shape(body)
    if lifted is not None:
        body = {**body, **lifted}
    obj = {**redacted(body, [case], a.set_dir), "qid": qid, "cost_usd": r.cost_usd,
           "wall_seconds": r.wall_seconds, "attempts": r.attempts}
    out.write_text(json.dumps(obj, indent=2))
    return obj


def salvage_cluster_shape(obj: dict[str, Any]) -> dict[str, Any] | None:
    """Lift a per-case diagnosis out of a reply written in the CLUSTER shape.

    The two prompts used to end with the same sentence pointing at the same
    reference file, and that file defines two objects. 11 of 28 per-case
    replies in one run came back as the clustering object: real analysis, with
    owner, component, codes and a root cause, in the wrong envelope. `validate`
    looks for the per-case keys, finds none, and the whole reply is discarded.
    At roughly $0.70 a case that was about $12 of the run's $20 thrown away.

    So when the violation is systematic rather than random, salvage beats
    discard. Only the fields ACTUALLY PRESENT are lifted; nothing is invented
    to satisfy the validator, because a fabricated field turns a shape error
    into a false claim. `probes` is the field that must never be fabricated:
    it is the record that something was checked, and the clustering shape has
    no structured probe records. So it stays empty and `sufficiency` reads
    `unknown` (diagnose_rules.unprobed).

    A salvaged reply whose owner, component and code are on the lists is
    grouped like any other, with sufficiency `unknown`, which the cluster
    carries worst-case to the improve step. One whose vocabulary is off the
    lists is not grouped at all (main()).

    Returns None when the reply is not cluster-shaped, so a genuinely
    unparseable or empty reply is left exactly as it was.
    """
    clusters = obj.get("clusters")
    if not isinstance(clusters, list) or not clusters:
        return None
    first = next((c for c in clusters if isinstance(c, dict)), None)
    if first is None:
        return None
    codes = [c for c in (first.get("codes") or []) if isinstance(c, str)]
    out: dict[str, Any] = {
        "probes": [],
        "sufficiency": "unknown",
        "reasoning": obj.get("reasoning") or first.get("evidence") or "",
        "diagnosis": first.get("rootCause") or "",
        "_salvaged": "reply used the clustering shape; per-case fields lifted, "
                     "probes not synthesised",
    }
    for src, dst in (("owner", "owner"), ("component", "component"),
                     ("confidence", "confidence"), ("severity", "severity")):
        if first.get(src) is not None:
            out[dst] = first[src]
    if codes:
        out["primary_code"] = codes[0]
        out["contributing_codes"] = codes[1:]
    # More than one cluster means the agent answered about the whole run from
    # one case's evidence. Keep the count so that is visible rather than
    # reading as a clean single-cause diagnosis.
    if len(clusters) > 1:
        out["_salvagedFrom"] = f"{len(clusters)} clusters; first used"
    return out


validate = diagnose_rules.validate


def retrieval_finding(case: dict[str, Any], events: list[dict[str, Any]],
                      key: tuple, verdict: str | None) -> dict[str, Any] | None:
    """The retrieval attribution for one case, when there is one to report.

    Calls the real scorer rather than restating its rule: `where_to_fix` is
    non-empty exactly when a required entity did not reach the answerer, and
    `score_retrieval` owns that decision for the run summary too, so the two
    cannot drift into disagreeing about what counts as a miss.
    """
    row = score_retrieval.score_case(case, events, key, verdict)
    return row if row.get("where_to_fix") else None


def behaviour_stats(qid: str, events: list[dict[str, Any]]) -> dict[str, Any]:
    """How an attempt CONDUCTED itself, for one case, in comparable numbers.

    The measures a behavioural root cause gets stated in: how much retrieval it
    did, how much of that retrieval named what it wanted, how many queries it
    ran, how many skills it opened, how long it took. Cheap -- it reads events
    already on disk and calls nothing.
    """
    attempt = next((e for e in events
                    if e.get("kind") == "attempt" and e.get("qid") == qid), {})
    calls = [e for e in events if e.get("kind") == "tool_call"
             and e.get("qid") == qid and e.get("tool") == "get_context"]
    # `target_shapes` when the run recorded it, `targets` otherwise. They are
    # not interchangeable and the difference is the whole point: `targets` is
    # the terms SEARCHED FOR, and a target carrying no `search_text` is dropped
    # before it is written, so counting bare targets from it always yields
    # zero. Measured on a real 10-case run, every attempt read
    # `targetsWithoutSearchText: 0` while the argument the field exists to test
    # is precisely about how often that count is high.
    shapes = [t for c in calls for t in (c.get("target_shapes") or [])]
    if shapes:
        by_type: dict[str, int] = {}
        for t in shapes:
            by_type[t.get("type") or "?"] = by_type.get(t.get("type") or "?", 0) + 1
        n_targets = len(shapes)
        bare = sum(1 for t in shapes if not t.get("has_text"))
        measured = True
    else:
        # A run written before `target_shapes` existed. The types are readable
        # from the `"<type>: <text>"` strings, but the bare count is NOT
        # recoverable, so it is reported as unknown rather than as zero -- a
        # falsifier that silently reads zero is worse than one that abstains.
        targets = [t for c in calls for t in (c.get("targets") or [])]
        by_type = {}
        for t in targets:
            kind = (t.split(":", 1)[0].strip()
                    if isinstance(t, str) and ":" in t else "?")
            by_type[kind] = by_type.get(kind, 0) + 1
        n_targets, bare, measured = len(targets), None, False

    return {
        "qid": qid,
        "verdict": next((e.get("verdict") for e in events
                         if e.get("kind") == "score" and e.get("qid") == qid),
                        None),
        "targetTypes": by_type,
        "targetsMeasured": measured,
        "nGetContext": attempt.get("n_get_context"),
        "nExecute": attempt.get("n_execute"),
        "nExecuteErrors": attempt.get("n_execute_errors"),
        "searchTargets": n_targets,
        "targetsWithoutSearchText": bare,
        "skillsInvoked": attempt.get("skills_invoked") or [],
        "numTurns": attempt.get("num_turns"),
    }


def controls_block(controls: list[dict[str, Any]]) -> str:
    """The CONTROLS section of the clustering prompt: the passes' measurements,
    and which of Step 5's three cases applies (none, one or two, three or
    more). How to read each is Step 5's, not this prompt's."""
    n = len(controls)
    if not n:
        return ("CONTROLS: none. Every scored case in this run failed, so Step 5's case for a run "
                "with no controls applies.")
    head = (f"CONTROLS: the same measurements on the {n} case(s) that PASSED "
            f"this run\n\n" + json.dumps(controls, indent=2) + "\n\n")
    if n < 3:
        return head + f"Only {n} passing case(s): Step 5's case for one or two passes applies."
    return head + "Step 5's test of a behavioural cluster against the passes applies."


CLUSTER_PROMPT = """Apply Step 5 of the eval-diagnose skill across a whole run.

These are the per-case diagnoses from one run. Cluster them.

DIAGNOSED ISSUES
{issues}

{controls}

Emit the object under `## Per run, clustering` in the eval-diagnose skill's
`reference/output-contract.md` as the LAST thing in your reply. The object
under `## Per case` is your input, not your output.
"""


def cluster(issues: list[dict[str, Any]], a: argparse.Namespace,
            out: pathlib.Path,
            controls: list[dict[str, Any]] | None = None,
            cases: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    keep = ("qid", "component", "primary_code", "contributing_codes", "owner",
            "sufficiency", "severity", "diagnosis", "subject", "sharedWith")
    compact = [{k: v for k, v in i.items() if k in keep} for i in issues]
    r = spawn_agent(
        CLUSTER_PROMPT.format(issues=json.dumps(compact, indent=2),
                              controls=controls_block(controls or [])),
        skills=[], files=role_files("cluster", a.role_skills, getattr(a, "no_role_skills", False)), skills_root=a.roots,
        model=a.cluster_model,
        # 14, not 8. The output contract moved into
        # reference/output-contract.md, and FETCHING it costs turns before the
        # agent has written a word. At 8 the whole reply was "I'll read the
        # output contract now." -- text, so no retry fired, and the run
        # recorded zero clusters. A turn budget tuned for a pasted prompt is
        # too tight the moment the prompt stops carrying everything.
        mcp_url=None, blocked=(*READ_ONLY, *set_denied(a.set_dir)), turns=14, timeout=a.timeout,
        retries=a.retries, save_transcript=out / "clustering.jsonl")
    (out / "clustering.md").write_text(redacted(r.text or "", cases or [], a.set_dir))
    res = redacted(r.json or {"clusters": [], "reasoning": r.error or "unparseable"}, cases or [], a.set_dir)
    res["_cost_usd"] = r.cost_usd
    return res


EFFORT_MIN_CALLS = 8
EFFORT_FACTOR = 2
EFFORT_ERRORS = 3


def calls_of(events: list[dict[str, Any]]) -> dict[str, int]:
    return {e["qid"]: (e.get("n_get_context") or 0) + (e.get("n_execute") or 0)
            for e in events if e.get("kind") == "attempt" and e.get("qid")}


def effortful(events: list[dict[str, Any]], passed: list[str],
              before: list[dict[str, Any]] | None = None) -> dict[str, dict[str, Any]]:
    """Passing cases that took far more effort than they should have: at least
    EFFORT_FACTOR times the yardstick and EFFORT_MIN_CALLS tool calls, or
    EFFORT_ERRORS failed queries. The yardstick is the same case's calls in an
    earlier run (`before`, the --compare-run), when it has one, because advice
    that slows every case also raises the run's own median; otherwise the
    median of this run's passes. qid -> {calls, median, errors}."""
    att = {e["qid"]: e for e in events if e.get("kind") == "attempt" and e.get("qid") in passed}
    calls = {q: (e.get("n_get_context") or 0) + (e.get("n_execute") or 0) for q, e in att.items()}
    if not calls:
        return {}
    ordered = sorted(calls.values())
    median = ordered[len(ordered) // 2]
    earlier = calls_of(before or [])
    out = {}
    for q, n in calls.items():
        errors = att[q].get("n_execute_errors") or 0
        yard = earlier.get(q, median)
        if (n >= EFFORT_MIN_CALLS and n >= EFFORT_FACTOR * max(yard, 1)) or errors >= EFFORT_ERRORS:
            out[q] = {"calls": n, "median": yard, "errors": errors}
    return out


def select_cases(events: list[dict[str, Any]],
                 cases: dict[str, dict[str, Any]],
                 want_verdicts: set[str] | tuple[str, ...],
                 *, include_holdout: bool = False,
                 no_retrieval_misses: bool = False,
                 only: str | None = None,
                 limit: int | None = None) -> tuple[
                     list[str], list[str], list[str], dict[str, list[str]],
                     dict[str, list[str]]]:
    """Sort every scored case into diagnose / passed / excluded.

    Pure, so the three accounting rules it enforces are pinned by tests rather
    than only by reading a run: a case lands in exactly ONE bucket; a case the
    run did not pass stays counted as non-passing even when `--only` or
    `--limit` keeps it out of this diagnosis; and a case that PASSED never
    reaches the non-passing denominator, however it was excluded.

    Returns (failed, passed, retrieval_only, excluded, excluded_passes).
    `excluded` holds only non-passing cases, so `not_passing` can sum it;
    `excluded_passes` holds passes kept out of diagnosis, reported separately.
    """
    # Account for EVERY scored case, not just the ones that get diagnosed.
    # A run that diagnosed 8 of 18 failures reported six clusters as though
    # they covered the failures; they covered 44% of them, and nothing said so.
    # Each case lands in exactly one bucket, so the buckets sum to the scored
    # cases and a reader can see what the clusters are silent about.
    failed, passed, retrieval_only = [], [], []
    excluded: dict[str, list[str]] = {}
    # Passes kept out of diagnosis. Separate from `excluded` because
    # `not_passing` sums that one and a pass is not a non-passing case.
    excluded_passes: dict[str, list[str]] = {}

    def exclude(why: str, *qids: str) -> None:
        excluded.setdefault(why, []).extend(qids)

    for e in events:
        if e.get("kind") != "score":
            continue
        qid, verdict = e["qid"], e.get("verdict")
        case = cases.get(qid)
        if case is None:
            exclude("not in the case file", qid)
        elif ledger.is_contaminated(e):
            # Ahead of the holdout and verdict checks: a contaminated attempt
            # is not evidence either way, so it is excluded for that reason
            # whatever split it is on.
            exclude("contaminated", qid)
        elif verdict is None:
            # No verdict to explain: an unestablished key, a truncated
            # attempt, or a judge reply that could not be read. The `reason`
            # says which, and none of them is a model failure.
            exclude(f"unscored ({e.get('reason') or 'no reason recorded'})",
                    qid)
        elif case.get("split") == "test":
            # Never diagnosed, and no flag makes it so. `test` is the split the
            # reported number comes from: a diagnosis of one of its failures is
            # read by the improve step, and then the number has been tuned on.
            # Holdout can be spent by choice (--include-holdout); this cannot.
            if verdict == "match":
                excluded_passes.setdefault(
                    "test, never diagnosed", []).append(qid)
            else:
                exclude("test, never diagnosed", qid)
        elif case.get("split") == "holdout" and not include_holdout:
            # Ahead of the verdict checks, beside contamination and for the
            # same reason: what split a case is on does not depend on how it
            # scored. Below the `match` branch, a holdout case that answered
            # correctly WITH a retrieval miss went straight into
            # `retrieval_only` and on to a diagnosis call, because the holdout
            # test was on a branch it never reached -- so the split leaked on
            # every run and no flag could stop it.
            #
            # Which bucket still depends on how it scored, because
            # `not_passing` sums `excluded` and a pass is not a non-passing
            # case. Withholding a holdout PASS through `exclude()` printed
            # "1 of 5 non-passing case(s) diagnosed (20%)" on a run with one
            # failure and four holdout passes -- the same arithmetic the
            # retrieval-miss branch below was already fixed for.
            if verdict == "match":
                excluded_passes.setdefault(
                    "holdout, withheld from diagnosis", []).append(qid)
            else:
                exclude("holdout, withheld from diagnosis", qid)
        elif verdict == "match":
            passed.append(qid)
            # A correct answer can still rest on a retrieval miss, and that is
            # a finding: the answer was right by another route, which on the
            # run this comes from meant the agent rebuilding the model's own
            # measure inline. It held while the measure was `count()` and
            # failed the moment one carried a grain rule. "It worked anyway" is
            # not a reason to leave the gap, so the case is diagnosed -- with
            # its correctness recorded, so nobody reads the issue as a wrong
            # number.
            key = (qid, e.get("sample"), e.get("phase"))
            if retrieval_finding(case, events, key, verdict):
                retrieval_only.append(qid)
        elif e.get("wrong_tag") == measure_rules.UNFINISHED:
            # The answerer stopped before it answered, twice: nothing the model or search did to explain.
            exclude("unfinished, the answer was never written", qid)
        elif verdict not in want_verdicts:
            exclude(f"{verdict}, not in --verdicts", qid)
        else:
            failed.append(qid)
    failed = list(dict.fromkeys(failed))
    retrieval_only = [q for q in dict.fromkeys(retrieval_only)
                      if q not in failed]
    if no_retrieval_misses:
        if retrieval_only:
            # NOT `exclude()`: these cases PASSED. `excluded` is the account of
            # what the clusters are silent about among cases the run did not
            # pass, and `not_passing` sums it -- so putting a pass in there
            # printed "coverage: 0 of 2 non-passing case(s) diagnosed (0%)" on
            # a run where every case passed. Reported on its own line instead,
            # which is also what `retrieval_only` gets when the flag is off.
            excluded_passes["passed with a retrieval miss "
                            "(--no-retrieval-misses)"] = list(retrieval_only)
        retrieval_only = []

    # `--only` and `--limit` narrow what gets DIAGNOSED; they do not change
    # what the run failed. The cases they drop are recorded as exclusions so
    # the coverage denominator below still counts every non-passing case:
    # truncating `failed` in place moved numerator and denominator together
    # and printed "coverage: 5 of 5 non-passing case(s) diagnosed (100%)" on a
    # run with 23 failures and --limit 5, which is the exact silence the
    # coverage line was added to break.
    if only:
        want = {q.strip() for q in only.split(",")}
        dropped = [q for q in failed if q not in want]
        if dropped:
            exclude("not named in --only", *dropped)
        failed = [q for q in failed if q in want]
        retrieval_only = [q for q in retrieval_only if q in want]
    # `is not None`, not truthiness: `--limit 0` used to read as "no limit" and
    # diagnose EVERY failure, one billable agent each -- failing open, on the
    # one axis where failing open costs money. 0 now means zero cases, which is
    # what it says. Unlimited is the default, spelled by omitting the flag.
    if limit is not None:
        if failed[limit:]:
            exclude(f"beyond --limit {limit}", *failed[limit:])
        failed = failed[:limit]
        retrieval_only = retrieval_only[:max(0, limit - len(failed))]
    return failed, passed, retrieval_only, excluded, excluded_passes


def gap_issues(events: list[dict[str, Any]], cases: dict[str, dict[str, Any]],
               run_name: str) -> list[dict[str, Any]]:
    """One `UNDEFINED-TERM` issue per term the judge named in `model_gap`.

    Mechanical, with no agent: the judge named the term, and the owner is the
    model's. No probe checked it, so its sufficiency is `unknown`, like any
    other finding with no probe. Written whatever the verdict, because an
    answer that said "the model does not define summer" passes and still
    leaves the gap. Dev cases only, and never a contaminated attempt, for the
    reasons `select_cases` gives. The diagnosis quotes the judge's few words
    and nothing from the golden, so the conductor can read it. It names the
    cause, not a fix.
    """
    by_term: dict[str, dict[str, Any]] = {}
    for e in events:
        if e.get("kind") != "score" or ledger.is_contaminated(e):
            continue
        case = cases.get(e.get("qid")) or {}
        if case.get("split") in ("holdout", "test") or not case:
            continue
        for g in e.get("model_gap") or []:
            if not isinstance(g, str) or not g.strip():
                continue
            k = re.sub(r"[^a-z0-9]+", "-", g.strip().lower()).strip("-")[:48] or "term"
            item = by_term.setdefault(k, {"term": g.strip(), "qids": []})
            if e["qid"] not in item["qids"]:
                item["qids"].append(e["qid"])
    out: list[dict[str, Any]] = []
    for k, item in sorted(by_term.items()):
        issue_id = f"{run_name}:model-gap-{k}"
        out.append(ledger.event(
            "issue", issue_id=issue_id, qids=item["qids"],
            primary_code="UNDEFINED-TERM", contributing_codes=["UNDEFINED-TERM"],
            component="get_context/model", owner="model", severity="medium",
            confidence="high", sufficiency="unknown", traceIds=[], subject=item["term"],
            diagnosis=(f"The judge named \"{item['term']}\" as a term the answer depended on "
                       f"and the model does not define as one thing."),
            evidence=[f"the judge named this gap on {len(item['qids'])} answer(s)"],
            diagnosedBy="judge model_gap"))
        out.append(ledger.event("issue_status", issue_id=issue_id,
                                status="open", at=ledger.now()))
    return out


def checked_model_issues(cases: dict[str, dict[str, Any]], set_dir: pathlib.Path, run: pathlib.Path,
                         only: set[str] = frozenset()) -> list[dict[str, Any]]:
    """One `WRONG-DEFINITION` issue per field that an agent checking a golden said is wrong in the model
    (`confirmation.modelFinding`, confirm_golden.py). Filed on a run of the model version it was seen on, for dev
    cases only (of `only`, when it names any). No probe checked it, so its sufficiency is `unknown`, and it moves no
    score."""
    from confirm_golden import confirmation
    info = json.loads((run / "run.json").read_text()) if (run / "run.json").is_file() else {}
    by_field: dict[str, dict[str, Any]] = {}
    for qid, case in cases.items():
        c = confirmation(set_dir, qid) if case.get("split") == "dev" and (not only or qid in only) else {}
        said = c.get("modelFinding")
        if not isinstance(said, dict) or not str(said.get("what") or "").strip() or not c.get("model") \
                or c["model"] != (info.get("packageSha") or c["model"]):
            continue
        said = redacted(said, list(cases.values()), set_dir)
        # One field, however it is spelled: letter case, backticks and spaces do not make another.
        field = re.sub(r"\s*\.\s*", ".", " ".join(str(said.get("field") or "").replace("`", "").split())) or qid
        item = by_field.setdefault(field.lower(), {"field": field, "what": str(said["what"]).strip(), "qids": []})
        item["qids"].append(qid)
    out: list[dict[str, Any]] = []
    for field, item in sorted(by_field.items()):
        issue_id = f"{run.name}:model-gap-checked-{re.sub(r'[^a-z0-9]+', '-', field).strip('-')[:48]}"
        out.append(ledger.event(
            "issue", issue_id=issue_id, qids=item["qids"], primary_code="WRONG-DEFINITION",
            contributing_codes=["WRONG-DEFINITION"], component="model-definition", owner="model", severity="medium",
            confidence="medium", sufficiency="unknown", traceIds=[], subject=item["field"], diagnosis=item["what"],
            evidence=[f"the agent that checked {len(item['qids'])} golden(s) reported it"],
            diagnosedBy="confirming agent"))
        out.append(ledger.event("issue_status", issue_id=issue_id, status="open", at=ledger.now()))
    return out


def mark_passing(new: list[dict[str, Any]], events: list[dict[str, Any]], unstable: Iterable[str] = ()) -> None:
    """Mark each issue whose questions were all answered right on every try (`passing`), and each one another
    issue covers (diagnose_rules.fold_issues). `unstable`: questions that failed in the other run."""
    verdicts: dict[str, set[Any]] = {}
    for e in events:
        if e.get("kind") == "score" and not ledger.is_contaminated(e):
            verdicts.setdefault(e.get("qid"), set()).add(e.get("verdict"))
    right = {q for q, v in verdicts.items() if v == {"match"}} - set(unstable)
    issues = [e for e in new if e.get("kind") == "issue"]
    for e in issues:
        if e["qids"] and set(e["qids"]) <= right:
            e["passing"] = True
    diagnose_rules.fold_issues(issues)


def say_to_improve(run: pathlib.Path) -> None:
    """How many questions and issues eval-improve would work on, from the rule it takes them by."""
    from boxes import propose_rules
    found = propose_rules.open_findings(ledger.read_findings(run))
    todo = diagnose_rules.to_improve(found)
    by_owner = ", ".join(f"{o}: {sum(1 for e in todo if e.get('owner') == o)}"
                         for o in propose_rules.ACTIONABLE_OWNERS)
    print(f"{len({q for e in todo for q in e.get('qids') or []})} question(s) in {len(todo)} issue(s) are open "
          f"to improve ({by_owner})")
    if len(found) > len(todo):
        print(diagnose_rules.left_out_line(found, todo))


def write_gap_issues(run: pathlib.Path, gaps: list[dict[str, Any]], only: set[str] = frozenset()) -> None:
    """Replace this run's model-gap issues with `gaps`, leaving every other
    issue; with `only`, only those about these questions."""
    ledger.replace_findings(
        run, keep=kept_findings(run, ledger.read_findings(run), only, gaps_only=True), new=gaps)


def kept_findings(run: pathlib.Path, events: list[dict[str, Any]], diagnosed: set[str],
                  gaps_only: bool = False) -> Any:
    """Which of the run's findings a diagnosis keeps when it writes its own:
    every finding of another run, and, when the call was narrowed to
    `diagnosed` (empty: a whole call, which keeps none of this run's), this
    run's findings about other questions. A narrow call adds to the run's
    findings; it never deletes the ones about questions it did not look at.
    `gaps_only`: only the judge's model-gap issues are replaced."""
    mine = f"{run.name}:"
    qids = {e.get("issue_id"): set(e.get("qids") or []) for e in events if e.get("kind") == "issue"}

    def keep(e: dict[str, Any]) -> bool:
        if e.get("kind") not in ("issue", "issue_status"):
            return True
        iid = str(e.get("issue_id", ""))
        if not iid.startswith(mine) or (gaps_only and not iid.startswith(f"{mine}model-gap-")):
            return True
        return bool(diagnosed) and not (qids.get(iid) or set()) & diagnosed
    return keep


def both_arms(failed: list[str], passed: list[str], retrieval_only: list[str],
              excluded: dict[str, list[str]], cases: dict[str, dict[str, Any]],
              theirs: dict[str, dict[str, Any]], want_verdicts: set[str] | tuple[str, ...],
              only: str | None = None) -> tuple[list[str], list[str], list[str], list[str]]:
    """Widen `select_cases` to the other run of the same model (--both-arms).

    A dev case that passed here and did not pass there (a fail in
    `want_verdicts`) is diagnosed from that run's evidence (`other_only`): the
    question is unstable, which is a failure too (eval-diagnose, "A question
    unstable across tries"). Returns (failed, passed, retrieval_only, other_only).
    """
    dev = {q for q, c in cases.items() if c.get("split") == "dev"}
    other_only = [q for q in passed if q in dev
                  and (theirs.get(q) or {}).get("verdict") in want_verdicts]
    if only:
        want = {x.strip() for x in only.split(",")}
        other_only = [q for q in other_only if q in want]
    return (failed, [q for q in passed if q not in other_only],
            [q for q in retrieval_only if q not in other_only], other_only)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True, type=pathlib.Path,
                    help="the run folder; eval.py diagnose takes --label L instead, for <workdir>/runs/L")
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--model-dir", type=pathlib.Path, default=None,
                    help="the Malloy package under test; the agent's cwd. A "
                         "relative path is taken from the working directory "
                         "(run_baseline's --model-dir is relative to its "
                         "--model-repo instead)")
    # The split is cheap-on-per-case, expensive-on-clustering, and one measured
    # run says it is the wrong way round: every failure in it came from per-case
    # work (wrong output shape, a probe at the wrong grain) while the clustering
    # output was sound even when downgraded to the cheaper model. Left as it is
    # on purpose. Three of the four causes were wording, now fixed, so the
    # controlled test is to re-run the same cases with the same models and see
    # what remains; only a probe that still goes wrong with the rule in front of
    # it justifies paying more on every future run.
    ap.add_argument("--model", default="sonnet")
    ap.add_argument("--cluster-model", default="opus")
    # Unset, these are what the run itself recorded, so a diagnosis probes the
    # server the answers came from; then the set's eval.toml.
    ap.add_argument("--environment", default=None)
    ap.add_argument("--package", default=None)
    ap.add_argument("--mcp-url", default=None)
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--max-turns", type=int, default=40)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--retries", type=int, default=2)
    ap.add_argument("--only", default=None, help="comma-separated qids")
    slices.add_arguments(ap)
    ap.add_argument("--verdicts", default="no_match",
                    help="comma-separated verdicts to diagnose (no_match, "
                         "needs_human).")
    ap.add_argument("--no-retrieval-misses", action="store_true",
                    help="do not diagnose a case that answered correctly but "
                         "never received a required entity. Those are real "
                         "findings -- the answer was right by another route -- "
                         "so this is an opt-out for a run that only wants "
                         "answer failures, not a default.")
    ap.add_argument("--no-effort", action="store_true",
                    help="do not diagnose a case that answered correctly but "
                         "took far more tool calls or failed queries than the "
                         "run's other passing cases. Those usually point at a "
                         "doc or skill that misled the agent.")
    ap.add_argument("--include-holdout", action="store_true",
                    help="diagnose holdout cases too. Holdout is normally "
                         "withheld so the acceptance check keeps something "
                         "the improve step never saw -- but a MEASURE-ONLY "
                         "run never reaches improve, so it is holding them "
                         "back from nothing. Refused when the run already "
                         "carries a candidate edit.")
    ap.add_argument("--compare-run", type=pathlib.Path, action="append", default=[],
                    help="another arm of the SAME model; give it once per arm. A case this run "
                         "failed and that arm PASSED is a matched pair -- same "
                         "question, same model, one right answer and one wrong "
                         "one -- and the diff between the two queries usually "
                         "names the cause outright. Without it a flipped case "
                         "is diagnosed from one side only, which is the "
                         "richest evidence in the run going unread")
    ap.add_argument("--both-arms", action="store_true",
                    help="with --compare-run: also diagnose the dev cases that "
                         "failed only in that arm (from its own evidence, with "
                         "this run's pass as the matched pair). The improve "
                         "loop reads both runs of its baseline check this way")
    ap.add_argument("--limit", type=int, default=None,
                    help="how many to process; each one spawns a real agent. Omit for no limit. 0 means zero, not unlimited.")
    ap.add_argument("--no-cluster", action="store_true")
    ap.add_argument("--max-cost-usd", type=float, default=None,
                    help="start no diagnosing agent once the agents have cost this much; the questions "
                         "not diagnosed are named, nothing is grouped, and it exits 1 (default: "
                         "measure_rules.calls_cap over the questions to diagnose and the grouping agent)")
    ap.add_argument("--target", choices=("local", "platform"), default="local",
                    help="platform: probe through a hosted MCP server "
                         "(cached OAuth) instead of a local Publisher")
    ap.add_argument("--hosted-mcp-server", default="hosted",
                    help="platform only: the MCP server name. Must match the "
                         "one the run's answerer used -- it is the OAuth cache "
                         "key and the `mcp__<server>__<tool>` prefix")
    ap.add_argument("--scope", default=None, metavar="ENV/PACKAGE[@VERSION]",
                    help="platform only: the package the run was scoped to, "
                         "so probes hit the same model. Append @VERSION to pin "
                         "the published version too; without one, probes hit "
                         "whatever is latest, which is not what the run "
                         "measured. Defaults to the run's own scope.")
    ap.add_argument("--target-version", default=None, metavar="VERSION",
                    help="platform only: the published version to probe. An "
                         "alternative to @VERSION on --scope, and it wins if "
                         "both are given. Defaults to the run's targetVersion.")
    ap.add_argument("--force", action="store_true",
                    help="re-diagnose cases that already have a diagnosis")
    ap.add_argument("--manifest", default=None,
                    help="a shipped manifest group whose skills the diagnosing "
                         "agents also load, whole, on top of their files "
                         "(agent_harness.ROLE_FILES, which already hold the "
                         "modeling doctrine they need). None by default")
    ap.add_argument("--skills-root", default=None,
                    help="checkout holding skills/ and manifests/ for the role "
                         "skills (a Publisher checkout); this checkout still "
                         "supplies the eval-* skills. Also EVAL_SKILLS_ROOT")
    ap.add_argument("--no-role-skills", action="store_true",
                    help="install only the eval-* files of the role, no "
                         "malloy-* skill")
    a = ap.parse_args(argv)
    cfg = config.load(a.set_dir)
    a.skills_root = a.skills_root or cfg.get("paths", "skills_root")
    a.roots = skills_roots(a.skills_root)
    repo = a.roots[0].parent if a.skills_root else SKILLS_ROOT.parent
    # The diagnoser's and the cluster agent's files are agent_harness.ROLE_FILES;
    # a manifest group is installed on top only when one is named.
    a.role_skills = (manifest_skills(a.manifest, repo)
                     if a.manifest and not a.no_role_skills else [])

    # A diagnosis of version X whose probes hit latest describes a model no one
    # measured. Take the scope and version from the run unless told otherwise,
    # so the default is "probe what was measured" rather than "probe latest".
    run_meta: dict[str, Any] = {}
    rj = a.run / "run.json"
    if rj.exists():
        try:
            run_meta = json.loads(rj.read_text())
        except json.JSONDecodeError:
            run_meta = {}
    a.environment = cfg.need(a.environment or run_meta.get("environment"),
                             "model", "environment", "--environment")
    a.package = cfg.need(a.package or run_meta.get("package"),
                         "model", "package", "--package")
    a.mcp_url = a.mcp_url or run_meta.get("mcpUrl") or cfg.model_mcp_url()
    a.model_dir = a.model_dir or cfg.get("model", "repo")
    if not a.scope and run_meta.get("scope"):
        a.scope = run_meta["scope"]
    a.scope_version = None
    if a.scope and "@" in a.scope:
        a.scope, a.scope_version = a.scope.rsplit("@", 1)
    if a.target_version:
        a.scope_version = a.target_version
    elif not a.scope_version and run_meta.get("targetVersion"):
        a.scope_version = run_meta["targetVersion"]
    if a.target == "platform" and a.scope and not a.scope_version:
        print("  ! no published version pinned: probes will hit latest, which "
              "may not be the version this run measured. Pass --target-version "
              "or --scope ENV/PACKAGE@VERSION.")

    if run_meta.get("phase") == "query-replay":
        # Timings, not verdicts: every finding is read off the replay, so no
        # agent runs and none of the flags above apply.
        import perf_findings
        perf_findings.report(a.run, perf_findings.write(a.run))
        return 0

    events = read_jsonl(a.run / "events.jsonl")
    cases = {c["qid"]: c for c in ledger.read_cases(a.set_dir)}
    slices.narrow(a, a.set_dir, list(cases.values()))
    codes = skill_codes()

    # Dev failures only. A holdout case the improve step never saw is the only
    # thing that makes the acceptance check mean anything, and a diagnosis describes the fix.
    want_verdicts = {v.strip() for v in a.verdicts.split(",") if v.strip()}
    unknown = want_verdicts - {"no_match", "needs_human"}
    if unknown:
        raise SystemExit(f"--verdicts: {', '.join(sorted(unknown))} is not a "
                         f"diagnosable verdict (no_match, needs_human)")
    # Holdout exists so the acceptance check has something the improve step
    # never saw. A run that will never reach improve is holding it back from
    # nothing -- but the harness cannot take that on trust, so it checks: a run
    # already carrying a `candidate` has an edit in flight, and diagnosing its
    # holdout would burn the only split that can still falsify that edit.
    if a.include_holdout:
        spent = [e for e in events if e.get("kind") == "candidate"]
        if spent:
            raise SystemExit(
                f"--include-holdout: this run already carries "
                f"{len(spent)} candidate edit(s), so its holdout is the only "
                f"thing left that can falsify them. Diagnose holdout only on a "
                f"run that will not reach improve.")
        print("  --include-holdout: holdout cases WILL be diagnosed. This run "
              "must not go on to an improve step.")

    failed, passed, retrieval_only, excluded, excluded_passes = select_cases(
        events, cases, want_verdicts,
        include_holdout=a.include_holdout,
        no_retrieval_misses=a.no_retrieval_misses,
        only=a.only, limit=a.limit)
    # Diagnosed together, because the question asked of both is the same one:
    # why did the model not deliver what the answer needed. They are told
    # apart on the way in, so the prompt can say the answer was right, and on
    # the way out, so a reader never mistakes one for a wrong number.
    # Each other arm's events. The first is the yardstick for effort; a case
    # that failed only in an arm is diagnosed from that arm's (`arm_of`).
    arms = [(r, read_jsonl(r / "events.jsonl")) for r in a.compare_run if (r / "events.jsonl").is_file()]
    before = arms[0][1] if arms else None
    other_only: list[str] = []
    arm_of: dict[str, tuple[pathlib.Path, list[dict[str, Any]]]] = {}
    if a.both_arms:
        if before is None:
            raise SystemExit("--both-arms needs --compare-run naming the other run of the same model")
        import flip_table
        for arm, arm_events in arms:
            failed, passed, retrieval_only, more = both_arms(
                failed, passed, retrieval_only, excluded, cases, flip_table.verdicts(arm), want_verdicts, a.only)
            for q in more:
                arm_of.setdefault(q, (arm, arm_events))
            other_only += [q for q in more if q not in other_only]
    effort = {} if a.no_effort or a.limit is not None or a.only else effortful(events, passed, before)
    effort = {q: v for q, v in effort.items() if q not in retrieval_only
              and (cases.get(q) or {}).get("split") not in ("test", "holdout")}
    effort = {q: v for q, v in effort.items() if q not in other_only}
    to_diagnose = failed + other_only + retrieval_only + sorted(effort)
    # A call narrowed by --only writes the judge's gaps for its own questions; one cut by --limit writes none.
    only = {q.strip() for q in (a.only or "").split(",") if q.strip()}
    gaps = [] if a.limit is not None else gap_issues(
        [e for e in events if not only or e.get("qid") in only], cases, a.run.name)
    if gaps:
        print(f"{len(gaps) // 2} term(s) the model does not define, from the judge's model_gap "
              f"(one UNDEFINED-TERM issue each, owner model):")
        # The issue id and its questions only. The diagnosis quotes the term
        # as the judge named it, and the judge holds the golden: this console is
        # the conductor's, so the text stays in the issue event.
        for g in gaps:
            if g["kind"] == "issue":
                print(f"  {g['issue_id']}  {', '.join(g['qids'])}")
    checked = [] if a.limit is not None else checked_model_issues(cases, a.set_dir, a.run, only)
    if checked:
        print(f"{len(checked) // 2} mistake(s) in the model, reported by an agent that checked a golden "
              f"(one WRONG-DEFINITION issue each, owner model)")
        gaps += checked
    if not to_diagnose:
        if gaps:
            mark_passing(gaps, events)
            write_gap_issues(a.run, gaps, only)
        print("no diagnosable failures in this run")
        if gaps:
            say_to_improve(a.run)
        # An empty clusters.jsonl records "diagnosed, nothing to cluster", so
        # the report builder does not refuse a run where everything passed.
        # Only for a whole-run pass: a narrowed one (--only, --limit) did not
        # look at every case, and an existing file keeps its clusters.
        out = a.run / "clusters.jsonl"
        if not (a.only or a.limit is not None) and not out.exists():
            out.write_text("")
        return 0

    art = a.run / "artifacts"
    art.mkdir(parents=True, exist_ok=True)
    extra = (f" + {len(retrieval_only)} that answered correctly without a "
             f"required entity" if retrieval_only else "")
    if other_only:
        extra += f" + {len(other_only)} that failed only in the other run"
    if effort:
        extra += f" + {len(effort)} right but far more effort than the rest"
    print(f"tier 1: {len(failed)} failed dev cases{extra}, {a.model}, "
          f"{a.parallel} at a time  ({len(codes)} codes in the skill)")

    # The matched pairs, if another arm was named. A case this run failed and
    # that arm passed hands the diagnosing agent the one comparison it can
    # never make from a single run: same question, same model, two outcomes.
    other_arm: dict[str, dict[str, Any]] = {}
    if a.compare_run:
        import flip_table
        mine = flip_table.verdicts(a.run)
        for q in other_only:
            v = mine.get(q) or {}
            other_arm[q] = {"arm": a.run.name, "verdict": v.get("verdict"),
                            "finalQuery": v.get("final_query"), "finalGivens": v.get("final_givens")}
        for arm in a.compare_run:
            try:
                theirs = flip_table.verdicts(arm)
            except Exception as exc:                                # noqa: BLE001
                raise SystemExit(f"--compare-run: could not read "
                                 f"{arm}: {exc}")
            label = (json.loads((arm / "run.json").read_text())
                     .get("label") if (arm / "run.json").exists()
                     else arm.name)
            paired = 0
            for q in to_diagnose:
                v = theirs.get(q)
                if v and v.get("passed") and q not in other_only and q not in other_arm:
                    other_arm[q] = {"arm": label, "verdict": v["verdict"],
                                    "finalQuery": v.get("final_query"),
                                    "finalGivens": v.get("final_givens")}
                    paired += 1
            print(f"  --compare-run {label}: {paired} of "
                  f"{len(to_diagnose)} case(s) passed there, so they are "
                  f"diagnosed as matched pairs")

    issues: list[dict[str, Any]] = []
    # The cost cap: no agent starts once the agents have cost it (an agent
    # already running finishes), as run_baseline's --max-cost-usd stops answerers.
    expected, default = estimate(len(to_diagnose), events)
    cap = a.max_cost_usd if a.max_cost_usd is not None else default
    from boxes import measure_rules
    print(f"  {len(to_diagnose) + 1} agent call(s): expected about ${expected:.2f}, each at "
          f"{measure_rules.DIAGNOSE_CALL_ANSWERS:g} times what one answer of this run cost; cost cap ${cap:g}")
    too_much = measure_rules.over_cap(expected, cap, len(to_diagnose) + 1, "agent call", "--limit")
    if too_much:
        # --limit counts questions; the grouping agent is one more call.
        fixes = [f"--limit {max(int(f.split()[1]) - 1, 0)}" if f.startswith("--limit") else f for f in too_much[1]]
        fixes = [f for f in fixes if f != "--limit 0"]
        print(f"refused: the diagnosis {too_much[0]}. Fix: run it again with {' or '.join(fixes)}", file=sys.stderr)
        return 2
    spent, not_started, gate = [0.0], [], threading.Lock()

    def one(q: str) -> dict[str, Any] | None:
        with gate:
            if spent[0] >= cap:
                not_started.append(q)
                return None
        obj = diagnose_one(q, cases[q], arm_of[q][1] if q in arm_of else events, a, art,
                           answered_correctly=q in retrieval_only, effort=effort.get(q),
                           passed_elsewhere=other_arm.get(q))
        with gate:
            spent[0] += float(obj.get("cost_usd") or 0)
        return obj
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(one, q): q for q in to_diagnose}
        for i, f in enumerate(futures.as_completed(fut), 1):
            q = fut[f]
            try:
                obj = f.result()
            except Exception as exc:
                obj = {"qid": q, "error": f"{type(exc).__name__}: {exc}"[:200]}
            if obj is None:
                continue
            issues.append(obj)
            if obj.get("error"):
                print(f"  [{i}/{len(to_diagnose)}] ! {q} {obj['error']}",
                      flush=True)
            else:
                obj["_invalid"] = validate(obj)
                if not obj["_invalid"]:
                    obj.update(diagnose_rules.unprobed(obj))
                tag = "=" if obj.get("_cached") else ("!" if obj["_invalid"] else ".")
                mark = (" (answered correctly)" if q in retrieval_only
                        else " (right, far more effort)" if q in effort else "")
                print(f"  [{i}/{len(to_diagnose)}] {tag} {q}{mark} "
                      f"{obj.get('component')}/{obj.get('primary_code')} "
                      f"-> {obj.get('owner')}"
                      + (f"  [{'; '.join(obj['_invalid'])}]"
                         if obj["_invalid"] else ""), flush=True)

    # A reply off the skill's vocabulary is not grouped: its owner, component
    # or code is not one the skill defines, so a group built on it would carry
    # a cause nobody stated. It stays in the coverage account below, as
    # selected and not diagnosed.
    good = [i for i in issues if not i.get("error") and not i.get("_invalid")]
    invalid = [i for i in issues if not i.get("error") and i.get("_invalid")]
    clusters: dict[str, Any] = {"clusters": []}
    if not_started:
        print(f"\nstopped at the cost cap: the diagnosing agents have cost ${spent[0]:.2f}, at or over "
              f"--max-cost-usd {cap:g}, so {len(not_started)} question(s) were not diagnosed "
              f"({', '.join(sorted(not_started))}) and the diagnoses were not grouped. Fix: eval.py diagnose "
              f"again with a larger --max-cost-usd; a question already diagnosed is read back, not paid for again")
        # A part of a diagnosis is not stored as findings: the run's earlier
        # findings and clusters stay as they were. Its spend is recorded.
        (a.run / "diagnoses.jsonl").write_text("".join(json.dumps(i) + "\n" for i in issues))
        ledger.append_findings(a.run, [ledger.event(
            "diagnoser", model=a.model, manifest=a.manifest if a.role_skills else None,
            cost_usd=round(spent[0], 4), at=ledger.now())])
        print(f"cost ${spent[0]:.2f}")
        return 1
    if good and a.no_cluster:
        # Not grouped: each diagnosis is a finding of its own (diagnose_rules.check_groups makes a group of one
        # for a question no group names), so the loop can act on it.
        clusters["clusters"], _ = diagnose_rules.check_groups([], good)
    if good and not a.no_cluster:
        # The control group. Diagnosis only ever reads failures, so any
        # behaviour common to the whole run looks causal from inside it. On one
        # measured run the largest cluster was built on "substitutes broad
        # enumeration for targeted retrieval", and the enumeration rate was 25%
        # of targets in the failures against 26% in the passes -- identical.
        # What actually separated them was volume, which question difficulty
        # explains at least as well as call style. So the passes go to the
        # clustering agent as a falsifier, measured the same way.
        controls = [behaviour_stats(q, events) for q in passed]
        how = (f"{len(controls)} passing case(s) as controls"
               if len(controls) >= 3 else
               f"only {len(controls)} passing case(s): too few to establish a "
               f"rate, so behavioural clusters stay weakly supported"
               if controls else
               "NO passing cases in this run, so no behavioural cluster can be "
               "falsified here")
        print(f"\ntier 2: clustering {len(good)} diagnoses with "
              f"{a.cluster_model} ({how})")
        clusters = cluster(good, a, a.run, controls=controls,
                           cases=[cases[i["qid"]] for i in good if i.get("qid") in cases])
        # Each diagnosed question in exactly one group, and each group's
        # owner one its members hold (diagnose_rules.check_groups).
        clusters["clusters"], grouping = diagnose_rules.check_groups(clusters.get("clusters") or [], good)
        for line in grouping:
            print(f"  ! grouping: {line}")
        # Count, id and owner only. A root cause is written by an agent that
        # held the goldens, and a figure-only redaction let one through (a golden's
        # date window) on this line. The conductor reads this console.
        for c in clusters.get("clusters", []):
            print(f"  {len(c.get('qids', [])):>2} cases  {c.get('cluster_id')} "
                  f"({c.get('owner')})  {', '.join(c.get('qids') or [])}")

    # One issue per cluster: the cluster is the unit of work, so a per-case
    # issue would enter the same root cause into the backlog six times.
    # `issue_id` is derived from the run and the cluster, never a timestamp, so
    # re-running this script overwrites its own issues instead of duplicating
    # them -- which matters because it appends to a file it may append to again.
    by_qid = {i["qid"]: i for i in good}
    new: list[dict[str, Any]] = []
    for n, c in enumerate(clusters.get("clusters", []), 1):
        qids = [q for q in c.get("qids", []) if q in by_qid]
        if not qids:
            continue
        members = [by_qid[q] for q in qids]
        codes_seen = [m.get("primary_code") for m in members]
        issue_id = f"{a.run.name}:{c.get('cluster_id') or f'cluster-{n}'}"
        new.append(ledger.event(
            "issue", issue_id=issue_id, qids=qids,
            # What the cause is about (a field, a term, a source): with the
            # code, it names the same finding in every run
            # (diagnose_rules.finding_key).
            subject=c.get("subject") or c.get("cluster_id") or f"cluster-{n}",
            primary_code=max(set(codes_seen), key=codes_seen.count),
            contributing_codes=sorted(
                {x for m in members
                 for x in (m.get("contributing_codes") or [])}
                | set(codes_seen)),
            component=c.get("component"), owner=c.get("owner"),
            severity=worst((m.get("severity") for m in members),
                           SEVERITY, "low"),
            confidence=c.get("confidence") or "medium",
            # Worst case across the members, the way `severity` above already
            # aggregates, not `members[0]`. This value now travels to the
            # improve step, so a cluster whose first member happened to be
            # probed must not read as probed when a later one was not: a
            # cluster is `sufficient` only when every member is.
            sufficiency=worst((m.get("sufficiency") for m in members),
                              SUFFICIENCY, "unknown"),
            traceIds=[], diagnosis=c.get("rootCause"),
            evidence=c.get("evidence"),
            # Whether the passes left this the cause; propose_rules reads it.
            standing=diagnose_rules.standing(c),
            diagnosedBy=a.model, clusteredBy=a.cluster_model,
        ))
        new.append(ledger.event("issue_status", issue_id=issue_id,
                                status="open", at=ledger.now()))

    # A narrowed call (--only, --limit) adds to the run's findings and keeps the ones about other questions.
    mark_passing(new + gaps, events, other_only)
    narrowed = set(to_diagnose) | only if (a.only or a.limit is not None) else set()
    ledger.replace_findings(
        a.run, keep=kept_findings(a.run, ledger.read_findings(a.run), narrowed), new=new + gaps)
    (a.run / "diagnoses.jsonl").write_text(
        "".join(json.dumps(i) + "\n" for i in issues))

    # The agent's clusters are the clusters of record, in the file the package
    # builder reads. Until 2026-09-02 only cluster_failures.py wrote this file,
    # so the browsable package always carried the mechanical grouping -- which
    # on both the ecommerce and warehouse-backed runs charged everything to retrieval
    # while the diagnosis beside it said otherwise.
    # Imported, not spelled: this file and `cluster_failures.py` both write
    # `clusters.jsonl`, and when `score_retrieval` renamed the labels these two
    # maps kept the old ones -- so the package's `where_to_fix` column carried
    # "query construction" from here and "delivered, wrong" from the scorer,
    # under one name, with the column's own doc matching neither.
    where = cluster_failures.WHERE_BY_OWNER
    lever = cluster_failures.LEVER_BY_OWNER
    earlier = [] if not narrowed or not (a.run / "clusters.jsonl").is_file() else [
        line for line in (a.run / "clusters.jsonl").read_text().splitlines()
        if line.strip() and not set(json.loads(line).get("qids") or []) & narrowed]
    with (a.run / "clusters.jsonl").open("w") as fh:
        for line in earlier:
            fh.write(line + "\n")
        for n, c in enumerate(clusters.get("clusters", []), 1):
            qids = [q for q in c.get("qids", []) if q in by_qid]
            if not qids:
                continue
            fh.write(json.dumps({
                "clusterId": c.get("cluster_id") or f"cluster-{n}",
                "label": c.get("rootCause") or c.get("cluster_id"),
                "whereToFix": where.get(c.get("owner"), c.get("owner")),
                "component": c.get("component"), "owner": c.get("owner"),
                "lever": lever.get(c.get("owner")),
                "qids": qids,
                "evidence": c.get("evidence"),
                "codes": c.get("codes") or [],
                "proposedEdit": "", "confidence": c.get("confidence"),
                "source": "diagnose",
            }) + "\n")
    ev_path = ledger.findings_path(a.run)

    spend = sum(i.get("cost_usd") or 0 for i in issues) + \
        (clusters.get("_cost_usd") or 0)
    ledger.append_findings(a.run, [ledger.event(
        "diagnoser", model=a.model, manifest=a.manifest if a.role_skills else None,
        cost_usd=round(spend, 4), at=ledger.now())])
    print(f"\n{len(good)}/{len(to_diagnose)} diagnosed, "
          f"{len(clusters.get('clusters', []))} clusters, "
          f"{len(new) // 2} issues in {ev_path}")
    if retrieval_only:
        # Counted apart from the failures on purpose. These answers were
        # RIGHT; what is wrong is that the model did not deliver what they
        # needed and they were right by another route. Folding them into a
        # failure count would misreport the run.
        print(f"  of those, {len(retrieval_only)} answered correctly and are "
              f"diagnosed for a retrieval miss only: "
              f"{', '.join(sorted(retrieval_only))}")
    # What the clusters are silent about. A run that diagnosed 8 of 18
    # non-passing cases reported its six clusters as though they covered the
    # failures, and the exclusions -- five holdout, two near_match, one
    # unparseable diagnoser reply, one lost verdict -- were each individually
    # correct and never added up anywhere. The denominator is every case the
    # run did NOT pass, because that is the number a reader has in mind.
    # `retrieval_only` cases are PASSES and stay out of this denominator: the
    # account answers "what did the clusters not cover, of what did not pass".
    not_passing = len(failed) + sum(len(v) for v in excluded.values())
    # Numerator and denominator must describe the same population. `good` now
    # includes cases that PASSED and were diagnosed for a retrieval miss, and
    # counting those against a non-passing denominator printed "2 of 1 (200%)".
    # They are reported on their own line above instead.
    good_failures = [i for i in good if i.get("qid") in set(failed)]
    # The conductor reads this account, and which line a held-out question is on says how it was answered: it is
    # counted and never named, unless --include-holdout had it diagnosed.
    hidden = {q for q, c in cases.items() if ledger.is_held_out(c)} - set(to_diagnose)
    if not_passing:
        print(f"\ncoverage: {len(good_failures)} of {not_passing} "
              f"non-passing case(s) diagnosed "
              f"({100 * len(good_failures) / not_passing:.0f}%)")
        for why, qids in sorted(excluded.items(),
                                key=lambda kv: (-len(kv[1]), kv[0])):
            print(f"  {len(qids):>3} {why}: {decide_rules.names_of(sorted(qids), hidden)}")
        undiagnosed = len(failed) - len(good_failures)
        if undiagnosed:
            print(f"  {undiagnosed:>3} selected but not diagnosed (the "
                  f"diagnoser errored, its reply did not parse, or it broke the "
                  f"skill's vocabulary)")
    # Below the coverage block and never inside its denominator: these PASSED.
    # Reported all the same, because "2 passing cases carried a retrieval miss
    # and you told me not to look at them" is a thing a reader should see.
    for why, qids in sorted(excluded_passes.items()):
        print(f"\n{len(qids)} passing case(s) kept out of diagnosis -- {why}: "
              f"{decide_rules.names_of(sorted(qids), hidden)}")
    if invalid:
        print(f"{len(invalid)} broke the skill's vocabulary and were not grouped "
              f"(see `_invalid` in diagnoses.jsonl)")
    say_to_improve(a.run)
    print(f"cost ${spend:.2f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
