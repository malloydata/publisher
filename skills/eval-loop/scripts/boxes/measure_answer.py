"""Measure, answer instrument: what a blind answerer did for each item. Stdlib only.

In: the workload's items, which carry no golden, a Subject, and the run
folder the answers go to. Out: a Measurement holding, per item, the question
sent and the answerer's settings (`request`), and what it did (`event`): its
answer text, every query and its final one, the rows that final query
returned when re-executed, its tool calls, how long it took, what it cost,
and any error. It never reads a golden and never scores.

This module is the answerer loop. `answer_all` spawns one blind answerer per
item (`run_answerer`, with its server checks and its cost cap) and saves its
transcript; `recover_voided` answers a voided item once more. Reading a run
back for free is the same loop with `rebuild` set: `capture_answerer` reads
the saved transcript instead of spawning, and `derive_attempt` turns it into
the attempt. `run_baseline.py` is the command over it.
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import copy
import json
import os
import pathlib
import re
import shutil
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from boxes import measure_rules, pin_rules, values
from boxes.measure_search import key_fields_in

import agent_harness  # noqa: E402
import ledger  # noqa: E402
import record_text  # noqa: E402
from agent_harness import build_workspace  # noqa: E402
from check_contamination import check as path_check  # noqa: E402
from ledger import read_jsonl  # noqa: E402
from publisher_rest import as_givens, package_identity  # noqa: E402
from mcp_payload import (doc_tokens, entity_hits, entity_ids, search_targets, search_terms,  # noqa: E402
                         target_shapes)

INSTRUMENT = "answer"
# The run's pins that say how the answerer ran. Score adds the judge's.
SETTINGS = ("answererModel", "answererManifest", "maxTurns", "effort", "target", "retrievalModel",
            "retrievalJudgeModel", "serverRelease")


def _num(x: Any) -> float | None:
    try:
        return None if x in (None, "") or isinstance(x, bool) else float(x)
    except (TypeError, ValueError):
        return None


def _sum(*xs: Any) -> float | None:
    """The numbers that are there, added up; None when none is."""
    have = [n for n in map(_num, xs) if n is not None]
    return sum(have) if have else None


# A name in backticks, as a guide writes a field: `status`, `customers.full_name`.
_BACKTICKED = re.compile(r"`([A-Za-z_][\w.]*)`")


def guide_tokens(transcript: pathlib.Path) -> list[str]:
    """The field-shaped words in every guide the answerer fetched: the text of each `get_skill` result
    in its transcript. A package can ship a guide that names its fields (a package skill), and an
    answerer that read `total_sales` there never has to search for it. The ledger keeps searches and
    queries only, so these words are kept beside them: snake_case words, as a description's are
    (mcp_payload.doc_tokens), and names in backticks. In the order first seen; [] with no transcript."""
    from mcp_payload import _IDENT  # noqa: E402
    if not transcript.is_file():
        return []
    asked: set[str] = set()
    out: dict[str, None] = {}
    for line in transcript.read_text(errors="replace").splitlines():
        try:
            e = json.loads(line)
        except ValueError:
            continue
        content = ((e.get("message") or {}).get("content") if isinstance(e, dict) else None) or []
        for c in content if isinstance(content, list) else []:
            if not isinstance(c, dict):
                continue
            if c.get("type") == "tool_use" and str(c.get("name") or "").endswith("get_skill"):
                asked.add(c.get("id"))
            elif c.get("type") == "tool_result" and c.get("tool_use_id") in asked:
                text = result_text(c)
                for m in [*_IDENT.findall(text), *_BACKTICKED.findall(text)]:
                    out.setdefault(m, None)
    return list(out)


def item_summary(event: dict[str, Any] | None) -> dict[str, Any]:
    """One answer as the history app shows it, stored beside its item: the
    final query and answer, how long it took in seconds and turns, its tool
    calls (the host's count, else its searches and queries added up), what
    the answerer cost, and its tokens (read, cache included, and written).
    None for what the attempt did not record."""
    e = event or {}
    calls = _num(e.get("host_tool_uses"))
    whole = lambda x: None if x is None else int(x)  # noqa: E731
    return {"final_query": record_text.clip("measurement_item", "final_query", e.get("final_query")),
            "answer_text": record_text.clip("measurement_item", "answer_text", e.get("answer_text")),
            "seconds": _num(e.get("wall_seconds")), "turns": whole(_num(e.get("num_turns"))),
            "tool_calls": whole(calls if calls is not None else _sum(e.get("n_get_context"), e.get("n_execute"))),
            "cost_usd": _num(e.get("cost_usd")),
            "input_tokens": whole(_sum(e.get("input_tokens"), e.get("cache_read_tokens"), e.get("cache_write_tokens"))),
            "output_tokens": whole(_sum(e.get("output_tokens")))}


def run_json(run_dir: pathlib.Path) -> dict[str, Any]:
    p = run_dir / "run.json"
    return json.loads(p.read_text()) if p.is_file() else {}


def namespace(run: dict[str, Any], set_dir: pathlib.Path, package: str) -> argparse.Namespace:
    """The few settings `derive_attempt` reads, as a rebuild of this run sets them."""
    target = run.get("target") or "local"
    if target != "local":
        raise ValueError(f"Refused: this run answered against the {target!r} target, and only a local run "
                         "can be read back here (its hosted tool list is not recorded).\n"
                         "Fix: measure a local run.")
    return argparse.Namespace(target=target, package_skills=run.get("packageSkillsMode") or "off",
                              set_dir=pathlib.Path(set_dir), package=package,
                              answerer_skills=run.get("answererSkills") or [], package_skill_names=[],
                              rebuild=True)


# How a query is run again for the server's report of what it reads:
# publisher_rest.timed_query, replaced in tests.
SEND = None
# Where each item's query records are kept beside its transcript, so reading
# the run again asks the server nothing.
QUERIES_FILE = "queries.json"


def _send():
    global SEND
    if SEND is None:
        import publisher_rest  # noqa: E402
        SEND = publisher_rest.timed_query
    return SEND


def serves(subject: values.Subject) -> str | None:
    """None when the subject's server serves the subject's model version, else why not."""
    try:
        import publisher_rest  # noqa: E402
        got = publisher_rest.package_identity(subject.publisher, subject.environment, subject.package)
    except Exception as e:  # noqa: BLE001 -- a server that is down says nothing about any query
        return f"the server did not answer: {e}"[:200]
    have = got.get("sourceContentSha")
    if have != subject.content_hash:
        return f"the server serves model version {str(have)[:12]}, not the subject's {subject.content_hash[:12]}"
    return None


def query_records(att: dict[str, Any], subject: values.Subject, d: pathlib.Path,
                  unserved: str | None) -> list[dict[str, Any]]:
    """Every query the answerer ran, in order, as a record (measure_rules.query_record).

    The MCP result carries no report of what a query reads, so each query is
    run again over REST on the subject's model, read from QUERIES_FILE when an
    earlier reading kept it. `unserved` says why the server cannot be asked
    (`serves`); each record is then kept with `known` False. The record's
    failure is the agent's own call's, not the run again's."""
    cache_f = d / QUERIES_FILE
    try:
        cache = json.loads(cache_f.read_text())
    except (OSError, ValueError):
        cache = {}
    if cache.get("content_hash") != subject.content_hash:
        cache = {"content_hash": subject.content_hash, "reports": {}}
    runs = [c for c in att.get("calls") or [] if c.get("tool") == "execute_query" and c.get("query")]
    final_at = max((i for i, c in enumerate(runs) if c["query"] == att.get("final_query")), default=None)
    out, asked = [], False
    for i, c in enumerate(runs):
        mp = c.get("modelPath") or att.get("final_model_path") or subject.model_path
        key = json.dumps([c["query"], mp, c.get("givens") or None], sort_keys=True)
        report = cache["reports"].get(key)
        if report is None and unserved is None:
            got = _send()(subject.publisher, subject.environment, subject.package, mp, c["query"],
                          givens=c.get("givens") or None)
            report = {"path": got.get("path")} if got.get("path") else {}
            cache["reports"][key] = report
            asked = True
        out.append(measure_rules.query_record(report, query=c["query"], seq=i + 1, model_path=mp,
                                              givens=c.get("givens"), error=c.get("error"), final=i == final_at))
    # The records beside the reports, so a reader of the run folder (eval-diagnose's evidence) reads the
    # queries that were run without asking the server.
    if asked or cache.get("records") != out:
        cache["records"] = out
        try:
            cache_f.write_text(json.dumps(cache, indent=1))
        except OSError:
            pass
    return out


def recorded_attempts(run_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Each item's attempt event as the run recorded it. A transcript read
    back has no wall time and no hash of the question the run asked, so the
    run's own attempt event is the only place they are kept."""
    p = run_dir / "events.jsonl"
    return {e["qid"]: e for e in (ledger.read_jsonl(p) if p.is_file() else []) if e.get("kind") == "attempt"}


def refuse_goldens(items: list[dict[str, Any]]) -> None:
    """Measure is handed items, never cases: an item that carries a golden
    field is refused before anything is read or spawned."""
    leaked = {it.get("qid"): key_fields_in(it) for it in items if key_fields_in(it)}
    if leaked:
        qid, fields = next(iter(leaked.items()))
        raise ValueError(f"Refused: Measure was handed a golden. Item {qid} carries {', '.join(fields)}. "
                         "Fix: build the items with pin.item_of, which keeps only workload fields.")


def measure_run(run_dir: pathlib.Path, items: list[dict[str, Any]], subject: values.Subject,
                workload_id: str, set_dir: pathlib.Path) -> values.Measurement:
    """Every item, read back from the run's saved transcripts. An item with
    no transcript is recorded with an error and no event, so Score still
    sees it. Refuses an item that carries a key field, and a run whose
    recorded model is not the subject's."""
    refuse_goldens(items)
    run_dir = pathlib.Path(run_dir)
    run = run_json(run_dir)
    if not run:
        raise ValueError(f"Refused: {run_dir} holds no run.json, so it is not a finished run.\n"
                         f"Fix: name a run folder that run_baseline.py wrote.")
    served = run.get("packageSha")
    if served and served != subject.content_hash:
        raise ValueError(f"Refused: {run_dir.name} answered from content {served[:12]}, not the subject's "
                         f"{subject.content_hash[:12]}.\nFix: pin the subject that run measured.")
    a = namespace(run, set_dir, subject.package)
    settings = {k: run.get(k) for k in SETTINGS}
    recorded = recorded_attempts(run_dir)
    art = run_dir / "artifacts"
    out = []
    unserved: str | None = "not asked yet"
    for it in items:
        qid = it["qid"]
        request = {"question": it.get("question"), "settings": settings}
        d = art / qid
        if not (d / "answerer.jsonl").is_file():
            out.append({"qid": qid, "request": request, "event": None, "latency_s": None,
                        "error": "no saved transcript"})
            continue
        # Only the qid and the question: what the answerer was given. With
        # `rebuild` set, run_answerer reads the saved transcript, as a run does.
        case = {"qid": qid, "question": it.get("question")}
        att = run_answerer(case, a, art)
        was = recorded.get(qid) or {}
        if att.get("wall_seconds") is None:
            att["wall_seconds"] = was.get("wall_seconds")
        if was.get("question_sha"):
            att["question_sha"] = was["question_sha"]
        att["rows"] = predicted_rows(case, att, art)
        # Each query it ran, with what it read (ME1). The server is asked once whether it serves this model.
        if unserved == "not asked yet":
            unserved = serves(subject) if any(c.get("tool") == "execute_query" for c in att.get("calls") or []) \
                else "not asked yet"
        att["query_records"] = query_records(att, subject, d, None if unserved == "not asked yet" else unserved)
        # Where the transcript was read from: the judge's saved replies sit beside it.
        att["artifacts"] = str(art)
        # The field names of every guide the answerer fetched: Score says when a field no search
        # returned was named there.
        att["guide_tokens"] = guide_tokens(d / "answerer.jsonl")
        out.append({"qid": qid, "request": request, "event": att, "latency_s": att["wall_seconds"],
                    "error": att.get("error")})
    return values.Measurement(
        instrument=INSTRUMENT, workload_id=workload_id, subject_id=subject.id,
        search_mode=subject.search_mode, started_at=run.get("started") or "", ended_at=ledger.now(),
        finished=not any(measure_rules.void_kind(i["event"] or {"error": i["error"]}) for i in out),
        # `index`: the state of the search index the run answered on (run.json `searchIndex`), when it kept one.
        items=out, settings={**settings, "run": run_dir.name,
                             **({"index": run["searchIndex"]} if run.get("searchIndex") else {})})


ANSWER_TOOLS = ("mcp__publisher__get_context",
                "mcp__publisher__execute_query",
                "mcp__publisher__search_malloy_docs")


# Granted on top of ANSWER_TOOLS only to the `--package-skills=tool` arm, and
# denied everywhere else, so the one divergence from the hosted default is
# explicit and local to that arm.
TOOL_ARM_TOOLS = ("mcp__publisher__get_skill",)


# Publisher tools the answerer must NOT hold. `--allowedTools` grants
# permission, it does not restrict availability, so the allow list above was
# granted while every one of this server's tools (PUBLISHER_MCP_TOOLS) was
# offered. Two of the extras undo the measurement:
#
#   search_database_schema  finds the raw table behind a gap in the model,
#                           which is the proxy ANSWER_PROMPT tells the answerer
#                           not to substitute. An answer routed through it is
#                           not an answer about the model.
#   reload_package          recompiles the package mid-attempt, so the model
#                           under measurement is not the one the run pinned.
#
#   compile_model           authoring surface.
#   get_workflow            adopting a package workflow changes what the answerer
#                           is told to do; the run measures the model, not a brief.
#   get_skill_set           reading a named skill set does the same: it hands the
#                           answerer guidance the run did not pin.
#
# `get_status` and `list_packages` reveal the other packages on the server and
# are no use to an answerer given its scope in the prompt.
#
#   report_api              a second query path, under REST rules rather than
#                           execute_query's; its answer is not one about the model.
#   show_report             draws a panel for a person; a headless answerer gets
#   list_reports            only text, and report titles and descriptions are
#                           discovery outside get_context, the thing measured.
#
# Enumerated, because deny beats allow: naming the server (`mcp__publisher`,
# or `mcp__publisher__*`) removes ALL of its tools including the ones wanted,
# verified 2026-09-08.
ANSWER_DENIED = ("mcp__publisher__compile_model",
                 "mcp__publisher__get_workflow",
                 "mcp__publisher__get_skill_set",
                 "mcp__publisher__search_database_schema",
                 "mcp__publisher__reload_package",
                 "mcp__publisher__get_status",
                 "mcp__publisher__list_packages",
                 "mcp__publisher__list_reports",
                 "mcp__publisher__show_report",
                 "mcp__publisher__report_api")


# get_context and executeQuery results arrive as "[Resource from publisher at
# <uri>] {json}". Nothing else in the payload is machine-readable.
RESOURCE = re.compile(r"\[Resource from publisher at [^\]]+\]\s*(\{.*)", re.S)


def usage_fields(usage: dict[str, Any] | None) -> dict[str, Any]:
    """The four token counts a run needs to reprice itself from its own ledger.

    `cost_usd` comes from the CLI's `total_cost_usd`, which already prices cache
    reads and writes at their rates, so the total was always right. What was
    missing was the breakdown that could reproduce it: `cache_creation_input_tokens`
    was never captured, and on one analysed run cache writes were 44% of the
    agent's cost -- the single largest line. The ledger held the right total and
    an incomplete account of it.

    Read `input_tokens` with care. It is only the tokens after the last cache
    breakpoint. One run recorded 224 of them for 24 questions, beside 2.4M cache
    reads; the 224 is not the context volume, and nothing that reports it
    without the cache columns beside it is telling the truth about size.
    """
    u = usage or {}
    return {"input_tokens": u.get("input_tokens"),
            "output_tokens": u.get("output_tokens"),
            "cache_read_tokens": u.get("cache_read_input_tokens"),
            "cache_write_tokens": u.get("cache_creation_input_tokens")}


# A tool result too large for the model's context is not returned inline: the
# host writes it to a file and hands back a notice naming the path. The
# ANSWERER is unaffected -- it reads the file and carries on -- but the notice
# is not JSON, so this module parsed nothing and recorded an empty entity list.
# An empty list is not "nothing came back"; it scores as a total retrieval miss
# on a call that returned a full response, and a run then reports a recall it
# did not measure. Seen twice in one arm: 86.4% printed against 95% actual, and
# diagnose went on to explain the phantom miss with an index-readiness story
# that was not true.
# One note, one regex, one reader. The CLI names the file it spilled a result
# to in two spellings ("<persisted-output> ... Full output saved to: <path>" and
# "Output has been saved to <path>.txt."), sometimes with a colon, sometimes
# with a trailing period. Two regexes and two readers for this one concept
# handled those differently, and a rebuild after the CLI's temporary file was
# gone matched one, missed the other, and scored the call as zero entities.
# Only the CLI's own note counts, in either of its spellings, and only a
# .json or .txt path: a looser "saved to|written to" also matched a source doc
# that said "nightly extract is written to /etc/hosts" inside an ordinary JSON
# result, replaced the result with that file, and scored the call as zero.
SAVED_TO = re.compile(
    r"(?:<persisted-output>.*?Full output saved to|Output has been saved to):?"
    r"\s+(/[^\s'\"]+?\.(?:json|txt))\.?(?=\s|$)", re.S)


def saved_result(text: str) -> tuple[pathlib.Path | None, str | None]:
    """(path, body) for a result the host spilled to a file.

    (None, None) when the text names no file; (path, None) when it names one
    that cannot be read, which is the ordinary state of a rebuild since the
    CLI's tool-results/ files are temporary; (path, body) when it can. Only
    ever reads a path the host itself named in the result it returned.
    """
    m = SAVED_TO.search(text or "")
    if not m:
        return None, None
    path = pathlib.Path(m.group(1))
    try:
        return path, path.read_text()
    except OSError:
        return path, None


def offloaded_json(text: str) -> dict[str, Any] | None:
    """The response body a host spilled to a file, read back, or None."""
    _, body = saved_result(text)
    return resource_json(body) if body is not None else None


def resource_json(text: str) -> dict[str, Any] | None:
    """The machine-readable part of a tool result. Publisher wraps it in a
    '[Resource from publisher at ...]' preamble; a hosted MCP may return
    the JSON body directly, so a bare parse is the fallback."""
    m = RESOURCE.search(text or "")
    if m:
        try:
            return json.loads(m.group(1))
        except json.JSONDecodeError:
            return None
    s = (text or "").strip()
    if s.startswith("{"):
        try:
            parsed = json.loads(s)
            return parsed if isinstance(parsed, dict) else None
        except json.JSONDecodeError:
            return None
    return None


# What an answerer is allowed to hold, checked against what the host actually
# granted. A deny-list alone cannot hold this line: the host ships new tools,
# and each one would arrive silently enabled. The CLI announces its real
# toolset in the `init` event, so the run reads it back and treats anything
# unexpected as a breach of isolation rather than trusting the flags took.
ANSWERER_ALLOWED = {"Read", "Skill", "Glob", "Grep", "TodoWrite",
                    "AskUserQuestion", "ExitPlanMode", "EnterPlanMode"}


def used_tools(events: list[dict[str, Any]]) -> set[str]:
    """Every tool the answerer actually invoked, by the name the CLI used."""
    return {c["name"] for e in events if e.get("type") == "assistant"
            for c in (e["message"].get("content") or [])
            if c.get("type") == "tool_use" and c.get("name")}


def isolation_breaches(events: list[dict[str, Any]],
                       mcp_tools: tuple[str, ...]) -> list[str]:
    """Tools the answerer held that it should not have, plus any MCP server
    that failed. Both make an attempt unusable as evidence: the first because
    the answer may not have come through the model, the second because a
    refusal caused by a dead server is not a fact about the model.

    On the MCP surface this reports what the answerer CALLED, not what it was
    offered, and the difference is deliberate. A tool merely granted and never
    touched did not contaminate an answer, and `breaches` is not a soft signal:
    a non-empty list voids the verdict downstream. The grant side is closed
    where it can be -- `ANSWER_DENIED` removes the off-list Publisher tools
    from the local arm outright -- and on the platform arm the hosted server's
    surface is not ours to enumerate, so a call to something off-list is the
    honest place to catch it.

    It used to end in `and not t.startswith("mcp__")`, exempting the whole MCP
    category from even the call check, on the assumption that
    `--strict-mcp-config` confined MCP to the configured server. That
    assumption was false twice over: the flag was passed only when a config
    accompanied it, so an account's own connectors arrived as `mcp__*` and were
    exempted by name; and this server offers every tool in PUBLISHER_MCP_TOOLS
    where the answerer is allowed ANSWER_TOOLS (and TOOL_ARM_TOOLS on one arm)."""
    init = next((e for e in events
                 if e.get("type") == "system" and e.get("subtype") == "init"),
                None)
    if init is None:
        return ["no init event: cannot verify what the answerer held"]
    granted = set(init.get("tools") or [])
    allowed = ANSWERER_ALLOWED | set(mcp_tools) | {
        t.split("__")[-1] for t in mcp_tools}
    unexpected = sorted(t for t in granted
                        if t not in allowed and not t.startswith("mcp__"))
    out = [f"host tool available to the answerer: {t}" for t in unexpected]
    out += [f"answerer called an MCP tool outside its allow list: {t}"
            for t in sorted(used_tools(events))
            if t.startswith("mcp__") and t not in allowed]
    out += [f"mcp server {s.get('name')!r} {s.get('status')}"
            for s in (init.get("mcp_servers") or [])
            if s.get("status") != "connected"]
    return out


def path_breaches(events: list[dict[str, Any]],
                  set_dir: pathlib.Path, package: str | None = None,
                  model_path: str | None = None) -> list[str]:
    """Host tool uses that touched the eval set or a gold path.

    `isolation_breaches` checks what the answerer was GRANTED; this checks
    what it DID. A skills-loaded answerer legitimately holds Read/Glob/Grep,
    so the grant check alone would pass an answerer that grepped the gold
    file. `check_contamination.check` has carried the path rules since the
    loop was written and had no caller until 2026-09-01.
    """
    uses = []
    for e in events:
        if e.get("type") != "assistant":
            continue
        for c in e["message"].get("content") or []:
            if c.get("type") == "tool_use":
                uses.append({"name": c["name"], "input": c.get("input") or {}})
    # Absolute, always: passed `--set .`, a relative path becomes the needle "."
    # and matches every tool input, voiding every verdict in the run.
    # With the package under test named, a call that names another package,
    # the history package (where the goldens live) or a stored table voids
    # the attempt too. With its model path named, a file tool that reads the
    # model file does (eval-answer's checklist, item 2).
    r = path_check({"tool_uses": uses}, eval_paths=[str(set_dir.resolve())], target_package=package,
                   model_path=model_path)
    return list(r["reasons"])


def result_text(block: dict[str, Any]) -> str:
    """The text of one tool_result block, with a spilled result read back.

    Above a size the CLI decides, a tool result reaches the answerer as a note
    naming a file plus a 2 KB preview. Measured on the first arm against a real
    model, 14 of 74 get_context results (53 to 70 KB each) arrived that way and
    the answerer followed the path with Read every time. Reading the note as
    the payload scored those calls as zero entities delivered. When the file is
    still there its content is the result; when it is gone (the CLI's
    tool-results/ files are temporary, so a later rebuild always lands here)
    the note comes back unchanged and the caller records the call as
    unmeasured through `saved_result`, never as zero. Text that already parses
    as a result is returned as it is, whatever paths it mentions.
    """
    text = _raw_result_text(block)
    if resource_json(text) is not None:
        # Already a result. A note naming a file is looked for only when the
        # text is not one, so a doc string that mentions a real path inside a
        # JSON result is never read in its place.
        return text
    _, body = saved_result(text)
    if body is None:
        return text
    try:
        blocks = json.loads(body)
    except json.JSONDecodeError:
        return body
    if isinstance(blocks, list):
        return "\n".join(b.get("text", "") for b in blocks
                         if isinstance(b, dict) and b.get("type") == "text")
    if isinstance(blocks, dict) and blocks.get("type") == "text":
        return blocks.get("text", "")
    return body


def _raw_result_text(block: dict[str, Any]) -> str:
    c = block.get("content")
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        return "\n".join(x.get("text", "") for x in c if isinstance(x, dict))
    return ""


ANSWER_PROMPT = """You are answering a business question against a published Malloy semantic model.

Environment: {environment}
Package: {package}

Question: {question}

Query only package "{package}" in environment "{environment}": name them on
every get_context and execute_query call. Do not query any other package, even
if get_context suggests one.

Use get_context to find the entities you need, then execute_query to run a
Malloy query against the model. Base the answer only on what the model
returns. If the model genuinely cannot answer the question, say so plainly and
name the specific data that is missing rather than substituting a proxy.

Finish with the number or rows you found, and the final Malloy query you ran."""


PLATFORM_PROMPT = """You are answering a business question against a published Malloy semantic model served by a hosted platform.

Organization: {environment}
Workspace: {package}
{scope_line}
Question: {question}

Use get_context to find the entities you need, then execute_query to run a
Malloy query against the model. Base the answer only on what the model
returns. If the model genuinely cannot answer the question, say so plainly and
name the specific data that is missing rather than substituting a proxy.

Finish with the number or rows you found, and the final Malloy query you ran."""


# A workspace can serve many packages -- a personal workspace serves every
# package the user can read -- and the same environment often holds an old and
# a new package with near-identical entities. Unscoped, the run also measures
# whether retrieval picks the right package, which is a different question
# from whether the model answers. So the answerer is told the one package the
# run is about and asked to pass it as an explicit scope on every call.
SCOPE_LINE = """
This run is about one package only: environment "{env}", package "{pkg}".
Pass scopes=[{{"environment": "{env}", "package": "{pkg}"}}] on every
get_context call, and environment="{env}", package="{pkg}" on every
execute_query call. Do not query any other package, even if get_context
suggests one.
"""


# The same instruction with the version carried on both calls. Omitting it does
# not mean "no version": both tools document the omitted case as the PINNED
# version, so an unversioned call answers from whatever the workspace serves
# right now, and a run that publishes mid-flight measures two builds under one
# label.
SCOPE_LINE_VERSIONED = """
This run is about one package at one version only: environment "{env}",
package "{pkg}", version "{version}".
Pass scopes=[{{"environment": "{env}", "package": "{pkg}", "version": "{version}"}}]
on every get_context call, and environment="{env}", package="{pkg}",
version="{version}" on every execute_query call. The version is not optional
here: omitting it answers from whatever version the workspace serves now, which
is not necessarily the one this run is about. Do not query any other package or
version, even if get_context suggests one.
"""


def givens_line(case: dict[str, Any]) -> str:
    """What an agent asking a question's searches and queries is told of the caller: the case's `givens`,
    which a real host sets from who is asking. Empty for a question that has none."""
    g = as_givens(case.get("givens"))
    return (f"\n\nThis question is asked by a caller with these givens: {json.dumps(g, ensure_ascii=False)}. Pass "
            f"them as `givens`, unchanged, on every call to a tool that takes them.") if g else ""


def server_alive(a: argparse.Namespace) -> bool:
    """Is the thing the answerer is about to talk to actually up?

    A dead Publisher returns an empty body that the answerer reads as a bad
    answer and the judge scores as a miss (Publisher's own friction log, item
    7; a past run's server died mid-session and a raw probe caught it,
    not the harness). So every attempt asks first. Local: the server's status,
    whose `bootId` must be the one the run began with (`a.boot_id`): another
    server on the port stops the run (pin_rules.other_server).
    Platform: any HTTP answer from the MCP URL -- it says 405 to a bare GET,
    which is fine; refusal or timeout is not.
    """
    url = (a.mcp_url if a.target == "platform"
           else a.publisher.rstrip("/") + "/api/v0/status")
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="GET"),
                                    timeout=8) as r:
            body = r.read() if a.target != "platform" else b""
    except urllib.error.HTTPError as e:
        return e.code < 500
    except Exception:  # noqa: BLE001 -- refused, reset, timed out
        return False
    try:
        now = json.loads(body).get("bootId")
    except (ValueError, AttributeError):
        now = None
    other = pin_rules.other_server(a.publisher, getattr(a, "boot_id", None), now)
    if other:
        raise SystemExit(f"stopped: {other}")
    return True


class ModelMoved(Exception):
    """The model changed under the run: the call this was raised before was not made."""


def served_moved(a: argparse.Namespace) -> str | None:
    """Why the server no longer serves what it did when this run began (`a.served_at_start`), or None. Asked
    before each paid call, so a run that can have no one model to report stops paying. A run R conducts is
    refused at its end for any new load (record.moved_during), so any new load stops it; another run is stopped
    by other content only. None when the server does not say, and for a host, which serves a pinned version."""
    was = getattr(a, "served_at_start", None) or {}
    if not was or a.target == "platform":
        return None
    now = package_identity(a.publisher, a.environment, a.package)
    keys = ("sourceContentSha", *(("servedRevision",) if getattr(a, "conducted", False) else ()))
    moved = [k for k in keys if was.get(k) and now.get(k) and now[k] != was[k]]
    if not moved:
        return None
    return (f"the server loaded {a.package} again while the run was answering ("
            + ("another model" if "sourceContentSha" in moved else "the same model, a new load") + ")")


def wait_alive(a: argparse.Namespace, tries: int = 3, pause: float = 10.0) -> bool:
    for i in range(tries):
        if server_alive(a):
            return True
        if i < tries - 1:
            time.sleep(pause)
    return False


def retrieval_models(payload: Any) -> dict[str, Any]:
    """The models a `get_context` answer says made it, as recorded per call.

    `retrieval_model` is the embedding model and its width, `judge_model` the
    retrieval judge's (`off` when none ran, `failed` when its call failed).
    Both are absent on a server that predates them, and on a listing.
    """
    if not isinstance(payload, dict):
        return {}
    return {k: payload[k] for k in ("retrieval_model", "judge_model")
            if payload.get(k) is not None}


def named_query(inp: dict[str, Any]) -> str | None:
    """`queryName` (+ optional `sourceName`) as the Malloy it stands for.

    execute_query accepts a named view or query as an alternative to ad-hoc
    Malloy. This harness stores query TEXT, so the named form is rendered rather
    than kept structurally: `run: source -> view` for a view on a source, and
    `run: name` for a model-level named query. That keeps `final_query`
    re-executable and gives the judge something to read.
    """
    name = inp.get("queryName") or inp.get("query_name")
    if not name:
        return None
    source = inp.get("sourceName") or inp.get("source_name")
    return f"run: {source} -> {name}" if source else f"run: {name}"


# Malloy in a fenced block, which is how an answerer presents the query it
# says it ran. Language tag optional, because answerers write both.
_FENCE = re.compile(r"```(?:malloy)?\s*\n(.*?)```", re.S | re.I)


def _norm(q: str) -> str:
    """One spelling for one query. Malloy takes a newline OR a semicolon
    between clauses; the executed query (one line in the tool call) carries
    semicolons and the block the answer prints carries newlines, so the two
    never compared equal and `declared` never fired -- the harness fell through
    to `last_ok` and re-executed a probe. On one acceptance arm that read a
    model edit as a regression: the answer led with the filtered figure and
    the harness graded the unfiltered probe it ran afterwards.

    Only a `;` outside a string literal is a clause separator, and the lexer's
    other two rules are honoured too: inside a string a backslash escapes the
    next character (`'O\\'Brien'` does not end at the escaped quote), and
    outside one `--` or `//` starts a comment that runs to the end of the line
    (an apostrophe in it opens no string). Without those, an escaped quote or a
    comment apostrophe made the printed form and the executed form normalise
    differently, and the harness graded the probe query instead."""
    out: list[str] = []
    quote: str | None = None
    q = q or ""
    i, n = 0, len(q)
    while i < n:
        ch = q[i]
        if quote:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(q[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        elif q.startswith("--", i) or q.startswith("//", i):
            j = q.find("\n", i)
            j = n if j < 0 else j
            out.append(q[i:j])
            i = j
            continue
        elif ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
        elif ch == ";":
            out.append(" ")
        else:
            out.append(ch)
        i += 1
    return " ".join("".join(out).split())


def _model_path_of(query: str, runs: list[dict[str, Any]]) -> str | None:
    """The file the picked query ran against, or None if the call named none.

    None is the honest answer for a call that left `modelPath` off: the server
    resolved it from its own default, so the run's own default, which the
    re-execution falls back to, is a closer guess than a file some other call
    named. A query run more than once takes the file that ANSWERED it -- a
    retry after "Reference to undefined object" is usually the same query
    against a different file, and the one that errored reproduces the error.
    """
    hits = [c for c in runs if _norm(c.get("query") or "") == _norm(query)]
    ok = [c for c in hits if not c.get("error")]
    return next((c.get("modelPath") for c in reversed(ok or hits)), None)


def _givens_of(query: str, runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The givens of the call `_model_path_of` would pick for this query.

    Same rule, same reason: the givens and the file are facts about ONE call,
    so a probe's givens never get paired with the answer's query.
    """
    hits = [c for c in runs if _norm(c.get("query") or "") == _norm(query)]
    ok = [c for c in hits if not c.get("error")]
    return next((c.get("givens") for c in reversed(ok or hits)), None)


def result_rows(payload: Any) -> list[Any] | None:
    """The rows of one execute_query result as the transcript stored it, or
    None when it holds none this reader knows: Publisher's MCP result carries
    `rows`; a REST-shaped one carries them as a JSON string in `result`."""
    if not isinstance(payload, dict):
        return None
    rows = payload.get("rows")
    if isinstance(rows, list):
        return rows
    res = payload.get("result")
    if isinstance(res, str):
        try:
            res = json.loads(res)
        except ValueError:
            return None
    return res if isinstance(res, list) else None


def _holders(results: list[tuple[str, Any]] | None, answer_text: str) -> dict[str, list[Any]]:
    """{normalised query: its rows} for each query whose own stored result
    holds the figure the answer leads with (measure_rules.lead_figure). A
    query run more than once is read by the last result the server gave it."""
    lead = measure_rules.lead_figure(answer_text)
    last = {_norm(q): rows for q, rows in results or [] if isinstance(rows, list)}
    return {q: rows for q, rows in last.items() if measure_rules.holds_figure(rows, lead)}


def pick_final_query(queries: list[str], calls: list[dict[str, Any]],
                     answer_text: str, results: list[tuple[str, Any]] | None = None
                     ) -> tuple[str | None, str | None, str | None]:
    """The query the answer rests on, how that was decided, and its model file.

    The last query run is the obvious choice and the wrong one: an answerer
    that computes its result and then runs a small probe to sanity-check a date
    range ends on the probe, and re-executing THAT produces rows the answer
    never claimed. The last query PRINTED is wrong too, when the answer prints
    two: paid run 8's answer led with the model's figure, printed the query
    behind it, then printed a "realised revenue" variant, and the judges were
    handed the variant's rows as the answer's result.

    The rule is Measure's (measure_rules.rests_on, FINAL_QUERY_SOURCES).
    `results` are (query, rows) for each call the server answered, as the
    transcript stored them: when the answer leaves a choice, the query whose
    own result holds the figure the answer leads with is the one it rests on
    (`lead_figure`). Nothing is run to decide. Otherwise, in order of how much
    the answerer told us:

    `declared`  the query it printed at the end of its answer, when that is one
                it actually ran (the prompt asks for exactly this)
    `last_ok`   the last one the server answered without an error
    `last`      the last one it ran, when nothing else narrows it

    The model file comes back WITH the query because they are one fact about
    one call. Choosing it separately -- the last modelPath seen anywhere in the
    transcript -- pairs the answer's query with a probe's file the moment those
    are different calls, and a package holds many model files, so a source does
    not resolve outside the one that declares it. The re-execution then reports
    `Reference to undefined object` for a source that plainly exists, the judge
    is handed an empty prediction, and the case scores as a model failure.
    """
    if not queries:
        return None, None, None
    runs = [c for c in calls
            if c.get("tool") == "execute_query" and c.get("query")]
    ran = {_norm(q): q for q in queries}
    printed = [_norm(b) for b in _FENCE.findall(answer_text or "") if _norm(b) in ran]
    answered = [_norm(c["query"]) for c in runs if not c.get("error")]
    pick, how = measure_rules.rests_on(printed, answered, _holders(results, answer_text))
    if pick is None:
        return queries[-1], "last", _model_path_of(queries[-1], runs)
    if how == "last_ok":
        # The call itself, so its own model file comes with it, named or not.
        c = next(c for c in reversed(runs) if not c.get("error"))
        return c["query"], how, c.get("modelPath")
    # The text as it ran, not as the answer printed it: the last call of that text.
    hit = next((c["query"] for c in reversed(runs) if _norm(c["query"]) == pick), ran[pick])
    return hit, how, _model_path_of(hit, runs)


def lead_queries(final_query: str | None, results: list[tuple[str, Any]] | None,
                 answer_text: str) -> list[dict[str, Any]]:
    """The other queries the answer ran whose own stored result holds the
    figure the answer leads with: each its text and its first rows
    (measure_rules.LEAD_ROWS_KEPT), newest first. Score shows the judge one
    when the rows it re-runs do not hold that figure."""
    held = _holders(results, answer_text)
    text = {_norm(q): q for q, _ in results or []}
    mine = _norm(final_query or "")
    out = [{"query": text[q], "rows": rows[:measure_rules.LEAD_ROWS_KEPT]}
           for q, rows in held.items() if q != mine]
    return out[::-1][:measure_rules.LEAD_QUERIES_KEPT]


def _strip_v(version: str | None, label: str) -> tuple[str | None, list[str]]:
    """`v0.0.58` -> `0.0.58`, with a note saying so.

    The tools say not to prefix, and a `v` reaches the API as part of the name.
    Normalised rather than refused: it is a typing habit, not an ambiguity.
    `vnext` is left alone -- only a `v` in front of a digit is the habit.
    """
    if version and version.startswith("v") and version[1:2].isdigit():
        return version[1:], [f"{label} {version!r} has a leading 'v'; using "
                             f"{version[1:]!r}, which is what the API expects"]
    return version, []


def parse_scope(scope: str, target_version: str | None
                ) -> tuple[str, str, str | None, list[str]]:
    """`environment/package[@version]` -> (env, pkg, version, notes).

    The version matters more than it looks. Both hosted tools take one and both
    document the same default: omitted means the PINNED version, which is
    whatever the workspace serves at the moment of the call. A run that records
    `targetVersion: 0.0.58` while its calls omit the version is not measuring
    0.0.58, it is measuring whatever was current, and the two differ the moment
    anyone publishes. So the version reaches every call rather than only
    `run.json`.

    `--target-version` is already required for a platform target, so it supplies
    the version when the scope does not carry one and every platform run is
    pinned without anyone opting in. A scope that names a DIFFERENT version is a
    contradiction rather than an override: two pins in one run, and no way to
    tell which the answers came from.
    """
    notes: list[str] = []
    fix = ("Fix: --scope samples/ecommerce@0.0.58 (the @version may be omitted "
           "when --target-version carries it)")
    if "/" not in scope:
        raise SystemExit(f"Invalid --scope {scope!r}: expected "
                         f"environment/package[@version], found no '/'. {fix}")
    env, rest = scope.split("/", 1)
    pkg, at, version = rest.partition("@")
    if not env.strip() or not pkg.strip():
        raise SystemExit(f"Invalid --scope {scope!r}: expected "
                         f"environment/package[@version], and neither part may "
                         f"be empty. {fix}")
    version = version.strip()
    # Refused, not shrugged off. A trailing `@`, or a second one, is a typo, and
    # both used to sail through: the platform guard only asked whether the string
    # CONTAINED an '@', so `env/pkg@` satisfied it and then resolved to no
    # version at all -- an unpinned run wearing a pinned run's guard.
    if at and not version:
        raise SystemExit(f"Invalid --scope {scope!r}: a trailing '@' with no "
                         f"version after it. Drop the '@', or name the "
                         f"version. {fix}")
    if "@" in version:
        raise SystemExit(f"Invalid --scope {scope!r}: more than one '@', so "
                         f"{version!r} is not a version. {fix}")
    version = version or None
    # BOTH spellings, and before the comparison below. Normalising only the
    # scope's copy broke the two shapes at once: `@v0.0.58` with
    # `--target-version v0.0.58` compared '0.0.58' against 'v0.0.58' and refused
    # a run over two spellings of one version, and `--target-version v0.0.58`
    # with no @version in the scope reached the tools with the 'v' still on --
    # a run that looks pinned resolving against a version name the API does not
    # carry, which is the one thing this normalisation exists to prevent.
    raw_version, raw_target = version, target_version
    version, note = _strip_v(version, "--scope version")
    notes += note
    target_version, note = _strip_v(target_version, "--target-version")
    notes += note
    if version and target_version and version != target_version:
        # Quote what was TYPED. Reporting the normalised scope version told a
        # user who wrote `@v0.0.58` that their scope said `@0.0.58`, so the
        # message named two strings neither of which was theirs.
        raise SystemExit(
            f"--scope pins @{raw_version} and --target-version says "
            f"{raw_target}; they must agree, or the run cannot say which "
            f"version its answers came from")
    version = version or target_version
    return env.strip(), pkg.strip(), version, notes


# The transcript line a rebuilt transcript carries to declare what its source
# could and could not record. Absent from anything the CLI produces, so its
# absence is the spawned case and needs no flag.
PROVENANCE = "provenance"


# A server that never answered. Returned instead of an attempt so the caller can
# tell "the environment failed" from "the agent answered badly", which is the
# distinction `skill:eval-loop` stops a run over.
SERVER_DEAD = "server_dead"


MAX_PRIOR = measure_rules.MAX_PRIOR


def replay_prior(case: dict[str, Any], a: argparse.Namespace, work: str, mcp: str,
                 d: pathlib.Path, prompt: str) -> tuple[str | None, str]:
    """Answer a follow-up's earlier questions first, in one session.

    A production follow-up ("all summers, year over year") was asked after
    other questions, and the agent answering it already knew the model from
    them. So the earlier questions (`context.priorQuestions`, at most
    MAX_PRIOR) are put to the same answerer first, the first with the full
    prompt and each later one as a resumed turn. Their transcripts go to
    `prior.jsonl` and are never judged or scored: the attempt is the last
    turn alone. derive_attempt still checks them for contamination and
    counts their cost, toward --max-cost-usd too. Returns (the session to resume, the prompt for the judged
    question), or (None, prompt) when the case has no earlier questions."""
    prior = ((case.get("context") or {}).get("priorQuestions") or [])[-MAX_PRIOR:]
    if not prior:
        return None, prompt
    session, kept = None, []
    for i, q in enumerate(prior):
        text = prompt.replace(case["question"], q) if i == 0 else q
        ev = agent_harness.claude(text, work, a.model, mcp=mcp, resume=session,
                    tools=answer_tools(a), denied=answer_denied(a),
                    builtins=tuple(sorted(ANSWERER_ALLOWED)),
                    turns=a.max_turns, effort=a.effort, timeout=a.timeout,
                    skills=bool(a.answerer_skills))
        kept += [{"type": "prior_question", "index": i + 1, "question": q}, *ev]
        res = next((e for e in reversed(ev) if e.get("type") == "result"), {})
        session = res.get("session_id") or next(
            (e.get("session_id") for e in ev if e.get("session_id")), None)
        if not session:
            break
    (d / "prior.jsonl").write_text("".join(json.dumps(e) + "\n" for e in kept))
    if not session:
        return None, prompt
    return session, case["question"]


def capture_answerer(case: dict[str, Any], a: argparse.Namespace,
                     d: pathlib.Path) -> tuple[list[dict[str, Any]], float | None]:
    """The answerer's transcript, either spawned fresh or read back from disk.

    Split from `derive_attempt` so that a transcript this harness did NOT
    produce can be scored by the same code. `--rebuild` already proved the two
    halves separate; this only names the seam, so that a transcript synthesised
    from a host's request logs (`fetch_transcripts.py`) enters at exactly the
    point a spawned one does and every consumer downstream is unchanged.

    Raises `RuntimeError(SERVER_DEAD)` rather than returning a sentinel: there
    is no transcript in that case, and a caller that forgot to check would
    otherwise derive an attempt from an empty event list and record it as an
    agent that said nothing.
    """
    qid = case["qid"]

    if a.rebuild:
        # Re-derive the ledger from a transcript already on disk. The parser is
        # the part of this pipeline most likely to be wrong -- get_context has
        # several response shapes, and reading one of them as "no entities"
        # scores a good attempt at zero recall. Fixing that should cost nothing,
        # so parsing is replayable independently of answering.
        path = d / "answerer.jsonl"
        if not path.exists():
            raise FileNotFoundError(f"no saved transcript for {qid}")
        events = read_jsonl(path)
        elapsed = None
    else:
        if not wait_alive(a):
            # No spawn: a refusal produced by a dead server is not evidence
            # about the model, and it would still cost a model call.
            raise RuntimeError(SERVER_DEAD)
        platform = a.target == "platform"
        server = a.hosted_mcp_server if platform else "publisher"
        # The workspace holds the answerer's skills and nothing else, and it is
        # the cwd, so `Read` reaches the doctrine and never the eval set.
        if a.answerer_skills:
            work = str(build_workspace(a.answerer_skills, a.roots,
                                       mcp_url=None, prefix=f"ans-{qid}-",
                                       package_skills_dirs=a.package_skills_dirs))
        else:
            work = tempfile.mkdtemp(prefix=f"ans-{qid}-")
        mcp = os.path.join(work, "mcp.json")
        with open(mcp, "w") as fh:
            json.dump({"mcpServers": {server: {"type": "http",
                                               "url": a.mcp_url}}}, fh)
        scope_line = ""
        if platform and a.scope:
            env, pkg, version, _ = parse_scope(a.scope, a.target_version)
            scope_line = (SCOPE_LINE_VERSIONED.format(env=env, pkg=pkg,
                                                      version=version)
                          if version else SCOPE_LINE.format(env=env, pkg=pkg))
        prompt = (PLATFORM_PROMPT if platform else ANSWER_PROMPT).format(
            environment=a.environment, package=a.package,
            question=case["question"], scope_line=scope_line) + givens_line(case)
        t0 = time.time()
        session, prompt = replay_prior(case, a, work, mcp, d, prompt)
        events = agent_harness.claude(
            prompt, work, a.model, mcp=mcp, resume=session,
            tools=answer_tools(a),
            # Only the local arm: the hosted server's tool surface belongs to
            # the platform, so there is no complement here to enumerate. That
            # arm is covered by `isolation_breaches`, which RECORDS whatever it
            # was granted rather than pretending to have denied it.
            denied=answer_denied(a),
            builtins=tuple(sorted(ANSWERER_ALLOWED)),
            turns=a.max_turns, effort=a.effort, timeout=a.timeout,
            skills=bool(a.answerer_skills))
        elapsed = round(time.time() - t0, 1)
        (d / "answerer.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in events))
        shutil.rmtree(work, ignore_errors=True)

    return events, elapsed


def prior_turns(d: pathlib.Path) -> list[list[dict[str, Any]]]:
    """A follow-up's earlier turns from `prior.jsonl` (replay_prior), one
    list of events a turn; empty when the case had none."""
    path = d / "prior.jsonl"
    turns: list[list[dict[str, Any]]] = []
    for e in (read_jsonl(path) if path.is_file() else []):
        if e.get("type") == "prior_question" or not turns:
            turns.append([])
        if e.get("type") != "prior_question":
            turns[-1].append(e)
    return turns


def prior_breaches_and_cost(turns: list[list[dict[str, Any]]], a: argparse.Namespace
                            ) -> tuple[list[str], float, float]:
    """What a follow-up's earlier turns breached, what they cost, and how much of that is an estimate. They are never
    judged, but they ran in the session the judged turn resumed: what they
    read carries into its answer, and they were paid for."""
    out, cost, estimated = [], 0.0, 0.0
    for n, ev in enumerate(turns, 1):
        out += [f"earlier turn {n}: {b}"
                for b in isolation_breaches(ev, answer_tools(a))
                + path_breaches(ev, a.set_dir, getattr(a, "package", None),
                                 getattr(a, "model_path", None))]
        usd, guess = agent_harness.cost_of(ev)
        cost, estimated = cost + (usd or 0.0), estimated + guess
    return out, cost, estimated


def prior_cut_off(turns: list[list[dict[str, Any]]]) -> list[int]:
    """The earlier turns of a follow-up (1-based) that hit the turn cap. They
    are not judged, so this voids nothing; it is flagged on the attempt, because
    the judged turn resumed a session one of them left unfinished."""
    return [n for n, ev in enumerate(turns, 1)
            if next((e for e in reversed(ev) if e.get("type") == "result"), {}).get("subtype")
            == measure_rules.TURN_CAP_ERROR]


# What a query whose response the transcript never held says in `error`.
NO_RESPONSE = "no response was recorded for this call"


def derive_attempt(events: list[dict[str, Any]], case: dict[str, Any],
                   a: argparse.Namespace, art: pathlib.Path,
                   elapsed: float | None) -> dict[str, Any]:
    """One attempt, derived from a transcript. Calls no model and no server.

    Pure with respect to the transcript: everything it reports is read out of
    `events`, which is what lets `--rebuild` re-derive a run for free and lets a
    log-sourced transcript be scored identically. Where a source cannot supply a
    field the transcript would have carried, the answer is a null the ledger
    already understands, never a zero.
    """
    qid = case["qid"]
    d = art / qid
    d.mkdir(parents=True, exist_ok=True)

    # A transcript this harness spawned carries no provenance line, and the
    # defaults below are its defaults: the CLI's stream can carry prose, and a
    # host-side tool log existed, so contamination is decidable. A transcript
    # rebuilt from a host's request logs says otherwise on this line, and
    # saying it IN the transcript is what keeps `derive_attempt` pure over its
    # input and keeps `--rebuild` deriving the same ledger a year later.
    prov = next((e for e in events
                 if e.get("type") == PROVENANCE), {})
    host_log = bool(prov.get("host_log", True))
    # A follow-up's earlier turns, from beside the transcript (as --rebuild
    # reads it): checked and costed with the judged turn.
    turns = prior_turns(d)
    prior_breached, prior_cost, prior_guess = prior_breaches_and_cost(turns, a)
    prior_cut = prior_cut_off(turns)

    calls, answer, queries = [], [], []
    # Each query the server answered, by its place in `calls`, with the rows
    # the transcript stored for it: what says which query an answer rests on
    # (pick_final_query).
    answered: dict[int, tuple[str, Any]] = {}
    query_givens: list[dict[str, Any] | None] = []
    n_get, n_exec, n_err, host_tools = 0, 0, 0, 0
    foreign_skills: list[str] = []
    # Skills the answerer actually OPENED. The harness tracked only the breach
    # case (a skill outside the manifest), so a run reported "11 skills" for an
    # answerer that read none of them, and a skill edit could be measured only
    # by guessing. An eval that claims to test an agent "with these skills"
    # should say how many it used.
    used_skills: list[str] = []
    # Every call gets its place in `calls` when it is SENT, and its response
    # fills that place by id. Results of parallel calls come back in any order,
    # and one may never come back: neither may move a call or drop it, because
    # which call was the first is something Score reads (first_call_complete).
    pending: dict[str, int] = {}

    def sent(call_id: str, info: dict[str, Any]) -> None:
        pending[call_id] = len(calls)
        # What it says until a response arrives: nothing was recorded. For a
        # search that is unmeasured (search_rows.unmeasured), never an empty
        # answer. A query says so in `error`, so it is not read as answered.
        calls.append({**info, "error": NO_RESPONSE if info["tool"] == "execute_query" else None,
                      "rankedSummary": None})

    for e in events:
        if e.get("type") == "assistant":
            for c in e["message"].get("content") or []:
                if c.get("type") == "text" and c["text"].strip():
                    answer.append(c["text"])
                elif c.get("type") == "tool_use":
                    name = c["name"]
                    # EVERY tool use, MCP included. skill:eval-answer's
                    # contamination checklist compares the answerer's claimed
                    # call count against this, and while it counted only the
                    # non-MCP tools the comparison was arithmetically true of
                    # almost every clean attempt -- a signal that fires on
                    # everything is not a signal. `mcp_tool_uses` carries the
                    # narrow count for anyone who wanted that instead.
                    host_tools += 1
                    # Both surfaces answer to the bare names now. The old
                    # malloy_-prefixed names stay matched so a run recorded
                    # against an older Publisher still parses.
                    if (name.endswith("malloy_getContext")
                            or name.endswith("__get_context")):
                        n_get += 1
                        sent(c["id"], {
                            "tool": "get_context",
                            "targets": search_terms(c["input"]),
                            # The SCOPE the call was made under. Decisive and
                            # absent until now: a call pinned to one source
                            # cannot return an entity from another, so a miss
                            # under a narrow scope is the agent's scoping and
                            # not retrieval's ranking. A diagnoser with no
                            # scope in its evidence assumed "unscoped" and
                            # charged exactly that miss to retrieval.
                            "scopes": c["input"].get("scopes"),
                            # Beside `targets`, not instead of it: that field
                            # is the terms searched for and DROPS a target with
                            # no text, so the bare-target rate -- the whole of
                            # the "enumerates instead of searching" argument --
                            # could not be recomputed from a run directory.
                            "target_shapes": target_shapes(c["input"]),
                            # The targets as sent, one row each: type, text
                            # and example values. The two fields above each
                            # keep only half of a target.
                            "search_targets": search_targets(c["input"])})
                    elif (name.endswith("malloy_executeQuery")
                            or name.endswith("__execute_query")):
                        n_exec += 1
                        # execute_query takes EITHER ad-hoc Malloy in `query` OR
                        # a named view/query via `queryName` (+ `sourceName`),
                        # and its own tool description steers the answerer to the
                        # named form. Capturing only `query` recorded an attempt
                        # that did query as `submitted: false` with a null
                        # `final_query`, and handed the judge "(none)" to verify
                        # the answer against -- so a run answered through named
                        # views scored as if the agent never queried, biasing
                        # retrieval DOWNWARD. Render the named form as the Malloy
                        # it stands for, so every consumer sees one shape.
                        q = c["input"].get("query") or named_query(c["input"])
                        if q:
                            queries.append(q)
                            # Appended in the same step as the text, so entry
                            # i is always query i's givens. Looked up by text
                            # instead, one text run under two different givens
                            # showed the last givens on both.
                            query_givens.append(
                                as_givens(c["input"].get("givens")))
                        # The query AND the file it was written against go onto
                        # the call, not into lists beside it: picking the final
                        # query needs to know which of them the server actually
                        # answered, and only the RESULT says that. A package
                        # can hold many model files and a source does not
                        # resolve outside the one that declares it, so the two
                        # kept as parallel lists drift the moment the answer
                        # and the last probe are different calls.
                        inp = c["input"]
                        sent(c["id"], {"tool": "execute_query",
                                       "targets": None,
                                       "query": q,
                                       "modelPath": (
                                           inp.get("modelPath")
                                           or inp.get("model_path")),
                                       # Runtime filters the answerer
                                       # scoped this query with. They are
                                       # an argument beside the text, so
                                       # the text alone is a different
                                       # (unfiltered) query.
                                       "givens": as_givens(
                                           inp.get("givens")),
                                       # Where it ran, from its own
                                       # arguments. A logged session is not
                                       # bound to the run's --scope: one
                                       # question in a real pull was
                                       # answered from three packages.
                                       "environment": inp.get("environment"),
                                       "package": inp.get("package"),
                                       "version": (inp.get("version")
                                                   or inp.get("version_id"))})
                    else:
                        # The CLI ships ~17 skills of its own (batch, loop,
                        # code-review, dataviz ...) that no flag removes from
                        # the answerer's list -- verified 2026-09-02 against a
                        # scratch CLAUDE_CONFIG_DIR, which still listed them.
                        # They cannot be hidden, so an answerer that INVOKES
                        # one has left the product's doctrine, and that is
                        # recorded as a breach.
                        if name == "Skill":
                            sk = (c.get("input") or {}).get("skill")
                            # A package skill this run installed is under test, not a stray.
                            in_scope = (list(a.answerer_skills or [])
                                        + list(a.package_skill_names or []))
                            if sk and sk not in in_scope:
                                foreign_skills.append(sk)
                            elif sk:
                                used_skills.append(sk)
        elif e.get("type") == "user":
            for c in e["message"].get("content") or []:
                if c.get("type") != "tool_result":
                    continue
                at = pending.pop(c.get("tool_use_id"), None)
                if at is None:
                    continue
                call = calls[at]
                text = result_text(c)
                failed = bool(c.get("is_error"))
                payload = resource_json(text)
                if call["tool"] == "execute_query":
                    if failed or payload is None:
                        n_err += 1
                    elif call.get("query"):
                        answered[at] = (call["query"], result_rows(payload))
                    call["error"] = text[:300] if failed else None
                else:
                    if failed:
                        # The call errored (an answerer that left out `scopes`
                        # gets an MCP validation error). That is no ranking at
                        # all, not a ranking of zero: recorded like a spilled
                        # file that cannot be read, with no summary, so the
                        # retrieval score never counts it as a search that
                        # found nothing.
                        call.update(error=text[:300],
                                    retrieval_mode=(payload or {}).get("retrieval"))
                        continue
                    # The host may have spilled the body to a file. Read it
                    # back rather than scoring the notice as an empty response.
                    if payload is None:
                        payload = offloaded_json(text)
                    if c.get("unmeasured") or (
                            payload is None and saved_result(text)[0] is not None):
                        # Named a file we could not read (a rebuild after the
                        # CLI's temporary file is gone), or a logged call whose
                        # response no log held. Record NO summary
                        # rather than an empty one: unmeasured is the truth,
                        # and a zero here is a miss the run did not observe.
                        continue
                    ids = entity_ids(payload or {})
                    # Which retriever answered, from the response that answered
                    # it: "semantic", "indexing" or "error" when a provider is
                    # configured, and absent on a server with no provider (lexical).
                    # Local retrieval is lexical without an embedding key, which reads as a model regression when two
                    # runs are compared across it, so a run that cannot say
                    # which retriever it used cannot anchor a comparison.
                    call.update({
                                  "retrieval_mode": (payload or {}).get("retrieval"),
                                  **retrieval_models(payload),
                                  "picked": measure_rules.picked(payload),
                                  # `search` when the sources came back in search's order (ordered_by_search).
                                  "ranking": (payload or {}).get("ranking"),
                                  "rankedSummary": {
                                      "entityIds": ids,
                                      # `hits` carries each entity's position
                                      # and the targets that matched. On a
                                      # current Publisher the response order
                                      # is the ranking (sources best first,
                                      # each card's entities best first) and
                                      # no `relevance` is sent; an older
                                      # server sorted by `relevance` and then
                                      # bucketed into cards, so read its
                                      # `relevance` instead.
                                      "hits": entity_hits(payload or {}),
                                      "resultCount": len(ids),
                                      # identifiers named in the returned
                                      # sources' docs: an entity there has
                                      # reached the answerer without being
                                      # a ranked entity (score_retrieval)
                                      "docTokens": doc_tokens(payload or {}),
                                      # each source card with the joins it
                                      # lists: Score reads a field on a
                                      # joined source's own card by them
                                      # (measure_rules.cards_of)
                                      "cards": measure_rules.cards_of(payload or {}),
                                      # the stored values each field came
                                      # with, by example (values_of)
                                      **measure_rules.values_of(payload)}})

    res = next((e for e in reversed(events) if e.get("type") == "result"), {})
    usage = res.get("usage") or {}
    paid, guess = agent_harness.cost_of(events)
    text = "\n\n".join(answer).strip()
    (d / "answer.md").write_text(text)

    results = [answered[k] for k in sorted(answered)]
    final_query, final_source, final_path = pick_final_query(
        queries, calls, text, results)
    final_givens = _givens_of(final_query, [
        c for c in calls if c.get("tool") == "execute_query" and c.get("query")
    ]) if final_query else None
    queried = queried_packages(calls)

    return {
        "qid": qid,
        "submitted": bool(queries),
        # Every query it ran, in order. Taking only the last one mis-scored a
        # correct answer: the answerer computed the result, then ran a small
        # follow-up probe to sanity-check the date range, and the judge -- told
        # the answer must be supported by the final query -- graded the probe.
        "queries": queries,
        # The givens each entry of `queries` was sent with, index for index.
        "query_givens": query_givens,
        "final_query": final_query,
        "final_query_source": final_source,
        "final_model_path": final_path,
        "final_givens": final_givens,
        # The other queries it ran whose own result holds the figure the
        # answer leads with. Score reads them; the ledger does not keep them.
        "lead_queries": lead_queries(final_query, results, text),
        "queried_packages": queried,
        "answer_text": text,
        # The turn ended on a promise to answer (measure_rules.unfinished). Absent when it did not.
        **({"unfinished": True} if measure_rules.unfinished(answer) else {}),
        "n_get_context": n_get,
        "n_execute": n_exec,
        "n_execute_errors": n_err,
        "host_tool_uses": host_tools,
        "skills_invoked": sorted(set(used_skills)),
        "mcp_tool_uses": n_get + n_exec,
        **usage_fields(usage),
        "cost_usd": None if paid is None and not prior_cost else (paid or 0.0) + prior_cost,
        **({"cost_estimated_usd": guess + prior_guess} if guess + prior_guess else {}),
        "num_turns": res.get("num_turns"),
        "wall_seconds": elapsed,
        "error": res.get("subtype") if res.get("is_error") else None,
        "calls": calls,
        # Empty when there was no host log to check, which is NOT the same as
        # a clean one and must not be recorded as one: `contaminated` becomes
        # "unknown" instead, from `host_log` below. Running the checks anyway
        # reported "no init event: cannot verify what the answerer held" as a
        # BREACH, which is the opposite of what it says -- it lands in the
        # contamination histogram beside real ones, voids the verdict with
        # reason `contaminated`, and prints "isolation breached" about a
        # session where nothing was breached and nothing was checked.
        "breaches": ([] if not host_log else
                     isolation_breaches(events, answer_tools(a))
                     + path_breaches(events, a.set_dir, getattr(a, "package", None),
                                     getattr(a, "model_path", None))
                     + [f"invoked a skill outside the manifest: {sk}"
                        for sk in sorted(set(foreign_skills))]
                     + prior_breached),
        "transcriptPath": str((d / "answerer.jsonl").relative_to(art.parent)),
        **({"prior_truncated": prior_cut} if prior_cut else {}),
        # Facts about the SOURCE, not about the agent. Kept apart from
        # `answer_text` and `breaches` because an empty answer and an
        # unrecorded one are different claims, and so are a clean host log and
        # no host log at all.
        "answer_captured": bool(prov.get("answer_captured", True)),
        "host_log": host_log,
        # The transcript has its last event: one cut off before it may have made calls it does not show.
        "finished": bool(res),
    }


def progress_line(i: int, n: int, flag: str, qid: str, att: dict) -> str:
    """One answered case. A rebuilt attempt has no wall time (it is None, not
    missing), so the time is left out rather than printed as `Nones`."""
    secs = att.get("wall_seconds")
    took = f" {secs}s" if secs is not None else ""
    cut = att.get("prior_truncated")
    return (f"  [{i}/{n}] {flag} {qid} "
            f"({att.get('n_get_context', 0)}gc/{att.get('n_execute', 0)}eq{took})"
            + (f" ! earlier turn {', '.join(map(str, cut))} hit the turn cap" if cut else ""))


def told(case: dict[str, Any]) -> str:
    """How a line of a run names a question: a held-out one is never named with what happened to it, because the
    conductor reads the run's output."""
    return "a held-out question" if ledger.is_held_out(case) else str(case["qid"])


def run_answerer(case: dict[str, Any], a: argparse.Namespace,
                 art: pathlib.Path) -> dict[str, Any]:
    """Answer one case and derive its attempt. The composition of the two above. Raises ModelMoved, with
    nothing spawned and no folder made, when the served model is no longer the one the run began on."""
    moved = None if a.rebuild else served_moved(a)
    if moved:
        raise ModelMoved(moved)
    qid = case["qid"]
    d = art / qid
    d.mkdir(parents=True, exist_ok=True)
    try:
        events, elapsed = capture_answerer(case, a, d)
    except RuntimeError as exc:
        if str(exc) != SERVER_DEAD:
            raise
        return {"qid": qid, "submitted": False, "final_query": None,
                "answer_text": "", "calls": [], "error": SERVER_DEAD,
                "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                "host_tool_uses": 0, "transcriptPath": None,
                "breaches": ["server unreachable before the attempt"]}
    return derive_attempt(events, case, a, art, elapsed)


# Why an attempt can carry no verdict is Measure's rule (boxes/measure_rules.py):
# `truncated`, `contaminated` or `failed`, the error read before the breaches so
# a dead server is never called contaminated. The old name stays importable.
voided_reason = measure_rules.void_kind


def recovery_reason(attempt: dict[str, Any], run_picks: bool = False) -> str | None:
    """Why an answer is answered once more by the run's recovery pass (recover_voided), or None: it is
    void (voided_reason), its turn ended before the answer was written (measure_rules.unfinished), or its search was served unpicked on a server set to pick the fields
    (measure_rules.attempt_unpicked; `run_picks`: a model picked for another answer of the run). The
    last is not void: it has a verdict. It was measured another way than the rest of the run, and one
    more answer is the cheap way to make the run whole."""
    return voided_reason(attempt) or (measure_rules.UNFINISHED if attempt.get("unfinished") else None) or ("unpicked" if measure_rules.attempt_unpicked(attempt, run_picks) else None)


def recovery_marker(out: pathlib.Path, qid: str) -> dict[str, Any] | None:
    """What a recovered case's first attempt was, kept beside its transcript."""
    try:
        return json.loads((out / "voided" / qid / "recovered.json").read_text())
    except (OSError, ValueError):
        return None


def recover_voided(cases: list[dict[str, Any]], attempts: dict[str, dict[str, Any]],
                   a: argparse.Namespace, art: pathlib.Path) -> list[str]:
    """Answer each voided case once more, and return the qids answered again. So is a case whose search
    was served unpicked or whose answer was never written (recovery_reason), with the same settings. The
    last is answered again whether or not the run asked for `--recover`: one more try is what tells an agent
    that stopped once from a question it never answers.

    A truncated case gets double the turn cap: the cap is a harness setting,
    and the same cap would cut it off at the same place. A contaminated or
    failed case gets the same settings: a server that dropped recovers, and a harness
    fault (a tool the CLI added, a path into the golden) breaches again and stays
    voided, which is the right outcome.

    Once per case, ever. The first attempt moves to <run>/voided/<qid>/ with a
    recovered.json naming why and what it cost, so nothing is lost and a case
    that already has one is not tried a third time. It is outside artifacts/
    because a rebuild walks that directory for cases.

    Not when too many cases are voided (measure_rules.too_void). That is a
    broken harness, and paying for every case again would measure the same fault.
    """
    picks = measure_rules.run_picks(attempts.values())
    todo = [(c, recovery_reason(attempts[c["qid"]], picks)) for c in cases]
    todo = [(c, why) for c, why in todo
            if why and (why == measure_rules.UNFINISHED or a.recover) and not (a.out / "voided" / c["qid"]).exists()]
    if not todo:
        return []
    if measure_rules.too_void(len(todo), len(cases)):
        print(f"  ! {len(todo)} of {len(cases)} cases are voided or unfinished. That is the harness, "
              f"not the cases, so none is answered again. Read the reasons below.",
              flush=True)
        return []
    print(f"recovering {len(todo)} voided or unfinished case(s), once each", flush=True)

    def again(c: dict[str, Any], why: str) -> dict[str, Any] | None:
        qid, first = c["qid"], attempts[c["qid"]]
        b = copy.copy(a)
        b.rebuild = b.rejudge = False
        if why == "truncated":
            b.max_turns = (a.max_turns or measure_rules.MAX_TURNS) * measure_rules.RECOVERY_TURN_FACTOR
        kept = a.out / "voided" / qid
        kept.parent.mkdir(parents=True, exist_ok=True)
        if (art / qid).exists():
            shutil.move(str(art / qid), str(kept))
        else:
            kept.mkdir()
        marker = {"reason": why, "cost_usd": first.get("cost_usd"),
                  **({"cost_estimated_usd": first["cost_estimated_usd"]} if first.get("cost_estimated_usd") else {}),
                  "num_turns": first.get("num_turns"),
                  "breaches": first.get("breaches") or [],
                  "max_turns": b.max_turns}
        (kept / "recovered.json").write_text(json.dumps(marker, indent=1) + "\n")
        try:
            att = run_answerer(c, b, art)
        except Exception as e:
            att = {"qid": qid, "submitted": False, "final_query": None,
                   "answer_text": "", "calls": [], "error": str(e)[:200],
                   "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                   "host_tool_uses": 0, "transcriptPath": None}
        if not (art / qid / "answerer.jsonl").exists():
            # No answerer ran (the server was down, or the spawn failed), so
            # this was not a second attempt. Put the first one back: it keeps
            # its place in the run, and the case can still be recovered once.
            shutil.rmtree(art / qid, ignore_errors=True)
            (kept / "recovered.json").unlink()
            shutil.move(str(kept), str(art / qid))
            return None
        att["recovered_from"] = marker
        return att

    done = []
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(again, c, why): (c, why) for c, why in todo}
        for f in futures.as_completed(fut):
            c, why = fut[f]
            att = f.result()
            if att is None:
                print(f"  {told(c)}: was {why}, and no answerer could be started. "
                      f"Left as it was", flush=True)
                continue
            attempts[c["qid"]] = att
            now = recovery_reason(att, picks)
            print(f"  {told(c)}: was {why}, now "
                  f"{now + ' again' if now else 'answered'}", flush=True)
            done.append(c["qid"])
    if (a.out / "voided").is_dir() and not any((a.out / "voided").iterdir()):
        (a.out / "voided").rmdir()
    return sorted(done)


def _answer_of(f: futures.Future, c: dict[str, Any]) -> dict[str, Any]:
    """One answerer's attempt, or an errored attempt when it raised."""
    try:
        return f.result()
    except (futures.CancelledError, ModelMoved):
        raise
    except Exception as e:
        return {"qid": c["qid"], "submitted": False, "final_query": None,
                "answer_text": "", "calls": [], "error": str(e)[:200],
                "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                "host_tool_uses": 0, "transcriptPath": None}


def failures_said(attempts: list[dict[str, Any]]) -> str:
    """What failed answers themselves said, each different one once: the error, and the text the answerer's
    CLI ended with when it has any (a refusal such as a spend limit is said there and nowhere else)."""
    said = []
    for att in attempts:
        text = " ".join(str(att.get("answer_text") or "").split())[:200]
        line = f"{att.get('error') or 'no error named'}" + (f": {text}" if text else "")
        if line not in said:
            said.append(line)
    return "; ".join(said)


def answer_all(cases: list[dict[str, Any]], a: argparse.Namespace,
               art: pathlib.Path) -> tuple[dict[str, dict[str, Any]], bool, str | None]:
    """Answer every item, `a.parallel` at a time, stopping early on four
    strikes, the cost cap or a served model that moved (served_moved). Returns the attempts, whether the run aborted, and
    why. The items carry no golden (refuse_goldens)."""
    refuse_goldens(cases)
    attempts: dict[str, dict[str, Any]] = {}
    # Four strikes (measure_rules.ABORT_AFTER_IN_A_ROW): that many answers in
    # a row that failed, were cut off at the turn cap, or found the server dead
    # abort the run instead of spending the rest of the budget on attempts
    # nobody will trust. A contaminated answer is not a strike: it is a fence,
    # not the environment.
    strikes, aborted = 0, False
    struck: list[dict[str, Any]] = []  # the answers of the row of failures now running
    spent, abort_reason = 0.0, None
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(run_answerer, c, a, art): c for c in cases}
        for i, f in enumerate(futures.as_completed(fut), 1):
            c = fut[f]
            try:
                att = _answer_of(f, c)
            except futures.CancelledError:
                continue
            except ModelMoved as moved:
                aborted, abort_reason = True, "model_moved"
                ex.shutdown(wait=False, cancel_futures=True)
                print(f"  !! {moved} -- aborting the run; no more answers are started, and the "
                      f"ones already paid for are kept", flush=True)
                break
            attempts[c["qid"]] = att
            strikes = (strikes + 1 if measure_rules.void_kind(att) in ("truncated", "failed")
                       else 0)
            struck = [*struck, att] if strikes else []
            flag = "!" if att.get("error") else ("." if att["submitted"] else "?")
            print(progress_line(i, len(cases), flag, told(c), att), flush=True)
            spent += att.get("cost_usd") or 0
            if strikes >= measure_rules.ABORT_AFTER_IN_A_ROW and not aborted:
                aborted, abort_reason = True, "four_strikes"
                ex.shutdown(wait=False, cancel_futures=True)
                print(f"  !! {strikes} answers in a row failed, were cut off at the "
                      f"turn cap, or found the server dead -- aborting the run; "
                      f"the remaining cases were not attempted. What they said: {failures_said(struck)}",
                      flush=True)
                break
            if over_cost_cap(spent, a.max_cost_usd, i, len(cases)) and not aborted:
                aborted, abort_reason = True, "max_cost"
                ex.shutdown(wait=False, cancel_futures=True)
                print(f"  !! answerers have cost ${spent:.2f}, at or over "
                      f"--max-cost-usd {a.max_cost_usd:g}, with {len(cases) - i} "
                      f"case(s) not finished -- aborting the run; no more are "
                      f"started", flush=True)
                break
    # Leaving the `with` waited for the answerers already running when the run
    # aborted. They finished and were paid for, so they are kept: dropped,
    # their cost never reached `answererCostUsd`, which a budget reads.
    for f, c in fut.items():
        if c["qid"] not in attempts and f.done() and not f.cancelled():
            try:
                attempts[c["qid"]] = _answer_of(f, c)
            except ModelMoved:
                pass
    return attempts, aborted, abort_reason


def over_cost_cap(spent: float, cap: float | None, done: int, total: int) -> bool:
    """Has the run spent its cap with cases still to answer?

    Not once the last case is in: there is nothing left to stop, and aborting
    a run that finished would throw its number away for nothing.
    """
    return cap is not None and spent >= cap and done < total


def queried_packages(calls: list[dict[str, Any]]) -> list[str]:
    """`environment/package@version` for each package an attempt's ANSWERED
    queries ran against, in first-use order.

    A call that named no version is written without `@`: it ran against
    whatever the workspace pinned at that moment, and the call does not say
    which. A failed call is left out, because it measured nothing there.
    """
    out: list[str] = []
    for c in calls:
        if c.get("tool") != "execute_query" or c.get("error") \
                or not c.get("package"):
            continue
        name = (f"{c['environment']}/" if c.get("environment") else "") \
            + c["package"] + (f"@{c['version']}" if c.get("version") else "")
        if name not in out:
            out.append(name)
    return out


def predicted_rows(case: dict[str, Any], att: dict[str, Any],
                   art: pathlib.Path) -> list[dict[str, Any]] | None:
    """The re-executed rows `prediction_for` cached for this attempt's final
    query, or None when it cached none (no query, not re-executed, failed, or
    a cache written before rows were kept)."""
    cache = art / case["qid"] / "prediction.json"
    try:
        c = json.loads(cache.read_text())
    except (OSError, ValueError):
        return None
    if c.get("query") != att.get("final_query") \
            or (c.get("givens") or None) != as_givens(att.get("final_givens")):
        return None
    rows = c.get("rows")
    return rows if isinstance(rows, list) else None


def answer_tools(a: argparse.Namespace) -> tuple[str, ...]:
    """What the answerer is granted: the hosted tools, or Publisher's
    ANSWER_TOOLS (with TOOL_ARM_TOOLS on the --package-skills=tool arm)."""
    if a.target == "platform":
        return tuple(a.hosted_tools)
    return ANSWER_TOOLS + (TOOL_ARM_TOOLS if _tool_arm(a) else ())


def _tool_arm(a: argparse.Namespace) -> bool:
    # getattr: tests build this Namespace by hand.
    return getattr(a, "package_skills", "off") == "tool"


def answer_denied(a: argparse.Namespace) -> tuple[str, ...]:
    if a.target == "platform":
        return ()
    return ANSWER_DENIED + (() if _tool_arm(a) else TOOL_ARM_TOOLS)
