#!/usr/bin/env python3
"""The search probe: fresh searches for the search check. Stdlib only.

The search check sends again the searches a stored answer run made.
Those were chosen by an agent that saw the results of that day's server: its
second search and its listing answer what its first search returned then. So
after the server's search mode changes (embeddings, or a model that picks the
fields), only each try's first search is like for like.

The probe makes the searches again, on the server as it is now. For each
question an agent is given the question and `get_context` only: no query tool,
and it gives no answer. It searches as an analyst would until it has the
fields it needs, and names them. Its `get_context` calls are kept as a run of
tries: `<run>/events.jsonl` holds one `tool_call` event a call, as an answer
run writes them, so the search check takes them like any stored try
(chain.searched_workload), sends each again, and reads them with the one
measure of search. What a call returned to the probe's agent is not kept: the
check's own sending is the measurement.

It reads no golden: an item that carries one is refused. It is a paid step,
one small agent call a question (`estimate_usd`), which R runs behind the
run's budget and after the golden audit (`R measure --search --probe`). The
agent is `agent_harness.spawn_agent`, with the model and the skills of the
answer runs whose tries it stands in for, so it searches as that answerer
would.
"""
from __future__ import annotations

import json
import pathlib
import sys
from typing import Any, Callable, Iterable

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

from boxes import measure_rules  # noqa: E402

import ledger  # noqa: E402

# The agent, replaced in tests.
SPAWN: Callable[..., Any] | None = None
# The one Publisher tool it holds; every other is taken out of its session by name (mcp_denied).
MCP_TOOL = "get_context"
TOOL = f"mcp__publisher__{MCP_TOOL}"
# The CLI's own tools that exist in its session: the ones an answerer reads its skills with.
BUILTINS = ("Read", "Skill", "Glob", "Grep")
PHASE = "probe"
# The model when the answer runs name none: the answerer's default (run_baseline.py --model).
MODEL = "sonnet"
TURNS = 12
# What an item may carry: the question, and what tells one question from another. Anything else is refused.
ITEM_FIELDS = ("qid", "question", "split", "givens")
FAILED_IN_SESSION = "the call failed in the probe's own session"

PROMPT = """You are finding the fields a business question needs in a published Malloy semantic model. You are not answering it.

Environment: {environment}
Package: {package}

Question: {question}

Search only package "{package}" in environment "{environment}": name them on every get_context call.

Use get_context as an analyst would before writing a query: search for each thing the question needs, read what
comes back, and search again or list a source's fields when something you need is missing. Stop when you have the
fields you would query, or when you are sure the model does not hold one.

Do not answer the question and do not write a query: you hold no tool that runs one.

Finish with one JSON object, last: {{"source": "<the source you would query>", "fields": ["<each field you would
read, as get_context named it>"], "missing": ["<anything the question needs that you did not find>"]}}"""


def estimate_usd(questions: int, answer_usd: float) -> float:
    """What a probe of `questions` questions should cost: a share of what an answer costs each
    (measure_rules.SEARCH_PROBE_ANSWER_SHARE: it searches and runs no query)."""
    return round(questions * answer_usd * measure_rules.SEARCH_PROBE_ANSWER_SHARE, 2)


def tool_uses(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every tool call of a session's stream, in order: {"id", "name", "input"}."""
    out = []
    for e in events:
        blocks = ((e.get("message") or {}).get("content") or []) if isinstance(e, dict) and e.get("type") == "assistant" else []
        out += [{"id": b.get("id"), "name": b.get("name") or "", "input": b.get("input") or {}}
                for b in blocks if isinstance(b, dict) and b.get("type") == "tool_use"]
    return out


def failed_ids(events: Iterable[dict[str, Any]]) -> set[str]:
    """The ids of the tool calls whose result the session marked as an error."""
    out = set()
    for e in events:
        blocks = ((e.get("message") or {}).get("content") or []) if isinstance(e, dict) and e.get("type") == "user" else []
        out |= {b.get("tool_use_id") for b in blocks if isinstance(b, dict) and b.get("type") == "tool_result"
                and b.get("is_error")}
    return out


def calls_of(events: list[dict[str, Any]], qid: str) -> list[dict[str, Any]]:
    """The session's get_context calls as `tool_call` events of one try (sample 1), each as it was sent:
    its targets and its scopes. A call the session marked as failed keeps an `error`, so the search check
    does not send it again (targets_from_run.sent_calls leaves an errored call out)."""
    bad = failed_ids(events)
    out = []
    for u in tool_uses(events):
        if u["name"].split("__")[-1] != MCP_TOOL:
            continue
        args = u["input"] if isinstance(u["input"], dict) else {}
        targets = [t for t in args.get("search_targets") or [] if isinstance(t, dict)]
        out.append(ledger.event("tool_call", qid=qid, sample=1, phase=PHASE, tool=MCP_TOOL,
                                search_targets=targets, scopes=args.get("scopes") if isinstance(args.get("scopes"), list) else None,
                                error=FAILED_IN_SESSION if u["id"] in bad else None))
    return out


def other_tools(events: Iterable[dict[str, Any]]) -> list[str]:
    """The tools a session called that are not get_context or one of its own built-ins: it should hold none."""
    return sorted({u["name"] for u in tool_uses(events)
                   if u["name"].split("__")[-1] != MCP_TOOL and u["name"] not in BUILTINS})


def mcp_denied(mcp_url: str | None) -> tuple[str, ...]:
    """The Publisher tools the probe does not hold, to remove from its session: every tool the server is
    known to offer and every one it lists now, less get_context (read_model.mcp_denied does the same)."""
    import agent_harness  # noqa: E402
    from run_baseline import PUBLISHER_MCP_TOOLS  # noqa: E402
    return agent_harness.mcp_denied([MCP_TOOL], [*PUBLISHER_MCP_TOOLS, *agent_harness.mcp_tool_names(mcp_url)])


def probe(items: list[dict[str, Any]], run_dir: pathlib.Path, *, mcp_url: str, environment: str, package: str,
          model: str = MODEL, skills: Iterable[str] = (), say: Callable[[str], None] | None = None) -> dict[str, Any]:
    """Probe every item: one agent a question, its calls written to `run_dir` as a run of tries.

    `items` are {"qid", "question"}: an item that carries anything else (a golden, its needs) is
    refused before any agent starts. Writes `events.jsonl` (the calls), `transcripts/<qid>.jsonl` (each
    session's stream) and `probe.json` (the note: the questions, how many searched, the cost, the
    model, the skills, and the tools a session called that it should not hold). Returns the note."""
    import agent_harness  # noqa: E402
    leaked = {it.get("qid"): sorted(k for k in it if k not in ITEM_FIELDS) for it in items
              if any(k not in ITEM_FIELDS for k in it)}
    if leaked:
        qid, fields = next(iter(leaked.items()))
        raise ValueError(f"Refused: the search probe was handed more than a question. Item {qid} carries "
                         f"{', '.join(fields)}. Fix: pass each item's qid and question only.")
    from boxes.measure_answer import givens_line  # noqa: E402
    spawn = SPAWN or agent_harness.spawn_agent
    denied = mcp_denied(mcp_url) if SPAWN is None else tuple(
        f"mcp__publisher__{t}" for t in ("execute_query", "compile_model", "reload_package"))
    skills = list(skills)
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "transcripts").mkdir(exist_ok=True)
    events, cost, estimated, quiet, outside, failed = [], 0.0, 0.0, [], {}, []
    for n, it in enumerate(items, 1):
        prompt = PROMPT.format(environment=environment, package=package, question=" ".join(str(it["question"]).split())) \
            + givens_line(it)
        r = spawn(prompt, skills=skills, skills_root=agent_harness.skills_roots(), model=model, mcp_url=mcp_url,
                  tools=(TOOL, *BUILTINS), builtins=BUILTINS,
                  blocked=(*agent_harness.NO_EDITS, *agent_harness.NO_SHELL, *denied),
                  turns=TURNS, timeout=600, save_transcript=run_dir / "transcripts" / f"{it['qid']}.jsonl")
        stream = list(getattr(r, "events", None) or [])
        if SPAWN is not None:  # a fake agent saves no transcript of its own
            (run_dir / "transcripts" / f"{it['qid']}.jsonl").write_text("".join(json.dumps(e) + "\n" for e in stream))
        mine = calls_of(stream, it["qid"])
        events += mine
        cost += float(getattr(r, "cost_usd", None) or 0)
        estimated += float(getattr(r, "cost_estimated_usd", None) or 0)
        if not [e for e in mine if not e.get("error")]:
            quiet.append(it["qid"])
        if getattr(r, "error", None):
            failed.append(it["qid"])
        if other_tools(stream):
            outside[it["qid"]] = other_tools(stream)
        if say:
            say(f"probe {n}/{len(items)} {it['qid']}: {len(mine)} call(s)")
    (run_dir / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
    note = {"questions": len(items), "searched": len(items) - len(quiet), "no_search": quiet, "failed": failed,
            "cost_usd": round(cost, 4), "cost_estimated_usd": round(estimated, 4), "model": model, "skills": skills, "environment": environment,
            "package": package, "tools_outside": outside, "at": ledger.now()}
    (run_dir / "probe.json").write_text(json.dumps(note, indent=1))
    return note


def lines(note: dict[str, Any]) -> list[str]:
    """What a person reads of a probe: how many questions searched, what it cost, and what went wrong."""
    out = [f"search probe: {note['searched']} of {note['questions']} question(s) searched, ${note['cost_usd']:.2f} "
           f"(model {note['model']})"]
    if note.get("no_search"):
        out.append(f"  no search was made for {len(note['no_search'])} question(s): the search check has no try "
                   f"to send for them")
    if note.get("tools_outside"):
        out.append(f"  {len(note['tools_outside'])} session(s) called a tool the probe should not hold: "
                   + ", ".join(sorted({t for ts in note["tools_outside"].values() for t in ts})))
    return out
