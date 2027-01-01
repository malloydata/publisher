#!/usr/bin/env python3
"""Starts the agents of the evaluation loop, each a fresh `claude -p`: one that answers a question, one that judges an
answer. Stdlib only, and the claude CLI.

THE FENCES
- An answering agent has no file tool, no shell and no sub-agent. It holds TOOLS of the one model server and nothing
  else, and each call is checked before it is sent (`check_call`): only the package asked about may be named, for a server
  can hold another with the goldens in it. Every other tool the server offers is taken away by name, and what the agent
  held and called is read back from its transcript (`strayed`): an answer that breaks a fence is not counted.
- Its prompt is the question and where to ask it. `answer` is given nothing else, so nothing else can be in it.
- A judge has no tool at all.
- Both start in an empty folder, with no settings, no memory and no connector of the person who runs the loop.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ALL_COMPLETED, FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Any

from loop_core import Row, Rows, Stop
from publisher_client import mcp_tools, payload_of

SERVER = "publisher"
# Search and query, and the two that hand out written guidance: the package's own guides reach an agent this way.
TOOLS = ("get_context", "execute_query", "get_skill", "search_malloy_docs")
TURNS, SECONDS = 60, 900          # one answer's limit of turns, and of time
JUDGE_SECONDS = 300
SAVE_EVERY = 2       # what ended waits to be saved until this many times as long has passed as a save takes
SAVE_SLACK = 1.25    # how much longer than expected the last save may take, and still end in time
PROMPT = """You are answering a business question against a published Malloy semantic model.

Environment: {environment}
Package: {package}

Question: {question}

Query only package "{package}" in environment "{environment}": name them on every get_context and execute_query call.
First read the guide `malloy-analysis` with get_skill, in a call of its own: it says how to search, so wait for it before
you search. Use get_context to find the fields you need, then execute_query to run a Malloy query against the model.
Base the answer only on what the model returns. If the model cannot answer the question, say so plainly and name the data
that is missing rather than using something else in its place.

Finish with the number or rows you found, and the final Malloy query you ran."""
# For a question whose answer depends on who asks. The hook puts the givens in each call. The agent is told neither their names nor
# their values: where people ask, they come with the request, and a model may hide them from agents.
CALLER = "\n\nWhat the model has to know about the person who asks is added to each of your searches and queries, so you need not set any given."
# Sent once, in the same conversation, to an agent that ran a query, ended its turn and printed none. It says nothing of right or wrong.
FINISH = "Give your final answer now: the number or rows you found, and the final Malloy query you ran."


def version() -> str:
    """The claude CLI's own version: it is half of what an answering agent is."""
    try:
        return "claude " + subprocess.run(["claude", "--version"], capture_output=True, text=True, timeout=60).stdout.split()[0]
    except (OSError, IndexError, subprocess.TimeoutExpired) as e:
        raise Stop(f"the claude CLI could not be started: {e}") from e


def run_claude(prompt: str, model: str, seconds: int, turns: int, mcp_url: str | None = None, fence: tuple[str, ...] = (),
               denied: tuple[str, ...] = (), folder: str | None = None, session: str | None = None) -> tuple[Rows, float]:
    """One agent, to its end: its events, and the seconds it took. The last event says how it ended. One that never
    started, or was stopped by the clock, gets a last event that says so. `session` goes on with that conversation,
    which the CLI finds only from the `folder` it was started in."""
    servers = {SERVER: {"type": "http", "url": mcp_url}} if mcp_url else {}
    cmd = ["claude", "-p", "--model", model, "--output-format", "stream-json", "--verbose", "--max-turns", str(turns),
           "--restricted", "--tools", "", "--strict-mcp-config", "--mcp-config", json.dumps({"mcpServers": servers})]
    if fence:      # Only the hook allows a call. One that cannot run allows none: the CLI then refuses, for nobody is there to ask.
        hook = {"type": "command", "command": shlex.join([sys.executable, "-B", os.path.abspath(__file__), *fence])}
        cmd += ["--settings", json.dumps({"hooks": {"PreToolUse": [{"matcher": f"mcp__{SERVER}__.*", "hooks": [hook]}]}})]
    cmd += ["--resume", session] if session else []
    cmd += ["--disallowedTools", *denied] if denied else []
    # A result over the CLI's limit is put in a file the agent cannot open, so the limit is set out of the way.
    env = {**os.environ, "MAX_MCP_OUTPUT_TOKENS": "200000", "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1"}
    began, why, how = time.monotonic(), "", "no_result"
    with contextlib.nullcontext(folder) if folder else tempfile.TemporaryDirectory(prefix="loop-agent-") as empty:
        try:
            p = subprocess.run(cmd, input=prompt, capture_output=True, text=True, timeout=seconds, cwd=empty, env=env)
            out, why = p.stdout, p.stderr.strip()[-400:]
        except subprocess.TimeoutExpired as e:
            out, why, how = (e.stdout or b"").decode(errors="replace"), f"stopped after {seconds} s", "timeout"
        except OSError as e:
            raise Stop(f"the claude CLI could not be started: {e}") from e
    if refused := re.search(r"unknown option '?(--[\w-]+)", why):
        raise Stop(f"{shutil.which('claude')} is {version()}, which has no option {refused[1]}, so no agent can start. Update it to 2.1.295 or newer, or put a "
                   f"newer one first on the PATH, then run this again")
    events = []
    for line in out.splitlines():
        try:
            event = json.loads(line)
        except ValueError:      # the clock can cut the last line short
            continue
        events += [event] if isinstance(event, dict) else []
    if not events or events[-1].get("type") != "result":
        events.append({"type": "result", "subtype": how, "is_error": True, "result": why or "it ended without a word"})
    return events, round(time.monotonic() - began, 1)


# ------------------------------------------------------------------ an answering agent

def _blocks(events: Rows) -> list[tuple[str, Row]]:
    return [(e["type"], b) for e in events if e.get("type") in ("assistant", "user")
            for b in ((e.get("message") or {}).get("content") or []) if isinstance(b, dict)]


def _text(content: Any) -> str:
    return content if isinstance(content, str) else "\n".join(b.get("text") or "" for b in content or [] if isinstance(b, dict))


def steps_of(events: Rows) -> Rows:
    """An agent's transcript as transcript_step rows. Results of calls made together are put in the order of the
    calls, so the nth result of a tool always belongs to its nth call."""
    out: Rows = []
    calls: dict[str, tuple[int, str]] = {}
    results: list[tuple[int, Row]] = []

    def flush() -> None:
        out.extend(r for _, r in sorted(results, key=lambda x: x[0]))
        results.clear()
    for who, b in _blocks(events):
        if b.get("type") == "tool_result":
            at, tool = calls.get(b.get("tool_use_id") or "", (len(calls), ""))
            results.append((at, {"kind": "tool_result", "tool": tool, "is_error": bool(b.get("is_error")), "text": _text(b.get("content"))}))
        elif b.get("type") == "tool_use":
            flush()
            calls[b["id"]] = (len(calls), b["name"])
            out.append({"kind": "tool_call", "tool": b["name"], "is_error": None, "text": json.dumps(b.get("input") or {})})
        elif b.get("type") == "text" and who == "assistant" and b["text"].strip():
            flush()
            out.append({"kind": "said", "tool": None, "is_error": None, "text": b["text"]})
        elif b.get("type") == "asked":      # `finish` put it there
            flush()
            out.append({"kind": "asked", "tool": None, "is_error": b["is_error"], "text": b["text"]})
    flush()
    return [{"step_n": n, **r} for n, r in enumerate(out, 1)]


def calls_to(steps: Rows, tool: str) -> list[tuple[Row, Row | None]]:
    """(what was sent, the result step) of each call to a tool, in order. No step when the agent was stopped first."""
    steps = [r for r in sorted(steps, key=lambda r: r["step_n"]) if (r["tool"] or "").endswith(f"__{tool}")]
    results = [r for r in steps if r["kind"] == "tool_result"]
    sent = [json.loads(r["text"]) for r in steps if r["kind"] == "tool_call"]
    return [(x, results[n] if n < len(results) else None) for n, x in enumerate(sent)]


def _named(value: Any, what: str) -> set[str]:
    """Every package, or environment, a tool's input names, at any depth."""
    if isinstance(value, list):
        return {p for v in value for p in _named(v, what)}
    if not isinstance(value, dict):
        return set()
    here = {v for k, v in value.items() if k in (what, f"{what}Name") and isinstance(v, str) and v}
    return here | {p for v in value.values() for p in _named(v, what)}


def with_givens(tool: str, sent: Row, givens: Row | None) -> Row:
    """What a call sends: a search and a query carry the caller's givens, over any the agent gave under the same names."""
    return {**sent, "givens": {**(sent.get("givens") or {}), **givens}} if givens and tool.rpartition("__")[2] in TOOLS[:2] else sent


def check_call(call: Row, environment: str, package: str, givens: str = "null") -> Row:
    """What the CLI's hook says to one call of an answering agent: allowed when it names this package and no other, and sent
    with the caller's `givens` (JSON). The two tools that hand out guidance may name none."""
    sent, tool = call.get("tool_input") or {}, call.get("tool_name", "").rpartition("__")[2]
    named, places = _named(sent, "package"), _named(sent, "environment")
    ok = named <= {package} and places <= {environment} and (named or tool in TOOLS[2:])
    goes = with_givens(tool, sent, json.loads(givens))
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "allow" if ok else "deny", "permissionDecisionReason":
            "" if ok else f"Name the package {package} of the environment {environment} in this call, and no other. Only that one may be used here.",
            **({"updatedInput": goes} if ok and goes != sent else {})}}


def strayed(events: Rows, environment: str, package: str) -> list[str]:
    """How an answering agent left its fence, or nothing: a tool it held or called outside TOOLS, a package other
    or environment than the one asked about (another may hold these very rows, goldens and all), or no word of what it held."""
    may = {f"mcp__{SERVER}__{t}" for t in TOOLS}
    began = [e for e in events if e.get("type") == "system" and e.get("subtype") == "init"]
    if not began:
        return ["it did not say what tools it held"]
    uses = [b for _, b in _blocks(events) if b.get("type") == "tool_use"]
    return [*(f"it held {t}" for t in sorted({t for e in began for t in e.get("tools") or []} - may)),
            *(f"it called {t}" for t in sorted({b["name"] for b in uses} - may)),
            *(f"it named {what} {x}" for what, mine in (("package", package), ("environment", environment))
              for x in sorted(_named([b.get("input") for b in uses], what) - {mine}))]


# The server says the first when a query compiled and the database failed it. The rest are the connection's own words.
# Every other error is the agent's: a name that is not defined, a query that does not parse.
_AWAY = re.compile(r"Query execution failed|ECONN|fetch failed|connection (?:closed|refused)", re.I)


def could_not_work(events: Rows, steps: Rows) -> str:
    """Why an agent had no chance, or "": it was given no search or query tool, or the database failed every query
    that compiled. That is an outage. Read as a wrong answer it would be blamed on the model."""
    began = next((e for e in events if e.get("subtype") == "init"), None)
    lacks = [t for t in TOOLS[:2] if began and f"mcp__{SERVER}__{t}" not in (began.get("tools") or [])]
    if lacks:
        return f"it was not given {' or '.join(lacks)}: the model server's tools did not load"
    if any(r["is_error"] and re.search(r"hook error: \[|haven't granted", r["text"]) for r in steps):
        return "the check of its calls could not run, so none was let through"
    got = [r for _, r in calls_to(steps, "execute_query") if r]
    failed = [r["text"] for r in got if r["is_error"] and _AWAY.search(r["text"])]
    return f"no query it ran got an answer: {failed[-1][:300]}" if failed and all(r["is_error"] for r in got) else ""


# The CLI's own words when it is the account or the service that said no. It says so for as long as that lasts, so
# asking again at once does not help, and it never says anything of the question.
REFUSED = re.compile(r"hit your .{0,40}limit|(?:usage|spend|rate|session|weekly).limit|credit balance|overloaded|API Error: (?:401|403|429|5\d\d)"
                     r"|/login|invalid api key", re.I)


def one_line(query: str) -> str:
    """A query as one line, so a printed one can be found among those that ran. Malloy ends a clause by a line's
    end or by a semicolon."""
    return " ".join(re.sub(r"(--|//)[^\n]*", " ", query).replace(";", " ").split())


def query_of(sent: Row) -> str | None:
    """The query a call ran: its text, or the named one as the text it stands for."""
    name, source = sent.get("queryName"), sent.get("sourceName")
    return sent.get("query") or (f"run: {source} -> {name}" if source and name else f"run: {name}" if name else None)


def final_query(steps: Rows) -> str | None:
    """The query the answer rests on: the last one it printed that it also ran, else the last one that ran."""
    ran = [query_of(sent) for sent, got in calls_to(steps, "execute_query") if got and not got["is_error"] and query_of(sent)]
    said = "\n".join(r["text"] for r in steps if r["kind"] == "said")
    known = {one_line(q): q for q in ran}
    printed = [known[one_line(q)] for q in re.findall(r"```\w*\s*\n(.*?)```", said, re.S) if one_line(q) in known]
    return (printed or ran or [None])[-1]


def finish(events: Rows, seconds: float, go_on: Callable[[str, int], tuple[Rows, float]]) -> tuple[Rows, float]:
    """The events and seconds of an agent that ran a query and ended its turn without printing one, as every agent is told
    to, after it was asked once for its final answer. One that no query worked for has none to print: it had finished.
    `go_on(session, seconds left)` asks. When that fails, or brings no words, what the agent said before stands, and the
    transcript still says that it was asked."""
    end, words = events[-1], [b["text"] for who, b in _blocks(events) if who == "assistant" and b.get("type") == "text"]
    if end.get("is_error") or end.get("subtype") != "success" or not end.get("session_id") or "```" in "".join(words) \
            or not final_query(steps_of(events)):
        return events, seconds
    more, took = go_on(end["session_id"], max(1, int(SECONDS - seconds)))
    failed = bool(more[-1].get("is_error")) or not any(r["kind"] == "said" for r in steps_of(more))
    asked = {"type": "user", "message": {"content": [{"type": "asked", "text": FINISH, "is_error": failed}]}}
    # The CLI's cost is the whole conversation's: the follow-up's counts what came before it too.
    last = {**(end if failed else more[-1]), "total_cost_usd": max(end.get("total_cost_usd") or 0, more[-1].get("total_cost_usd") or 0)}
    return [*events[:-1], asked, *([] if failed else more[:-1]), last], round(seconds + took, 1)


def answer(question: str, at: dict[str, str], model: str, denied: tuple[str, ...], givens: Row | None = None) -> Row:
    """One try at one question by one fresh agent: the columns of an answer row, its steps, and `why` when it did
    not end well. One that did not is asked once more, and the second try stands. One that ran out of time is not:
    a step would take twice as long, and most likely say the same."""
    prompt = PROMPT.format(question=question, environment=at["environment"], package=at["package"]) + (CALLER if givens else "")
    fence = (at["environment"], at["package"], *([json.dumps(givens)] if givens else []))
    paid, out = 0.0, {}
    for _ in range(2):
        with tempfile.TemporaryDirectory(prefix="loop-agent-") as folder:
            # The follow-up has no tools: it can only write down what was found, not work on it again.
            events, seconds = finish(*run_claude(prompt, model, SECONDS, TURNS, at["mcp_url"], fence, denied, folder),
                                     lambda session, left, where=folder: run_claude(FINISH, model, left, 1, None, (), (), where, session))
        end = events[-1]
        # The CLI's transcript has each call as the agent wrote it. Only the hook lets one through, and it adds the givens.
        steps = [{**r, "text": json.dumps(with_givens(r["tool"], json.loads(r["text"]), givens))} if r["kind"] == "tool_call" else r for r in steps_of(events)]
        paid += end.get("total_cost_usd") or 0
        said = [r["text"] for r in steps if r["kind"] == "said"]
        broke = strayed(events, at["environment"], at["package"])
        down = could_not_work(events, steps)
        # Stopped by its own limits says something of the question. Everything else that ends one early does not.
        status = ("cut_off" if end.get("subtype") in ("error_max_turns", "timeout") else "error" if end.get("is_error") or not said or down else
                  "not_counted" if broke else "ok")
        out = {"status": status, "answer_text": "\n\n".join(said), "final_query": final_query(steps), "answer_seconds": seconds,
               "usd": paid, "steps": steps, "cli": next((f"claude {e['claude_code_version']}" for e in events if e.get("claude_code_version")), None), "why": "; ".join(broke) if status == "not_counted" else down or str(end.get("result") or end.get("subtype"))[:300],
               "refused": bool(status == "error" and end.get("is_error") and REFUSED.search(str(end.get("result"))))}
        if status == "ok" or end.get("subtype") == "timeout":
            break
    return out


def answer_all(questions: dict[Any, tuple[str, Row | None]], at: dict[str, str], model: str, parallel: int, host: Any) -> Iterator[dict[Any, Row]]:
    """{question id: `answer`} of those that ended, a batch at a time, with `parallel` agents at work. A question is its text and
    the caller's givens, or None."""
    denied = tuple(f"mcp__{SERVER}__{t}" for t in mcp_tools(at["mcp_url"]) if t not in TOOLS)
    return as_they_end(lambda q: answer(questions[q][0], at, model, denied, questions[q][1]), questions, parallel, host)


def as_they_end(do: Callable[[Any], Any], items: Iterable[Any], parallel: int, host: Any) -> Iterator[dict[Any, Any]]:
    """{item: do(item)} of all that ended, a batch at a time. The reader saves each batch, and the work goes on meanwhile.

    A save of any size takes about as long, and for some hosts that is most of a minute (`host.save_s`; after that, what the
    last one took). So the next batch waits until SAVE_EVERY times as long has passed, or all have ended. Before the
    host's time is up (`host.left`) there is one last save, begun as late as it can be: it holds all that ended by then.
    What has not ended is in no batch. When the reader stops, those not started never are."""
    pool = ThreadPoolExecutor(parallel)
    try:
        work = {pool.submit(do, x): x for x in items}
        left, took, saved = set(work), host.save_s, time.monotonic()

        def one_save() -> float:
            return SAVE_SLACK * max(took, host.save_s)

        def spare() -> float:
            """Seconds until the last save has to begin."""
            return max(0.0, host.left() - one_save())
        while left:
            wait(left, min(spare(), max(0.0, saved + SAVE_EVERY * took - time.monotonic())), ALL_COMPLETED)
            wait(left, min(spare(), threading.TIMEOUT_MAX), FIRST_COMPLETED)
            last = spare() < one_save()      # no time for another one after it
            if last:
                wait(left, spare(), ALL_COMPLETED)
            ended = {f for f in left if f.done()}
            left -= ended
            broke = next((f.exception() for f in ended if f.exception()), None)
            if got := {work[f]: f.result() for f in ended if not f.exception()}:
                began = time.monotonic()
                yield got
                saved = time.monotonic()
                took = saved - began
            if broke:
                raise broke
            if last or not host.left():
                return
    finally:
        pool.shutdown(cancel_futures=True)


# ------------------------------------------------------------------ the judge

def ask_judge(prompt: str, model: str, holds: str = "outcome") -> tuple[Row | None, float, str]:
    """(the object with `holds` in it that it replied with, what it cost, what it said when there is none)."""
    events, _ = run_claude(prompt, model, JUDGE_SECONDS, 1)
    text = "\n".join(b["text"] for who, b in _blocks(events) if who == "assistant" and b.get("type") == "text")
    found = [v for v in map(payload_of, (text[m.start():] for m in re.finditer(r"\{", text))) if isinstance(v, dict) and holds in v]
    return (found[-1] if found else None), events[-1].get("total_cost_usd") or 0.0, text or str(events[-1].get("result"))


if __name__ == "__main__":      # the hook of an answering agent: loop_agents.py <environment> <package> [<givens>], the call on stdin
    print(json.dumps(check_call(json.load(sys.stdin), *sys.argv[1:])))
