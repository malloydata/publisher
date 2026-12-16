"""Small finished answer runs for the answer instrument's tests. Not used outside them.

A run here is what `run_baseline.py` leaves on disk: per case, the
answerer's transcript (`answerer.jsonl`) and the judge's reply (`judge.md`).
`finish` turns it into a complete run the old way, with `run_baseline.py
--rebuild`, which re-reads both and calls no model, the way
run_baseline_test.NarrowedRebuildRecordsTheWholeRun does.
"""
from __future__ import annotations

import contextlib
import io
import json
import pathlib
from typing import Any

from boxes import values

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

# Three working questions and one held out. Every golden is a verified rubric,
# so the judge's saved reply decides each verdict.
CASES = [{"qid": q, "question": f"question {q}?", "split": s,
          "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"}}
         for q, s in (("fix", "dev"), ("fix2", "dev"), ("keep", "dev"), ("held", "holdout"))]


def write_set(root: pathlib.Path, cases: list[dict[str, Any]] | None = None) -> pathlib.Path:
    d = root / "set"
    d.mkdir(parents=True, exist_ok=True)
    (d / "set.json").write_text('{"name": "s"}')
    (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (cases or CASES)))
    (d / "eval.toml").write_text(f'[paths]\nworkdir = "{root / "w"}"\n')
    return d


# What a get_context answer adds when the server's model is set to pick the fields and no pick call
# answered (the server's rerank.ts, degradedAnswer): top hits, in search's order, with its warning.
PICK_FAILED = {"ranking": "search", "warnings": [
    "The final ranking step was unavailable, so these results are the top few search matches without it. If a "
    "field you need is missing, call get_context again with `scopes` set to its source and one target per "
    "missing concept."]}


def transcript(text: str, query: str | None = None, cut: bool = False, cost: float = 0.1,
               search: dict[str, Any] | None = None, package: str = "p") -> str:
    """An answerer's stream: an optional get_context search of `package` and the
    server's answer to it (`search`, the payload), an optional execute_query and its
    result, the answer's prose, and the result line (`error_max_turns` when cut)."""
    ev: list[dict[str, Any]] = [{"type": "system", "subtype": "init", "tools": [], "mcp_servers": []}]
    if search is not None:
        ev += [{"type": "assistant", "message": {"content": [
                   {"type": "tool_use", "id": "s1", "name": "mcp__publisher__get_context",
                    "input": {"search_targets": [{"target_type": "measure", "search_text": "total"}],
                              "scopes": [{"environment": "e", "package": package}]}}]}},
               {"type": "user", "message": {"content": [
                   {"type": "tool_result", "tool_use_id": "s1",
                    "content": [{"type": "text", "text": json.dumps(search)}]}]}}]
    if query:
        ev += [{"type": "assistant", "message": {"content": [
                   {"type": "tool_use", "id": "t1", "name": "mcp__publisher__execute_query",
                    "input": {"query": query, "modelPath": "m.malloy"}}]}},
               {"type": "user", "message": {"content": [
                   {"type": "tool_result", "tool_use_id": "t1",
                    "content": [{"type": "text", "text": json.dumps({"rows": [{"n": 5}]})}]}]}}]
    ev.append({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}})
    result = {"type": "result", "subtype": "error_max_turns" if cut else "success", "result": text,
              "num_turns": 3, "total_cost_usd": cost}
    if cut:
        result["is_error"] = True
    ev.append(result)
    return "".join(json.dumps(e) + "\n" for e in ev)


def reply(verdict: str, judge_doubt: str | None = None) -> str:
    v: dict[str, Any] = {"verdict": verdict, "why": "saved reply", "confidence": 9}
    if judge_doubt:
        v["judge_doubt"] = judge_doubt
    return "The judge reasoned.\n" + json.dumps(v)


def make_run(d: pathlib.Path, verdicts: dict[str, Any]) -> pathlib.Path:
    """A run folder with a transcript and a judge reply per case. A verdict
    is a word, a (word, judge_doubt) pair, `None` for no reply saved, or
    `"cut"` for an answerer stopped by its turn cap."""
    for q, v in verdicts.items():
        a = d / "artifacts" / q
        a.mkdir(parents=True, exist_ok=True)
        (a / "answerer.jsonl").write_text(transcript(f"It is 5 for {q}.", cut=v == "cut"))
        if v not in (None, "cut"):
            word, gs = v if isinstance(v, tuple) else (v, None)
            (a / "judge.md").write_text(reply(word, gs))
    return d


CLOSED = "http://127.0.0.1:9"


def finish(d: pathlib.Path, set_dir: pathlib.Path, model: str) -> pathlib.Path:
    """The old path: rebuild the run with run_baseline.py (no model call),
    then pin the model it answered from, as a real run records it."""
    with contextlib.redirect_stdout(io.StringIO()):
        code = rb.main(["--set", str(set_dir), "--out", str(d), "--no-coverage",
                        "--environment", "e", "--package", "p", "--rebuild",
                        # A closed port: the rebuild asks the server what it serves, and
                        # eval.toml's default port may be a real server.
                        "--publisher", CLOSED, "--mcp-url", f"{CLOSED}/mcp"])
    if code != 0:
        raise AssertionError(f"run_baseline --rebuild exited {code} on {d}")
    ledger.update_run(d, modelSha=model, packageSha=model)
    return d


def subject(model: str) -> values.Subject:
    return values.Subject(content_hash=model, environment="e", package="p", model_path="m.malloy",
                          mcp_url="http://localhost:1/mcp", publisher="http://localhost:2",
                          search_mode="lexical", gate="no embedding provider")
