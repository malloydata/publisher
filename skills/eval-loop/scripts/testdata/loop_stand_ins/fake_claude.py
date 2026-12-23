#!/usr/bin/env python3
"""A stand-in for the `claude` command, for proving the loop's commands with no paid model call.

Put a script named `claude` that runs this file first on PATH. The eval scripts then start it wherever
they would start an agent (`claude -p <prompt> --output-format stream-json ...`). It plays back a
recorded run of the same questions:

- **Answerer** (the prompt starts "You are answering a business question"): finds the question's
  recorded transcript and plays it back, but makes every recorded MCP call again, live, against the
  server the harness named in --mcp-config. So the transcript holds what this server returns today
  (its search results, its query rows), and the recorded agent's final words.
- **Judge** (the prompt starts "/eval-judge"): replies with the recorded verdict for that question.
- **Golden agent, diagnose, clustering, improver**: reply from storefront-planted.json, words written by hand.
  The improver really edits the model file in its working folder and runs its reload helper.
- After that edit, the answerer asks the server whether the model has the edit's field. When it does,
  the question's planted answer is played: its query runs live, and the judge says what is planted for
  that answer and nothing else. So a changed verdict needs the edit to be served, not only written.
- Anything else: replies with an error result and writes the prompt's first lines to the log, so a role
  this file does not play shows up at once.

Every reply reports a cost of 0. Nothing here calls a model.

  FAKE_CLAUDE_FIXTURE  the recorded run, as storefront-tour.json holds it (the default)
  FAKE_CLAUDE_CASES    the set's cases.jsonl (question text to qid)
  FAKE_CLAUDE_LOG      a file each call is noted in
"""
from __future__ import annotations

import json
import os
import pathlib
import re
import subprocess
import sys
import time
import urllib.request
import uuid

FIXTURE = pathlib.Path(os.environ.get("FAKE_CLAUDE_FIXTURE")
                       or pathlib.Path(__file__).resolve().parent / "storefront-tour.json")
CASES = pathlib.Path(os.environ.get("FAKE_CLAUDE_CASES", ""))
LOG = os.environ.get("FAKE_CLAUDE_LOG")
PLANTED = json.loads((pathlib.Path(__file__).resolve().parent / "storefront-planted.json").read_text())


def note(msg: str) -> None:
    if LOG:
        with open(LOG, "a") as f:
            f.write(f"{time.strftime('%H:%M:%S')} {msg}\n")


def emit(event: dict) -> None:
    sys.stdout.write(json.dumps(event) + "\n")
    sys.stdout.flush()


def arg(flag: str) -> str | None:
    return sys.argv[sys.argv.index(flag) + 1] if flag in sys.argv else None


def norm(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip().lower()


def recorded(qid: str | None) -> dict | None:
    return (json.loads(FIXTURE.read_text()).get("questions") or {}).get(qid or "")


def qid_for(text: str) -> str | None:
    want = norm(text)
    for line in CASES.read_text().splitlines():
        if line.strip():
            c = json.loads(line)
            if norm(c["question"]) == want or norm(c["question"]) in want:
                return c["qid"]
    return None


def result(text: str, *, error: bool = False, turns: int = 1, session: str | None = None) -> dict:
    return {"type": "result", "subtype": "error_during_execution" if error else "success", "is_error": error,
            "result": text, "num_turns": turns, "total_cost_usd": 0.0, "session_id": session or str(uuid.uuid4()),
            "usage": {"input_tokens": 0, "output_tokens": 0, "cache_read_input_tokens": 0,
                      "cache_creation_input_tokens": 0}, "fake": True}


def mcp_url() -> tuple[str | None, str]:
    cfg = arg("--mcp-config")
    if not cfg:
        return None, "publisher"
    servers = json.loads(pathlib.Path(cfg).read_text()).get("mcpServers") or {}
    for name, s in servers.items():
        return s.get("url"), name
    return None, "publisher"


def mcp_call(url: str, server: str, tool: str, arguments: dict) -> tuple[list[dict], bool]:
    """One live tools/call, as the tool_result content the CLI writes into a transcript."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": tool, "arguments": arguments}}).encode()
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json",
                                          "Accept": "application/json, text/event-stream"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            raw = r.read().decode()
    except Exception as exc:  # noqa: BLE001
        return [{"type": "text", "text": f"MCP error: {exc}"}], True
    if raw.lstrip().startswith("event:") or "\ndata: " in raw:
        frames = [l[6:] for l in raw.splitlines() if l.startswith("data: ")]
        raw = frames[-1] if frames else "{}"
    env = json.loads(raw)
    if "error" in env:
        return [{"type": "text", "text": f"MCP error: {env['error']}"}], True
    res = env.get("result") or {}
    out = []
    for ch in res.get("content") or []:
        if ch.get("type") == "resource":
            r = ch.get("resource") or {}
            out.append({"type": "text", "text": f"[Resource from {server} at {r.get('uri')}] {r.get('text', '')}"})
        elif ch.get("type") == "text":
            out.append({"type": "text", "text": ch.get("text", "")})
    return out, bool(res.get("isError"))


def retarget(value, old_env: str, new_env: str):
    """A recorded tool input with the recorded environment's name replaced by this run's."""
    if isinstance(value, dict):
        return {k: retarget(v, old_env, new_env) for k, v in value.items()}
    if isinstance(value, list):
        return [retarget(v, old_env, new_env) for v in value]
    return new_env if value == old_env else value


def say(text: str) -> int:
    """A whole reply of an agent that made no tool call."""
    sid = str(uuid.uuid4())
    emit({"type": "system", "subtype": "init", "session_id": sid, "tools": [], "mcp_servers": [],
          "model": arg("--model") or "fake"})
    emit({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
          "session_id": sid})
    emit(result(text, session=sid))
    return 0


def after_edit(rec: dict, new: dict, url: str | None, server: str, env: str, package: str) -> dict:
    """The recorded try with its last query and its words replaced by the planted ones, when the server
    answers a query that names the edit's field; else the recorded try."""
    if not url:
        return rec
    asked = {"environmentName": env, "packageName": package, "modelPath": new["model"]}
    _, refused = mcp_call(url, server, "execute_query",
                          {**asked, "query": f"run: {new['source']} -> {{ group_by: {new['field']} }}"})
    if refused:
        return rec
    rec = json.loads(json.dumps(rec))
    uses = [b for e in rec["events"] if e.get("type") == "assistant" for b in e["message"]["content"]
            if b.get("type") == "tool_use" and str(b.get("name")).endswith("execute_query")]
    uses[-1]["input"]["query"] = new["query"]
    words = [b for e in rec["events"] if e.get("type") == "assistant" for b in e["message"]["content"]
             if b.get("type") == "text"]
    words[-1]["text"] = new["answer"]
    rec["events"][-1]["result"] = new["answer"]
    return rec


def answerer(prompt: str) -> int:
    m = re.search(r"^Question: (.*?)\n\n", prompt, re.S | re.M)
    env = re.search(r"^Environment: (.+)$", prompt, re.M)
    qid = qid_for(m[1]) if m else None
    rec = recorded(qid)
    if not rec:
        note(f"answerer: no recording for {m[1][:80] if m else prompt[:80]!r}")
        emit(result("fake claude: no recorded answer for this question", error=True))
        return 0
    url, server = mcp_url()
    new = PLANTED["after"].get(qid)
    if new:
        package = re.search(r"^Package: (.+)$", prompt, re.M)
        rec = after_edit(rec, new, url, server, env[1].strip() if env else "examples",
                         package[1].strip() if package else "storefront")
        if rec["events"][-1]["result"] == new["answer"]:
            note(f"answerer: {qid} answers with the edit's field {new['field']}")
    events = rec["events"]
    old_env = "examples"
    for e in events:
        if e.get("type") == "assistant":
            for b in e["message"].get("content") or []:
                if b.get("type") == "tool_use" and "environment" in (b.get("input") or {}):
                    old_env = b["input"]["environment"]
                    break
    new_env = env[1].strip() if env else old_env
    live: dict[str, tuple[list[dict], bool]] = {}
    calls = 0
    for e in events:
        if e.get("type") == "assistant":
            for b in e["message"].get("content") or []:
                if b.get("type") == "tool_use":
                    b["input"] = retarget(b.get("input") or {}, old_env, new_env)
                    name = b.get("name") or ""
                    if name.startswith("mcp__") and url:
                        tool = name.split("__", 2)[2]
                        b["name"] = f"mcp__{server}__{tool}"
                        live[b["id"]] = mcp_call(url, server, tool, b["input"])
                        calls += 1
        elif e.get("type") == "user" and isinstance(e["message"].get("content"), list):
            for b in e["message"]["content"]:
                if b.get("type") == "tool_result" and b.get("tool_use_id") in live:
                    b["content"], err = live[b["tool_use_id"]]
                    if err:
                        b["is_error"] = True
        elif e.get("type") == "result":
            e = {**e, "total_cost_usd": 0.0, "fake": True}
        emit(e)
    note(f"answerer: {qid} played back with {calls} live MCP call(s) to {url}")
    return 0


def judge(prompt: str) -> int:
    m = re.search(r"^QUESTION: (.*?)$", prompt, re.M)
    qid = qid_for(m[1]) if m else None
    rec = recorded(qid)
    if not rec or not rec.get("judge"):
        note(f"judge: no recording for {m[1][:80] if m else prompt[:80]!r}")
        emit(result("fake claude: no recorded verdict for this question", error=True))
        return 0
    new = PLANTED["after"].get(qid)
    planted = bool(new) and new["answer"].strip() in prompt
    note(f"judge: {qid} {'planted' if planted else 'recorded'} verdict")
    return say(json.dumps(new["judge"]) if planted else rec["judge"])


def golden_agent() -> int:
    asked = json.loads(pathlib.Path("questions.json").read_text())["questions"]
    model = "".join(f.read_text() for f in pathlib.Path("model").rglob("*.malloy"))
    known = {**PLANTED["goldenAgent"],
             **{q: new["goldenAgent"] for q, new in PLANTED["after"].items() if new["field"] in model}}
    lines = [{"qid": q["qid"], **known[q["qid"]]} for q in asked if q["qid"] in known]
    note(f"golden agent: {len(lines)} of {len(asked)} questions answered")
    return say(json.dumps({"questions": lines}))


def diagnose(prompt: str) -> int:
    for qid, d in PLANTED["diagnosis"].items():
        if qid in prompt:
            note(f"diagnose: {qid}")
            return say(json.dumps(d))
    return unplayed(prompt)


def clustering(prompt: str) -> int:
    note("clustering")
    return say(json.dumps({"clusters": [c for c in PLANTED["clusters"] if all(q in prompt for q in c["qids"])],
                           "reasoning": "one cause each"}))


def improver() -> int:
    edit = PLANTED["edit"]
    f = pathlib.Path(edit["file"])
    was = f.read_text()
    if was.count(edit["after"]) != 1:
        return unplayed(f"improver: {f} does not hold the line the edit goes after")
    f.write_text(was.replace(edit["after"], edit["after"] + edit["insert"]))
    helper = subprocess.run(["bash", "./sync_and_reload.sh"], capture_output=True, text=True)
    note(f"improver: edited {f}; the reload helper exited {helper.returncode}")
    return say(json.dumps({**edit["reply"], "syncedShaChanged": "sourceContentSha" in helper.stdout}))


def unplayed(prompt: str) -> int:
    note("UNPLAYED ROLE: " + " | ".join(prompt.lstrip().splitlines()[:6])[:600])
    emit(result("fake claude: no script for this role", error=True))
    return 0


# The flags the real CLI's --help lists that the loop asks for (agent_harness.check_cli, read off version 2.1.356).
HELP = """--add-dir --allowedTools --disallowedTools --effort --mcp-config --model --output-format --restricted
--resume --setting-sources --strict-mcp-config --tools --verbose"""


def main() -> int:
    if "--help" in sys.argv or "--version" in sys.argv:
        print(HELP if "--help" in sys.argv else "0.0.0 (a stand-in that calls no model)")
        return 0
    prompt = arg("-p") or ""
    head = prompt.lstrip()
    if head.startswith("You are answering a business question"):
        return answerer(prompt)
    if head.startswith("/eval-judge"):
        return judge(prompt)
    if head.startswith("You are the golden agent"):
        return golden_agent()
    if head.startswith("Apply the eval-diagnose skill to ONE failed case"):
        return diagnose(prompt)
    if head.startswith("Apply Step 5 of the eval-diagnose skill"):
        return clustering(prompt)
    if head.startswith("Apply the eval-improve skill"):
        return improver()
    return unplayed(prompt)


if __name__ == "__main__":
    sys.exit(main())
