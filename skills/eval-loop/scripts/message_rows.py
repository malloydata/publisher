#!/usr/bin/env python3
"""The `message` rows of a quality run: each answer's transcript, as the
answerer saw it, one row per piece. Stdlib only. record.py writes them beside
the `answer` rows, on the same push.

A transcript (artifacts/<qid>/answerer.jsonl) is a list of lines; each
assistant or user line holds content blocks. One row per block, in order
(`seq`):

  init         the session's start: its model and the tools it had (JSON)
  text         what the answerer wrote
  thinking     a reasoning step. The transcript keeps its place and, almost
               always, not its text (554 of 556 on the first runs read).
  tool_use     a call, its input as JSON, with the tool's name and id
  tool_result  what the call returned, as the answerer saw it: a result the
               CLI spilled to a file is the note it showed, not the file
  result       the session's end: its final text

A block longer than CHUNK characters is cut into pieces (`part` 1 to
`parts`), so no stored line nears the 2 MB a DuckDB CSV read allows and a
batch stays small enough to load. Join the pieces in `part` order to read a
block whole. Nothing is cut off.

`eval_transcripts` (export_run.py) keeps each transcript whole, for
import_run.py to rebuild a run folder from. These rows are for reading an
answer on the history app's page.
"""
from __future__ import annotations

import json
import pathlib
from typing import Any

from boxes import measure_answer

CHUNK = 32_000
KINDS = ("init", "text", "thinking", "tool_use", "tool_result", "result")


def blocks(lines: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The transcript's blocks in order, each with its role and kind."""
    out: list[dict[str, Any]] = []
    names: dict[str, str] = {}
    for x in lines:
        t = x.get("type")
        if t == "system" and x.get("subtype") == "init":
            keep = {k: x.get(k) for k in ("model", "tools", "mcp_servers", "skills") if x.get(k) is not None}
            out.append({"role": "system", "kind": "init", "text": json.dumps(keep, ensure_ascii=False)})
        elif t == "result":
            out.append({"role": "system", "kind": "result", "text": str(x.get("result") or ""),
                        "is_error": bool(x.get("is_error"))})
        elif t in ("assistant", "user"):
            content = (x.get("message") or {}).get("content")
            if isinstance(content, str):
                out.append({"role": t, "kind": "text", "text": content})
                continue
            for c in content or []:
                k = c.get("type")
                if k == "text":
                    out.append({"role": t, "kind": "text", "text": c.get("text") or ""})
                elif k == "thinking":
                    out.append({"role": t, "kind": "thinking", "text": c.get("thinking") or ""})
                elif k == "tool_use":
                    names[c.get("id")] = c.get("name")
                    out.append({"role": t, "kind": "tool_use", "tool": c.get("name"), "tool_use_id": c.get("id"),
                                "text": json.dumps(c.get("input") or {}, ensure_ascii=False)})
                elif k == "tool_result":
                    out.append({"role": t, "kind": "tool_result", "tool": names.get(c.get("tool_use_id")),
                                "tool_use_id": c.get("tool_use_id"), "is_error": bool(c.get("is_error")),
                                "text": measure_answer._raw_result_text(c)})
    return out


def rows(path: pathlib.Path) -> list[dict[str, Any]]:
    """One transcript's rows: each block, cut into pieces of CHUNK characters."""
    try:
        lines = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    except (OSError, UnicodeDecodeError, ValueError):
        return []
    out = []
    for seq, b in enumerate(blocks(lines), 1):
        text = b.get("text") or ""
        pieces = [text[i:i + CHUNK] for i in range(0, len(text), CHUNK)] or [""]
        for part, piece in enumerate(pieces, 1):
            out.append({"seq": seq, "part": part, "parts": len(pieces), "role": b["role"], "kind": b["kind"],
                        "tool": b.get("tool"), "tool_use_id": b.get("tool_use_id"),
                        "is_error": b.get("is_error"), "text": piece})
    return out


def run_rows(run: pathlib.Path, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every answer's rows in a run, each with `qid` and `attempt`. The
    transcript is the attempt's `transcriptPath`, else artifacts/<qid>/."""
    out, seen = [], set()
    for e in events:
        if e.get("kind") != "attempt":
            continue
        who = (e.get("qid"), e.get("sample") or 0)
        if who in seen:
            continue
        seen.add(who)
        p = e.get("transcriptPath")
        path = pathlib.Path(p) if p else run / "artifacts" / str(e.get("qid")) / "answerer.jsonl"
        if not path.is_absolute():
            path = run / path
        if not path.is_file():
            path = run / "artifacts" / str(e.get("qid")) / "answerer.jsonl"
        out += [{"qid": who[0], "attempt": who[1], **r} for r in rows(path)]
    return out
