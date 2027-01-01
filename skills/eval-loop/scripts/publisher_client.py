#!/usr/bin/env python3
"""Every request the evaluation loop makes to a Publisher, over REST and MCP. Stdlib only.

loop_host_local.py and the speed scripts share it. It knows no goldens, no rows and no rules: it asks the server
and hands back what it said, or raises CannotAsk with the reason.
"""
from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class CannotAsk(Exception):
    """The server could not be asked, or refused. `payload` is all it sent with a refusal, when that was JSON, and
    `status` the HTTP status. None when it did not answer."""

    def __init__(self, why: str, payload: Any = None, status: int | None = None):
        super().__init__(why)
        self.payload, self.status = payload, status


# What a server says for a moment while it cannot find an environment it serves. It comes as HTTP 400, like a query's own fault, and
# says nothing about the query: the same request is answered a moment later.
AWAY = re.compile(r'Environment \\?"[^"]*" could not be resolved to a path')
AWAY_S = 2      # how long to wait before asking again


def token_headers(url: str) -> dict[str, str]:
    """The bearer token of a server that wants one, from EVAL_PUBLISHER_TOKEN. Unset for a local server, which takes none. It is
    never printed, and never sent over plain http to another machine, where anyone on the way can read it."""
    token = os.environ.get("EVAL_PUBLISHER_TOKEN")
    at = urllib.parse.urlsplit(url)
    if token and at.scheme != "https" and at.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise CannotAsk(f"EVAL_PUBLISHER_TOKEN is not sent to {at.hostname} over plain http. Fix: name the server with https://")
    return {"Authorization": f"Bearer {token}"} if token else {}


def send(url: str, body: Any = None, timeout: int = 60, headers: dict[str, str] | None = None) -> str:
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                 headers={**({"Content-Type": "application/json"} if body is not None else {}), **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        said = e.read().decode(errors="replace")
        raise CannotAsk(f"HTTP {e.code} from {url}: {said[:400]}", payload_of(said), e.code) from e
    except OSError as e:
        raise CannotAsk(f"{url} did not answer: {getattr(e, 'reason', None) or e}") from e


def _json(text: str, url: str) -> Any:
    try:
        return json.loads(text)
    except ValueError as e:
        raise CannotAsk(f"{url} did not answer with JSON: {text[:200]}") from e


# ------------------------------------------------------------------ REST

class Package:
    """One package of one Publisher. Every REST request goes through `send`."""
    send = staticmethod(send)
    sent_at = 0.0       # when the newest request was sent: a caller that times one leaves out a first one that found no environment

    def _ask(self, url: str, body: Any = None, timeout: float = 60) -> str:
        """Send it, and once more when the server could not find its environment just then (AWAY). No other refusal is sent again."""
        for last in (False, True):
            self.sent_at = time.perf_counter()
            try:
                return self.send(url, body, timeout)
            except CannotAsk as e:
                if last or not AWAY.search(str(e)):
                    raise
            time.sleep(AWAY_S)
        raise AssertionError("not reached")

    def __init__(self, base: str, environment: str, package: str):
        self.base, self.environment, self.package = base.rstrip("/"), environment, package
        self.path = f"api/v0/environments/{_q(environment)}/packages/{_q(package)}"

    def get(self, path: str = "", timeout: int = 60) -> Any:
        """GET a path under the package: `get("/status")`."""
        url = f"{self.base}/{self.path}{path}"
        return _json(self._ask(url, timeout=timeout), url)

    def post(self, path: str, body: Any, timeout: int = 180) -> Any:
        url = f"{self.base}/{self.path}{path}"
        return _json(self._ask(url, body, timeout), url)

    def server(self) -> dict[str, Any]:
        """The server's own status: `version`, `loadErrors`, `environments`."""
        url = f"{self.base}/api/v0/status"
        return _json(self.send(url), url)

    def model_version(self) -> str | None:
        """A hash of every model file the server answers from. It moves when any of them does."""
        return self.get("/status").get("sourceContentSha")

    def reload(self) -> None:
        self.get("?reload=true", timeout=180)

    def problems(self, model: str) -> list[str]:
        """The errors of compiling every file of the package as it is on disk, each as `file:line: message`."""
        got = self.post(f"/models/{_q(model)}/compile", {"scope": "package"})
        out = []
        for p in got.get("problems") or []:
            if p.get("severity") == "error":
                at = p.get("at") or {}
                line = p.get("line") or ((at.get("range") or {}).get("start") or {}).get("line")
                where = ":".join(str(x) for x in (p.get("model") or p.get("file") or at.get("url"), line) if x)
                out.append(f"{where}: {p.get('message') or 'error'}" if where else str(p.get("message") or "error"))
        return out

    def entities(self) -> list[dict[str, Any]]:
        """Every source and field of the package, one entry a model file. loop_golden.Fields reads it."""
        return self.get("/entities")

    def query(self, model: str, text: str, givens: dict[str, Any] | None = None) -> tuple[list[dict[str, Any]], dict[str, Any], str | None]:
        """One query, with the caller's givens when there are any: (its rows, the model fields it reads as the compiler has them, why the server refused it)."""
        try:
            got = self.post(f"/models/{_q(model)}/query", {"query": text, "compactJson": True, **({"givens": givens} if givens else {})})
        except CannotAsk as e:
            if e.status in (400, 403, 404, 422):       # the query's own fault. Any other failure says nothing about it
                return [], {}, ((e.payload or {}).get("message") or str(e)) + self.not_sent(model, givens or {})
            raise
        return json.loads(got["result"]), got["path"]["query"], None

    def not_sent(self, model: str, givens: dict[str, Any]) -> str:
        """The givens a model has no default for that a refused query did not carry. The server's refusal does not name them."""
        try:
            names = [g["name"] for g in self.get(f"/models/{_q(model)}").get("givens") or [] if g.get("required") and g["name"] not in givens]
        except CannotAsk:
            return ""
        return f" The model has no default for the given {', '.join(names)}, and none was sent. Fix: add it to `givens`" if names else ""

    def model_files(self) -> dict[str, str]:
        """{path: text} of every model file the server shows, those an index.malloy hides too when it allows it."""
        for hidden in ("?includeHiddenFilesAndSources=true", ""):
            try:
                paths = [m["path"] for m in self.get(f"/models{hidden}")]
                texts = {p: self.get(f"/models/{_q(p)}{hidden}").get("sourceText") for p in paths}
                return {p: t for p, t in texts.items() if t}
            except CannotAsk:
                if not hidden:
                    raise
        return {}


def _q(name: str) -> str:
    return urllib.parse.quote(name, safe="")


# ------------------------------------------------------------------ MCP

_RESOURCE = re.compile(r"^\s*\[Resource from [^\]]*\]\s*")


def payload_of(text: str | None) -> Any:
    """The JSON a tool's reply holds, or None. An agent's transcript puts `[Resource from ...]` before it."""
    try:
        return json.JSONDecoder().raw_decode(_RESOURCE.sub("", text or "", count=1).lstrip())[0]
    except ValueError:
        return None


def _mcp(url: str, method: str, params: dict[str, Any], timeout: int) -> dict[str, Any]:
    raw = send(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout,
                {"Accept": "application/json, text/event-stream"})
    frames = [x[6:] for x in raw.splitlines() if x.startswith("data: ")]   # one JSON body, or one event-stream frame
    got = _json(frames[-1] if frames else raw, url)
    if "error" in got:
        raise CannotAsk(f"{method} on {url}: {str(got['error'])[:300]}")
    return got.get("result") or {}


def mcp_call(url: str, tool: str, arguments: dict[str, Any], timeout: int = 60) -> Any:
    """One MCP tool call: the JSON it answered. A tool's own error raises CannotAsk with what it said."""
    result = _mcp(url, "tools/call", {"name": tool, "arguments": arguments}, timeout)
    texts = [t for t in ((c.get("text") or (c.get("resource") or {}).get("text")) for c in result.get("content") or []) if t]
    payload = next((p for p in map(payload_of, texts) if p is not None), None)
    if result.get("isError") or payload is None:
        raise CannotAsk(f"{tool}: {' '.join(texts)[:500] or 'it answered nothing that can be read'}", payload)
    return payload


def mcp_tools(url: str) -> list[str]:
    """The name of every tool the server offers."""
    return [t["name"] for t in _mcp(url, "tools/list", {}, 60).get("tools") or []]
