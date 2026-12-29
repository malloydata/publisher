#!/usr/bin/env python3
"""Every request the small loop makes to a Publisher, over REST and MCP. Stdlib only.

loop_host_local.py and the speed scripts share it. It knows no goldens, no rows and no rules: it asks the server
and hands back what it said, or raises CannotAsk with the reason.
"""
from __future__ import annotations

import json
import os
import pathlib
import re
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


def _send(url: str, body: Any = None, timeout: int = 60, headers: dict[str, str] | None = None, sign_in: str = "") -> str:
    """`sign_in` names an environment variable that holds the Authorization header, for a server that wants one. Its
    value is never printed, sent in the clear to another machine, or passed on when the server redirects."""
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                 headers={**({"Content-Type": "application/json"} if body is not None else {}), **(headers or {})})
    if sign_in:
        at = urllib.parse.urlsplit(url)
        if not os.environ.get(sign_in):
            raise CannotAsk(f"{sign_in} is not set. It holds the Authorization header for {at.hostname}")
        if at.scheme != "https" and at.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise CannotAsk(f"{sign_in} is not sent to {at.hostname} over plain http. Fix: name the server with https://")
        req.add_unredirected_header("Authorization", os.environ[sign_in])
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
    """One package of one Publisher. `sign_in`: see _send."""

    def __init__(self, base: str, environment: str, package: str, sign_in: str = ""):
        self.sign_in = sign_in
        self.base, self.environment, self.package = base.rstrip("/"), environment, package
        self.path = f"api/v0/environments/{_q(environment)}/packages/{_q(package)}"

    def get(self, path: str = "", timeout: int = 60) -> Any:
        """GET a path under the package: `get("/status")`."""
        url = f"{self.base}/{self.path}{path}"
        return _json(_send(url, timeout=timeout, sign_in=self.sign_in), url)

    def post(self, path: str, body: Any, timeout: int = 180) -> Any:
        url = f"{self.base}/{self.path}{path}"
        return _json(_send(url, body, timeout, sign_in=self.sign_in), url)

    def server(self) -> dict[str, Any]:
        """The server's own status: `version`, `loadErrors`, `environments`."""
        url = f"{self.base}/api/v0/status"
        return _json(_send(url, sign_in=self.sign_in), url)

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

    def joins(self) -> dict[str, dict[str, str]]:
        """{source: {join: the source it reads}}. A join's name is not its source's (`buyer is customers`), and a
        join that reads no named source is left out."""
        out: dict[str, dict[str, str]] = {}
        for m in self.get("/entities"):
            for f in m.get("fields") or []:
                join = f.get("join") or {}
                if f.get("kind") == "join" and join.get("sourceName") and not join.get("nested"):
                    out.setdefault(f["source"], {})[f["name"]] = join["sourceName"]
        return out

    def fields(self) -> dict[str, dict[str, str]]:
        """{source: {field: its text in the model}}, columns, joins and views too."""
        out: dict[str, dict[str, str]] = {}
        for m in self.get("/entities"):
            for f in m.get("fields") or []:
                out.setdefault(f["source"], {})[f["name"]] = f.get("code") or ""
        return out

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
    raw = _send(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout,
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


# ------------------------------------------------------------------ what query_replay.py took from run_baseline.py
# The loop does not use these.

def served_package_dir(base: str, environment: str, package: str, sign_in: str = "") -> pathlib.Path | None:
    """The folder the server serves the package from, or None when it does not say. A published version has a folder
    of its own, named by its id with every `+` made `_`; a watched package is served from where it lies."""
    p = Package(base, environment, package, sign_in)
    try:
        url = f"{p.base}/api/v0/environments"
        env = next((x for x in _json(_send(url, sign_in=sign_in), url) if x.get("name") == environment), {})
        version = p.get().get("versionId")
    except CannotAsk:
        return None
    lies = next((x.get("location") for x in env.get("packages") or [] if x.get("name") == package), None)
    at = pathlib.Path(env.get("location") or "/nowhere") / package / version.replace("+", "_") if version else lies
    return pathlib.Path(at) if at and pathlib.Path(at).is_dir() else None


def served_model_bytes(base: str, environment: str, package: str, model_path: str, sign_in: str = "") -> bytes | None:
    """One model file as the server answers from it, never as the working tree has it."""
    try:
        text = Package(base, environment, package, sign_in).get(f"/models/{_q(model_path)}").get("sourceText")
    except CannotAsk:
        return None
    return text.encode() if text else None


def base_version(folder: pathlib.Path | None) -> str | None:
    """`version` from a package folder's publisher.json."""
    try:
        return json.loads((folder / "publisher.json").read_text()).get("version") or None if folder else None
    except (OSError, ValueError):
        return None


def next_run_label(out: pathlib.Path, set_name: str, phase: str) -> str:
    """`<set>-<phase>-<nn>`, with nn the first number no folder beside `out`, or the run.json in it, already has."""
    stem, used = f"{set_name}-{phase}-", set()
    for folder in (x for x in out.parent.iterdir() if x.is_dir() and x != out) if out.parent.exists() else ():
        try:
            label = str(json.loads((folder / "run.json").read_text()).get("label") or "")
        except (OSError, ValueError):
            label = ""
        used |= {name.removeprefix(stem) for name in (folder.name, label) if name.startswith(stem)}
    return stem + next(n for n in (f"{i:02d}" for i in range(1, 10_000)) if n not in used)
