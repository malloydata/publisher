#!/usr/bin/env python3
"""Freeze what the history app shows of one stored record. Stdlib only.

  python3 history_freeze.py freeze --rows ROWS --out OUT [--ports REST,MCP] [--target T]
                                   [--entities N] [--pages-from OUT0] [--no-pages]
  python3 history_freeze.py freeze --publisher URL [--environment E] [--package P] --out OUT ...
  python3 history_freeze.py compare OUT_A OUT_B
  python3 history_freeze.py size [--compiled]

This is for the people changing the history model. It is not a step of the
eval loop, and no agent that runs the loop calls it. A change to the model
that is meant to change nothing a reader sees is checked against a freeze
made before it: freeze again, then `compare`.

WHAT A FREEZE HOLDS

It reads every page of the app in a headless browser, with the loop's own
page reader (read_pages.py), and saves the text a person reads. Every query a page sends goes through this tool on its way to the
server, so each query is sent once and saved once: its text, the rows that
came back, and a hash of the rows. Then it runs the queries the scripts and
the documents send (SCRIPT READERS below). A query the server refuses is
saved as refused, with the server's reason.

  OUT/freeze.json            what was frozen: the record's target, each query
                             and each page with its hash, and what the app
                             can send that no page sent on this record
  OUT/queries/<sha>.json     one query: who sends it, its text, its rows
  OUT/pages/<page>.txt       one page: the text a person reads
  OUT/timing.json            how long things took. Never compared.

Every row is read through the history package's Malloy model, served by a
Publisher. ROWS is a record's Parquet store (one <table>.parquet a table) or
R's out folder; the tool serves a copy of it and stops the server when done.

ONE QUERY AT A TIME. The pages send their queries through a small proxy this
tool runs in front of the server. It sends each distinct query once, never
two at once, and answers a repeat from what it kept. Every page asks for the
same few lists again (the names, the search checks), so a record of 500 pages
asks the server each question once, not 500 times, and what a page showed is
exactly what was saved.

WHICH PAGES. The app's fixed pages, and one page for every run, measurement,
question and change the app names (the rows of its own `names` query), every
answer, every replayed query and every simulated option. `--entities N`
reads at most N pages of each kind, the first N by id. `--pages-from OUT0`
reads exactly the pages an earlier freeze read: use it to check a changed
model, whose sources may no longer answer the queries that list the pages.

SCRIPT READERS. `pull_set.py` (the set, and `--answers` for each run),
`R begin --resume W --print-queries` for each run, every example query of
reference/querying-the-record.md, and every `source -> view` a document of
the skills names. A reader that needs an id the record does not hold (a
search check on a latency record) is saved as not_run, with why.

`compare` lists what differs between two freezes and exits 1 when anything
does. Rows that are the same in another order, and a page whose lines are
the same in another order, are listed apart under `order_only` and do not
fail it: a view with no `order_by` returns its rows in an order that changes
from one run to the next (`--strict` fails on those too).

`size` measures the model: stored tables and columns (record.SCHEMA), the
sources by kind and by who reads them, the longest chain of sources, and,
with --compiled, the compiled definition's size in memory and written out
as JSON. history_freeze_test.py holds the budgets.
"""
from __future__ import annotations

import argparse
import contextlib
import dataclasses
import difflib
import hashlib
import http.server
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Iterable

sys.dont_write_bytecode = True

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
SKILLS = HERE.parent.parent
REPO = SKILLS.parent
TEMPLATE = HERE.parent / "templates" / "history-package"
APP_JS = TEMPLATE / "public" / "app.js"
MODEL = "history.malloy"
COST_MODEL = "cost.malloy"   # the package's second model: dollar views over the same sources
FORMAT = 1
# A list the app shows is a page of 25 rows; a query that lists ids for this tool sets its own limit, because
# Publisher cuts a query with none at 1,000 rows.
LIST_LIMIT = 100_000
OWN = "freeze: "   # how this tool names itself as the reader of a query no page, script or document sends


# ---- The app's queries: its Q table, read from app.js ----

@dataclasses.dataclass(frozen=True)
class Shape:
    """One query the app can send. `text` is the query with @T where the app writes the target and @ID where
    it writes an id."""
    key: str      # the Q entry's name
    n: int        # its place in the entry: Q.run is six queries
    source: str
    view: str     # "" when the query is written out in full, with no named view
    field: str    # the column an id is matched on; "" when the query takes no id
    text: str

    @property
    def name(self) -> str:
        return self.key if self.n == 0 else f"{self.key}[{self.n}]"


def lit(v: str) -> str:
    """A Malloy string literal, as the data app kit writes one (kit/state.js `lit`)."""
    control = {"\n": "\\n", "\r": "\\r", "\t": "\\t", "\b": "\\b", "\f": "\\f"}
    out = str(v).replace("\\", "\\\\").replace("'", "\\'")
    return "'" + re.sub(r"[\x00-\x1f]", lambda m: control.get(m.group(), f"\\u{ord(m.group()):04x}"), out) + "'"


_ALL = re.compile(r"\ball\('([^']+)',\s*'([^']+)'\)")
_ONE = re.compile(r"\bone\('([^']+)',\s*'([^']+)',\s*'([^']+)',\s*\w+\)")
_TEXT = re.compile(r"(['`])(run: .*?)\1", re.S)
_SCOPE = "+ { where: target = @T }"


def app_queries(js: str | None = None) -> list[Shape]:
    """Every query in app.js's Q table. Raises ValueError naming an entry it cannot read, so an entry written
    a new way is noticed here and not left out of a freeze without a word."""
    js = APP_JS.read_text(encoding="utf-8") if js is None else js
    m = re.search(r"^const Q = \{\n(.*?)^\}\n", js, re.S | re.M)
    if not m:
        raise ValueError("Cannot find `const Q = {` in app.js: expected the app's table of queries.")
    body = "\n".join(l for l in m.group(1).splitlines() if not l.lstrip().startswith("//"))
    starts = list(re.finditer(r"^  (\w+):", body, re.M))
    out: list[Shape] = []
    for i, s in enumerate(starts):
        entry = body[s.end():starts[i + 1].start() if i + 1 < len(starts) else len(body)]
        found: list[tuple[int, Shape]] = []
        for a in _ALL.finditer(entry):
            found.append((a.start(), Shape(s.group(1), 0, a.group(1), a.group(2), "",
                                           f"run: {a.group(1)} -> {a.group(2)} {_SCOPE}")))
        for o in _ONE.finditer(entry):
            src, view, field = o.groups()
            found.append((o.start(), Shape(s.group(1), 0, src, view, field,
                                           f"run: {src} -> {view} + {{ where: target = @T, {field} = @ID }}")))
        for t in _TEXT.finditer(entry):
            text = t.group(2).replace("${scope()}", _SCOPE).replace("${S.lit(TARGET)}", "@T")
            # A query written out in full that takes an id: `(id) => \`... run_id = ${S.lit(id)} ...\``.
            text, ids = re.subn(r"\$\{S\.lit\(\w+\)\}", "@ID", text)
            named = re.search(r"(`?\w+`?) = @ID", text)
            if ids > 1 or (ids and not named):
                raise ValueError(f"Cannot read Q.{s.group(1)} in app.js: it writes an id {ids} times, or not as "
                                 f"`<column> = <id>`. Fix: teach history_freeze.app_queries the new form.")
            if "${" in text:
                raise ValueError(f"Cannot read Q.{s.group(1)} in app.js: its text holds {text[text.index('${'):][:40]!r}. "
                                 f"Fix: teach history_freeze.app_queries the new form.")
            head = re.match(r"run: (\w+) -> (\w+)?", text)
            found.append((t.start(), Shape(s.group(1), 0, head.group(1) if head else "", (head.group(2) or "") if head else "",
                                           named.group(1) if ids else "", text)))
        if not found:
            raise ValueError(f"Cannot read Q.{s.group(1)} in app.js: expected all(...), one(...) or a query's text. "
                             f"Fix: teach history_freeze.app_queries the new form.")
        for n, (_, shape) in enumerate(sorted(found, key=lambda f: f[0])):
            out.append(dataclasses.replace(shape, n=n))
    return out


def shape_text(shape: Shape, target: str, id_: str | None = None) -> str:
    return shape.text.replace("@T", lit(target)).replace("@ID", lit(id_ or ""))


def shapes_of(text: str, target: str, shapes: list[Shape]) -> list[tuple[Shape, str | None]]:
    """Each Q entry that writes `text` for `target`, with the id it was given (None: the entry takes none)."""
    out = []
    for s in shapes:
        pattern = re.escape(s.text).replace("@T", re.escape(lit(target))).replace("@ID", r"'((?:\\.|[^'\\])*)'")
        m = re.fullmatch(pattern, text)
        if m:
            out.append((s, re.sub(r"\\(.)", r"\1", m.group(1)) if s.field else None))
    return out


# ---- The model's text: its sources, and what each is built on ----

@dataclasses.dataclass
class Source:
    name: str
    file: str
    kind: str                  # table | constant | sql | extend | query
    base: str | None           # the id of the source it starts from; None for a table or SQL
    joins: list[str]           # the ids of the sources it joins
    table: str | None = None   # the stored table a `table` source reads

    @property
    def id(self) -> str:
        return f"{self.file}:{self.name}"


_STRING = r"\"\"\".*?\"\"\"|'(?:\\.|[^'\\])*'"
_JOIN = re.compile(r"\bjoin_(?:one|many|cross):\s*`?(\w+)`?(?:\s+is\s+`?(\w+)`?)?")


def _bare(text: str) -> str:
    """Malloy text with its comments and annotations taken out and each SQL block emptied, so a word inside
    one is never read as a source's name."""
    def keep(m: re.Match) -> str:
        s = m.group()
        if s.startswith('"""'):
            return '""""""'
        return s if s.startswith("'") else ""
    text = re.sub(_STRING + r"|//[^\n]*|--[^\n]*|/\*.*?\*/", keep, text, flags=re.S)
    return "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))


class ModelText:
    """The sources a package's .malloy files declare, read from their text. A name means what it means in
    the file that writes it: the file's own sources, each source of a file it imports, and each name it
    imports a source under (`import { stored_step is step } from "record.malloy"`). Two files may declare one
    name (`set_meta` is a stored table in record.malloy and the newest settings in history.malloy), so a
    source's id is `<file>:<name>`."""

    def __init__(self, package: pathlib.Path):
        self.sources: dict[str, Source] = {}
        self.renamed: dict[str, dict[str, tuple[str, str]]] = {}   # file -> new name -> (file, old name)
        own: dict[str, dict[str, str]] = {}                        # file -> name -> id
        imports: dict[str, list[str]] = {}
        raw_refs: dict[str, tuple[str | None, list[str]]] = {}
        for f in sorted(package.glob("*.malloy")):
            raw = f.read_text(encoding="utf-8")
            # A SQL source that reads no table is a list of constants (`slots`: eight numbered rows).
            reads = {m.group(1): bool(re.search(r"\bfrom\b", m.group(2), re.I))
                     for m in re.finditer(r'^source:\s*`?(\w+)`?\s+is\s+\w+\.sql\(\s*"""(.*?)"""', raw, re.S | re.M)}
            text = _bare(raw)
            imports[f.name] = re.findall(r"^import\s+'([^']+)'", text, re.M) + re.findall(r'^import\s+"([^"]+)"', raw, re.M)
            self.renamed[f.name] = {}
            for block in re.finditer(r"^import\s*\{(.*?)\}\s*from\s*(?:'([^']+)'|\"([^\"]+)\")", _bare_keep_quotes(raw), re.S | re.M):
                for new, old in re.findall(r"`?(\w+)`?\s+is\s+`?(\w+)`?", block.group(1)):
                    self.renamed[f.name][new] = (block.group(2) or block.group(3), old)
            own[f.name] = {}
            starts = list(re.finditer(r"^source:\s*`?(\w+)`?\s+is\s+", text, re.M))
            ends = [m.start() for m in re.finditer(r"^(?:source:|query:|run:|import\b)", text, re.M)]
            for s in starts:
                body = text[s.end():min((e for e in ends if e > s.start()), default=len(text))]
                table = re.match(r"\w+\.table\('([^']*)'\)", body)
                sql = re.match(r"\w+\.sql\(", body)
                base = None if (table or sql) else re.match(r"`?(\w+)`?", body).group(1)
                stored = re.fullmatch(r"(?:.*/)?(\w+)\.parquet", table.group(1)) if table else None
                kind = ("table" if table else ("sql" if reads.get(s.group(1), True) else "constant") if sql
                        else "query" if "->" in body[len(base):] else "extend")
                src = Source(s.group(1), f.name, kind, None, [], stored.group(1) if stored else None)
                if src.name in own[f.name]:
                    raise ValueError(f"{f.name} declares source {src.name} twice.")
                own[f.name][src.name] = src.id
                self.sources[src.id] = src
                raw_refs[src.id] = (base, [j.group(2) or j.group(1) for j in _JOIN.finditer(body)])
        self.scopes: dict[str, dict[str, str]] = {}
        for f in own:
            scope: dict[str, str] = {}
            for other in imports.get(f, []):
                scope.update(own.get(other, {}))
            for new, (other, old) in self.renamed[f].items():
                if old in own.get(other, {}):
                    scope[new] = own[other][old]
            scope.update(own[f])
            self.scopes[f] = scope
        for sid, (base, joins) in raw_refs.items():
            src = self.sources[sid]
            scope = self.scopes[src.file]
            src.base = scope.get(base) if base else None
            src.joins = [scope[j] for j in joins if j in scope]

    def names(self, file: str = MODEL) -> dict[str, str]:
        """Each name a query against `file` can start from, with the id of the source it means."""
        return dict(self.scopes.get(file, {}))

    def named(self, text: str, file: str = MODEL) -> set[str]:
        """The ids of the sources a query's text names: the one it runs, and any it joins."""
        names = set(re.findall(r"\brun:\s*`?(\w+)`?", text)) | {j.group(2) or j.group(1) for j in _JOIN.finditer(text)}
        scope = self.scopes.get(file, {})
        return {scope[n] for n in names if n in scope}

    def chain(self, sid: str, joins: bool, _seen: dict | None = None) -> int:
        """How many sources are under a source: its base, that one's base, down to a table or SQL (0 for a
        table). With `joins`, the longest way down through bases and joined sources."""
        seen = {} if _seen is None else _seen
        key = (sid, joins)
        if key in seen:
            return seen[key]
        s = self.sources[sid]
        seen[key] = 0   # Malloy refuses a source built on itself; a misread must not hang this
        below = ([s.base] if s.base else []) + (s.joins if joins else [])
        seen[key] = max((1 + self.chain(b, joins, seen) for b in below), default=0)
        return seen[key]

    def reaches(self, roots: Iterable[str]) -> set[str]:
        """`roots` and every source one of them is built on, through bases and joins."""
        out: set[str] = set()
        todo = list(roots)
        while todo:
            n = todo.pop()
            if n in out:
                continue
            out.add(n)
            s = self.sources[n]
            todo += ([s.base] if s.base else []) + s.joins
        return out


def _bare_keep_quotes(text: str) -> str:
    """Malloy text with its comments taken out and its strings kept: an import's file name is a string."""
    return re.sub(_STRING + r"|//[^\n]*|--[^\n]*|/\*.*?\*/", lambda m: m.group() if m.group()[0] in "'\"" else "", text, flags=re.S)


# ---- The readers that are not the app ----

DOCS = [SKILLS]
# A document about another model: the optimization package has sources of its own under some of the same names.
NOT_THIS_MODEL = {"eval-loop/reference/optimization-loop.md"}
# A `source -> view` a document names is run for the target, as the app runs its own. These are named with
# another filter, or none.
DOC_WHOLE = {("targets", "picker"), ("targets", "next_quality"), ("targets", "next_latency")}
DOC_PER_RUN = {("workflows", "run_row"), ("retrieval_points", "in_run"), ("timeline", "by_time"),
               ("measurements", "in_run")}
QUERYING = HERE.parent / "reference" / "querying-the-record.md"


def doc_views(source_names: Iterable[str]) -> list[tuple[str, str, str]]:
    """(source, view, document) for each `source -> view` a document of the skills names between backticks,
    where the source is one the history model declares. `next_latency` is written alone after
    `targets -> next_quality`, so it is added with it."""
    known = set(source_names)
    out: dict[tuple[str, str], str] = {}
    for root in DOCS:
        for doc in sorted(root.glob("*/**/*.md")):
            if str(doc.relative_to(SKILLS)) in NOT_THIS_MODEL:
                continue
            for src, view in re.findall(r"`(\w+) -> (\w+)`", doc.read_text(encoding="utf-8")):
                if src in known:
                    out.setdefault((src, view), str(doc.relative_to(SKILLS)))
    if ("targets", "next_quality") in out:
        out.setdefault(("targets", "next_latency"), out[("targets", "next_quality")])
    return [(s, v, d) for (s, v), d in sorted(out.items())]


def doc_examples(text: str | None = None) -> list[str]:
    """Each example query of querying-the-record.md, as written: an indented block that starts with `run:`."""
    lines = (QUERYING.read_text(encoding="utf-8") if text is None else text).splitlines()
    out, i = [], 0
    while i < len(lines):
        m = re.match(r"( {4,})run: ", lines[i])
        if not m:
            i += 1
            continue
        pad = len(m.group(1))
        block = [lines[i][pad:]]
        i += 1
        while i < len(lines):
            l = lines[i]
            inner = len(l) - len(l.lstrip())
            if l.strip() and (inner > pad or (inner == pad and l.lstrip().startswith("}"))):
                block.append(l[pad:])
                i += 1
            else:
                break
        out.append("\n".join(block))
    return out


def fill(text: str, values: dict[str, str | None]) -> tuple[str | None, str]:
    """`text` with each <name> a document leaves open filled from the record. (None, why) when the record
    holds nothing to fill one with."""
    # `'s-<run>-base1'` names a workflow run; `check_run = '<run>'` names a search check's run.
    text = text.replace("s-<run>-", "s-<workflow>-")
    for name in re.findall(r"<(\w+)>", text):
        v = values.get(name)
        if not v:
            return None, f"the record holds nothing to put in place of <{name}>"
        text = text.replace(f"<{name}>", v.replace("\\", "\\\\").replace("'", "\\'"))
    return text, ""


# ---- Asking the server: each query once, one at a time ----

class Answers:
    """Every query sent to one served package, kept. A query is sent once: a repeat is answered from what
    was kept. Only one is with the server at a time (see ONE QUERY AT A TIME above)."""

    def __init__(self, publisher: str, environment: str, package: str):
        self.publisher = publisher.rstrip("/")
        self.environment, self.package = environment, package
        self.lock = threading.Lock()
        self.kept: dict[tuple[str, str], dict] = {}   # (model, request body as canonical JSON) -> what came back

    def path(self, model: str) -> str:
        return f"/api/v0/environments/{self.environment}/packages/{self.package}/models/{model}/query"

    def post(self, path: str, body: bytes) -> dict:
        """The server's answer to one query request, from what was kept when it was sent before."""
        model = path.split("/models/", 1)[-1].rsplit("/query", 1)[0]
        try:
            asked = json.loads(body or b"{}")
            key = (model, json.dumps(asked, sort_keys=True))
        except ValueError:
            asked, key = {}, (model, body.decode(errors="replace"))
        with self.lock:
            if key in self.kept:
                return self.kept[key]
            began = time.time()
            req = urllib.request.Request(self.publisher + path, data=body, headers={"content-type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=900) as r:
                    http, ctype, raw = r.status, r.headers.get("content-type") or "application/json", r.read()
            except urllib.error.HTTPError as e:
                with e:
                    http, ctype, raw = e.code, e.headers.get("content-type") or "application/json", e.read()
            got = {"model": model, "asked": asked, "http": http, "content_type": ctype, "raw": raw,
                   "seconds": round(time.time() - began, 3), "n": len(self.kept)}
            self.kept[key] = got
            return got

    def run(self, text: str, model: str = MODEL) -> dict:
        """One query's answer as this tool saves it (result_of)."""
        return result_of(self.post(self.path(model), json.dumps({"query": text, "compactJson": True}).encode()))


def result_of(got: dict) -> dict:
    """What a kept answer says: {"status": "ok", "rows": [...]}, or {"status": "refused", "http", "reason"}."""
    if got["http"] == 200:
        try:
            rows = json.loads(json.loads(got["raw"])["result"])
            return {"status": "ok", "rows": rows}
        except (ValueError, KeyError, TypeError) as e:
            return {"status": "refused", "http": 200, "reason": f"the answer was not rows: {e}"}
    try:
        body = json.loads(got["raw"])
        reason = body.get("message") or body.get("error") or json.dumps(body)
    except ValueError:
        reason = got["raw"].decode(errors="replace")
    return {"status": "refused", "http": got["http"], "reason": str(reason)}


def proxy(answers: Answers, port: int = 0) -> http.server.ThreadingHTTPServer:
    """A server on 127.0.0.1 that stands in front of the Publisher for the page reader: a query request goes
    through `answers`; anything else (the app's files, the page runtime) is passed on as it is. The page
    runtime's live-reload stream is answered 204: nothing here is edited while it is read."""
    upstream = answers.publisher

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a: Any) -> None:
            pass

        def reply(self, status: int, ctype: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("content-type", ctype)
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(body)

        def forward(self, body: bytes | None) -> None:
            req = urllib.request.Request(upstream + self.path, data=body, method=self.command, headers={
                k: v for k, v in self.headers.items() if k.lower() in ("content-type", "accept")})
            try:
                with urllib.request.urlopen(req, timeout=900) as r:
                    self.reply(r.status, r.headers.get("content-type") or "application/octet-stream", r.read())
            except urllib.error.HTTPError as e:
                with e:
                    self.reply(e.code, e.headers.get("content-type") or "text/plain", e.read())
            except (urllib.error.URLError, OSError) as e:
                self.reply(502, "text/plain", f"history_freeze: the server did not answer: {e}".encode())

        def do_GET(self) -> None:
            if self.path.split("?")[0].endswith("/events"):
                self.send_response(204)
                self.end_headers()
                return
            self.forward(None)

        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("content-length") or 0))
            if self.path.split("?")[0].endswith("/query"):
                got = answers.post(self.path.split("?")[0], body)
                self.reply(got["http"], got["content_type"], got["raw"])
            else:
                self.forward(body)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# ---- Pages ----

BATCH = 80   # pages a run of the reader


def read_app_pages(base: str, entities: list[str], say: Callable[[str], None],
                   every: bool = True) -> tuple[dict[str, dict], list[str]]:
    """Every fixed page of the app and each page in `entities` ("question/q1"), read by the loop's own page
    reader (read_pages.py); with `every` False, the pages `entities` names and no other. Returns ({page:
    {text, errors, queries, ready}}, the pages whose text changed between two reads). A page that had not
    finished loading is read once more: what it asked for is kept by then. A question's page and an answer's
    are read here, which the command refuses an agent that runs a loop: a freeze is for a person or an agent
    changing the model."""
    import read_pages
    try:
        module, exe = read_pages.find_browser()
    except read_pages.Refused as e:
        raise SystemExit(f"Cannot read the app's pages: {e}. Fix: {e.fix}; or pass --no-pages to freeze the "
                         f"queries alone.") from None
    pages: dict[str, dict] = {}
    changed: set[str] = set()

    def take(names: list[str]) -> None:
        try:
            got = read_pages.draw(module, exe, base, names, timeout=600 + 60 * len(names))
        except read_pages.Refused as e:
            raise SystemExit(f"The page reader failed: {e}") from None
        for name, p in got.items():
            old = pages.get(name)
            if old and old.get("ready") and p.get("ready") and old["text"] != p["text"]:
                changed.add(name)
            if not (old and old.get("ready") and not p.get("ready")):
                pages[name] = p

    for i in range(0, max(len(entities), 1), BATCH):
        take(([read_pages.EVERY_PAGE] if i == 0 and every else []) + entities[i:i + BATCH])
        say(f"pages read: {len(pages)}")
    for _ in range(2):
        late = [n for n, p in pages.items() if not p.get("ready")]
        if not late:
            break
        say(f"{len(late)} page(s) had not finished loading; reading again")
        for i in range(0, len(late), BATCH):
            take(["" if n == "(how it works)" else n for n in late[i:i + BATCH]])
    return pages, sorted(changed)


def page_file(name: str) -> str:
    """A page's file name: its address with what a file name cannot hold replaced, and a short hash so two
    addresses never share one."""
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_")[:80] or "page"
    return f"{safe}.{hashlib.sha256(name.encode()).hexdigest()[:8]}.txt"


# ---- A freeze ----

def rows_sha(rows: list) -> tuple[str, str]:
    """(the hash of the rows in the order they came, the hash of the same rows in a fixed order)."""
    each = [json.dumps(r, sort_keys=True, ensure_ascii=False, default=str) for r in rows]
    return (hashlib.sha256("\n".join(each).encode()).hexdigest(),
            hashlib.sha256("\n".join(sorted(each)).encode()).hexdigest())


class Freeze:
    def __init__(self, answers: Answers, target: str, out: pathlib.Path, say: Callable[[str], None]):
        self.answers, self.target, self.out, self.say = answers, target, out, say
        self.shapes = app_queries()
        self.readers: dict[tuple[str, str], set[str]] = {}    # (model, text) -> who sends it
        self.not_run: list[dict] = []

    def ask(self, reader: str, text: str, model: str = MODEL) -> dict:
        self.readers.setdefault((model, text), set()).add(reader)
        return self.answers.run(text, model)

    def rows(self, reader: str, text: str) -> list[dict]:
        got = self.ask(reader, text)
        return got["rows"] if got["status"] == "ok" else []

    # -- the pages to read --
    def entities(self, cap: int | None) -> list[str]:
        t = lit(self.target)
        names = self.rows(OWN + "the pages to read", shape_text(next(s for s in self.shapes if s.key == "names"), self.target))
        kinds: dict[str, list[str]] = {k: [] for k in ("run", "measurement", "question", "candidate", "answer", "query", "option")}
        for r in names:
            if r.get("what") in kinds and r.get("id"):
                kinds[r["what"]].append(str(r["id"]))
        # An answer's page links to its question's, whether or not the set's questions are stored and named.
        answers = self.rows(OWN + "the pages to read",
                            f"run: answers -> {{ where: target = {t}; select: `key`, qid; limit: {LIST_LIMIT} }}")
        kinds["answer"] = [str(r["key"]) for r in answers if r.get("key")]
        kinds["question"] += [str(r["qid"]) for r in answers if r.get("qid")]
        for kind, text, col in (
                ("query", f"run: timings -> {{ where: target = {t}; group_by: query_id; limit: {LIST_LIMIT} }}", "query_id"),
                ("option", f"run: options -> {{ where: target = {t}; group_by: `key`; limit: {LIST_LIMIT} }}", "key")):
            kinds[kind] = [str(r[col]) for r in self.rows(OWN + "the pages to read", text) if r.get(col)]
        out = []
        for kind, ids in kinds.items():
            ids = sorted(set(ids))
            out += [f"{kind}/{i}" for i in (ids if cap is None else ids[:cap])]
        return out

    # -- the scripts and the documents --
    def scripts(self) -> None:
        import pull_set
        import record
        t = lit(self.target)

        class Refused(Exception):
            pass

        def runner(reader: str) -> Callable[[str], list[dict]]:
            def run(text: str) -> list[dict]:
                got = self.ask(reader, text)
                if got["status"] != "ok":
                    raise Refused(text)
                return got["rows"]
            return run

        # The record's runs: each run's own row, and any run a measurement names (a record a test wrote by
        # hand may hold no row for its run).
        workflows = sorted({str(r["workflow_run_id"]) for table in ("workflow", "measurement") for r in self.rows(
            OWN + "the runs of the record",
            f"run: {record.stored_source(table)} -> {{ where: target = {t}; group_by: workflow_run_id; limit: {LIST_LIMIT} }}")
            if r.get("workflow_run_id")})
        with contextlib.suppress(Refused, SystemExit):
            pull_set.from_model(runner("pull_set.py"), self.target)
        with tempfile.TemporaryDirectory() as d:
            for wf in workflows:
                with contextlib.suppress(Refused, SystemExit):
                    pull_set.write_answers(runner("pull_set.py --answers"), self.target, wf, pathlib.Path(d) / wf)
        for wf in workflows:
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(io.StringIO()):
                record.print_resume_queries(wf)
            for line in printed.getvalue().splitlines():
                self.ask("R begin --resume --print-queries", json.loads(line)["query"])
        # The documents: each `source -> view` they name, and the worked examples.
        for src, view, doc in doc_views(template_source_names()):
            reader = f"doc: {doc}"
            if (src, view) in DOC_WHOLE:
                self.ask(reader, f"run: {src} -> {view}")
            else:
                self.ask(reader, f"run: {src} -> {view} + {{ where: target = {t} }}")
            if (src, view) in DOC_PER_RUN:
                for wf in workflows:
                    self.ask(reader, f"run: {src} -> {view} + {{ where: workflow_run_id = {lit(wf)} }}")
        tries = self.rows(OWN + "ids for the documents' examples",
                          f"run: search_tries -> {{ where: target = {t}; group_by: check_run, calls_run_id, qid; "
                          f"order_by: check_run, qid; limit: {LIST_LIMIT} }}")
        first = tries[0] if tries else {}
        values = {"target": self.target, "workflow": workflows[0] if workflows else None,
                  "run": first.get("check_run"), "id": first.get("calls_run_id"), "qid": first.get("qid")}
        for n, example in enumerate(doc_examples(), 1):
            reader = f"doc: eval-loop/reference/querying-the-record.md, example block {n}"
            text, why = fill(example, values)
            if text is None:
                self.not_run.append({"reader": reader, "text": example, "why": why})
            else:
                self.ask(reader, text)

    # -- writing it down --
    def write(self, pages: dict[str, dict], unstable_pages: list[str], timing: dict) -> dict:
        out = self.out
        shutil.rmtree(out / "queries", ignore_errors=True)
        shutil.rmtree(out / "pages", ignore_errors=True)
        (out / "queries").mkdir(parents=True)
        (out / "pages").mkdir(parents=True)
        page_sent: dict[str, set[str]] = {}
        for name, p in pages.items():
            for text in p.get("queries") or []:
                if text:
                    page_sent.setdefault(text, set()).add(name)
        queries, files = [], {}
        sent_keys: set[str] = set()
        for (model, body), got in sorted(self.answers.kept.items(), key=lambda kv: kv[0]):
            text = got["asked"].get("query") or ""
            result = result_of(got)
            readers = set(self.readers.get((model, text), set()))
            keys = []
            if model == MODEL and text in page_sent:
                readers.add("app")
                for shape, id_ in shapes_of(text, self.target, self.shapes):
                    keys.append({"q": shape.name, **({"id": id_} if id_ is not None else {})})
                    sent_keys.add(shape.name)
            name = hashlib.sha256(f"{model}\n{body}".encode()).hexdigest()[:16] + ".json"
            entry = {"file": f"queries/{name}", "model": model, "text": text, "readers": sorted(readers),
                     "q": keys, "status": result["status"]}
            if set(got["asked"]) - {"query", "compactJson"}:
                entry["asked"] = got["asked"]
            if result["status"] == "ok":
                entry["rows"] = len(result["rows"])
                entry["sha"], entry["sha_any_order"] = rows_sha(result["rows"])
            else:
                entry["http"], entry["reason"] = result["http"], result["reason"]
            (out / "queries" / name).write_text(json.dumps({**entry, "rows": result.get("rows")}, indent=1,
                                                           ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
            files[text] = entry["file"]
            queries.append(entry)
            timing.setdefault("queries", {})[entry["file"]] = got["seconds"]
        page_list = []
        for name in sorted(pages):
            p = pages[name]
            f = page_file(name)
            (out / "pages" / f).write_text(p["text"] + "\n", encoding="utf-8")
            page_list.append({"page": name, "file": f"pages/{f}", "sha": hashlib.sha256(p["text"].encode()).hexdigest(),
                              "chars": len(p["text"]), "ready": bool(p.get("ready")), "errors": p.get("errors") or [],
                              "queries": sorted({files[t] for t in p.get("queries") or [] if t in files})})
        frozen = {
            "format": FORMAT, "made_by": "skills/eval-loop/scripts/history_freeze.py", "target": self.target,
            "counts": {"queries": len(queries), "refused": sum(1 for q in queries if q["status"] != "ok"),
                       "app_queries": sum(1 for q in queries if "app" in q["readers"]),
                       "pages": len(page_list), "pages_not_finished": sum(1 for p in page_list if not p["ready"]),
                       "pages_with_errors": sum(1 for p in page_list if p["errors"]), "not_run": len(self.not_run)},
            # What the app can send that no page sent on this record: nothing here checks those.
            "app_never_sent": sorted({s.name for s in self.shapes} - sent_keys) if pages else None,
            "app_not_in_q": sorted(q["text"] for q in queries if "app" in q["readers"] and not q["q"]),
            "pages_that_changed_between_two_reads": unstable_pages,
            "not_run": self.not_run, "queries": queries, "pages": page_list}
        (out / "freeze.json").write_text(json.dumps(frozen, indent=1, ensure_ascii=False, sort_keys=True) + "\n",
                                         encoding="utf-8")
        (out / "timing.json").write_text(json.dumps(timing, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        return frozen


def model_files(home: pathlib.Path) -> pathlib.Path:
    """The package's .malloy files in `home`, as history_model.py lays them down over a local record: the
    generated history.malloy, record.malloy, the template's static files, and cost.malloy, the package's
    second model. No rows and no app, so it needs no DuckDB."""
    import history_model
    home.mkdir(parents=True, exist_ok=True)
    (home / MODEL).write_text(history_model.build("local"), encoding="utf-8")
    history_model.place_models(home, "local")
    (home / COST_MODEL).write_text((history_model.PACKAGE_TEMPLATE / f"{COST_MODEL}.tmpl").read_text(encoding="utf-8"),
                                   encoding="utf-8")
    return home


_NAMES: set[str] = set()


def template_source_names() -> set[str]:
    """Every name a query of the history model can start from: each source history.malloy declares or
    imports, and each name it imports one under (`stored_<table>`)."""
    if not _NAMES:
        with tempfile.TemporaryDirectory() as d:
            _NAMES.update(ModelText(model_files(pathlib.Path(d) / "history")).names())
    return set(_NAMES)


def only_target(answers: Answers) -> str:
    got = answers.run("run: targets -> picker")
    names = sorted({str(r["target"]) for r in got.get("rows") or [] if r.get("target")})
    if len(names) != 1:
        raise SystemExit(f"The record holds {len(names)} targets ({', '.join(names) or 'none'}). Fix: name one, "
                         f"--target <target>." + (f" The server said: {got.get('reason')}" if got["status"] != "ok" else ""))
    return names[0]


def freeze(answers: Answers, out: pathlib.Path, target: str | None = None, entities: int | None = None,
           pages_from: pathlib.Path | None = None, with_pages: bool = True, timing: dict | None = None,
           say: Callable[[str], None] = lambda s: print(s, file=sys.stderr, flush=True)) -> dict:
    """Freeze the record `answers` serves into `out`. Returns what freeze.json holds."""
    timing = dict(timing or {})
    began = time.time()
    # The app's first page (How it works) asks for the targets, the changes, the search checks and the names.
    # They are asked first, one at a time, before anything else: how long a person waits for that page on a
    # server that has just loaded the package.
    target = target or only_target(answers)
    f = Freeze(answers, target, out, say)
    for text in ["run: targets -> picker", *(shape_text(s, target) for s in f.shapes if s.key in ("candidates", "searchChecks", "names"))]:
        answers.run(text)
    timing["first_page_queries_seconds"] = round(time.time() - began, 3)
    pages: dict[str, dict] = {}
    unstable: list[str] = []
    if with_pages:
        if pages_from:
            # Exactly the earlier freeze's pages, fixed ones included, by the names the reader takes; none (a
            # freeze made with --no-pages) reads none, and starts no browser.
            listed = ["" if p["page"] == "(how it works)" else p["page"]
                      for p in json.loads((pages_from / "freeze.json").read_text(encoding="utf-8"))["pages"]]
            say(f"{target}: reading the {len(listed)} pages of {pages_from}")
        else:
            listed = f.entities(entities)
            say(f"{target}: reading the fixed pages and {len(listed)} more")
    if with_pages and (listed or not pages_from):
        front = proxy(answers)
        try:
            base = (f"http://127.0.0.1:{front.server_address[1]}/environments/{answers.environment}/packages/"
                    f"{answers.package}/index.html?target={urllib.request.quote(target)}&check=1")
            t0 = time.time()
            pages, unstable = read_app_pages(base, listed, say, every=not pages_from)
            timing["pages_seconds"] = round(time.time() - t0, 1)
        finally:
            front.shutdown()
            front.server_close()
    t0 = time.time()
    f.scripts()
    timing["script_readers_seconds"] = round(time.time() - t0, 1)
    timing["freeze_seconds"] = round(time.time() - began, 1)
    frozen = f.write(pages, unstable, timing)
    c = frozen["counts"]
    say(f"{target}: {c['queries']} queries ({c['refused']} refused), {c['pages']} pages "
        f"({c['pages_not_finished']} not finished, {c['pages_with_errors']} with errors) -> {out}")
    return frozen


# ---- Compare two freezes ----

@dataclasses.dataclass(frozen=True)
class Ruled:
    """One place a stored fact (boxes/facts.py) may differ from what the model worked out when the yardstick
    was frozen: the owner ruled the model's value wrong. It holds for one record (its target) only. A query
    of the app is matched by its entry (`queries`: a pattern of `Q.<entry>` or `Q.<entry>(<id>)`), and may
    differ only in `columns`, or in how many rows it returns when `rows` says so. A page is matched by its
    address (a pattern in `pages`), and every line that differs must match `lines`."""
    ruling: int
    facts: tuple[int, ...]
    target: str
    why: str
    queries: tuple[str, ...] = ()
    texts: tuple[str, ...] = ()   # patterns of a script's or a document's query text (it has no app entry)
    columns: tuple[str, ...] = ()
    ids: tuple[str, ...] = ()     # with id_column: only rows (or nested rows) of these ids may differ
    id_column: str = ""
    rows: bool = False
    pages: tuple[str, ...] = ()
    lines: str = r"(?!)"
    line_sha: tuple[str, ...] = ()  # each line a page may gain or lose, as page_line_sha: only those, when set
    moved: tuple[str, ...] = ()   # patterns of a query's text that may be sent on one side only: it follows a fact
    added: tuple[str, ...] = ()   # columns a query may gain, every other column and row the same
    removed: tuple[str, ...] = ()  # columns a query may lose: the app builds the words from other rows (rule R5)

    def only_ids(self, ra: list, rb: list) -> bool:
        """Every row that differs, at any depth of nesting, is one of `ids`."""
        for x, y in zip(ra, rb):
            if not (isinstance(x, dict) and isinstance(y, dict)) or x == y:
                continue
            if self.id_column in x:
                if x.get(self.id_column) not in self.ids or y.get(self.id_column) != x.get(self.id_column):
                    return False
                continue
            for c in set(x) | set(y):
                if x.get(c) != y.get(c) and not (isinstance(x.get(c), list) and isinstance(y.get(c), list)
                                                 and len(x[c]) == len(y[c]) and self.only_ids(x[c], y[c])):
                    return False
        return True

    def query(self, target: str, entries: list[str], d: dict, ra: list | None = None, rb: list | None = None) -> bool:
        if self.ids and not (ra is not None and rb is not None and self.only_ids(ra, rb)):
            return False
        if any("." in c for c in self.removed + self.added) and ra is not None and rb is not None:
            # A column of a nested list (`candidates.status_label`) the ruling lets a query lose is set aside
            # where only `a` has it, and one it lets a query gain where only `b` has it; what is left must be the
            # same but for what the ruling allows.
            ra, rb = one_sided(ra, rb, [c for c in self.removed if "." in c], [c for c in self.added if "." in c])
            cols_a, cols_b = ({c for r in rows if isinstance(r, dict) for c in r} for rows in (ra, rb))
            d = {**d, "columns_only_in_a": sorted(cols_a - cols_b), "columns_only_in_b": sorted(cols_b - cols_a),
                 "columns_that_differ_row_by_row": sorted(differing(ra, rb))}
        named = (bool(entries) and all(any(re.fullmatch(q, e) for q in self.queries) for e in entries)) or (
            not entries and any(re.fullmatch(t, d.get("text") or "") for t in self.texts))
        return ((target == self.target or self.target == "*") and named
                and set(d.get("columns_only_in_a") or []) <= set(self.removed)
                and set(d.get("columns_only_in_b") or []) <= set(self.added)
                and set(d.get("columns_that_differ_row_by_row") or []) <= set(self.columns)
                and (self.rows or len(set(d.get("rows") or [])) <= 1))

    def names(self, target: str, entries: list[str], d: dict) -> bool:
        """The ruling names this query (its app entry, or a script's or a document's text), whatever differs."""
        return (target == self.target or self.target == "*") and (
            (bool(entries) and all(any(re.fullmatch(q, e) for q in self.queries) for e in entries))
            or (not entries and any(re.fullmatch(t, d.get("text") or "") for t in self.texts)))

    def only_one_side(self, target: str, text: str) -> bool:
        """A query sent on one side only, because the ruled fact names what it asks for (a check's run, a
        model version), or because a document's example changed with the columns it reads."""
        return (target == self.target or self.target == "*") and any(re.fullmatch(m, text) for m in self.moved)

    def page(self, target: str, page: str, lines: list[str]) -> bool:
        if self.line_sha:
            ok = all(page_line_sha(page, l) in self.line_sha for l in lines)
        else:
            ok = all(re.search(self.lines, l[1:]) for l in lines)
        return target == self.target and any(re.fullmatch(p, page) for p in self.pages) and ok


def page_line_sha(page: str, line: str) -> str:
    """A line a page gained (`+...`) or lost (`-...`), named without its text: a page holds the set's questions,
    which a ruling in this file does not repeat."""
    return hashlib.sha256(f"{page}\n{line}".encode()).hexdigest()[:16]


# The four rulings of step S2 of the rebuild (fix-reports/rebuild-S2.md), the only differences from the
# yardstick a stored fact may make. Ruling 4 (fact 17, a step as a reader takes it) makes none: the stored
# reading equals what the model showed, and the stored status stays what happened. Add an entry only for a
# ruling the owner made; never widen one to let a difference through.
# The lines ruling 2 changed on storefront's four pages, each as page_line_sha: the diff of the yardstick
# (rebuild-freeze/frozen) and the step that moved the search pages to the stored current check (S3b). Any other
# line of those pages that differs fails the comparison.
RULING_2_LINES = (
    "0086dc541180f043", "00fcf6fe8401c823", "01ed747a0b55faa7", "045fbfd67398699c", "05dc7fcda9d8ff31",
    "0614013a745ad1c9", "092c831f3f73bf1c", "09633a453c8e5677", "0bf7504f9893c6d8", "0c1fb73555d7e565",
    "0de42712488cc121", "0e545d13ccfac0b1", "10f8dd9846a433a1", "137301e4666c5245", "16120908678946fc",
    "164d09e9d8eb62f1", "18b2432fea2e7188", "1b203fde6e61d989", "1beaf0abe4b93b03", "1da34bc93e739321",
    "1db8a0bd3e4bba4b", "247d997ad66348d8", "2872b663348f50e4", "28bc24f4dc5a17ca", "2af6cceb234d75d2",
    "2bc97568ee2b9f52", "2e707c701ffde2a8", "303a478c24cb409d", "31ea13cec418437c", "343c89c642390b85",
    "345d1791dd4c3fd4", "36bb7714cf6a461f", "379cd1b02b04605a", "3a789fb02105bc14", "3dfddcc278f1fb85",
    "3f825a2f3d6ea44d", "3ff8c63fe3cb0a49", "40c2ab406d3e9930", "4252a888c3e87954", "43ef8d787e90ca96",
    "442894537aca658e", "444fa00b54ca53b1", "45b6b605c0cf1a1c", "46c3c872a8d6354e", "4b4367f5fa14d1fd",
    "4c23d9917ab39e18", "4c523cea6c4a72df", "4cba550f59326cd1", "4d64242d78a7025a", "4f590fb1f36a3502",
    "5003800051d3a5bb", "5055f8b8454070b4", "5260183dc2e7d4a5", "53c19f4696f400cb", "57509bb873748cc3",
    "58bd31a9c2fc52bf", "58e97884d056aab8", "594d1026a458e101", "59c328143b2f64ea", "5a3543c50ea5f742",
    "5ab2d35ff9a5a25f", "5d9aec1e61e1165a", "613a4979df1e0171", "649c09e36f45ee94", "64e2d24e39f7600c",
    "671f1e7e71692998", "67967a639bef2c0d", "68234504968cf948", "6bd54ca70428a72c", "6bda0815fb5fa049",
    "72c15792c130bab1", "75186a2360ed4d7f", "7650eb94b7b97b08", "803c89413921baa1", "834f1ae4e71643cb",
    "85c6c86c69e31466", "86de1ccd4bbbe1a3", "8ad016309871b3b2", "8c15684cd2baeaf0", "8ddac593ebed641b",
    "8f6cf1cf2e76aa05", "936254d4827882c7", "939b61bd2cc85ba5", "93b7f9991ebf4c9a", "93f36e5eda1e0904",
    "9a4d1fbdcf4beb8d", "9d3d99782b2645fa", "9d85fa788665238e", "9fcd7445100d1299", "a0addad36c5b985a",
    "ac22477eab7e0d63", "ae389f345707d44f", "b1ca64b5e486d073", "b745ce74cf8819da", "bbf0175e783a043f",
    "bc274990331f74c4", "bcc5bbe15355ba59", "c64e3b28ab797670", "c7bdd1d94245664b", "c982bf8c3a021225",
    "ca70302c02591d53", "cb9eceac469c0e53", "cc868b733641d005", "cd42a7074e072038", "d0d34a7cbb3c69e3",
    "d2efcba7253280ca", "d603509545b021e0", "d6140cc12b18a209", "d6b94f06c4dfa071", "d79a3cf6ba79970f",
    "d7d235f0e39692ae", "d9de0f4a68058c35", "db84c70b37c69c37", "dbc54cd7a3f69ea2", "ddb632947ee80253",
    "e11d897b95da9e87", "e2ed9222a0301fe2", "e5020dbc228e5442", "e5a375ca5bb56266", "e6eab6128efd2645",
    "e6edd582374bc07b", "e7aa62d87a75b913", "e9be427b39abcf3c", "eb99cb71c33ed9cb", "ec4aceb4d3a41892",
    "f01d959094ba054c", "f486c4b98e71b5a0", "facd1c00dda6d07c",
)
CANDIDATE_VIEWS = (r"Q\.candidates", r"Q\.candidate\(.*\)", r"Q\.runs", r"Q\.run\(.*\)")
RUN_ROW_DOC = (r"run: workflows -> run_row \+ \{ where: workflow_run_id = '[^']*' \}",)
NO_TRY_NO_EFFECT = ("A change with no try of its own has no effect, so no `before` either: the old model copied the "
                    "baseline's passes onto changes that never ran, and no page showed it (the coordinator, 2026-12-16).")
RULED: tuple[Ruled, ...] = (
    Ruled(ruling=3, facts=(9,), target="feederwatch", queries=CANDIDATE_VIEWS, texts=RUN_ROW_DOC,
          columns=("effect_before", "candidates.effect_before"), id_column="candidate_id",
          ids=("261215220907_c688cd_c1", "261215220907_c688cd_c2", "261215220907_c688cd_c3"),
          why="A change's effect counts questions right on every try on both sides (decide_rules.quality_effect): "
              "change 3's before is 74, not one try's 77. " + NO_TRY_NO_EFFECT + " Changes 1 and 2."),
    Ruled(ruling=3, facts=(9,), target="storefront", queries=CANDIDATE_VIEWS, texts=RUN_ROW_DOC,
          columns=("effect_before", "candidates.effect_before"), id_column="candidate_id",
          ids=("261213142557_9efa75_c1", "261213142557_9efa75_c2"),
          why=NO_TRY_NO_EFFECT + " Changes 1 and 2, kept at the search check with no answer check of their own."),
    Ruled(ruling=2, facts=(2,), target="storefront",
          queries=(r"Q\.searchChecks", r"Q\.runSearchChecks\(.*\)", r"Q\.candidateSearch\(.*\)", r"Q\.searchItems"),
          columns=("state", "is_current", "in_use", "replaced", "compared", "is_first_compared", "is_latest_compared",
                   "answer_right_tries", "answer_tries", "answers_right", "candidate_id", "causes", "defined_by",
                   "first_hits", "found", "key", "owners", "qid", "run_id", "status", "lacks", "searches",
                   "searches_sent", "error", "workflow_run_id", "started_at", "working"),
          moved=(r"run: question_routes -> attested(_held_out)? \+ \{ where: target = 'storefront', content_hash = '\w+' \}",
                 r"run: search_tries -> fell_short_tries \+ \{ where: target = 'storefront', check_run = "
                 r"'s-261213142557_9efa75-(tr-end-smm|c3-4)' \}"),
          pages=(r"overview", r"quality", r"quality-search", r"run/261213142557_9efa75"), line_sha=RULING_2_LINES,
          why="A search check added after the run (the ten checks of Dec 15, seq 9000 and up) is not the run's "
              "(measure_rules.made_by): it has no state, is never current, and no check of the run is 'measured "
              "again' because of one (the coordinator, 2026-12-16). The pages read the target's newest check of the "
              "model in use among the run's own checks: change 3's check of Dec 13, 14:47, made before its answer "
              "check (change 3 was kept). So the headline, the current questions, the routes and the tries that fell "
              "short are that check's. The loop itself stands on change 2's check (measurement.search_current)."),
)


# The coordinator's ruling of 2026-12-17: a fact that spans runs is not written from a folder that holds one run
# of its target, and the run's page says so. Every record may gain the run's `facts_pending` column in the run list
# and a run's page; nothing else of those rows may change, and no page text (a local record is never pending).
RULED = RULED + (
    Ruled(ruling=7, facts=(), target="*", queries=CANDIDATE_VIEWS[2:], texts=RUN_ROW_DOC, added=("facts_pending",),
          why="A run's row says whether its facts that span runs are still to be filled (record.write_facts)."),
)


# Rule R5 (the plan; the coordinator, 2026-12-17): words are the app's. A query may lose a column of words the app now
# builds from other rows, when every page that reads it reads the same. Each entry names the columns.
RULED = RULED + (
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.options", r"Q\.option\(.*\)", r"Q\.optionRows\(.*\)"),
          removed=("candidate_status", "candidate_status_label", "candidates_words"),
          why="An option names the change that wrote it in the change's own words, from its candidate_row (the app's "
              "changeStatusLabel): the options stop joining candidate_status, which they took whole for one label."),
)


DOC_EXAMPLE_5 = (r"run: candidate_status -> \{\s*where: target = '[^']*'\s*select: title, status(_label, reason_words|, "
                 r"reason), tried_at\s*order_by: tried_at\s*\}")
CANDIDATE_WORDS = ("status_label", "kind_label", "reason_words", "stop_reason_label")
RULED = RULED + (
    Ruled(ruling=8, facts=(), target="*", queries=CANDIDATE_VIEWS, texts=RUN_ROW_DOC,
          removed=CANDIDATE_WORDS + tuple(f"candidates.{c}" for c in CANDIDATE_WORDS),
          added=("stop_reason", "candidates.stop_reason"),
          why="A change's status, reason, kind and why its run stopped are said in words by the app from the stored "
              "codes (words.js candidateWords, rules.json): the model's second copy of decide_rules.REASON_WORDS, "
              "record.STATUS_LABEL and record.STEP_REASON_LABEL is gone. The row carries the run's stop code."),
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.keptChanges",), removed=("status_label",),
          added=("confirm_run_id",),
          why="A kept change's marker carries its confirm; the app says its status (candidateWords)."),
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.latencyHistory", r"Q\.latencyNotKept"), removed=("candidate_status_label",),
          added=("candidate_status", "candidate_reason", "candidate_undecided", "candidate_confirm_run_id"),
          why="A replay's change is named by its status codes; the app says them (candidateWords)."),
    Ruled(ruling=8, facts=(), target="*", texts=(DOC_EXAMPLE_5,), removed=("status_label", "reason_words"),
          added=("status", "reason"), moved=(DOC_EXAMPLE_5,),
          why="querying-the-record.md example 5 reads the status and reason codes (rules.json says them)."),
)


# R5, the word-list group (the coordinator, 2026-12-17): a step's status and reason, a run's kinds of work, a run's
# title, a measurement's selection and each timeline row are said by the app (words.js) from codes the rows carry;
# the model's second copies of record.STATUS_LABEL, STEP_REASON_LABEL, KIND_LABEL, TASK_LABEL, TEST_LABEL,
# SELECTION_LABEL, FALLBACK_LABEL and decide_rules.REASON_WORDS are gone. Every page reads the same.
KIND_WORDS = ("kind_label", "status_label", "reason_label")
SELECTION_WORDS = ("kind_label", "selection_label", "selection_reason_label")
TIMELINE_CODES = ("task", "reason_code", "void_why", "failed_test", "name", "candidate_kind", "next_reason", "next_hhmm",
                  "overturned", "prev_outcome")
RULED = RULED + (
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.runs", r"Q\.run(\[\d+\])?\(.*\)"), texts=RUN_ROW_DOC,
          removed=("title", *SELECTION_WORDS, *(f"kinds.{c}" for c in KIND_WORDS)), added=("tasks", "selection_reason"),
          why="A run is called by its tasks and its kinds of work are said from their codes (words.js runTitle, "
              "kindStatusWords); a measurement's selection likewise (selectionWords)."),
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.measurement\(.*\)",), removed=SELECTION_WORDS,
          texts=(r"run: measurements -> in_run \+ \{ where: [^}]* \}",), added=("selection_reason",),
          why="A measurement's kind and selection are said by the app from their codes (words.js selectionWords)."),
    Ruled(ruling=8, facts=(), target="*", texts=(r"run: workflows -> work_by_kind \+ \{ where: [^}]* \}",),
          removed=("kind_label",), why="A kind of work is said by the app from its code (words.js kindWords)."),
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.names",), added=("tasks",), columns=("label",),
          why="A run's name is its tasks, said by the app (words.js runTitle); its label is left empty."),
    Ruled(ruling=8, facts=(), target="*", queries=(r"Q\.timeline\(.*\)",), removed=("status_label", "reason"),
          texts=(r"run: timeline -> by_time \+ \{ where: [^}]* \}",),
          added=TIMELINE_CODES, columns=("label", "detail"),
          why="A timeline row carries codes (a step's task and reason, a check's failed tests, a candidate event's "
              "name, reason and what overturned it); the app writes its label, status, reason and a check's detail "
              "in words (words.js timelineWords)."),
)


# Step S5 (record shape 2, the owner's table plan): rows of several kinds share a stored table, told apart by
# from_table. A script's read of a kind's old table (`run: stored_step -> ...`) is now a read of its shared table
# (`run: stored_workflow_event -> ...`), so each is sent on one side only; and a script's read of the workflow table
# as stored gains the run's record_shape. The app's queries and every page read the same.
SHARED_KINDS = ("step", "spend", "golden_pin", "candidate_event", "measurement_void", "run_copy", "answer_override",
                "candidate_run", "judge_check", "check_try_run", "check_try_split", "search_need", "try_field",
                "tool_call", "query_run", "replay_call", "search_target", "search_hit", "search_candidate")
SHARED_TABLES = ("workflow_event", "check_item", "search_try", "call", "call_field")
RULED = RULED + (
    Ruled(ruling=9, facts=(), target="*", texts=(r"run: stored_workflow -> \{.*",), added=("record_shape",),
          moved=(rf"run: stored_({'|'.join(SHARED_KINDS + SHARED_TABLES)}) -> \{{.*",
                 r"(?s)run: workflow_event -> \{\s*where: from_table = 'step' and workflow_run_id = '[^']*'.*"),
          why="Record shape 2: a kind is read from its shared table by from_table (querying-the-record.md shows "
              "how); a run's workflow row says its record shape."),
)


import costmodel  # noqa: E402

# Record shape 3 (S5 part 2): the set audit and the price card are columns of the run's workflow row, so a script's
# read of the workflow table as stored gains them and reads record_shape 3. Every page reads the same.
RULED = RULED + (
    Ruled(ruling=9, facts=(), target="*", texts=(r"run: stored_workflow -> \{.*",), columns=("record_shape",),
          added=("set_audit_at", "questions", "dev", "holdout", "test", "tier", "ok", "skip_reason", "label",
                 "gaps_json", "checks_json", "patterns_json", "no_working_json", "retrieval_configured",
                 "retrieval_previous", "price_card_at", *(c for c, *_ in costmodel.PRICE_CARD)),
          why="Record shape 3: the set audit and the price card are on the run's workflow row (set_audit_at, "
              "price_card_at and their columns), and the row says shape 3."),
)


# Ruling 5 (step S3, the coordinator's): a script's read of a stored table as stored (`run: stored_<table> ->
# { ... select: * ... }`, the resume reader) may gain the fact columns boxes/facts.py lists for that table, and
# `fact_rules`, once the model stops leaving them out. The yardstick was frozen while they were left out, and a
# script's query is matched by its text, so the reader cannot be changed to leave them out either. Same rows in
# the same order, every other column equal; never a view, never a query of the app.
STORED_READ = re.compile(r"run: stored_(\w+) -> ")


def fact_columns_added(said: dict, q: dict, ra: list, rb: list) -> bool:
    """Whether the rows `rb` are `ra` with only the stored fact columns of the table the query reads added."""
    import boxes.facts as facts
    m = STORED_READ.match(said.get("text") or "")
    if not m or q.get("q") or said.get("entry") or len(ra) != len(rb):
        return False
    table = m.group(1)
    if table == facts.CHECK_ITEM[0] or table not in facts.COLUMNS:
        return False
    allowed = {c for c, *_ in facts.COLUMNS[table]} | {facts.FACT_RULES}
    for x, y in zip(ra, rb):
        if not (isinstance(x, dict) and isinstance(y, dict)) or set(x) - set(y) or not set(y) - set(x) <= allowed:
            return False
        if any(x[c] != y[c] for c in x):
            return False
    return True


def strip_columns(rows: list, paths: list[str]) -> list:
    """`rows` without the columns `paths` name, a dotted path naming a column of a nested list of rows."""
    out = []
    for r in rows:
        if not isinstance(r, dict):
            out.append(r)
            continue
        r = dict(r)
        for p in paths:
            head, _, rest = p.partition(".")
            if not rest:
                r.pop(head, None)
            elif isinstance(r.get(head), list):
                r[head] = strip_columns(r[head], [rest])
        out.append(r)
    return out


def has_column(rows: list, path: str) -> bool:
    """Whether any row of `rows` has the column `path` names (a dotted path names a column of a nested list)."""
    head, _, rest = path.partition(".")
    for r in rows:
        if isinstance(r, dict) and head in r and (not rest or (isinstance(r[head], list) and has_column(r[head], rest))):
            return True
    return False


def one_sided(ra: list, rb: list, removed: list[str], added: list[str]) -> tuple[list, list]:
    """(ra, rb) with each column a ruling lets a query lose (`removed`) set aside from `ra` where only `ra` has
    it, and each it lets a query gain (`added`) set aside from `rb` where only `rb` has it. A column both sides
    have, or one that went the other way, is left on both, so it is compared."""
    lose = [c for c in removed if has_column(ra, c) and not has_column(rb, c)]
    gain = [c for c in added if has_column(rb, c) and not has_column(ra, c)]
    return strip_columns(ra, lose), strip_columns(rb, gain)


def differing(ra: list, rb: list, prefix: str = "") -> set[str]:
    """The columns whose values differ between two lists of rows, row by row. A nested list of rows that
    holds the same number of rows on both sides names its own columns (`candidates.effect_before`), so a
    ruling can allow one of them and nothing else in the nest."""
    out: set[str] = set()
    for x, y in zip(ra, rb):
        if not (isinstance(x, dict) and isinstance(y, dict)):
            continue
        for c in set(x) & set(y):
            if x[c] == y[c]:
                continue
            if (isinstance(x[c], list) and isinstance(y[c], list) and len(x[c]) == len(y[c])
                    and all(isinstance(v, dict) for v in x[c] + y[c])
                    and all(set(u) == set(v) for u, v in zip(x[c], y[c]))):
                out |= differing(x[c], y[c], f"{prefix}{c}.")
            else:
                out.add(prefix + c)
    return out


def ruled_entries(q: dict, said: dict) -> list[str]:
    """The app's entries that wrote a query, as `Q.<entry>` or `Q.<entry>(<id>)`."""
    if said.get("entry"):
        return [said["entry"]]
    return [f"Q.{e['q']}" + (f"({e['id']})" if "id" in e else "") for e in q.get("q") or []]


def compare(a: pathlib.Path, b: pathlib.Path, ruled: tuple[Ruled, ...] = RULED) -> dict[str, dict[str, list]]:
    """What differs between two freezes: {"differs": {...}, "order_only": {...}}. A query is matched by its
    model and text. A query of the app whose text changed is matched by the entry of the app's table that
    writes it and the id it was given (`Q.candidates`, `Q.answer` of one answer), so a page moved to another
    view is still compared with what it read before. A page is matched by its address. `order_only` holds
    what is the same in another order: a query's rows, or a page's lines. `ruled` holds what differs only
    where a ruling allows it (RULED); it does not fail a comparison."""
    fa, fb = (json.loads((d / "freeze.json").read_text(encoding="utf-8")) for d in (a, b))
    out: dict[str, list] = {"queries_only_in_a": [], "queries_only_in_b": [], "status_differs": [],
                            "rows_differ": [], "pages_only_in_a": [], "pages_only_in_b": [], "pages_differ": [],
                            "pages_not_read": []}
    order: dict[str, list] = {"queries": [], "pages": []}
    allowed: list[dict] = []
    target = fa["target"] if fa.get("target") == fb.get("target") else None

    def pair(x: dict, y: dict, said: dict) -> None:
        if x["status"] != y["status"] or (x["status"] != "ok" and (x.get("http"), x.get("reason")) !=
                                          (y.get("http"), y.get("reason"))):
            # Two refusals are the same only with the same HTTP status and reason.
            out["status_differs"].append({**said, "a": x["status"], "b": y["status"],
                                          "reason": x.get("reason") or y.get("reason"),
                                          **({"http": [x.get("http"), y.get("http")],
                                              "reasons": [x.get("reason"), y.get("reason")]}
                                             if x["status"] == y["status"] else {})})
        elif x["status"] == "ok" and x["sha"] != y["sha"]:
            if x["sha_any_order"] == y["sha_any_order"]:
                order["queries"].append(said.get("entry") or said["text"])
                return
            ra, rb = (json.loads((d / q["file"]).read_text(encoding="utf-8"))["rows"] for d, q in ((a, x), (b, y)))
            cols_a, cols_b = ({c for r in rows if isinstance(r, dict) for c in r} for rows in (ra, rb))
            d = {**said, "a": x["file"], "b": y["file"], "rows": [len(ra), len(rb)],
                 "columns_only_in_a": sorted(cols_a - cols_b), "columns_only_in_b": sorted(cols_b - cols_a),
                 "columns_that_differ_row_by_row": sorted(differing(ra, rb))}
            entries = ruled_entries(x, said)
            rule = next((r for r in ruled if r.query(target, entries, d, ra, rb)), None)
            if rule is None:
                # Several rulings on one query: the columns the rulings that name it let it gain or lose (at any
                # depth of nesting) are set aside, each only where one side has it and in the direction a ruling
                # allows; what is left must be the same, or be allowed by another ruling.
                gl = [r for r in ruled if (r.added or r.removed) and r.names(target, entries, d)]
                if gl:
                    sa, sb = one_sided(ra, rb, [c for r in gl for c in r.removed], [c for r in gl for c in r.added])
                    ca, cb = ({c for r in rows if isinstance(r, dict) for c in r} for rows in (sa, sb))
                    rest = {**d, "columns_only_in_a": sorted(ca - cb), "columns_only_in_b": sorted(cb - ca),
                            "columns_that_differ_row_by_row": sorted(differing(sa, sb))}
                    if sa == sb:
                        rule, d = gl[0], {**d, "also_ruling": [r.ruling for r in gl[1:]]}
                    else:
                        other = next((o for o in ruled if o not in gl and o.query(target, entries, rest, sa, sb)), None)
                        if other:
                            rule, d = other, {**d, "also_ruling": [r.ruling for r in gl]}
            if rule is None and fact_columns_added(said, x, ra, rb):
                allowed.append({**d, "ruling": 5, "facts": []})
            elif rule:
                allowed.append({**d, "ruling": rule.ruling, "facts": list(rule.facts)})
            else:
                out["rows_differ"].append(d)

    # A query only this tool sends, to list the pages or to fill a document's example, is no reader's: it is
    # saved, and left out here (a freeze made with --pages-from does not send the ones that list pages).
    qa, qb = ({(q["model"], q["text"]): q for q in f["queries"] if not all(r.startswith(OWN) for r in q["readers"])}
              for f in (fa, fb))
    for k in sorted(set(qa) & set(qb)):
        pair(qa[k], qb[k], {"text": k[1]})
    # What is left on each side, matched by the app's entry and id.
    ea, eb = ({(e["q"], e.get("id")): q for k, q in qs.items() if k not in both for e in q["q"]}
              for qs, both in ((qa, set(qb)), (qb, set(qa))))
    matched_a, matched_b = set(), set()
    for entry in sorted(set(ea) & set(eb), key=lambda e: (e[0], e[1] or "")):
        x, y = ea[entry], eb[entry]
        name = f"Q.{entry[0]}" + (f"({entry[1]})" if entry[1] is not None else "")
        if (x["text"], y["text"]) not in matched_a:   # two entries may write one text: compare the pair once
            pair(x, y, {"entry": name, "text": x["text"], "text_in_b": y["text"]})
        matched_a.add((x["text"], y["text"]))
        matched_b.add(y["text"])
    moved_a = {x for x, _ in matched_a}
    for side, keys, seen in (("a", set(qa) - set(qb), moved_a), ("b", set(qb) - set(qa), matched_b)):
        for k in sorted(keys):
            if k[1] in seen:
                continue
            rule = next((r for r in ruled if r.only_one_side(target, k[1])), None)
            if rule:
                allowed.append({"text": k[1], f"only_in_{side}": True, "ruling": rule.ruling, "facts": list(rule.facts)})
            else:
                out[f"queries_only_in_{side}"].append(k[1])
    pa, pb = ({p["page"]: p for p in f["pages"]} for f in (fa, fb))
    out["pages_only_in_a"] = sorted(set(pa) - set(pb))
    out["pages_only_in_b"] = sorted(set(pb) - set(pa))
    for name in sorted(set(pa) & set(pb)):
        # A page read before it finished is not compared as equal: its text says nothing. Nor is one whose errors
        # changed (the same errors on both sides, such as the app's own check of a stored answer's text, are
        # compared with the text).
        unread = [side for side, p in (("a", pa[name]), ("b", pb[name])) if not p.get("ready", True)]
        if unread or (pa[name].get("errors") or []) != (pb[name].get("errors") or []):
            out["pages_not_read"].append({"page": name, "not_finished": unread,
                                          "errors": [pa[name].get("errors") or [], pb[name].get("errors") or []]})
            continue
        if pa[name]["sha"] != pb[name]["sha"]:
            ta, tb = ((d / p[name]["file"]).read_text(encoding="utf-8").splitlines() for d, p in ((a, pa), (b, pb)))
            if sorted(ta) == sorted(tb):
                order["pages"].append(name)
                continue
            # The two file header lines are dropped by their place: a page line that starts with `--` or `++`
            # reads `---` or `+++` in the diff, and is a change.
            diff = [l for l in list(difflib.unified_diff(ta, tb, "a", "b", lineterm="", n=0))[2:] if not l.startswith("@@")]
            d = {"page": name, "lines": diff[:12], "more": max(0, len(diff) - 12)}
            rule = next((r for r in ruled if r.page(target, name, diff)), None)
            if rule:
                allowed.append({**d, "ruling": rule.ruling, "facts": list(rule.facts)})
            else:
                out["pages_differ"].append(d)
    return {"differs": out, "order_only": order, "ruled": allowed}


def view_orders(package: pathlib.Path = TEMPLATE) -> dict[tuple[str, str], list[str]]:
    """(source, view) -> the columns its `order_by` names, in order, for every view of the package's .malloy
    files that orders its rows."""
    out: dict[tuple[str, str], list[str]] = {}
    for f in sorted(package.glob("*.malloy")):
        text = _bare(f.read_text(encoding="utf-8"))
        starts = list(re.finditer(r"^source:\s*`?(\w+)`?\s+is\s+", text, re.M))
        for i, st in enumerate(starts):
            body = text[st.end():starts[i + 1].start() if i + 1 < len(starts) else len(text)]
            for v in re.finditer(r"\bview:\s*`?(\w+)`?\s+is\s*\{", body):
                depth, j = 1, v.end()
                while depth and j < len(body):
                    depth += {"{": 1, "}": -1}.get(body[j], 0)
                    j += 1
                own = re.sub(r"\bnest:\s*\w+\s+is\s*\{[^{}]*\}", "", body[v.end():j - 1])
                m = re.search(r"\border_by:\s*([^\n]*)", own)
                if m:
                    out[(st.group(1), v.group(1))] = [re.sub(r"\s+(asc|desc)$", "", c.strip()).strip("`")
                                                      for c in m.group(1).split(",") if c.strip()]
    return out


def order_ties(out: pathlib.Path) -> list[dict]:
    """Each query of the app in a freeze whose view's order_by leaves two different rows tied: the order of
    those rows is the database's, and can change between two freezes of the same record."""
    frozen = json.loads((out / "freeze.json").read_text(encoding="utf-8"))
    shapes = {s.name: s for s in app_queries()}
    orders = view_orders()
    found = []
    for q in frozen["queries"]:
        if q.get("status") != "ok" or not q.get("q"):
            continue
        s = shapes.get(q["q"][0]["q"])
        cols = orders.get((s.source, s.view)) if s else None
        if not cols:
            continue
        rows = json.loads((out / q["file"]).read_text(encoding="utf-8"))["rows"] or []
        for x, y in zip(rows, rows[1:]):
            if all(c in x for c in cols) and all(x[c] == y.get(c) for c in cols) and x != y:
                found.append({"query": q["text"], "order_by": cols, "row": {c: x[c] for c in cols}})
                break
    return found


def differs(diff: dict[str, dict[str, list]], strict: bool = False) -> bool:
    """Whether a comparison found a difference: any at all with `strict`, else any that is not order alone."""
    return any(diff["differs"].values()) or (strict and any(diff["order_only"].values()))


# ---- The model's size ----

MEASURE_DEF = r"""
// Compile one Malloy model and measure its compiled definition: written out as JSON (every object a source
// shares with another written again, as a response that carries the definition writes it), and with each
// object counted once (what it holds in memory). Every source location in a definition repeats its file's
// whole address, so `folder` is how much of the JSON is the package folder's own path: the size that does
// not move with where the package happens to be is json - folder.
// argv: the @malloydata folder, the package, the model file.
import { readFile } from 'node:fs/promises'
const [malloyHome, dir, file] = process.argv.slice(2)
const { SingleConnectionRuntime } = await import(`${malloyHome}/malloy/dist/index.js`)
const { DuckDBConnection } = await import(`${malloyHome}/db-duckdb/dist/index.js`)
const connection = new DuckDBConnection('duckdb', ':memory:', dir)
const runtime = new SingleConnectionRuntime({ urlReader: { readURL: async (u) => readFile(u, 'utf8') }, connection })
const began = performance.now()
const model = await runtime.loadModel(new URL(`file://${dir}/${file}`)).getModel()
const compileMs = Math.round(performance.now() - began)
const def = model._modelDef
const prefix = `file://${dir}/`
function measure(root) {
  let json = 0, memory = 0, folder = 0, memoryFolder = 0, locations = 0
  const seen = new Set()
  const stack = [[root, true]]
  while (stack.length) {
    const [v, first] = stack.pop()
    if (typeof v === 'string') {
      json += v.length + 2
      if (first) memory += v.length + 2
      if (v.startsWith(prefix)) { folder += prefix.length; locations += 1; if (first) memoryFolder += prefix.length }
      continue
    }
    if (v === null || typeof v !== 'object') { json += 4; if (first) memory += 4; continue }
    const isNew = !seen.has(v)
    if (isNew) seen.add(v)
    for (const [k, c] of Object.entries(v)) {
      json += k.length + 3
      if (first && isNew) memory += k.length + 3
      stack.push([c, first && isNew])
    }
  }
  return { json, memory, folder, memoryFolder, locations, objects: seen.size }
}
const whole = measure(def)
const entries = Object.entries(def.contents ?? {}).map(([name, d]) => ({ name, type: d.type, ...measure(d) }))
entries.sort((a, b) => b.json - a.json || a.name.localeCompare(b.name))
const types = {}
for (const e of entries) types[e.type] = (types[e.type] || 0) + 1
console.log(JSON.stringify({ file, compile_ms: compileMs, json_bytes: whole.json, json_bytes_less_folder: whole.json - whole.folder,
  memory_bytes: whole.memory, memory_bytes_less_folder: whole.memory - whole.memoryFolder, objects: whole.objects,
  source_locations: whole.locations, entries: entries.length, types,
  largest: entries.slice(0, 8).map(({ name, type, json, folder, memory, memoryFolder }) => ({ name, type, json_bytes_less_folder: json - folder, memory_bytes_less_folder: memory - memoryFolder })) }))
process.exit(0)
"""


def laid_down(home: pathlib.Path) -> pathlib.Path:
    """The whole history package as history_model.py lays it down over an empty local record, in `home`:
    what a server serves, and what Malloy compiles. Needs DuckDB, to write the empty tables."""
    import history_server
    return history_server.build_package(home)


def text_size(package: pathlib.Path) -> dict:
    """The model's size as its text says it: every count here is read from the .malloy files and from
    record.SCHEMA, with nothing compiled. A source is counted when history.malloy declares it, imports it,
    or is built on it. cost.malloy is a model of its own: its sources are counted apart, and what only they
    read is said so."""
    import record
    model = ModelText(package)
    names = model.names()
    in_model = model.reaches(names.values())
    app: set[str] = set()
    for s in app_queries():
        app |= model.named(s.text)
    script = {names[n] for n in [record.stored_source(t) for t in record.SCHEMA]
              + [record.resume_source(t) for t in record.RESUME_TABLES] if n in names}
    docs = {names[s] for s, _, _ in doc_views(names) if s in names}
    for example in doc_examples():
        docs |= model.named(example)
    under = model.reaches(app | script | docs)
    cost = {s.id for s in model.sources.values() if s.file == COST_MODEL}
    under_cost = model.reaches(cost)
    by_reader = {"the app": 0, "a script, not the app": 0, "a document only": 0, "only another source": 0,
                 "only cost.malloy": 0, "nothing": 0}
    by_kind: dict[str, int] = {}
    for sid in in_model:
        who = ("the app" if sid in app else "a script, not the app" if sid in script else "a document only"
               if sid in docs else "only another source" if sid in under else "only cost.malloy"
               if sid in under_cost else "nothing")
        by_reader[who] += 1
        kind = model.sources[sid].kind
        by_kind[kind] = by_kind.get(kind, 0) + 1
    seen: dict = {}
    base = {sid: model.chain(sid, False, seen) for sid in in_model}
    joined = {sid: model.chain(sid, True, seen) for sid in in_model}
    deepest_base = max(base, key=lambda n: (base[n], n))
    deepest_joined = max(joined, key=lambda n: (joined[n], n))
    name = lambda sid: model.sources[sid].name
    return {
        "stored_tables": len(record.SCHEMA),
        "stored_columns": sum(len(v[1]) for v in record.SCHEMA.values()),
        "sources": len(in_model),
        "sources_of_cost_malloy": sorted(s.name for s in model.sources.values() if s.id in cost),
        "sources_outside_both_models": sorted(s.id for s in model.sources.values() if s.id not in in_model | cost),
        "sources_by_kind": dict(sorted(by_kind.items())),
        "sources_by_reader": by_reader,
        "sources_nothing_reaches": sorted(name(sid) for sid in in_model if sid not in under | under_cost),
        "names_imported_under_another_name": len(model.renamed.get(MODEL, {})),
        "joins": sum(len(model.sources[sid].joins) for sid in in_model),
        "deepest_base_chain": base[deepest_base], "deepest_base_chain_source": name(deepest_base),
        "deepest_chain_with_joins": joined[deepest_joined], "deepest_chain_with_joins_source": name(deepest_joined),
        "app_queries": len(app_queries()),
        "app_sources": len(app),
        "malloy_files": len([f for f in package.glob("*.malloy") if f.name != COST_MODEL]),
        "malloy_lines": sum(len(f.read_text(encoding="utf-8").splitlines()) for f in package.glob("*.malloy") if f.name != COST_MODEL),
    }


def compiled_size(package: pathlib.Path, model: str = MODEL) -> dict:
    """The compiled definition of one model of the package, measured by Malloy itself (MEASURE_DEF). Needs
    node and this repository's node_modules."""
    home = REPO / "node_modules" / "@malloydata"
    if not shutil.which("node") or not (home / "malloy" / "dist" / "index.js").is_file():
        raise SystemExit(f"Cannot compile the model: node, or Malloy at {home}, is missing. Fix: bun install.")
    with tempfile.TemporaryDirectory() as d:
        js = pathlib.Path(d) / "measure_def.mjs"
        js.write_text(MEASURE_DEF, encoding="utf-8")
        got = subprocess.run(["node", "--max-old-space-size=8192", str(js), str(home), str(package.resolve()), model],
                             capture_output=True, text=True, timeout=1800)
    if got.returncode != 0:
        raise SystemExit(f"Malloy did not compile {model}: {got.stderr[-2000:]}")
    return json.loads(got.stdout.strip().splitlines()[-1])


# ---- The command ----

def serve(rows: pathlib.Path, root: pathlib.Path, ports: str | None):
    """A Publisher serving the history package over a copy of the record in `rows`. Returns (the server, how
    long it took to serve)."""
    import history_server
    if ports:
        os.environ["HISTORY_PORTS"] = ports
    began = time.time()
    with contextlib.redirect_stdout(io.StringIO()):
        stored = history_server.store(rows, root / "record")
    class Patient(history_server.Served):
        def wait(self, seconds: float = 1200) -> None:   # the package takes minutes to load; longer on a busy machine
            super().wait(seconds)

    server = Patient(root / "server", {"record": stored})
    try:
        server.use("record")
    except BaseException:
        # A package that does not load is the answer, not a reason to leave the server running on its port:
        # the next freeze would be answered by it, from this tree's files.
        server.stop()
        raise
    return server, round(time.time() - began, 1)


def load_times(log: pathlib.Path) -> dict:
    """What the server's own log says the package's load took."""
    m = re.search(r"Package load via worker pool completed (\{.*?\})\s*$", log.read_text(encoding="utf-8", errors="replace"), re.M)
    try:
        said = json.loads(m.group(1)) if m else {}
    except ValueError:
        said = {}
    return {"server_compile_seconds": round(said["compileDurationMs"] / 1000, 1)} if "compileDurationMs" in said else {}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    fz = sub.add_parser("freeze")
    fz.add_argument("--rows", type=pathlib.Path, help="a record: a Parquet store, or R's out folder")
    fz.add_argument("--ports", help="REST,MCP ports for the server this starts (default: two free ports)")
    fz.add_argument("--publisher", help="a Publisher that already serves the history package")
    fz.add_argument("--environment", default="default")
    fz.add_argument("--package", default="history")
    fz.add_argument("--out", type=pathlib.Path, required=True)
    fz.add_argument("--target")
    fz.add_argument("--entities", type=int, default=None, help="at most this many pages of each kind")
    fz.add_argument("--pages-from", type=pathlib.Path, help="an earlier freeze: read exactly its pages")
    fz.add_argument("--no-pages", action="store_true", help="freeze the queries of the scripts and documents only")
    cp = sub.add_parser("compare")
    cp.add_argument("a", type=pathlib.Path)
    cp.add_argument("b", type=pathlib.Path)
    cp.add_argument("--strict", action="store_true", help="fail on rows or lines in another order too")
    sz = sub.add_parser("size")
    sz.add_argument("--compiled", action="store_true", help="also compile the model and measure its definition")
    a = ap.parse_args(argv)
    if a.cmd == "freeze":
        if bool(a.rows) == bool(a.publisher):
            ap.error("name the record: --rows <folder>, or --publisher <url> of a server that serves it")
        a.out.mkdir(parents=True, exist_ok=True)
        if a.publisher:
            freeze(Answers(a.publisher, a.environment, a.package), a.out, a.target, a.entities, a.pages_from,
                   not a.no_pages)
            return 0
        root = pathlib.Path(tempfile.mkdtemp(prefix="history-freeze-"))
        server = None
        try:
            server, took = serve(a.rows, root, a.ports)
            timing = {"serve_seconds": took, **load_times(server.log)}
            freeze(Answers(f"http://127.0.0.1:{server.port}", "default", "history"), a.out, a.target, a.entities,
                   a.pages_from, not a.no_pages, timing)
        finally:
            if server:
                server.stop()
            shutil.rmtree(root, ignore_errors=True)
        return 0
    if a.cmd == "compare":
        diff = compare(a.a, a.b)
        print(json.dumps(diff, indent=1, ensure_ascii=False))
        return 1 if differs(diff, a.strict) else 0
    with tempfile.TemporaryDirectory() as d:
        size = text_size(model_files(pathlib.Path(d) / "text"))
        if a.compiled:
            size["compiled"] = compiled_size(laid_down(pathlib.Path(d) / "history"))
    print(json.dumps(size, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
