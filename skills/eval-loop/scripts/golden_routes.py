#!/usr/bin/env python3
"""A golden's routes and needs on one model version (Golden, GO6 and GO7). Stdlib only.

  python3 golden_routes.py request --set <set> [--qid Q ...] --out <dir>   # the golden agent's request
  python3 golden_routes.py ask     --set <set> [--qid Q ...]                # spawn it (one paid call); --held-out: those with none
  python3 golden_routes.py check   --set <set> --reply <reply.json>         # run each route, keep the result
  python3 golden_routes.py rerun   --set <set> [--aim Q ...] [--by loop|person]   # after a model change
  python3 golden_routes.py copies  --set <set> [--working]                  # each stored route on its copies (free)
  python3 golden_routes.py answers --set <set> --run <run> [--run <run>]    # a right answer's source and fields as a route (free)
  python3 golden_routes.py verify  --set <set>                              # run every stored route again (free)
  python3 golden_routes.py rewrite --set <set> --qid Q [--qid Q ...]        # ask again and keep what reproduces
  python3 golden_routes.py resolve --set <set> --qid Q --side raw|model --by <who> --why "<sentence>"

A ROUTE is a query over what the model publishes that answers a question at
the highest level the model publishes. Its NEEDS are the fields it reads, as
the served model's own report of the query names them
(boxes/measure_rules.query_shape). A question the model cannot answer in full is
one of three cases (golden_rules.NOT_ANSWERED_IN_FULL). The data does not
cover all that was asked (a period it holds no rows for): the question has a
route over the fields a right answer reads, and the line says what the data
holds (`dataHolds`); its route `runs`, with no value to reproduce. The data
has no such thing, or the model lacks a definition it could have: NO route,
and the line names what is lacking (`missing`, with `lacks`). A query that still gives the golden's value there is kept as the
value's `derivation` (golden_rules.DERIVATION): it is run and checked like a
route, and nothing reads it as one. `check` refuses a reply that gives a
route beside a `missing` entry. Routes and needs belong to a question AND a
model version, so they are kept outside the golden's fixed part
(golden_rules.FIXED_PART): in `routes.jsonl` beside the set's cases, one line
per question and model version (the served package's content hash), and in a
held-out question's case in `held-out/routes.jsonl`, which the conductor
never opens, and which git never prints (ledger.hide_sealed_from_git). A run's record keeps them as a Routes value (boxes/values.py),
which Pin builds from these lines for the Subject it pins.

The golden agent writes routes; this script checks them. It runs each route on
the served model and keeps whether it reproduces the value of the reading it
answers (golden_rules.ROUTE_STATES). It never writes a golden's fixed part.
When every route of a question runs and none reproduces, the model and the
raw data disagree: the golden is set to needs_review (disagreed) with both
values kept, and is not scored until someone says which is right and why
(`resolve`).

A question has SEVERAL routes, and each says where it came from
(golden_rules.ROUTE_ORIGINS). The golden agent writes the first. A COPY is
just another route (golden_rules, "a route on a copy of its source"): for
each published source built on a route's source, the route's own query is run
there and kept as a route with what it gave (golden_rules.COPY_STATES). The
query goes through the file the package publishes: its `index.malloy` when
it has one, else the file that declares the copy. A query the server could
not run is `unchecked`, never "gives another value". `check` and `rerun`
make them; `copies` does it for the lines already stored for the model
version now served, runs again any that could not be checked or went to a
file the package does not answer through, and asks no agent. And when a
RIGHT answer's final query read a source and fields that are not a route yet,
`answers` runs that query and keeps the pair as a route when its rows hold
the golden's value (add_answer_routes). Only the golden agent's routes say
how the question is meant to be answered: the route check, a stale route and
what happens after a model change read those alone (golden_rules.own_routes).

`rerun` is the check after a model change (GO7): it runs every route stored
for the model version the set last checked on the version now served. A
route that still gives its value carries over. For the rest it applies
golden_rules.after_change, by authority, and lists the questions the golden
agent must write routes for again: every question the change aims at (it is
given the aims only when the change altered the model's fields), and those
whose routes no longer run. Such a question's line waits
(golden_rules.AWAITING_REWRITE) and is not read as its routes until the agent
wrote them. `rewrite` asks the agent for those questions and keeps a
question's new routes only when one reproduces the golden's value, or the
agent says which definition the model lacks. It never changes a golden.

Exit codes: 0 done, nothing to flag; 1 something to act on (a route that
does not reproduce, a question to re-ask, a disagreement); 2 usage or a
server that cannot be reached.
"""
from __future__ import annotations

import argparse
import datetime
import json
import pathlib
import re
import shutil
import sys
from typing import Any, Callable

sys.dont_write_bytecode = True

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import publisher_rest  # noqa: E402
from boxes import golden_rules, measure_rules, values  # noqa: E402

ROUTES_FILE = "routes.jsonl"

# The request the conductor sends the golden agent (role `deriver`, whose one
# file is eval-import reference/deriving-a-golden.md). Everything it needs is
# in its working folder: the model's text and `questions.json`.
REQUEST = """You are the golden agent. Follow {skills_dir}/eval-import/reference/deriving-a-golden.md,
section "Write the routes", exactly.

Your working folder holds the whole model under test ({files}) and questions.json: each question
with its golden's fixed part (its authority, its value, the definitions it rests on, its rubric).
Read every model file before you write a route. You have no Publisher tools: a script runs each
route on the served model afterwards and keeps whether it gives the golden's value.

Answer with ONE JSON object and nothing after it:

{{"questions": [
  {{"qid": "<qid>",
    "authority": "<one of {authorities}>",
    "definitions": [{{"term": "<word>", "source": "model" | "attested" | "nobody",
                     "field": "<kind:source:name, for model>", "convention": "<id, for attested>"}}],
    "routes": [{{"query": "run: <source> -> {{ ... }}", "reading": <index into rubric.readings, 0 for the
                 golden's own value>, "why": "<one sentence: why this is the highest level the model
                 publishes for it>"}}],
    "missing": [{{"term": "<word>", "why": "<which definition the model lacks, in one sentence>",
                 "lacks": "definition" | "data"}}],
    "dataHolds": "<only when the data does not cover all that was asked: what it holds, in one sentence>",
    "derivation": [{{"query": "run: <source> -> {{ ... }}", "reading": <as for a route>,
                     "why": "<one sentence: what you built by hand that the model lacks>"}}]}}
]}}

- Name the answer's columns as the golden's value names them (alias them: `revenue is total_sales`).
- Use only the sources, views and fields the model publishes. Never `.table(` or `.sql(`.
- A question the model cannot answer in full is one of three cases. Tell them apart:
  1. The data does not cover all that was asked (a period or a place it holds no rows for). The fields a
     right answer reads exist. Give the ROUTE over those fields, leave `missing` empty, and say in
     `dataHolds` what the data holds. A `missing` entry that names a period is refused.
  2. The data has no such thing (an attribute no table holds). NO route: a `missing` entry with
     `"lacks": "data"`.
  3. The model lacks a definition it could have. NO route: say in `missing` which definition it lacks.
  In cases 2 and 3 search has nothing to find, and that is the finding. A route beside a `missing` entry is
  refused: give one or the other.
- With a definition missing, a query that still gives the golden's value from the fields the model does
  publish (a window, a filter, a join or a field you build by hand, `extend` included) goes in
  `derivation`, never in `routes`. It shows the value still follows from the model's pieces. Nothing is
  scored against it. Leave `derivation` out when the question has routes.
- State the authority and definitions you read off the question, the set and the model. Where they
  differ from the golden's, the script reports it for a person; it never changes the golden.
"""


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


# ---------------------------------------------------------------- the set

class Server:
    """The model server the set's eval.toml names."""

    def __init__(self, set_dir: pathlib.Path, publisher: str | None = None):
        cfg = config.load(set_dir)
        meta = cfg.set_meta
        self.publisher = publisher or cfg.model_publisher()
        self.environment = cfg.need(None, "model", "environment", "--environment")
        self.package = cfg.need(None, "model", "package", "--package")
        self.model_path = meta.get("targetModelPath") or ""
        repo = cfg.get("model", "repo")
        self.repo = (set_dir / repo).resolve() if repo and not pathlib.Path(repo).is_absolute() else \
            (pathlib.Path(repo) if repo else None)

    def content_hash(self) -> str | None:
        return publisher_rest.package_identity(self.publisher, self.environment, self.package).get(
            "sourceContentSha")

    def query_path(self) -> str:
        """The model file a route is sent to. The set's `targetModelPath`
        while the served package publishes that file. A package with an
        `index.malloy` publishes only what that file exports, and only
        through it: a query sent to any other model file answers 404. So once
        a curate edit adds one, the routes are sent to the file the package
        publishes. Read from the server's own list of models, once. A list
        that cannot be read leaves the set's path."""
        if getattr(self, "_query_path", None) is None:
            listed = self.listed()
            self._query_path = (SURFACE_FILE if listed and self.model_path not in listed and SURFACE_FILE in listed
                                else self.model_path)
        return self._query_path

    def listed(self) -> list[str]:
        """The model files the server lists for the package, read once; empty when it cannot be read."""
        if getattr(self, "_listed", None) is None:
            try:
                self._listed = list((MODEL_PATHS or publisher_rest.model_paths)(
                    self.publisher, self.environment, self.package))
            except Exception:  # noqa: BLE001 -- a server that cannot list its models
                self._listed = []
        return self._listed

    def surface(self) -> str:
        """The file the package publishes through, when it has one (SURFACE_FILE among the files the server
        lists); "" otherwise. With one, no other model file answers a query."""
        return SURFACE_FILE if SURFACE_FILE in self.listed() else ""


# The file that is a package's published surface when the package has one (golden_rules.SURFACE_FILE).
SURFACE_FILE = golden_rules.SURFACE_FILE
# How a package's served model files are listed: publisher_rest.model_paths, replaced in tests.
MODEL_PATHS: Callable[..., list[str]] | None = None
# How a query is sent: publisher_rest.timed_query, replaced in tests.
SEND: Callable[..., dict[str, Any]] = publisher_rest.timed_query
# The compiled model's entities by source (check_findable.compiled_entities), replaced in tests.
ENTITIES: Callable[..., dict[str, set[str]] | None] | None = None


def compiled(server: Server) -> dict[str, set[str]]:
    global ENTITIES
    if ENTITIES is None:
        import check_findable  # noqa: E402
        ENTITIES = check_findable.compiled_entities
    return ENTITIES(server.publisher, server.environment, server.package) or {}


def cases_by_qid(set_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Every case with its golden in place, the sealed ones included."""
    return {c["qid"]: c for c in ledger.read_cases(set_dir) if c.get("qid")}


def routes_path(set_dir: pathlib.Path, case: dict[str, Any]) -> pathlib.Path:
    """Where a question's routes are kept: held-out ones beside its sealed golden."""
    return set_dir / ledger.SEALED / ROUTES_FILE if ledger.is_held_out(case) else set_dir / ROUTES_FILE


def read_routes(set_dir: pathlib.Path) -> list[dict[str, Any]]:
    """Every stored routes line, both files."""
    out: list[dict[str, Any]] = []
    for f in (set_dir / ROUTES_FILE, set_dir / ledger.SEALED / ROUTES_FILE):
        if f.is_file():
            out += [x for x in ledger.read_jsonl(f) if isinstance(x, dict) and x.get("qid")]
    return out


def routes_for(set_dir: pathlib.Path, model: str, older_goldens: bool = False) -> dict[str, dict[str, Any]]:
    """{qid: its routes line} for one model version: the lines that may be read as evidence. A line checked
    against another golden (repaired since, or a line that does not say which) is left out, so the question reads as having no routes until `rerun` runs them against the value it holds now;
    `older_goldens` keeps it in, for `rerun` itself."""
    lines = {x["qid"]: x for x in read_routes(set_dir) if x.get("model") == model}
    if older_goldens or not lines:
        return lines
    cases = cases_by_qid(set_dir)

    def of_this_golden(q: str, x: dict[str, Any]) -> bool:
        try:
            return q not in cases or not of_older_golden(x, golden_sha(set_dir, cases[q]))
        except golden_rows.GoldenRowsError:
            return False    # its rows are gone, so nothing says what the line was checked against
    return {q: x for q, x in lines.items() if of_this_golden(q, x)}


def latest_routes(set_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """{qid: the last line written for it}, whatever the model version and the golden it was checked against:
    which queries there are to run again (`rerun`). Never evidence of what a golden is worth now, which is
    `routes_for` the model served."""
    out: dict[str, dict[str, Any]] = {}
    for x in read_routes(set_dir):
        out[x["qid"]] = x
    return out


def write_line(set_dir: pathlib.Path, case: dict[str, Any], line: dict[str, Any]) -> None:
    """Keep one question's routes for one model version, replacing the line
    for the same question and version."""
    f = routes_path(set_dir, case)
    f.parent.mkdir(parents=True, exist_ok=True)
    if ledger.is_held_out(case):
        # Before the sealed file changes in the working tree: git prints nothing of it (paid proof run: a
        # plain `git diff` in the model's repository showed the routes of held-out questions).
        ledger.hide_sealed_from_git(set_dir)
    kept = [x for x in (ledger.read_jsonl(f) if f.is_file() else [])
            if not (x.get("qid") == line["qid"] and x.get("model") == line["model"])]
    f.write_text("".join(json.dumps(x, ensure_ascii=False, sort_keys=True) + "\n" for x in [*kept, line]))


def golden_sha(set_dir: pathlib.Path, case: dict[str, Any]) -> str:
    """The hash of the golden's fixed part, as Pin takes it (pin.fixed_part_of). Raises
    golden_rows.GoldenRowsError when the golden keeps its rows in a file that cannot be read."""
    from boxes import pin
    part = pin.fixed_part_of(set_dir, case)
    return values.sha(part) if part else ""


def sha_or_refuse(set_dir: pathlib.Path, case: dict[str, Any]) -> str:
    """golden_sha for a line about to be written, or a call about to be paid for."""
    try:
        return golden_sha(set_dir, case)
    except golden_rows.GoldenRowsError as exc:
        what = "a held-out question's rows file cannot be read" if ledger.is_held_out(case) else str(exc)
        raise SystemExit(f"Refused: {what}, so nothing says which golden a route was checked against.\n"
                         f"Fix: put the file at the golden's `path`, or give the golden a `value`.") from None


def of_older_golden(line: dict[str, Any], sha: str) -> bool:
    """Whether a routes line was checked against another golden than the one whose hash is `sha`: the
    golden was repaired since, so the line's states say nothing of the value it holds now. A line with
    no stamp does not say which golden it was checked against, so it is one too."""
    return (line.get("goldenSha") or "") != sha


# ---------------------------------------------------------------- one route

# A route reads only what the model publishes: never a table or SQL of its own.
REFUSED_IN_ROUTE = (".table(", ".sql(")
# A query-level `extend` (a join or a field the model does not declare) runs,
# and is noted: the model does not publish that route, and the golden agent
# says in `missing` what the model lacks.
BUILT_IN_QUERY = " extend "


def need_ids(shape: dict[str, Any] | None, entities: dict[str, set[str]]) -> list[str]:
    """The route's needs as entity ids (kind:source:path), each field it reads
    taken with its kind from the compiled model; a field the model does not
    list (a column read inside an expression) keeps the kind `field`."""
    src = (shape or {}).get("sourceName") or ""
    have = entities.get(src) or set()
    out = []
    for f in measure_rules.query_fields(shape):
        kind = next((k.split(":", 1)[0] for k in have if k.split(":", 1)[1] == f), "field")
        out.append(f"{kind}:{src}:{f}")
    if (shape or {}).get("viewName"):
        out.append(f"view:{src}:{shape['viewName']}")
    return out


def route_path(server: Any) -> str:
    """The model file a route is sent to (Server.query_path); a server object that has none keeps its `model_path`."""
    return server.query_path() if hasattr(server, "query_path") else server.model_path


def run_route(route: dict[str, Any], golden: dict[str, Any], server: Server,
              entities: dict[str, set[str]], data_holds: str | None = None) -> dict[str, Any]:
    """One route run on the served model: what it reads and its state.
    `data_holds` is the line's note for a question the data does not cover in
    full (golden_rules.DATA_HOLDS): its route has no value to reproduce."""
    q = str(route.get("query") or "").strip()
    reading = route.get("reading") if isinstance(route.get("reading"), int) else 0
    origin = golden_rules.origin_of(route)
    out = {"query": q, "reading": reading, "why": str(route.get("why") or ""), "origin": origin,
           **{k: route[k] for k in golden_rules.ORIGIN_KEYS if k != "origin" and route.get(k)}}
    if not q:
        return {**out, "state": "fails", "note": "no query"}
    bad = [x.strip() for x in REFUSED_IN_ROUTE if x in f" {q} "]
    if bad:
        return {**out, "state": "fails", "note": f"it uses {', '.join(bad)}: a route reads only what the "
                                                 f"model publishes"}
    got = SEND(server.publisher, server.environment, server.package, route_path(server), q)
    shape = measure_rules.query_shape(got.get("path"))
    # A route taken from an answer names its columns its own way: its rows must hold the value.
    judge = golden_rules.answer_route_state if origin == "answer" else golden_rules.route_state
    state, note = judge(golden_rules.reading_value(golden, reading), got.get("rows"), got.get("error"), data_holds)
    if BUILT_IN_QUERY in f" {q} ":
        note = (note + "; " if note else "") + ("it builds a join or a field inside the query, which the model "
                                                "does not publish")
    if state != "fails" and shape is None:
        note = (note + "; " if note else "") + "the server sent no report of what the query reads"
    # A route that rests on the judges (golden_rules.ATTESTED_BY_JUDGES) is not held to a value no script
    # could find: it stays while its query runs. One a script now finds the value for no longer rests on them.
    if out.get("attested_by"):
        if state == "reproduces":
            out.pop("attested_by")
        elif state != "fails":
            state, note = "runs", golden_rules.ATTESTED_NOTE
    return {**out, "source": (shape or {}).get("sourceName") or "", "view": (shape or {}).get("viewName") or "",
            "joins": measure_rules.join_paths(shape), "fields": measure_rules.query_fields(shape),
            "needs": need_ids(shape, entities), "state": state, "note": note,
            # Kept only for a route that differs, so both values can be read; never for a held-out
            # question, whose routes file the conductor never opens anyway.
            **({"rows": (got.get("rows") or [])[:20]} if state == "differs" else {})}


# Each source the package declares, with the source it is built on and the
# file that declares it (simulate.source_filters, read from the model files),
# replaced in tests. Empty with no model repository: nothing is then said of copies.
SOURCES: Callable[..., dict[str, dict[str, Any]]] | None = None


def declared_sources(server: Server) -> dict[str, dict[str, Any]]:
    global SOURCES
    if SOURCES is None:
        import simulate  # noqa: E402
        SOURCES = simulate.source_filters
    return SOURCES(getattr(server, "repo", None)) or {}


def copy_sources(source: str, defs: dict[str, dict[str, Any]], entities: dict[str, set[str]]) -> list[str]:
    """The published sources built on `source`: built on it by the model's
    files (golden_rules.built_on), and published by the served model
    (`entities`, the compiled model's sources). The second is read from the
    server, never guessed: a source the package does not publish returns
    nothing in search."""
    return [s for s in golden_rules.built_on({k: v.get("parent") for k, v in defs.items()}, source)
            if s in entities]


def copy_path(server: Server, defs: dict[str, dict[str, Any]], copy: str) -> str:
    """The model file a copy's query is sent to. A package with a published surface (`index.malloy`)
    answers only through that file, so the copy's query goes there, as a route does. Without one, the
    file that declares the copy: a report's own source is not in the set's model file. (Paid run 9: the
    declaring file was used on a curated package too, which answers 404 for it.)"""
    surface = server.surface() if hasattr(server, "surface") else ""
    return surface or defs[copy].get("file") or route_path(server)


def copy_routes(ran: list[dict[str, Any]], golden: dict[str, Any], server: Server, entities: dict[str, set[str]],
                defs: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The routes on a copy (golden_rules, "a route on a copy of its source"):
    for each golden agent's route that reproduces and each published source
    built on its source, the route's own query run there, through the file
    the package publishes (copy_path), kept as a route with the origin `copy`
    and what the query gave (golden_rules.COPY_STATES). An error is never
    "gives another value": a query the server refused is `fails`, and any
    other error is `unchecked`. Sent with no givens, as an answerer's first
    query is: a copy filtered by a given reads its default."""
    out = []
    for r in golden_rules.own_routes(ran):
        if r.get("state") != "reproduces":
            continue
        for copy in copy_sources(r.get("source") or "", defs, entities):
            q = golden_rules.copy_query(r.get("query"), r["source"], copy)
            base = {"reading": r.get("reading") or 0, "why": "", "source": copy, "view": r.get("view") or "",
                    "joins": list(r.get("joins") or []), "fields": list(r.get("fields") or []),
                    # The same fields, on the copy: a need is a field on the source its query enters.
                    "needs": [":".join([n.split(":")[0], copy, *n.split(":")[2:]]) for n in r.get("needs") or []],
                    "origin": "copy", "from": r["source"], "model_path": copy_path(server, defs, copy),
                    "built": defs[copy].get("by") or "extend"}
            if q is None:
                out.append({**base, "query": "", "state": "unchecked",
                            "note": "the route does not start `run: <source> ->`, so it was not run on the copy"})
                continue
            got = SEND(server.publisher, server.environment, server.package, base["model_path"], q)
            state, note = golden_rules.copy_state(golden_rules.reading_value(golden, r.get("reading")),
                                                  got.get("rows"), got.get("error"), got.get("httpStatus"))
            out.append({**base, "query": q, "state": state, "note": note})
    return out


def assemble(agent: list[dict[str, Any]], copies: list[dict[str, Any]],
             answers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A question's routes in the order they are kept: the golden agent's,
    then the copies of them, then the ones taken from right answers. A copy
    or an answer's route that reads the same source and fields as a route
    already kept is not kept twice."""
    out = list(agent)
    for r in [*copies, *answers]:
        if golden_rules.route_key(r) not in {golden_rules.route_key(x) for x in out}:
            out.append(r)
    return out


def with_copies(ran: list[dict[str, Any]], golden: dict[str, Any], server: Server,
                entities: dict[str, set[str]], defs: dict[str, dict[str, Any]],
                answers: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """The golden agent's routes as run, with the copies of the ones that
    reproduce (copy_routes) and the routes kept from right answers."""
    return assemble(ran, copy_routes(ran, golden, server, entities, defs), answers or [])


def copies_of(routes: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """The routes of a line that are copies (the origin `copy`)."""
    return [r for r in routes or [] if golden_rules.origin_of(r) == "copy"]


def copies_stale(routes: list[dict[str, Any]], server: Server, defs: dict[str, dict[str, Any]],
                 entities: dict[str, set[str]]) -> bool:
    """Whether a line's copies must be run (again): a published source built
    on a reproducing route's source has no copy route, or one too many is
    stored; one could not be checked; or one was sent to a file the package
    does not answer through (what the 404 notes of paid run 9 look like)."""
    # The copies assemble would keep, read the way it keeps them: one for each reproducing route of the
    # golden agent's and each published source built on its source, unless a route already kept reads the
    # same fields on that source (another route, or the copy of an earlier route that reads the same
    # fields: two routes that differ only in how the query is written have one copy between them).
    kept = {golden_rules.route_key(r) for r in routes if golden_rules.origin_of(r) != "copy"}
    now = []
    for r in golden_rules.own_routes(routes):
        if r.get("state") != "reproduces":
            continue
        for c in copy_sources(r.get("source") or "", defs, entities):
            key = (c, golden_rules.route_key(r)[1])
            if key not in kept:
                kept.add(key)
                now.append((r["source"], c))
    stored = copies_of(routes)
    return (sorted((c.get("from"), c.get("source")) for c in stored) != sorted(now)
            or any(c.get("state") == "unchecked" or c.get("state") not in golden_rules.COPY_STATES
                   or c.get("model_path") != copy_path(server, defs, c["source"]) for c in stored))


def fill_copies(set_dir: pathlib.Path, server: Server, working_only: bool = False) -> dict[str, Any]:
    """The copies of every line stored for the model version now served that
    has none yet, or whose stored ones are stale (copies_stale). Free: it runs
    queries and asks no agent. A line is written again only when one of its
    routes has a published source built on its source, so a package with none
    is left as it is. `working_only` leaves the held-out questions' file
    alone. Returns {"model", "surface": the file the package publishes
    through or "", "sources": {source: [its copies]}, "built": {copy: how},
    "checked": [qids], "reproduces", "differs", "fails", "unchecked": one line
    per copy in that state}."""
    model = server.content_hash()
    out: dict[str, Any] = {"model": model, "surface": server.surface(), "sources": {}, "built": {}, "checked": [],
                           **{k: [] for k in golden_rules.COPY_STATES}}
    if not model:
        return out
    defs = declared_sources(server)
    if not defs:
        return out
    cases = cases_by_qid(set_dir)
    entities = compiled(server)
    for qid, line in sorted(routes_for(set_dir, model).items()):
        case = cases.get(qid)
        routes = line.get("routes") or []
        if case is None or (working_only and ledger.is_held_out(case)):
            continue
        if not copies_stale(routes, server, defs, entities):
            continue
        g = case.get("golden") or {}
        new = with_copies(golden_rules.own_routes(routes), g, server, entities, defs,
                          [r for r in routes if golden_rules.origin_of(r) == "answer"])
        write_line(set_dir, case, {**line, "routes": new, "checkedAt": now()})
        out["checked"].append(qid)
        for c in copies_of(new):
            if c["source"] not in out["sources"].setdefault(c.get("from") or "", []):
                out["sources"][c.get("from") or ""].append(c["source"])
            out["built"][c["source"]] = c.get("built") or "extend"
            out[c["state"]].append(f"{qid}: on {c['source']}" + (f" ({c['note']})" if c.get("note") else ""))
    return out


def copies_words(res: dict[str, Any], named: set[str] | None = None) -> list[str]:
    """What fill_copies found, in lines a person reads: how each published source is built on the route's
    source, through which file it is published, and what the routes' own queries gave there. A copy that
    could not be checked is said as that, never as one that gives another answer. `named`: the questions
    a line may name (R passes the working ones: a held-out question is counted, never named with how its
    route did); None names any."""
    out = []
    for src, copies in sorted(res["sources"].items()):
        out.append(f"{src}: " + "; ".join(
            f"{c} is built on it ({golden_rules.COPY_BUILT.get(res['built'].get(c) or 'extend', '')})"
            for c in copies) + (f". The package publishes both through {res['surface']}" if res["surface"] else
                                ". The package has no index.malloy, so every source its model files declare is "
                                "published"))
    n = {k: len(res[k]) for k in golden_rules.COPY_STATES}
    if res["checked"]:
        out.append(f"the routes of {len(res['checked'])} question(s) were run on those sources: {n['reproduces']} "
                   f"give the golden's value there (that source is another route for the question), "
                   f"{n['differs']} give another value (a hazard), {n['fails']} do not run there (the source "
                   f"does not hold every field the route reads: no route), {n['unchecked']} could not be checked")
    for k, lead in (("differs", "gives another value"), ("unchecked", "could not be checked")):
        may = [x for x in res[k] if named is None or x.split(":", 1)[0] in named]
        out += [f"{lead}: {x}" for x in may[:3]]
        if len(res[k]) > len(may[:3]):
            out.append(f"{lead}: and {len(res[k]) - len(may[:3])} more")
    return out


# ---------------------------------------------------------------- a route from a right answer

# An answer that builds its own join inside the query reads two sources, so no one source holds its fields.
BUILDS_A_JOIN = re.compile(r"\bjoin_(one|many|cross)\s*:")


def add_answer_routes(set_dir: pathlib.Path, server: Server, answers: list[dict[str, Any]]) -> dict[str, Any]:
    """Keep the source and fields a RIGHT answer's final query read as a route
    of its question, when a script finds the golden's value in that query's
    rows on the model version now served. Free: it runs queries and asks no
    agent. `answers` are [{"qid", "query", "from": the run it came from}], and
    whether an answer was right is the caller's (Score's verdict), never this
    script's.

    A pair is added when it is new (golden_rules.route_key) and its query
    runs there. When a script finds the golden's value in its rows
    (golden_rules.answer_route_state, tried against the golden's own value
    and then each reading of its rubric) its state is `reproduces`. When no
    script can, the route is still kept, in state `runs`, marked as resting
    on the judges who called the answer right (`attested_by`): scripts flag,
    they do not refuse, and a person can look. Its fields are kept as the
    query read them: a field the value does not depend on is not trimmed,
    because that takes running the query without it.

    A question whose line names a definition the model lacks gets the route
    too (the owner's ruling: a question is not "no field to search for" when
    the model's fields answer it), and its `missing` entry stays as a finding
    about the model. Nothing is added where the DATA has no such thing: no
    field answers that, whatever an answer read on the way to saying so. Nor
    to a question with no line on this model version, or one that waits for
    the golden agent: the golden agent writes the first routes.

    Returns {"model", "added": {qid: [source]} (a script found the value),
    "attested": {qid: [source]} (kept on the judges' word), "known": the
    answers whose pair was a route already, "not_proven": [qid: why],
    "no_route": [qid] (the data has no such thing), "no_line": [qid]}."""
    model = server.content_hash()
    out: dict[str, Any] = {"model": model, "added": {}, "attested": {}, "known": 0, "not_proven": [], "no_route": [],
                           "no_line": []}
    if not model or not answers:
        return out
    cases = cases_by_qid(set_dir)
    lines = routes_for(set_dir, model)
    entities = None
    for a in answers:
        qid, q = a.get("qid"), str(a.get("query") or "").strip()
        case, line = cases.get(qid), lines.get(qid)
        if case is None or not q:
            continue
        if line is None or line.get("action") == golden_rules.AWAITING_REWRITE:
            out["no_line"].append(qid)
            continue
        if golden_rules.lacks_data(line.get("missing") or []):
            out["no_route"].append(qid)
            continue
        if BUILDS_A_JOIN.search(q):
            out["not_proven"].append(f"{qid}: it builds its own join, so no one source holds what it reads")
            continue
        entities = compiled(server) if entities is None else entities
        g = case.get("golden") or {}
        readings = ((g.get("rubric") or {}) if isinstance(g.get("rubric"), dict) else {}).get("readings") or []
        ran = None
        for reading in range(max(1, len(readings))):
            ran = run_route({"query": q, "reading": reading, "origin": "answer", "from": str(a.get("from") or "")},
                            g, server, entities, line.get(golden_rules.DATA_HOLDS))
            if ran["state"] == "reproduces":
                break
        if ran is None or ran["state"] == "fails" or not ran.get("source") or not ran.get("needs"):
            out["not_proven"].append(f"{qid}: " + ((ran or {}).get("note") or "its query does not run, or the "
                                                   "server sent no report of what it reads"))
            continue
        proven = ran["state"] == "reproduces"
        if not proven:
            ran = {**{k: v for k, v in ran.items() if k != "rows"}, "state": "runs",
                   "attested_by": golden_rules.ATTESTED_BY_JUDGES, "note": golden_rules.ATTESTED_NOTE}
        routes = line.get("routes") or []
        same = [r for r in routes if golden_rules.route_key(r) == golden_rules.route_key(ran)]
        # A route already, unless a script now finds the value for one that rested on the judges.
        if any(r.get("state") in golden_rules.ROUTE_STATES_READ and not (proven and r.get("attested_by")) for r in same):
            out["known"] += 1
            continue
        if any(not r.get("attested_by") for r in same):
            out["not_proven"].append(f"{qid}: the same source and fields are a route whose query no longer "
                                     f"gives the golden's value")
            continue
        line = {**line, "routes": assemble([r for r in routes if r not in same], [], [ran]), "checkedAt": now()}
        lines[qid] = line
        write_line(set_dir, case, line)
        out["added" if proven else "attested"].setdefault(qid, []).append(ran["source"])
    return out


def right_answers(run_dir: pathlib.Path) -> list[dict[str, Any]]:
    """The answers of a finished answer run its judge called right, as
    `add_answer_routes` takes them: each question's final query and the run's
    name. Read from the run's own events (the attempt and its score)."""
    from boxes import score_rules
    events = ledger.read_jsonl(run_dir / "events.jsonl") if (run_dir / "events.jsonl").is_file() else []
    final = {e["qid"]: e.get("final_query") for e in events if e.get("kind") == "attempt"}
    return [{"qid": e["qid"], "query": final.get(e["qid"]), "from": run_dir.name}
            for e in events if e.get("kind") == "score" and score_rules.row_outcome(e) == "pass"
            and final.get(e["qid"])]


def answers_words(res: dict[str, Any], named: set[str] | None = None) -> list[str]:
    """What add_answer_routes did, in lines a person reads. `named`: the questions a line may name (the
    working ones); a held-out question is counted, never named."""
    def said(qids: list[str]) -> str:
        may = sorted(q for q in qids if named is None or q in named)
        held = len(qids) - len(may)
        return ", ".join(may) + (f"{' and ' if may else ''}{held} held out" if held else "")
    out = []
    if res["added"]:
        out.append(f"{len(res['added'])} question(s) gained a route from a right answer, each a source and the "
                   f"fields its final query read, kept because that query gives the golden's value (no field "
                   f"was trimmed): {said(list(res['added']))}")
    if res.get("attested"):
        out.append(f"{len(res['attested'])} question(s) gained a route {golden_rules.ATTESTED_LABEL}: "
                   f"{said(list(res['attested']))}. The judges called the answer right, and no script could "
                   f"find the golden's value in its query's rows, so the route rests on them. A person may "
                   f"want to look")
    if res["no_route"]:
        out.append(f"{len(res['no_route'])} right answer(s) were for a question whose routes say the data has no "
                   f"such thing, so no route was added: no field answers it. {said(res['no_route'])}")
    if res["not_proven"]:
        out.append(f"{len(res['not_proven'])} right answer(s) gave no route: the query does not run again, "
                   f"builds its own join, or the server sent no report of what it reads")
    return out


def derivation_run(route: dict[str, Any], golden: dict[str, Any], server: Server,
                   entities: dict[str, set[str]]) -> dict[str, Any]:
    """One query of a value's derivation (golden_rules.DERIVATION) run on the
    served model: its text, the reading it gives, its state and why. It is
    run as a route is, and kept without what a route is read for: no source,
    no fields and no needs, so nothing can take it for a route."""
    ran = run_route(route, golden, server, entities)
    return {k: ran[k] for k in ("query", "reading", "why", "state", "note", "rows") if k in ran}


def derivation_notes(derived: list[dict[str, Any]]) -> list[str]:
    """What to say of a derivation that does not give the golden's value. A
    note for a person: no golden is marked and no question waits on it."""
    bad = [d for d in derived if d["state"] != "reproduces"]
    if not bad:
        return []
    words = {"differs": "gives another value than the golden's", "fails": "does not run"}
    return [f"its derivation over the model's fields {words[d['state']]} on this model version "
            f"({d.get('note') or 'no reason given'}): check the query, or the fields it reads"
            for d in bad[:3]]


# ---------------------------------------------------------------- check

def reported(case: dict[str, Any], said: dict[str, Any]) -> list[str]:
    """Where the agent's authority or definitions differ from the golden's:
    for a person, never written."""
    g = case.get("golden") or {}
    out = []
    if said.get("authority") and said["authority"] != g.get("authority"):
        out.append(f"the golden agent reads the authority as {said['authority']!r}; the golden states "
                   f"{g.get('authority')!r}")
    mine = sorted(str(d.get("term")) for d in g.get("definitions") or [] if isinstance(d, dict))
    theirs = sorted(str(d.get("term")) for d in said.get("definitions") or [] if isinstance(d, dict))
    if said.get("definitions") is not None and mine != theirs:
        out.append(f"the golden agent names the definitions {theirs}; the golden names {mine}")
    return out


def check(set_dir: pathlib.Path, reply: dict[str, Any], server: Server, *, mark: bool = True,
          by: str = "golden agent", only_reproducing: bool = False) -> dict[str, Any]:
    """Run every route of a reply on the served model and keep the result.
    Returns {"model", "questions": [{qid, state, routes, missing, notes, kept}], "flagged": [...]}.

    With `only_reproducing` (the rewrite after a model change) a question's
    line is kept only when one of its routes gives the golden's value, or it
    has no route and names the definition the model lacks: routes that do not
    reproduce are reported and not kept, so they never stand as the
    question's routes."""
    model = server.content_hash()
    if not model:
        raise SystemExit("Refused: the model server names no content hash, so routes cannot be kept for a "
                         "model version.\nFix: start the server eval.toml's [model] names, then check again.")
    cases = cases_by_qid(set_dir)
    entities = compiled(server)
    defs = declared_sources(server)
    out: dict[str, Any] = {"model": model, "questions": [], "flagged": []}
    disagreed: list[str] = []
    for q in reply.get("questions") or []:
        qid = q.get("qid") if isinstance(q, dict) else None
        if qid not in cases:
            out["flagged"].append(f"{qid}: not a question of this set")
            continue
        case = cases[qid]
        g = case.get("golden") or {}
        # Each entry says what is lacking (golden_rules.MISSING_LACKS), written out so no reader has to assume it.
        missing = [{**m, "lacks": golden_rules.lacks_of(m)} for m in q.get("missing") or []
                   if isinstance(m, dict) and m.get("term")]
        said = [r for r in q.get("routes") or [] if isinstance(r, dict)]
        holds = str(q.get(golden_rules.DATA_HOLDS) or "").strip()
        refused = (golden_rules.no_route_refusal(said, missing) or golden_rules.missing_refusal(missing)
                   or golden_rules.data_holds_refusal(g, said, holds))
        if refused:
            # Nothing is run and nothing is kept: the agent says which of the two it means.
            out["questions"].append({"qid": qid, "state": "refused", "routes": len(said),
                                     "missing": [m["term"] for m in missing], "notes": [refused], "kept": False})
            out["flagged"].append(f"{qid}: {refused}")
            continue
        # The golden agent's routes, each tagged as its own whatever the reply says of where it came from.
        agent = [run_route({**r, "origin": golden_rules.DEFAULT_ORIGIN}, g, server, entities, holds) for r in said]
        here = routes_for(set_dir, model).get(qid) or {}
        # A route a right answer gave this question on this model version stays: it was run here already.
        answered = [] if golden_rules.lacks_data(missing) else [
            r for r in here.get("routes") or []
            if golden_rules.origin_of(r) == "answer" and r.get("state") in golden_rules.ROUTE_STATES_READ]
        # A rewrite after a model change adds a way to answer and takes none away. The golden agent's
        # earlier routes were run on this version when the question was set to wait (rerun): each that still
        # gives the value here stays a route, after the ones written now. Without them a rewrite that reads
        # another field than before moves what search is judged on in the middle of a run (paid run 10: two
        # aimed questions still read "needed a listing" for a field no stored search had asked for).
        earlier = [] if not only_reproducing or missing or here.get("action") != golden_rules.AWAITING_REWRITE else [
            {**r, "from": f"written before this change ({str(here.get('by') or '').removeprefix('rerun from ') or 'an earlier version'})"}
            for r in golden_rules.own_routes(here.get("routes") or [])
            if r.get("state") in golden_rules.ROUTE_STATES_READ and r.get("query") not in {x["query"] for x in agent}]
        ran = with_copies([*agent, *earlier], g, server, entities, defs, answered)
        derived = [derivation_run(r, g, server, entities)
                   for r in q.get(golden_rules.DERIVATION) or [] if isinstance(r, dict)] if missing else []
        # The question's state is the golden agent's routes': a copy or an answer's route says nothing of them.
        best = golden_rules.best_route_state([r["state"] for r in agent])
        line = {"qid": qid, "model": model, "goldenSha": sha_or_refuse(set_dir, case), "checkedAt": now(), "by": by,
                "routes": ran, "missing": missing, "state": best or ("nothing_to_find" if missing else "none"),
                **({golden_rules.DATA_HOLDS: holds} if holds else {}),
                **({golden_rules.DERIVATION: derived} if derived else {})}
        # A golden that rests on the model's definition waits for this very check to be verified, so one not
        # yet verified is marked too. Any other provisional golden is left to its own derivations. Every route
        # must give another value: one that does not run says nothing of the golden.
        waits_for_route = (golden_rules.status_of(g) == "provisional"
                           and golden_rules.authority_of(g) == "model_definition")
        if (mark and agent and all(r["state"] == "differs" for r in agent)
                and (golden_rules.status_of(g) in golden_rules.SCORED or waits_for_route)):
            disagreed.append(qid)
            # Marked before its line is written: a run stopped between the two never scores a golden its
            # routes disagree with, where the line alone would tell the next run that this one is done.
            mark_disagreed_in_set(set_dir, {qid: agent[0]})
        kept = not only_reproducing or line["state"] in (*golden_rules.ROUTES_STATES_KEPT, "nothing_to_find")
        if kept:
            write_line(set_dir, case, line)
        notes = reported(case, q)
        if golden_rules.lacks_data(missing) and golden_rules.reading_value(g, 0) is not None:
            notes.append("`missing` says the data has no such thing, and the golden holds a value: the data does "
                         "hold it. Say which definition the model lacks, or write the route")
        if q.get(golden_rules.DERIVATION) and not missing:
            notes.append(f"`{golden_rules.DERIVATION}` is only for a question with no route: it was not kept")
        notes += derivation_notes(derived)
        if best is None and not missing:
            notes.append("no route and no missing definition: the golden agent must say one or the other")
        if best == "fails":
            notes.append("no route runs on this model: " + "; ".join(r.get("note") or "" for r in agent)[:300])
        if best == "differs" and only_reproducing:
            notes.append("no route gives the golden's value: " + "; ".join(r.get("note") or "" for r in agent)[:300])
        if not kept:
            notes.append("its routes were not kept, so its route check reads \"not checked\" on this model "
                         "version until the golden agent writes them again")
        out["questions"].append({"qid": qid, "state": line["state"], "routes": len(agent),
                                 "missing": [m["term"] for m in missing], "notes": notes, "kept": kept,
                                 golden_rules.DERIVATION: [d["state"] for d in derived]})
        out["flagged"] += [f"{qid}: {n}" for n in notes]
    if disagreed:
        out["flagged"] += [f"{q}: the model's route and the raw data give different values; it needs review "
                           f"(disagreed) and is not scored until golden_routes.py resolve says which is right"
                           for q in disagreed]
    return out


def rewrite_cases(set_dir: pathlib.Path, changed: dict[str, dict[str, Any]]) -> None:
    """Write changed goldens back into cases.jsonl and seal the held-out ones again. Each is a new revision,
    and no longer the stored row its goldenSha names: with that stamp left on, the record would take the
    golden as it was for the one this set holds."""
    f = set_dir / "cases.jsonl"
    sealed = ledger.sealed_keys(set_dir)
    lines = []
    for line in f.read_text().splitlines(keepends=True):
        c = json.loads(line) if line.strip() else None
        if isinstance(c, dict) and c.get("qid") in changed:
            full = ledger.unseal(c, sealed)
            full["golden"] = changed[c["qid"]]
            full["goldenRevision"] = int(full.get("goldenRevision") or 1) + 1
            full.pop("goldenSha", None)
            line = json.dumps(full, ensure_ascii=False) + "\n"
        lines.append(line)
    f.write_text("".join(lines))
    ledger.seal_set(set_dir)


def mark_disagreed_in_set(set_dir: pathlib.Path, routes: dict[str, dict[str, Any]]) -> None:
    cases = cases_by_qid(set_dir)
    changed = {q: golden_rules.mark_disagreed(cases[q]["golden"], r, r.get("rows"), now())
               for q, r in routes.items()}
    rewrite_cases(set_dir, changed)


# ---------------------------------------------------------------- rerun (GO7)

def rerun(set_dir: pathlib.Path, server: Server, *, aims: list[str] | None = None,
          changed_by: str = "loop", from_model: str | list[str] | None = None) -> dict[str, Any]:
    """Run every stored route on the model version now served, carry over the
    ones that still give their value, and say what happens to the rest.

    `from_model` is the model version whose routes to run, or several, nearest
    first (the kept edits the change stands on, then the base): each question
    starts from the first that holds routes for it. `aims` are the questions
    the change aims at, given only when it altered the model's fields: each
    is asked of the golden agent again, whatever its old routes did. A
    question already settled on the version now served (checked, carried or
    written again there) is left as it is, so running this twice asks nothing
    twice. Returns {"model", "carried", "settled", "ask", "actions", "flagged"}."""
    model = server.content_hash()
    if not model:
        raise SystemExit("Refused: the model server names no content hash.\nFix: start the server "
                         "eval.toml's [model] names, then run again.")
    cases = cases_by_qid(set_dir)
    entities = compiled(server)
    defs = declared_sources(server)
    waits = golden_rules.AWAITING_REWRITE
    if from_model:
        stored: dict[str, dict[str, Any]] = {}
        for m in ([from_model] if isinstance(from_model, str) else from_model):
            for qid, line in routes_for(set_dir, m, older_goldens=True).items():
                if line.get("action") != waits:
                    stored.setdefault(qid, line)
    else:
        stored = latest_routes(set_dir)
    here = routes_for(set_dir, model)
    out: dict[str, Any] = {"model": model, "carried": [], "settled": [], "ask": [], "actions": {}, "flagged": []}
    for qid, old in stored.items():
        case = cases.get(qid)
        sha = sha_or_refuse(set_dir, case) if case else ""
        # A golden repaired since: its routes are run again on the same model version too.
        repaired = of_older_golden(old, sha)
        if case is None or (old.get("model") == model and not repaired):
            continue
        if qid in here and here[qid].get("action") in (None, "carry"):
            # Checked there, carried there or written again there: nothing more to run.
            out["settled"].append(qid)
            continue
        g = case.get("golden") or {}
        missing = old.get("missing") or []
        # With a definition missing the question has no route: its derivation is what is run again.
        holds = old.get(golden_rules.DATA_HOLDS)
        was = old.get("routes") or []
        agent = [] if missing else [run_route(r, g, server, entities, holds) for r in golden_rules.own_routes(was)]
        # A route taken from a right answer carries over only while its query still gives the value here.
        answered = [] if golden_rules.lacks_data(missing) else [
            x for x in (run_route(r, g, server, entities, holds) for r in was if golden_rules.origin_of(r) == "answer")
            if x["state"] in golden_rules.ROUTE_STATES_READ and (x["state"] == "reproduces" or x.get("attested_by"))]
        # The copies are made again from the golden agent's routes as they stand on this version.
        ran = with_copies(agent, g, server, entities, defs, answered)
        derived = [derivation_run(r, g, server, entities)
                   for r in old.get(golden_rules.DERIVATION) or []] if missing else []
        states = [r["state"] for r in (derived if missing else agent)]
        aimed = qid in (aims or [])
        action = golden_rules.after_change(golden_rules.authority_of(g), states, changed_by, aimed=aimed,
                                           missing=bool(missing))
        if (not agent and not missing) or (repaired and action != "carry"):
            # After a repair the golden moved, not the model: routes that miss its new value are written again.
            action = waits
        best = golden_rules.best_route_state([r["state"] for r in agent])
        line = {"qid": qid, "model": model, "goldenSha": sha_or_refuse(set_dir, case), "checkedAt": now(),
                "by": f"rerun from {old.get('model')}", "routes": ran, "missing": missing,
                "state": best or ("nothing_to_find" if missing else "none"), "action": action,
                **({golden_rules.DATA_HOLDS: holds} if holds else {}),
                **({golden_rules.DERIVATION: derived} if derived else {})}
        write_line(set_dir, case, line)
        out["actions"][qid] = action
        if action == "carry":
            out["carried"].append(qid)
        elif action == waits:
            if agent or aimed:
                out["ask"].append(qid)
        else:
            out["flagged"].append(f"{qid}: " + ("its derivation over the model's fields gives another value on "
                                                "this model version. " if missing else "")
                                  + golden_rules.CHANGE_ACTIONS[action])
        if action in ("carry", waits):
            out["flagged"] += [f"{qid}: {n}" for n in derivation_notes(derived)]
    for qid in aims or []:
        if qid in cases and qid not in out["ask"] and qid not in out["settled"]:
            out["ask"].append(qid)
    return out


def rewrite(set_dir: pathlib.Path, server: Server, qids: list[str], work: pathlib.Path, *,
            by: str = "golden agent, after a model change", model: str = "opus") -> dict[str, Any]:
    """After a model change (GO7): ask the golden agent to write the routes of
    `qids` again on the model now served, and keep each question's routes
    only when a script finds one that gives the golden's value (`check`,
    only_reproducing). One agent call, paid. It never marks or changes a
    golden: the fixed part does not move during a run. Returns {"asked",
    "written": {qid: state}, "not_written": [qid], "flagged", "cost_usd",
    "cost_estimated_usd", "transcript", "error"}; the request, the reply and the transcript stay in
    `work`."""
    got = ask_agent(set_dir, server, qids, work, model)
    paid = {k: got[k] for k in ("cost_usd", "cost_estimated_usd", "transcript")}
    reply = {"questions": [q for q in got["reply"].get("questions") or []
                           if isinstance(q, dict) and q.get("qid") in qids]}
    (work / "reply.json").write_text(json.dumps(got["reply"], indent=1))
    try:
        res = check(set_dir, reply, server, mark=False, by=by, only_reproducing=True)
    except (SystemExit, OSError, ValueError) as exc:
        # The call was paid for, whatever stopped its routes being run.
        return {"asked": list(qids), "written": {}, "not_written": list(qids), "flagged": [], **paid,
                "error": str(exc).splitlines()[0]}
    written = {q["qid"]: q["state"] for q in res["questions"] if q["kept"]}
    return {"asked": list(qids), "written": written, "not_written": [q for q in qids if q not in written],
            "flagged": res["flagged"], **paid, "error": got["error"]}


def verify(set_dir: pathlib.Path, server: Server) -> dict[str, Any]:
    """Run every route stored for the model version now served and say which
    no longer give what the line says (free; it writes nothing). Returns
    {"model", "routes": how many were run, "changed": ["qid: route n on
    <source> (<origin>) was <state>, is <state>"], "lines": how many}."""
    model = server.content_hash()
    out: dict[str, Any] = {"model": model, "routes": 0, "changed": [], "lines": 0}
    if not model:
        return out
    cases = cases_by_qid(set_dir)
    entities = compiled(server)
    for qid, line in sorted(routes_for(set_dir, model).items()):
        case = cases.get(qid)
        if case is None:
            continue
        out["lines"] += 1
        g = case.get("golden") or {}
        for n, r in enumerate(line.get("routes") or [], 1):
            if golden_rules.origin_of(r) == "copy":
                # A copy's query goes through the file the package publishes, and an error is not "differs".
                got = SEND(server.publisher, server.environment, server.package, r.get("model_path") or
                           route_path(server), r.get("query") or "") if r.get("query") else {"error": "no query"}
                state = golden_rules.copy_state(golden_rules.reading_value(g, r.get("reading")), got.get("rows"),
                                                got.get("error"), got.get("httpStatus"))[0] if r.get("query") \
                    else "unchecked"
            else:
                state = run_route(r, g, server, entities, line.get(golden_rules.DATA_HOLDS))["state"]
            out["routes"] += 1
            if state != r.get("state"):
                out["changed"].append(f"{qid}: route {n} on {r.get('source')} ({golden_rules.origin_of(r)}) was "
                                      f"{r.get('state')}, is {state}")
    return out


# ---------------------------------------------------------------- the request

def request(set_dir: pathlib.Path, server: Server, qids: list[str] | None, out_dir: pathlib.Path,
            skills_dir: str = "{skills_dir}") -> str:
    """Lay down the golden agent's working folder (the model text and
    questions.json) and return the request text."""
    if not server.repo or not server.repo.is_dir():
        raise SystemExit("Refused: eval.toml's [model] repo names no folder, so there is no model text to "
                         "read.\nFix: set [model] repo to the package folder.")
    out_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for f in sorted(server.repo.rglob("*.malloy")):
        if any(p in ("node_modules", "evals", "publisher_data") or p.startswith(".")
               for p in f.relative_to(server.repo).parts):
            continue
        rel = f.relative_to(server.repo)
        (out_dir / "model" / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, out_dir / "model" / rel)
        files.append(f"model/{rel.as_posix()}")
    cases = cases_by_qid(set_dir)
    meta = json.loads((set_dir / "set.json").read_text()) if (set_dir / "set.json").is_file() else {}
    chosen = [cases[q] for q in (qids or list(cases)) if q in cases]
    for c in chosen:
        sha_or_refuse(set_dir, c)    # now, not once the reply is paid for
    (out_dir / "questions.json").write_text(json.dumps({
        "conventions": meta.get("conventions") or [],
        "unclearPolicy": meta.get("unclearPolicy") or golden_rules.DEFAULT_UNCLEAR_POLICY,
        "questions": [{"qid": c["qid"], "question": c.get("question"),
                       "golden": golden_rules.fixed_part(c)} for c in chosen]}, indent=1, ensure_ascii=False))
    return REQUEST.format(skills_dir=skills_dir, files=", ".join(files),
                          authorities=", ".join(golden_rules.AUTHORITY_OF_NAME))


# The agent, replaced in tests.
SPAWN: Callable[..., Any] | None = None


def ask_agent(set_dir: pathlib.Path, server: Server, qids: list[str] | None, work: pathlib.Path,
              model: str = "opus", timeout: int = 900, retries: int = 2) -> dict[str, Any]:
    """Send the request to the golden agent (role `deriver`): {"reply", what
    the call cost ("cost_usd", and how much of it is an estimate, for a call
    that was cut off, "cost_estimated_usd"), where its
    transcript is kept ("transcript", in `work`), "error"}. A call that gives
    no reply in `timeout` seconds is made again up to `retries` times."""
    import agent_harness  # noqa: E402
    text = request(set_dir, server, qids, work)
    spawn = SPAWN or agent_harness.spawn_agent
    transcript = work / "transcript.jsonl"
    # It reads its working folder and nothing else: `builtins` is every tool the session holds
    # (`tools` alone only grants permission, and left it Bash and the edit tools).
    r = spawn(text, skills=[], files=agent_harness.role_files("deriver"),
              skills_root=agent_harness.skills_roots(), model=model, mcp_url=None,
              tools=("Read", "Grep", "Glob"), builtins=("Read", "Grep", "Glob"),
              blocked=(*agent_harness.NO_EDITS, *agent_harness.NO_SHELL),
              cwd=work, turns=30, timeout=timeout, retries=retries, save_transcript=transcript,
              estimate_usd=golden_rules.ROUTES_REWRITE_USD)
    return {"reply": agent_harness.last_json_object(getattr(r, "text", "") or "") or {},
            "cost_usd": getattr(r, "cost_usd", None),
            "cost_estimated_usd": getattr(r, "cost_estimated_usd", 0.0), "transcript": str(transcript),
            "error": getattr(r, "error", None)}


def ask(set_dir: pathlib.Path, server: Server, qids: list[str] | None, work: pathlib.Path,
        model: str = "opus") -> dict[str, Any]:
    """Send the request to the golden agent and return its reply."""
    return ask_agent(set_dir, server, qids, work, model)["reply"]


# ---------------------------------------------------------------- resolve (GO2)

def resolve(set_dir: pathlib.Path, qid: str, side: str, by: str, why: str,
            out: pathlib.Path | None = None) -> dict[str, Any]:
    """Settle a disagreement: who is right, and why. A review agent may settle
    one only where the set's [signoff] turned it on (golden_rules.may_sign),
    and, while a workflow run is open in R's out folder (`out`, else $R_OUT),
    only where that run began with it on (pin.run_signoff)."""
    from boxes import pin
    cases = cases_by_qid(set_dir)
    if qid not in cases:
        raise SystemExit(f"Refused: no question {qid!r} in {set_dir}.")
    signer, note = pin.run_signoff(config.load(set_dir).data.get("signoff"), out)
    who = "review_agent" if by == "review_agent" else "person"
    if who == "review_agent" and signer["by"] != "review_agent":
        raise SystemExit("Refused: the set's [signoff] does not turn the review agent on, so a person settles "
                         f"this.{(' ' + note) if note else ''}")
    if not golden_rules.may_sign(who, "value_repair"):
        raise SystemExit("Refused: this signer may not settle a value (golden_rules.REVIEW_AGENT_MAY).")
    try:
        g = golden_rules.resolve_disagreement(cases[qid]["golden"], side, by, why, now())
    except ValueError as e:
        raise SystemExit(f"Refused: {e}") from None
    rewrite_cases(set_dir, {qid: g})
    return g


# ---------------------------------------------------------------- the command

def named(qids: Iterable[str], held: Iterable[str]) -> str:
    """The questions a line may name, then how many held-out ones there are: "q1, q2, 1 held out"."""
    qids, held = list(qids), set(held)
    n = sum(1 for q in qids if q in held)
    return ", ".join([*(q for q in qids if q not in held), *([f"{n} held out"] if n else [])])


def held_out_left(set_dir: pathlib.Path, model: str | None) -> list[str]:
    """The held-out questions with a value to give and no routes line on model version `model` (--held-out)."""
    have = routes_for(set_dir, model) if model else {}
    return [q for q, c in cases_by_qid(set_dir).items() if ledger.is_held_out(c)
            and (c.get("golden") or {}).get("value") is not None
            and (q not in have or have[q].get("action") == golden_rules.AWAITING_REWRITE
                 or have[q].get("state") not in (*golden_rules.ROUTE_STATES_READ, "nothing_to_find"))]


def print_result(res: dict[str, Any], held: set[str] | frozenset[str]) -> int:
    """`held`: the held-out questions, which are counted and never named: only that there is something to
    act on."""
    sealed = [q for q in res.get("questions") or [] if q["qid"] in held]
    if sealed:
        print(f"  {len(sealed)} held out: their routes are in {ledger.SEALED}/{ROUTES_FILE}, not shown")
    for q in res.get("questions") or []:
        if q["qid"] in held:
            continue
        print(f"  {q['qid']:44s} {q['state']:16s} {q['routes']} route(s)"
              + (f"; missing: {', '.join(q['missing'])}" if q["missing"] else "")
              + (f"; derivation: {', '.join(q[golden_rules.DERIVATION])}" if q.get(golden_rules.DERIVATION) else ""))
    if res.get("carried") is not None:
        print(f"  carried over: {len(res['carried'])}; ask the golden agent again: "
              f"{named(res['ask'], held) or 'none'}")
    if res.get("asked") is not None:
        wrote = [f"{q} ({s})" for q, s in res["written"].items() if q not in held]
        n = len(res["written"]) - len(wrote)
        print(f"  written again: {', '.join([*wrote, *([f'{n} held out'] if n else [])]) or 'none'}; "
              f"not written: {named(res['not_written'], held) or 'none'}"
              + ("" if res.get("cost_usd") is None else f"; the agent call cost ${res['cost_usd']:.2f}"))
    act = [f for f in res.get("flagged") or [] if f.split(":", 1)[0] in held]
    if act:
        print(f"! {len(act)} held out: something to act on")
    for f in res.get("flagged") or []:
        if f not in act:
            print(f"! {f}")
    return 1 if res.get("flagged") or res.get("ask") or res.get("not_written") else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("request", "ask", "check", "rerun", "rewrite", "resolve", "copies", "answers", "verify"):
        p = sub.add_parser(name)
        p.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
        p.add_argument("--publisher", default=None, help="the model server (default: eval.toml's [model])")
        if name in ("request", "ask", "rewrite"):
            p.add_argument("--qid", action="append")
            p.add_argument("--out", type=pathlib.Path, required=name == "request")
        if name in ("ask", "rewrite"):
            p.add_argument("--model", default="opus")
            p.add_argument("--held-out", action="store_true", help="also the held-out questions that have no route "
                           "on the served model version, which no output names")
        if name == "copies":
            p.add_argument("--working", action="store_true",
                           help="only the working questions' routes: the held-out questions' file is not written")
        if name == "answers":
            p.add_argument("--run", action="append", required=True, type=pathlib.Path,
                           help="a finished answer run's folder: its right answers' final queries are read")
        if name == "check":
            p.add_argument("--reply", required=True, type=pathlib.Path)
            p.add_argument("--no-mark", action="store_true",
                           help="report a disagreement and leave the golden's status alone")
        if name == "rerun":
            p.add_argument("--aim", action="append", help="a question the change aims at")
            p.add_argument("--by", choices=("loop", "person"), default="loop", help="who made the change")
            p.add_argument("--from-model", default=None, help="the content hash whose routes to run "
                           "(default: each question's last)")
        if name == "resolve":
            p.add_argument("--qid", required=True)
            p.add_argument("--side", required=True, choices=tuple(golden_rules.DISAGREEMENT_SIDES))
            p.add_argument("--by", required=True, help="who settles it: a person's name, or review_agent")
            p.add_argument("--why", required=True)
            p.add_argument("--out", type=pathlib.Path, default=None,
                           help="R's out folder, when a workflow run is open: who may settle is what that run "
                                "began with. Default $R_OUT")
    a = ap.parse_args(argv)
    server = Server(a.set_dir, a.publisher)
    held = {q for q, c in cases_by_qid(a.set_dir).items() if ledger.is_held_out(c)}
    if a.cmd in ("ask", "rewrite") and a.held_out:
        model = server.content_hash()
        if not model:
            ap.error("--held-out needs the model server: which held-out questions have a route on its model version "
                     "is read by its content hash. Start it, then run this again")
        a.qid = [*(a.qid or []), *held_out_left(a.set_dir, model)]
        if not a.qid:
            print("  every held-out question has its routes on this model version")
            return 0
    if a.cmd == "rewrite" and not a.qid:
        ap.error("rewrite needs --qid or --held-out")
    if a.cmd == "request":
        print(request(a.set_dir, server, a.qid, a.out))
        return 0
    if a.cmd == "ask":
        work = a.out or (a.set_dir / ".golden-agent")
        reply = ask(a.set_dir, server, a.qid, work, a.model)
        (work / "reply.json").write_text(json.dumps(reply, indent=1))
        return print_result(check(a.set_dir, reply, server), held)
    if a.cmd == "check":
        return print_result(check(a.set_dir, json.loads(a.reply.read_text()), server, mark=not a.no_mark),
                            held)
    if a.cmd == "rewrite":
        work = a.out or (a.set_dir / ".golden-agent")
        return print_result(rewrite(a.set_dir, server, a.qid, work, model=a.model), held)
    if a.cmd == "rerun":
        return print_result(rerun(a.set_dir, server, aims=a.aim, changed_by=a.by, from_model=a.from_model), held)
    if a.cmd == "answers":
        res = add_answer_routes(a.set_dir, server, [x for run in a.run for x in right_answers(run)])
        for line in answers_words(res, set(cases_by_qid(a.set_dir)) - held) or ["no right answer read a source and fields that were not "
                                                     "a route already"]:
            print(f"  {line}")
        return 0
    if a.cmd == "verify":
        res = verify(a.set_dir, server)
        print(f"  {res['routes']} route(s) of {res['lines']} question(s) run on {str(res['model'])[:12]}: "
              f"{len(res['changed'])} no longer give what the routes file says")
        may = [x for x in res["changed"] if x.split(":", 1)[0] not in held]
        for line in may[:20]:
            print(f"! {line}")
        if len(may) < len(res["changed"]):
            print(f"! {len(res['changed']) - len(may)} on held-out questions")
        return 1 if res["changed"] else 0
    if a.cmd == "copies":
        res = fill_copies(a.set_dir, server, working_only=a.working)
        for line in copies_words(res, set(cases_by_qid(a.set_dir)) - held):
            print(f"  {line}")
        if not res["checked"]:
            print("  no route was run on a copy: no published source is built on a route's source, or every "
                  "route already has its copies")
        return 1 if res["differs"] or res["unchecked"] else 0
    g = resolve(a.set_dir, a.qid, a.side, a.by, a.why, a.out)
    print(f"{a.qid}: {g['verifiedBy']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
