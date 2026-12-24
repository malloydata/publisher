#!/usr/bin/env python3
"""Can a right-typed search actually retrieve each `required` entity? Stdlib only.

  python3 check_findable.py --set <set-dir>   # server and names from its eval.toml
  python3 check_findable.py --set evals/faa-v1 --mcp-url http://localhost:4045/mcp \
      --environment samples --package faa
  python3 check_findable.py --set <set-dir> --mcp-url https://<host>/mcp \
      --mcp-header 'Authorization: Bearer <token>'   # a hosted server

HOSTED

Every call carries the --mcp-header headers (default: the
EVAL_PUBLISHER_TOKEN bearer), or goes to --get-context-url over plain HTTP,
the two ways retrieval_replay.py reaches a host. With no REST catalog to read
(no --publisher, or a host that does not serve the models route), existence
and kind are checked against get_context's own listing, every page. Each miss
says which step of search lost it, from the trace the reply carries
(measure_rules.trace_of), or "no trace: stage unknown" when it carries none.

WHY THIS EXISTS, AND WHAT IT CATCHES THAT NOTHING ELSE DOES

`expectedEntities.required` is the golden's claim about which entities an
answer depends on, and two separate measurements are computed against it:

  did the agent ASK for it      -- was a target of a type that can return this
                                   entity kind ever issued
  was it RETRIEVED              -- did it come back

Both are fiction if the list names an entity retrieval cannot deliver. The case
then scores a retrieval miss on every run forever, and the miss reads as a
defect in the model or the agent rather than in the golden. Five such ids, copied
from a sibling package, cost one set two days.

`verify_goldens.py` check 5 already reads the model TEXT and reports an id that
names nothing. That is necessary and not sufficient: an entity can be present in
the `.malloy` file and still be unreachable, because retrieval answers from an
index rather than from the source. An entity excluded from discovery, or
arriving before its index has built, passes check 5 and fails here.

WHAT IT DOES NOT PROVE

It searches for each entity by its OWN NAME, with the target type its kind
requires. That is the easiest possible query, so a pass means "reachable at
all", never "reachable by the words a question uses". A entity that answers only
to its own identifier, and not to how people ask, is a documentation finding
this check will happily pass -- that one shows up in a run as NOT-RETRIEVED.

It reads a result the way score_retrieval.py scores one: an id is found when
its exact id comes back, or the same kind and name on a sibling source; and a
`requiredAnyOf` member that is not found is a note, not a failure, when another
member of each of its groups is found.

So: a failure here is a hard defect in the golden or the index. A pass is a floor,
not a verdict on the docs.

It is also how an author learns what a question's entities are searchable AS,
which is the thing they have to know in order to write `required` at all.

GOLDEN SEARCH TARGETS

A case's `searchTargets` add their own `expectedEntities` to the ids above, so
each is checked the same two ways. Then each golden target is sent once AS
WRITTEN, its own type and text, and its golden must come back. That search is the
one the set says a good agent makes, so a miss there caps every agent's recall
on that target, however well it decomposes the question.

EXIT CODES

  0  every required entity is retrievable, and every golden search target
     returns its own golden
  1  at least one is not
  2  usage error
  3  the check could not run (no server, no scope); says nothing either way
  4  inconclusive: the server answered `indexing` or `error` instead of searching,
     so no id was checked. Re-run once the index is ready.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import config  # noqa: E402
from mcp_payload import entity_hits, unavailable_state  # noqa: E402
from publisher_rest import auth_headers  # noqa: E402
from score_retrieval import delivery, groups  # noqa: E402
from boxes import measure_rules  # noqa: E402  (score_retrieval puts eval-loop's scripts on the path)

# An entity kind, and the target type that can return it. The inverse of the
# server's KINDS_BY_TARGET; `score_retrieval.KINDS_BY_TARGET` is the forward map
# and is pinned against the server, so this stays a one-line derivation of it
# rather than a third copy.
TARGET_FOR_KIND = {"measure": "measure", "dimension": "dimension",
                   "view": "view", "query": "view", "source": "source",
                   "join": "join"}


def phrase_for(name: str) -> str:
    """The entity's own name as a search phrase.

    `average_plane_size` -> "average plane size", and a join path
    `aircraft.aircraft_models.seats` -> "aircraft aircraft models seats". The
    easiest query that could find it, which is what makes a failure decisive.
    """
    return name.replace("_", " ").replace(".", " ").strip()


class Transport:
    """How a search reaches the server, set once by `main`: the headers every
    call carries (an auth header for a hosted server, from --mcp-header or
    EVAL_PUBLISHER_TOKEN) and, for a host whose retrieval is reachable over
    plain HTTP, the REST get_context URL (--get-context-url) in place of MCP.
    The same two ways retrieval_replay.py reaches a host. Module state rather
    than an argument because `get_context` is the seam the tests and callers
    substitute, and its signature stays the one they substitute."""
    headers: dict[str, str] = {}
    get_context_url: str | None = None


TRANSPORT = Transport()


def send(mcp_url: str, arguments: dict[str, Any], timeout: int = 60) -> dict[str, Any]:
    """One get_context call with `arguments`, by TRANSPORT. Every call asks
    for the server's trace of its ranking (measure_rules.TRACE_HEADERS), so
    a miss can say which step lost the field; a server that sends none
    (a hosted one, today) is read as having none."""
    headers = {**measure_rules.TRACE_HEADERS, **TRANSPORT.headers}
    if TRANSPORT.get_context_url:
        req = urllib.request.Request(
            TRANSPORT.get_context_url, data=json.dumps(arguments).encode(), method="POST",
            headers={"content-type": "application/json", **headers})
        return json.loads(urllib.request.urlopen(req, timeout=timeout).read().decode())
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "get_context", "arguments": arguments}}
    req = urllib.request.Request(
        mcp_url, data=json.dumps(body).encode(),
        headers={"content-type": "application/json",
                 "accept": "application/json, text/event-stream", **headers})
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode()
    # The endpoint answers as SSE when the client accepts it; take the data line.
    for line in raw.splitlines():
        if line.startswith("data: "):
            raw = line[len("data: "):]
            break
    d = json.loads(raw)
    if "result" not in d:
        raise RuntimeError(str(d.get("error"))[:200])
    content = d["result"]["content"]
    text = content[0].get("text") or content[0].get("resource", {}).get("text")
    return json.loads(text)


def get_context(mcp_url: str, targets: list[dict[str, str]],
                environment: str, package: str, timeout: int = 60,
                givens: dict[str, Any] | None = None) -> dict[str, Any]:
    return send(mcp_url, {"search_targets": targets, **({"givens": givens} if givens else {}),
                          "scopes": [{"environment": environment, "package": package}]}, timeout)


def rest_get(url: str, timeout: int = 30) -> Any:
    """A GET on the server's REST API, with the hosted token when one is set
    (publisher_rest.auth_headers). A local Publisher takes none."""
    return urllib.request.urlopen(urllib.request.Request(url, headers=auth_headers(url)), timeout=timeout)


def add_fields(bucket: set[str], fields: list[Any], prefix: str = "") -> None:
    """Every field as `kind:name`, and every field reached through a join as
    `kind:join.name`, the dotted path get_context names it by.

    A join field carries the joined source's schema, so each hop of a path is
    checked against the join the source actually declares. Looking the last
    hop up as a source name instead passed a bogus first hop, and failed a
    join whose name is not its source's (`join_one: buyer is customers`).
    """
    for f in fields:
        if not (isinstance(f, dict) and f.get("name") and f.get("kind")):
            continue
        bucket.add(f"{f['kind']}:{prefix}{f['name']}")
        if f["kind"] == "join":
            add_fields(bucket, (f.get("schema") or {}).get("fields") or [],
                       f"{prefix}{f['name']}.")


def model_docs(rest_url: str, environment: str, package: str) -> list[dict[str, Any]] | None:
    """Each compiled model of the package as the models endpoint returns it
    (`sourceInfos`, `queries`), one per model path. None when the listing
    cannot be read; a model path whose document cannot be read is skipped."""
    try:
        base = rest_url.rstrip("/")
        models = json.load(rest_get(
            f"{base}/api/v0/environments/{environment}/packages/{package}/models"))
    except (urllib.error.URLError, OSError, json.JSONDecodeError):
        return None
    docs = []
    for m in models if isinstance(models, list) else []:
        path = m.get("path") if isinstance(m, dict) else None
        if not path:
            continue
        try:
            doc = json.load(rest_get(
                f"{base}/api/v0/environments/{environment}/packages/{package}"
                f"/models/{urllib.parse.quote(path)}"))
        except (urllib.error.URLError, OSError, json.JSONDecodeError):
            continue
        if isinstance(doc, dict):
            docs.append({**doc, "path": doc.get("path") or path})
    return docs


def compiled_entities(rest_url: str, environment: str,
                      package: str) -> dict[str, set[str]] | None:
    """`{source: {"kind:name", ...}}` from the COMPILED model, or None.

    The authority on whether an entity exists and what kind it is. A grep over
    the `.malloy` text is neither, and gets it wrong in both directions:

    - it passes `dimension:flights:flight_count`, because `flight_count` is in
      the file. The model declares it a MEASURE, `target_type` is a hard
      filter, and no dimension request can ever return it.
    - it fails `dimension:airports:own_type`, which appears zero times in the
      file because the source exposes it implicitly from the parquet, and which
      retrieves at relevance 1.0. Acting on that finding deletes a good entity.

    The compiled model has both: `sourceInfos[].schema.fields[]` carries every
    field the source actually exposes, each with its `kind`. One request per
    model path settles every id at once.

    A model-level named query is NOT a field, and never appears under
    `sourceInfos`: `FieldInfoType` is dimension/measure/join/view/calculate, so
    `query` cannot be a field kind even in principle. It arrives in the
    response's own `queries` array instead, and is read from there. Without
    that, every `query:` id read as a field the source does not declare -- the
    same false positive this function exists to end, reintroduced for one kind.

    None when the server cannot be reached or answers nothing usable, which is
    "not checked" and must not read as "nothing exists".
    """
    docs = model_docs(rest_url, environment, package)
    if docs is None:
        return None
    out: dict[str, set[str]] = {}
    for doc in docs:
        for si in doc.get("sourceInfos") or []:
            info = json.loads(si) if isinstance(si, str) else si
            if not isinstance(info, dict):
                continue
            src = info.get("name")
            fields = (info.get("schema") or {}).get("fields") or []
            if not src:
                continue
            bucket = out.setdefault(src, set())
            bucket.add(f"source:{src}")
            add_fields(bucket, fields)
        for q in doc.get("queries") or []:
            if not isinstance(q, dict):
                continue
            name, src = q.get("name"), q.get("sourceName")
            # A query over an inline source has no source name, and the server
            # excludes it from the index for exactly that reason
            # (get_context_tool.ts). Leaving it out here keeps a `query:` id
            # naming one reported as unreachable, which it genuinely is.
            if name and src:
                out.setdefault(src, set()).add(f"query:{name}")
    return out or None


# A field's own description, and the tag that puts a dimension's values in
# value search. The server reads both from these annotation lines: INDEX_NOTE
# is service/core/annotations/annotation_reader.ts's, and a `#(doc)` line is the doc
# get_context ranks by (retrieval/model/package_entities.ts, entityDocs).
DOC_NOTE = re.compile(r"^#\(doc\)(?=\s|$)")
INDEX_NOTE = re.compile(r"^#\(index\)(?=\s|$)")


# The words that make the server file a sentence of a doc as a RULE (retrieval/index/doc_parts.ts, RULE),
# and how it splits a doc into sentences (sentencesOf). A copy: the server does not say what text it
# indexed for a field, so this is how a reader outside it can tell which sentences its word list leaves
# out. It holds only for a server with no chat model configured: with one, the model splits the doc.
# A doc of one sentence is never split, and a doc whose every sentence is a rule keeps its first.
RULE_WORDS = re.compile(r"\b(must|always|never|only|do not|don't|exclude[sd]?|excluding|should|avoid|unless|"
                        r"instead of|required|not include[sd]?|careful|beware|caution|warning|note that|"
                        r"filter (on|by|to|for))\b", re.I)
EXAMPLE_WORDS = re.compile(r"\brun:|->\s*\{|\bgroup_by:|\baggregate:|\bwhere:")
SENTENCE_BREAK = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(`])")


def rule_sentences(doc: str) -> list[tuple[str, str]]:
    """The sentences of a doc the server's word list files as rules, each with the word that did it:
    [(sentence, word)]. Such a sentence is kept for the picking model and is not embedded or
    keyword-indexed. [] for a doc of one sentence, which is never split."""
    sentences = [s.strip() for s in SENTENCE_BREAK.split(re.sub(r"\s+", " ", doc or "").strip()) if s.strip()]
    if len(sentences) <= 1:
        return []
    rules = [(s, RULE_WORDS.search(s).group(1).lower()) for s in sentences
             if not EXAMPLE_WORDS.search(s) and RULE_WORDS.search(s)]
    kept = [s for s in sentences if not EXAMPLE_WORDS.search(s) and not RULE_WORDS.search(s)]
    # Every sentence taken: the first is kept as what the field is.
    return rules[1:] if not kept and rules and rules[0][0] == sentences[0] else rules


def doc_of(field: dict[str, Any]) -> str:
    """A field's own `#(doc)` as the model writes it: its doc lines, joined."""
    return " ".join(DOC_NOTE.sub("", x).strip() for x in notes(field) if DOC_NOTE.match(x)).strip()


def notes(field: dict[str, Any]) -> list[str]:
    return [(a.get("value") if isinstance(a, dict) else a or "").lstrip()
            for a in field.get("annotations") or []]


def join_sources(rest_url: str, environment: str, package: str) -> dict[tuple[str, str, str], str] | None:
    """Which source each join reads: {(the model file, the source declaring the join, the join's name):
    the source it reads}, from the server's entities route (`GET .../packages/{package}/entities`: a field
    of kind `join` carries `join.sourceName`). The compiled model's own join field carries the joined
    source's fields and not its name, so nothing else says it, and a join's name is not its source's
    (`join_one: buyer is customers`). The model file is part of the key: two files may declare a source
    of one name whose join of one name reads different sources. A join that reads no named source (a
    table read, a source declared inside the join, a record column) is left out: it has no source of its
    own to return. None when the route cannot be read: nothing is then known of any join, which is not
    the same as a model with none ({})."""
    url = (f"{rest_url.rstrip('/')}/api/v0/environments/{urllib.parse.quote(environment)}/packages/"
           f"{urllib.parse.quote(package)}/entities")
    try:
        with rest_get(url) as r:
            models = json.loads(r.read())
    except (urllib.error.URLError, OSError, ValueError):
        return None
    if not isinstance(models, list):
        return None
    out: dict[tuple[str, str, str], str] = {}
    for m in models:
        for f in (m.get("fields") if isinstance(m, dict) else None) or []:
            join = f.get("join") if isinstance(f, dict) and f.get("kind") == "join" else None
            if isinstance(join, dict) and join.get("sourceName") and not join.get("nested") \
                    and f.get("source") and f.get("name"):
                out[(str(m.get("modelPath") or ""), f["source"], f["name"])] = join["sourceName"]
    return out


def field_rows(source: str, fields: list[Any], model_path: str, prefix: str = "",
               joins: dict[tuple[str, str, str], str] | None = None) -> list[dict[str, Any]]:
    """One row per dimension and measure, and per field a join reaches by its
    dotted path, as get_context names it (`customers.customer_id`). A field
    reached through a join says which source its first join reads
    (`joined_source`, from `joins`: `join_sources`, by this model file), or ""
    when the join reads no named source. Every row says whether the joins were
    read at all (`joins_read`): with `joins` None nothing is known of them, and
    an empty `joined_source` then says nothing."""
    out = []
    for f in fields:
        if not (isinstance(f, dict) and f.get("name") and f.get("kind")):
            continue
        if f["kind"] == "join":
            out += field_rows(source, (f.get("schema") or {}).get("fields") or [], model_path,
                              f"{prefix}{f['name']}.", joins)
            continue
        n = notes(f)
        doc = doc_of(f)
        rules = rule_sentences(doc)
        out.append({"model_path": model_path, "source": source, "name": f"{prefix}{f['name']}",
                    "kind": f["kind"], "described": any(DOC_NOTE.match(x) for x in n),
                    "indexed": f["kind"] == "dimension" and any(INDEX_NOTE.match(x) for x in n),
                    "doc": doc, "rule_sentences": " | ".join(s for s, _ in rules),
                    "rule_words": ", ".join(dict.fromkeys(w for _, w in rules)),
                    "joined_source": ((joins or {}).get((model_path, source, prefix.split(".", 1)[0]), "")
                                      if prefix else ""),
                    "joins_read": joins is not None})
    return out


def field_facts(rest_url: str, environment: str, package: str,
                model_path: str = "") -> list[dict[str, Any]] | None:
    """Every field of every source in the COMPILED model: its source, name and
    kind, whether it carries its own `#(doc)` line (`described`), and whether a
    dimension is tagged `#(index)` (`indexed`). A field reached through a join
    also says which source that join reads (`joined_source`: `join_sources`),
    and every field whether the joins could be read (`joins_read`).
    A source declared in several model files is read once, from `model_path`
    when it declares it, else from the first file the server lists. None when
    the server cannot be reached.

    What it does not see: a doc a dimension inherits from the field it
    aliases, and a column description the database supplies. The server adds
    both when it builds its index; the annotations do not carry them."""
    docs = model_docs(rest_url, environment, package)
    if docs is None:
        return None
    joins = join_sources(rest_url, environment, package)
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for doc in sorted(docs, key=lambda d: d["path"] != model_path):
        for si in doc.get("sourceInfos") or []:
            info = json.loads(si) if isinstance(si, str) else si
            if not (isinstance(info, dict) and info.get("name")):
                continue
            for r in field_rows(info["name"], (info.get("schema") or {}).get("fields") or [], doc["path"],
                                joins=joins):
                out.setdefault((r["source"], r["name"]), r)
    return list(out.values()) or None


def embedding_index(rest_url: str, environment: str, package: str,
                    timeout: int = 15) -> dict[str, Any] | None:
    """The package's `embeddingIndex` object, or None if it cannot be read.

    `status` is `lexical` (no embedding provider: a mode, not a failure),
    `indexing`, `ready` or `error`. An `error` carries `reason` (`cooldown`,
    `too-many-entities`, `provider-error`, `unavailable`) and `lastError`
    (`message`, `retryAt`). With a provider configured, get_context answers
    semantically only at `ready`; a checker that ignores the status reports a
    server-side state as a broken golden. None also covers a server too old
    to send the field.
    """
    package_url = (f"{rest_url.rstrip('/')}/api/v0/environments/"
                   f"{urllib.parse.quote(environment)}/packages/"
                   f"{urllib.parse.quote(package)}")
    # Its own route; a server from before the route carries it on the
    # package resource instead.
    try:
        with rest_get(f"{package_url}/embedding-index", timeout) as r:
            index = json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code != 404:
            return None
        try:
            with rest_get(package_url, timeout) as r:
                index = json.loads(r.read()).get("embeddingIndex")
        except (urllib.error.URLError, OSError, ValueError):
            return None
    except (urllib.error.URLError, OSError, ValueError):
        return None
    if not isinstance(index, dict) or not isinstance(index.get("status"), str):
        return None
    return index


# `indexing` is the only state that can still change on its own. `lexical`
# (no provider) and `error` are settled; `error` clears only by a re-run.
# Neither pass (0) nor findings (1): the check could not run.
EXIT_INCONCLUSIVE = 4

def index_cannot_search(index: dict[str, Any] | None) -> bool:
    """Whether the wait ended on an index that answers no search.

    `indexing` after the deadline and `error` both do. `lexical` and `ready`
    search, and an unreadable status (None) is left to the per-search check.
    """
    return index is not None and index.get("status") in ("indexing", "error")


TERMINAL = ("ready", "lexical", "error")


def index_message(index: dict[str, Any] | None, wait: int) -> str | None:
    """What to tell the user about the index, or None when it is `ready`."""
    if index is None:
        return ("! the embedding index status could not be read (the server "
                "may be too old to report it); a miss below may be the "
                "lexical matcher rather than the golden")
    status = index.get("status")
    if status == "ready":
        return None
    if status == "lexical":
        # Only a `lexical` with no reason means there is no provider. With a
        # reason the provider is there and its key is the problem.
        reason = index.get("reason")
        last = index.get("lastError")
        detail = last.get("message") if isinstance(last, dict) else None
        if reason == "credential-withheld":
            return ("! the embedding credential file holds no key for now, so "
                    "get_context ranks lexically until it is back. Re-run "
                    "then rather than acting on a miss below")
        if reason == "cooldown":
            return ("! building the vectors with the new embedding key "
                    "failed, so get_context ranks lexically until the build "
                    "is tried again. Re-run once it has cleared"
                    + (f" ({detail})" if detail else ""))
        return ("! no embedding provider is configured, so this run measures "
                "the lexical matcher. The misses below are real for this "
                "server and say nothing about semantic retrieval")
    if status == "indexing":
        return (f"! the embedding index was still indexing after {wait}s, so "
                f"get_context is not answering semantically yet. Re-run "
                f"rather than acting on a miss below")
    if status == "error":
        reason = index.get("reason")
        last = index.get("lastError")
        detail = last.get("message") if isinstance(last, dict) else None
        if reason == "cooldown":
            return ("! the embedding provider failed recently and is in "
                    "cooldown, so get_context returns an error rather than "
                    "an answer. Re-run once it has cleared"
                    + (f" ({detail})" if detail else ""))
        if reason == "too-many-entities":
            return ("! this package is over an older Publisher's embedding "
                    "entity cap, so it will never be indexed there. Upgrade "
                    "Publisher: current releases have no entity cap")
        return (f"! the embedding index is in error (reason: "
                f"{reason or 'unknown'}): {detail or 'no message given'}")
    return (f"! the embedding index reported an unknown status {status!r}; "
            f"a miss below may be the index, not the golden")


def wait_for_index(rest_url: str, environment: str, package: str, wait: int,
                   read=None, sleep=time.sleep,
                   clock=time.monotonic) -> dict[str, Any] | None:
    """Poll until the index status is terminal, unreadable, or `wait` runs out."""
    read = read or embedding_index
    deadline = clock() + wait
    index = read(rest_url, environment, package)
    while index is not None and index["status"] not in TERMINAL \
            and clock() < deadline:
        sleep(2)
        index = read(rest_url, environment, package)
    return index


def stale_packages(rest_url: str, timeout: int = 30) -> set[tuple[str, str]] | None:
    """`{(environment, package)}` serving a model older than their files.

    A stale package answers every request, and answers from the compile BEFORE
    its last save. `/api/v0/status`'s `loadErrors` is the only place that is
    reported: the package's entry under `environments`, and its own package
    resource, both read as serving. So the models endpoint this module treats
    as "the authority" reads entirely normal while describing a model that is
    no longer on disk -- which can fail a good id or pass a deleted one, with
    nothing to say which happened.

    None when the status could not be read at all, which is "not checked".
    """
    try:
        doc = json.load(rest_get(f"{rest_url.rstrip('/')}/api/v0/status", timeout))
    except (urllib.error.URLError, OSError, json.JSONDecodeError):
        return None
    return {(e.get("environment") or "", e.get("package") or "")
            for e in doc.get("loadErrors") or []
            if isinstance(e, dict) and e.get("stale")}


def current_entities(rest_url: str, environment: str, package: str,
                     read: Any = None) -> tuple[Any, str | None]:
    """`compiled_entities`, unless the package is stale, and a warning if any.
    `read` reads something else from the compiled model in its place
    (`field_facts`, for Pin), through the same stale check.

    Staleness first. A stale package answers the models endpoint normally
    while describing the compile BEFORE the last save, so an entity deleted
    since then reads as declared. Refusing to check says so; checking anyway
    would be one more number nobody had earned. Every caller that treats the
    compiled model as the authority goes through here.
    """
    stale = stale_packages(rest_url)
    if stale and (environment, package) in stale:
        return None, (f"{environment}/{package} is serving a STALE model (its "
                      f"last reload failed to compile), so the compiled model "
                      f"is not the authority on what exists; existence and "
                      f"kind were NOT checked. Fix the model and reload, then "
                      f"re-run.")
    declared = (read or compiled_entities)(rest_url, environment, package)
    if declared is None:
        return None, ("the compiled model could not be read; existence and "
                      "kind were NOT checked")
    if stale is None:
        return declared, ("the server's status could not be read, so "
                          "staleness is unknown; treating the compiled model "
                          "as current")
    return declared, None


# What a miss in get_context's listing cannot say (listing_entities): the listing is what search can return.
LISTING_CANNOT_TELL = "it cannot tell one that curation hides from one that is missing"


def declared_findings(cases: list[dict[str, Any]],
                      declared: dict[str, set[str]], listed: bool = False) -> list[str]:
    """Ids the compiled model does not declare, or declares as another kind. `listed`: `declared` is
    get_context's listing (listing_entities), not the compiled model, so a miss is said as the listing's: it
    lists no such field, which may be hidden by curation rather than missing. A listing with no join entries
    says nothing of joins, so a dotted name it lacks never blames a join."""
    out = []
    for eid, qids in sorted(required_ids(cases).items()):
        parts = eid.split(":", 2)
        if len(parts) < 3 or not all(parts):
            # Reported here as well as by `check`: the in-run lint calls only
            # this, and an id it skips is one no retrieval can ever match.
            out.append(f"{eid}: not a kind:source:name id "
                       f"(required by {', '.join(qids)})")
            continue
        kind, src, name = parts
        if src not in declared:
            out.append(f"{eid}: get_context lists no source {src!r}; {LISTING_CANNOT_TELL} "
                       f"(required by {', '.join(qids)})" if listed else
                       f"{eid}: the compiled model has no source {src!r} "
                       f"(required by {', '.join(qids)})")
            continue
        if f"{kind}:{name}" in declared[src]:
            continue
        # A DOTTED name is a join path. `compiled_entities` records every
        # field reached through a join under its path, so a miss above means a
        # hop or the leaf is wrong. Name the first hop that does not exist.
        if "." in name and not (listed and not any(k.startswith("join:") for k in declared[src])):
            *path, leaf = name.split(".")
            reached = ""
            for hop in path:
                if f"join:{reached}{hop}" not in declared[src]:
                    out.append(f"{eid}: the compiled {src} source has no join "
                               f"{reached + hop!r} (required by "
                               f"{', '.join(qids)})")
                    break
                reached += hop + "."
            else:
                out.append(f"{eid}: the join {'.'.join(path)!r} from {src} "
                           f"reaches no {kind} {leaf!r} (required by "
                           f"{', '.join(qids)})")
            continue
        other = sorted(k.split(":", 1)[0] for k in declared[src]
                       if k.split(":", 1)[1] == name)
        if other:
            out.append(f"{eid}: {src}.{name} is declared "
                       f"{'/'.join(other)}, not {kind}. `target_type` is a hard "
                       f"filter, so no {kind} search can return it "
                       f"(required by {', '.join(qids)})")
        elif listed:
            out.append(f"{eid}: get_context lists no field {name!r} on {src}; {LISTING_CANNOT_TELL} "
                       f"(required by {', '.join(qids)})")
        else:
            out.append(f"{eid}: the compiled {src} source declares no field "
                       f"{name!r} (required by {', '.join(qids)})")
    return out


def required_ids(cases: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Every required id, and the qids that require it. Deduped: the same
    entity named by six cases is one search, not six.

    A golden search target's own `expectedEntities` count too: an id there
    that names nothing scores a retrieval miss on that target every run, the
    same defect as one in the case's list.
    """
    out: dict[str, list[str]] = {}
    for c in cases:
        keys = [c.get("expectedEntities") or {}] + [
            t.get("expectedEntities") or {}
            for t in c.get("searchTargets") or [] if isinstance(t, dict)]
        ids: list[str] = []
        # A shape the case schema refuses (check_set.py reports it) names no
        # id here, rather than raising before that report is printed.
        for exp in keys:
            if not isinstance(exp, dict):
                continue
            req, any_of = exp.get("required") or [], exp.get("requiredAnyOf") or []
            ids += [x for x in req if isinstance(x, str)] if isinstance(req, list) else []
            for group in any_of if isinstance(any_of, list) else []:
                ids += [x for x in group if isinstance(x, str)] if isinstance(group, list) else []
        for eid in dict.fromkeys(ids):
            out.setdefault(eid, []).append(c.get("qid", "?"))
    return out


def check_targets(cases: list[dict[str, Any]], mcp_url: str, environment: str,
                  package: str) -> tuple[list[str], list[dict[str, Any]]]:
    """Replay each golden search target as written, and check its golden comes back.

    `check` searches for each entity by its own name, the easiest query there
    is. This sends the golden target's own `target_type` and `search_text`,
    which is the search the set says a good agent makes. If that search does
    not return the target's entities, no agent that decomposes the question
    exactly as the golden says can score full recall on it: either the target
    is worded unlike the model's docs, or the docs do not say what the words
    ask. Fix one of them before reading that target's recall as the agent's.
    """
    findings: list[str] = []
    rows: list[dict[str, Any]] = []
    for c in cases:
        for i, t in enumerate(c.get("searchTargets") or [], 1):
            if not isinstance(t, dict):
                continue
            req = groups(t.get("expectedEntities") or {})
            if not req:
                continue
            sent = {"target_type": t.get("target_type")}
            if t.get("search_text"):
                sent["search_text"] = t["search_text"]
            if t.get("target_type") == "dimension" and t.get("example_values"):
                sent["example_values"] = list(t["example_values"])
            try:
                payload = get_context(mcp_url, [sent], environment, package,
                                      **({"givens": c["givens"]} if c.get("givens") else {}))
            except (urllib.error.URLError, RuntimeError, OSError) as e:
                raise SystemExit(f"get_context failed for {c.get('qid')} "
                                 f"searchTargets[{i}]: {e}\nThe check did not "
                                 f"run; this says nothing about the golden.") from e
            state = unavailable_state(payload)
            if state:
                raise Inconclusive(
                    f"get_context answered `{state}` for {c.get('qid')} "
                    f"searchTargets[{i}], so the server did not search.")
            got = {h["entity_id"] for h in entity_hits(payload)}
            # Delivered as score_retrieval counts it: the exact id, or the
            # same kind and name on a sibling source.
            lost = [g for g in req if not any(delivery(e, got) != "missing" for e in g)]
            missing = [" | ".join(g) for g in lost]
            stages = {e: lost_at(payload, e) for g in lost for e in g}
            rows.append({"qid": c.get("qid"), "index": i, **sent,
                         "groups": len(req), "missing": missing, "lostAt": stages})
            if missing:
                findings.append(
                    f"{c.get('qid')} searchTargets[{i}]: a `{sent['target_type']}` "
                    f"search for {sent.get('search_text')!r} does not return "
                    f"{', '.join(missing)}. Where: "
                    + "; ".join(f"{e}: {st}" for e, st in stages.items()))
    return findings, rows


def finding_id(message: str) -> str:
    """The entity id a finding is about.

    Every finding here and in `declared_findings` is formatted `f"{eid}: ..."`,
    and an entity id never contains a space, so the id is everything before the
    first ": ". Splitting on the bare colon instead returns the KIND -- and
    deduplicating on that silently dropped a genuine finding for
    `measure:flights:distinct_planes` because an unrelated
    `measure:orders:total_sales` had already been reported.
    """
    return message.split(": ", 1)[0]


def uncovered(cases: list[dict[str, Any]], found: set[str]) -> dict[str, list[str]]:
    """For each id, the qids with a group holding it that no found member
    satisfies: the cases that would score a retrieval miss for want of it.
    An id every one of whose groups another member satisfies maps to []:
    it is a route not taken, the way score_retrieval reads `requiredAnyOf`."""
    out: dict[str, list[str]] = {}
    for c in cases:
        exps = [c.get("expectedEntities") or {}] + [
            t.get("expectedEntities") or {}
            for t in c.get("searchTargets") or [] if isinstance(t, dict)]
        for exp in exps:
            for g in groups(exp):
                short = not any(e in found for e in g)
                for e in g:
                    qids = out.setdefault(e, [])
                    if short and c.get("qid", "?") not in qids:
                        qids.append(c.get("qid", "?"))
    return out


# A listing that pages forever is a server fault, not a catalog: stop here.
MAX_LISTING_PAGES = 500


def listing_entities(mcp_url: str, environment: str, package: str,
                     call: Any = None) -> dict[str, set[str]] | None:
    """`{source: {"kind:name", ...}}` from get_context's own listing, or None.

    The catalog a hosted server serves, for when its REST models route cannot
    be read (no --publisher, or a host that does not serve it): a call with no
    search targets and the package in `scopes` lists its sources, paged by
    `next_offset`, and one with `scopes[].source` lists that source's fields,
    its own and those reached through a join under their dotted path, paged by
    `next_entity_offset`. It is what the server can return, so it is the
    authority on what exists for search; it cannot say an entity is hidden by
    curation rather than missing. None when the listing cannot be read."""
    call = call or (lambda args: send(mcp_url, args))
    scope = {"environment": environment, "package": package}

    def pages(args: dict[str, Any], key: str, nxt: str):
        offset = 0
        for _ in range(MAX_LISTING_PAGES):
            payload = call({**args, **({key: offset} if offset else {})})
            if not isinstance(payload, dict):
                return
            yield payload
            offset = payload.get(nxt)
            if not isinstance(offset, int) or offset <= 0:
                return
    try:
        cards = [c for page in pages({"scopes": [scope]}, "offset", "next_offset")
                 for c in page.get("sources") or [] if isinstance(c, dict)]
        out: dict[str, set[str]] = {}
        for card in cards:
            rid = (card.get("source_info") or {}).get("resource_id") or {}
            src = rid.get("source")
            if not src:
                continue
            bucket = out.setdefault(src, {f"source:{src}"})
            one = {**scope, "source": src, **({"model_path": rid["model_path"]} if rid.get("model_path") else {})}
            for page in pages({"scopes": [one]}, "entity_offset", "next_entity_offset"):
                for c in page.get("sources") or []:
                    for e in (c.get("entities") if isinstance(c, dict) else None) or []:
                        parts = str((e or {}).get("entity_id") or "").split(":", 2)
                        if len(parts) == 3 and parts[1] == src:
                            bucket.add(f"{parts[0]}:{parts[2]}")
    except (urllib.error.URLError, RuntimeError, OSError, ValueError):
        return None
    return out or None


def lost_at(payload: Any, eid: str) -> str:
    """Which step of the server's search lost `eid`, from the trace the reply
    carries (measure_rules.trace_of): not a candidate of the search at all, or
    a candidate that a later step cut, and which. "no trace: stage unknown"
    when the reply carries none, which a hosted server's does not today."""
    held = {h["entity_id"] for h in entity_hits(payload or {})}
    trace = measure_rules.trace_of(payload, held)
    if trace is None:
        return "no trace: stage unknown"
    for t in trace.get("targets") or []:
        for c in t.get("candidates") or []:
            if c.get("id") == eid:
                cut = c.get("cut_by") or ""
                return (f"lost after search, at rank {c.get('rank')}: "
                        f"{measure_rules.CUT_WORDS.get(cut, cut or 'served for another target')}")
    return "lost at search: not a candidate of the search"


class Inconclusive(Exception):
    """The search could not run, so the check says nothing about the golden."""


def check(cases: list[dict[str, Any]], mcp_url: str, environment: str,
          package: str) -> tuple[list[str], list[dict[str, Any]]]:
    findings: list[str] = []
    rows: list[dict[str, Any]] = []
    unfound: list[tuple[str, str, str]] = []
    asked_with = {c.get("qid", "?"): c["givens"] for c in cases if c.get("givens")}
    for eid, qids in sorted(required_ids(cases).items()):
        parts = eid.split(":", 2)
        if len(parts) < 3:
            findings.append(f"{eid}: malformed id, needs kind:source:name "
                            f"(required by {', '.join(qids)})")
            continue
        kind, _, name = parts
        target = TARGET_FOR_KIND.get(kind)
        if target is None:
            findings.append(f"{eid}: unknown entity kind {kind!r} "
                            f"(required by {', '.join(qids)})")
            continue
        phrase = phrase_for(name)
        # Several questions may need one field: the first that carries givens lends them.
        givens = next((asked_with[q] for q in qids if q in asked_with), None)
        try:
            payload = get_context(
                mcp_url, [{"target_type": target, "search_text": phrase}],
                environment, package, **({"givens": givens} if givens else {}))
        except (urllib.error.URLError, RuntimeError, OSError) as e:
            raise SystemExit(f"get_context failed for {eid}: {e}\n"
                             f"The check did not run; this says nothing about "
                             f"the golden.") from e
        state = unavailable_state(payload)
        if state:
            # An `indexing` or `error` answer carries no entities. Reading it
            # as a miss would report "not retrievable" for an id the server
            # never searched for.
            raise Inconclusive(
                f"get_context answered `{state}` for {eid}, so the server did "
                f"not search. The check is inconclusive: it says nothing "
                f"about the golden.")
        hits = entity_hits(payload)
        route = delivery(eid, {h["entity_id"] for h in hits})
        hit = next((h for h in hits if h["entity_id"] == eid), None)
        rows.append({"entity_id": eid, "target": target, "search_text": phrase,
                     "found": route != "missing", "delivery": route,
                     "relevance": (hit or {}).get("relevance"),
                     "requiredBy": qids})
        if route == "missing":
            unfound.append((eid, target, phrase))
            rows[-1]["lostAt"] = lost_at(payload, eid)
    # A member of a `requiredAnyOf` group another member satisfies is a route
    # not taken: no case scores a miss for it, so it is a note on its row,
    # not a finding.
    short = uncovered(cases, {r["entity_id"] for r in rows if r["found"]})
    for eid, target, phrase in unfound:
        if not short.get(eid):
            next(r for r in rows if r["entity_id"] == eid)["coveredByGroup"] = True
            continue
        stage = next(r for r in rows if r["entity_id"] == eid)["lostAt"]
        findings.append(
            f"{eid}: a `{target}` search for {phrase!r} does not return it, "
            f"so every case requiring it scores a retrieval miss forever "
            f"(required by {', '.join(short[eid])}). Where: {stage}")
    return findings, rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--mcp-url", default=None,
                    help="the MCP endpoint of the model UNDER TEST, not the "
                         "truth server. Default: from [model] in the set's "
                         "eval.toml")
    ap.add_argument("--environment", default=None,
                    help="Default: [model] environment in the set's eval.toml")
    ap.add_argument("--package", default=None,
                    help="Default: [model] package in the set's eval.toml, then "
                         "set.json's targetPackage")
    ap.add_argument("--publisher", default=None,
                    help="REST URL of the same server, e.g. "
                         "http://localhost:4811. With it, each id is also "
                         "checked against the COMPILED model, which knows both "
                         "that a field exists and what KIND it is. That is the "
                         "authority; a grep over the .malloy text is wrong in "
                         "both directions.")
    ap.add_argument("--mcp-header", action="append", default=[], metavar="'Name: value'",
                    help="a header every get_context call carries, such as "
                         "'Authorization: Bearer <token>' for a hosted server. "
                         "Repeatable. Default: the EVAL_PUBLISHER_TOKEN bearer, when set")
    ap.add_argument("--get-context-url", default=None,
                    help="a REST get_context URL to search in place of MCP, for a host "
                         "whose retrieval is reachable directly (as retrieval_replay.py)")
    ap.add_argument("--out", default=None,
                    help="write the per-entity rows as JSON")
    ap.add_argument("--index-wait", type=int, default=300,
                    help="seconds to wait for the embedding index to be ready "
                         "before searching (needs --publisher). 0 to skip the "
                         "wait, which risks reading the lexical matcher as a "
                         "missing entity")
    a = ap.parse_args(argv)
    headers: dict[str, str] = {}
    for h in a.mcp_header:
        name, sep, value = h.partition(":")
        if not sep or not name.strip() or not value.strip():
            print(f"Invalid --mcp-header {h!r}: expected 'Name: value'. "
                  "Fix: --mcp-header 'Authorization: Bearer <token>'", file=sys.stderr)
            return 2
        headers[name.strip()] = value.strip()
    TRANSPORT.headers = headers or auth_headers(a.get_context_url or a.mcp_url)
    TRANSPORT.get_context_url = a.get_context_url
    cfg = config.load(a.set_dir)
    a.environment = cfg.need(a.environment, "model", "environment", "--environment")
    a.package = cfg.need(a.package, "model", "package", "--package")
    a.mcp_url = a.mcp_url or cfg.model_mcp_url()

    f = a.set_dir / "cases.jsonl"
    if not f.exists():
        print(f"no cases.jsonl in {a.set_dir}", file=sys.stderr)
        return 3
    cases = [json.loads(line) for line in f.read_text().splitlines() if line.strip()]

    # With an embedding provider configured, get_context does not fall back to
    # the lexical matcher while the index builds: it answers "indexing" or an
    # error, and this check would read that empty answer as "the golden names
    # entities that cannot be retrieved". So wait for a terminal status first,
    # and say so when the wait ends on anything but `ready`.
    if a.publisher and a.index_wait:
        # Current servers start indexing when the package loads, so polling
        # alone is enough. Older servers only started a sync on the first
        # ranking call, and polling never triggers one, so send one ranking
        # call first (as serve.py --warm-retrieval does). It is harmless on a
        # current server.
        try:
            get_context(a.mcp_url, [{"target_type": "source"}],
                        a.environment, a.package)
        except (urllib.error.URLError, RuntimeError, OSError):
            pass                      # the search below reports it properly
        index = wait_for_index(a.publisher, a.environment, a.package,
                               a.index_wait)
        note = index_message(index, a.index_wait)
        if note:
            print(note, file=sys.stderr)
        if index_cannot_search(index):
            # The wait ended on a server that cannot rank. Every search below
            # would come back empty and read as a missing entity.
            print(f"inconclusive: the embedding index is "
                  f"`{index.get('status')}`, so no search was run. Re-run "
                  f"once it is ready.", file=sys.stderr)
            return EXIT_INCONCLUSIVE

    declared_out: list[str] = []
    declared = None
    listed = False
    if a.publisher:
        declared, warning = current_entities(a.publisher, a.environment, a.package)
        if warning:
            print(f"! {warning}", file=sys.stderr)
        if declared is not None:
            print(f"compiled model: {sum(len(v) for v in declared.values())} "
                  f"entities across {len(declared)} sources")
    if declared is None and not (a.publisher and (a.environment, a.package) in (stale_packages(a.publisher) or set())):
        # No REST catalog (a hosted server, or none named): the served one,
        # from get_context's own listing, every page.
        declared = listing_entities(a.mcp_url, a.environment, a.package)
        listed = declared is not None
        if declared is not None:
            print(f"served catalog (get_context listing): "
                  f"{sum(len(v) for v in declared.values())} entities across "
                  f"{len(declared)} sources")
        else:
            print("! the served catalog could not be listed either; existence and kind "
                  "were NOT checked", file=sys.stderr)
    if declared is not None:
        declared_out = declared_findings(cases, declared, listed)

    try:
        findings, rows = check(cases, a.mcp_url, a.environment, a.package)
        target_findings, target_rows = check_targets(
            cases, a.mcp_url, a.environment, a.package)
    except Inconclusive as e:
        print(f"inconclusive: {e}", file=sys.stderr)
        return EXIT_INCONCLUSIVE
    # An id the compiled model already rejected is not also reported as
    # unretrievable: it is the same defect, and saying it twice reads as two.
    # The compiled message is the useful one, because it names the real kind.
    # Nor is one no case scores a miss for, as score_retrieval counts: the
    # same kind and name came back on a sibling source, or another member of
    # each of its requiredAnyOf groups is retrievable. It is a note.
    covered = {r["entity_id"]: ("the same name is delivered from a sibling source"
                                if r.get("delivery") == "alias" else
                                "another member of each of its requiredAnyOf groups is "
                                "retrievable")
               for r in rows if r.get("delivery") == "alias" or r.get("coveredByGroup")}
    for f in declared_out:
        if finding_id(f) in covered:
            print(f"note: {f}; {covered[finding_id(f)]}, so no case scores a miss for it")
    declared_out = [f for f in declared_out if finding_id(f) not in covered]
    already = {finding_id(f) for f in declared_out}
    findings = declared_out + [f for f in findings
                               if finding_id(f) not in already]

    if a.out:
        pathlib.Path(a.out).write_text(json.dumps(
            {"set": str(a.set_dir), "environment": a.environment,
             "package": a.package, "entities": rows,
             "searchTargets": target_rows}, indent=2))

    # Every distinct required id, not `len(rows)`. `rows` holds only the ids
    # that reached a search, while `findings` also carries the malformed and
    # unknown-kind ids that never did, plus the compiled-model ones -- so
    # subtracting one from the other counted ids that were never in the total
    # and printed "-1 of 2 required entities are retrievable". Findings are
    # deduplicated by entity id above, so this can no longer go negative.
    total = len(required_ids(cases))
    print(f"{total - len(findings)} of {total} required entities are "
          f"retrievable by a search of their own kind")
    if target_rows:
        print(f"{len(target_rows) - len(target_findings)} of {len(target_rows)} "
              f"golden search targets return their own entities when sent as "
              f"written")
    if not findings and not target_findings:
        print("A pass is a floor, not a verdict on the docs: each was searched "
              "by its own name, the easiest query that could find it.")
        return 0
    if findings:
        print(f"\n{len(findings)} NOT retrievable:")
        for x in findings:
            print(f"  {x}")
        print("\nFix the golden or the model before running an arm. Until then "
              "those cases measure nothing: they report a retrieval miss on "
              "every run and it reads as the model's fault.")
    if target_findings:
        print(f"\n{len(target_findings)} golden search target(s) do not find "
              f"their own entities:")
        for x in target_findings:
            print(f"  {x}")
        print("\nReword the target, or fix the docs it should match, before "
              "scoring the agent's searches against it. Until then an agent "
              "that searches exactly as the golden says still scores a miss.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
