"""What check_coverage.py reads of a model: its text on disk or as a Publisher serves it, the fields the compiled model
exposes, and what a search returns. Stdlib only."""
from __future__ import annotations

import ipaddress
import json
import os
import pathlib
import posixpath
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

import config


def json_objects(text: str) -> list[dict[str, Any]]:
    """Every JSON object in `text`, in the order they appear.

    Decoded from each `{` with `raw_decode` rather than matched with a regex,
    so a brace that opens no valid object costs one character of scanning
    instead of corrupting the match. A caller that wants the verdict takes the
    LAST object naming one: the judge is told to end with it, and prose
    reasoning toward it may quote a fragment on the way.
    """
    dec, out, i = json.JSONDecoder(), [], 0
    while (i := text.find("{", i)) >= 0:
        try:
            v, end = dec.raw_decode(text, i)
        except json.JSONDecodeError:
            i += 1
            continue
        if isinstance(v, dict):
            out.append(v)
        i = max(end, i + 1)
    return out


# Set to 1 to send EVAL_PUBLISHER_TOKEN over plain http to a host other than
# this machine anyway (a private network you trust). Read by auth_headers.
ALLOW_INSECURE_TOKEN = "EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN"


class InsecureToken(RuntimeError):
    """EVAL_PUBLISHER_TOKEN would go over plain http to another host."""


def _is_loopback(host: str) -> bool:
    """localhost, 127.0.0.0/8 or ::1: a request that never leaves this machine."""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def auth_headers(url: str | None = None) -> dict[str, str]:
    """A bearer token for a hosted Publisher, from EVAL_PUBLISHER_TOKEN.

    A local Publisher takes none, so it is unset there. A hosted one answers
    401 without it; your host's setup says how to get one and export it. The
    token is read from the environment and never printed or written.

    Sent over plain http to a host other than this machine, anyone on the way
    can read it, so that raises InsecureToken instead, naming the host. Name
    the server with https://, or set EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN=1 to
    send it anyway. http to localhost, 127.0.0.0/8 or ::1 never leaves the
    machine, and is sent."""
    tok = os.environ.get("EVAL_PUBLISHER_TOKEN")
    if tok and url:
        u = urllib.parse.urlsplit(url)
        host = u.hostname or ""
        if u.scheme == "http" and not _is_loopback(host) and os.environ.get(ALLOW_INSECURE_TOKEN) != "1":
            raise InsecureToken(
                f"refusing to send EVAL_PUBLISHER_TOKEN to {host} over plain http, where it can be read "
                f"on the way. Fix: name the server with https:// in [model] publisher, or set "
                f"{ALLOW_INSECURE_TOKEN}=1 to send it anyway")
    return {"Authorization": f"Bearer {tok}"} if tok else {}


def get_json(base: str, path: str, timeout: int = 30) -> Any:
    with urllib.request.urlopen(urllib.request.Request(
            f"{base.rstrip('/')}/{path.lstrip('/')}", headers=auth_headers(base)),
                                timeout=timeout) as resp:
        return json.loads(resp.read())


def version_query(version: str | None) -> str:
    """`?versionId=<v>` for a pinned published version; "" for `latest`."""
    return f"?versionId={urllib.parse.quote(version)}" if version else ""


def _model_query(version: str | None, hidden: bool) -> str:
    q = version_query(version)
    return f"{q}{'&' if q else '?'}includeHiddenFilesAndSources=true" if hidden else q


def model_paths(base: str, environment: str, package: str,
                version: str | None = None, hidden: bool = False) -> list[str]:
    """The path of every model a Publisher serves for a package (of the
    published `version` when one is named, else of `latest`). A package with
    an `index.malloy` lists only what that shows; `hidden` asks for every
    file, which a server may refuse (HTTP 400)."""
    root = (f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
            f"{urllib.parse.quote(package)}/models")
    return [m["path"] for m in get_json(base, root + _model_query(version, hidden)) or []
            if isinstance(m, dict) and m.get("path")]


def package_models(base: str, environment: str, package: str,
                   paths: list[str] | None = None,
                   version: str | None = None, hidden: bool = False) -> dict[str, str]:
    """A package's models as a Publisher serves them: path -> text. Every
    model, or only `paths`; of the published `version` when one is named.
    `hidden` is model_paths'. A withheld text is ""."""
    root = (f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
            f"{urllib.parse.quote(package)}/models")
    out = {}
    for path in model_paths(base, environment, package, version, hidden) if paths is None else paths:
        d = get_json(base, f"{root}/{urllib.parse.quote(path, safe='')}{_model_query(version, hidden)}")
        out[path] = (d or {}).get("sourceText") or ""
    return out


IMPORTED = re.compile(r"""^\s*import\s+(?:\{[^}]*\}\s*from\s+)?["']([^"']+)["']""", re.M)


def imports_of(path: str, text: str) -> list[str]:
    """The package's files that the model file at `path` imports."""
    return [posixpath.normpath(posixpath.join(posixpath.dirname(path), ref))
            for ref in IMPORTED.findall(text) if "://" not in ref]


def served_model_files(base: str, environment: str, package: str) -> tuple[dict[str, str], str | None]:
    """Every model file of the served package, path -> text, and what of it could not be read, or None.

    A published version's own folder (`served_package_dir`) holds every file, and a version never changes. No
    other folder is read, as in `served_model`: one under the server's root may be a copy an earlier start
    left. Without it, the REST route is asked for them all: a package with an `index.malloy` lists only that one
    unless asked to include the files it hides, which a server may refuse. A file that one of those read
    imports and the server did not give is named: a judge shown part of a model cannot say what it lacks.
    """
    folder = (served_package_dir(base, environment, package)
              if package_version(base, environment, package).get("id") else None)
    if folder:
        import config
        files = {f.relative_to(folder).as_posix(): f.read_text() for f in config.malloy_files(folder)}
        if files:
            return files, None
    try:
        texts = package_models(base, environment, package, hidden=True)
    except urllib.error.HTTPError:      # this server does not show what an index.malloy hides
        texts = package_models(base, environment, package)
    unread = {p for p, t in texts.items() if not t}
    unread |= {to for path, text in texts.items() for to in imports_of(path, text) if not texts.get(to)}
    partial = (f"{len(unread)} of the package's files could not be read ({', '.join(sorted(unread)[:5])}"
               f"{', ...' if len(unread) > 5 else ''})" if unread else None)
    return {p: t for p, t in texts.items() if t}, partial


def served_package_dir(base: str, environment: str,
                       package: str) -> pathlib.Path | None:
    """The directory the running Publisher serves this package FROM, or None.

    A host commonly serves a copy rather than your working tree, so this is the
    only path whose bytes are the ones answering queries. A published version
    lives one level down, in `<package>/<version>/`, and the version answering
    a request that names none is `latest`: that directory is the one returned,
    or None when it is not there. Without it a versioned package's model was
    never found, and a run lost its snapshot and its re-execution with nothing
    said.
    """
    try:
        for proj in get_json(base, "api/v0/projects"):
            if proj.get("name") == environment and proj.get("location"):
                p = pathlib.Path(proj["location"]) / package
                if not p.is_dir():
                    return None
                vid = package_version(base, environment, package).get("id")
                if not vid:
                    return p
                # The server's `versionDirName` (semver.ts): a version's
                # folder is its id with every `+` made `_`. A missing folder
                # is None, not the package root, whose bytes are not the
                # version answering queries.
                v = p / vid.replace("+", "_")
                return v if v.is_dir() else None
    except (OSError, ValueError):   # unreachable or non-JSON: absence is reported
        return None
    return None


def package_version(base: str, environment: str, package: str) -> dict[str, Any]:
    """The published version answering a request that names none, i.e. `latest`.

    `{"id", "latest", "contentHash", "archived"}`, read from `GET …/packages/{pkg}`
    (`versionId`, `latestVersion`) and `GET …/versions/{id}` (`contentHash`).
    `{"id": None}` for a package with no published versions: one a watched
    environment mounts, or one registered without a location. `{}` when the
    server cannot be read.

    `contentHash` covers every file in the version except `.git`, so it is the
    version's identity; `id` is the name a person uses for it.
    """
    pkg_path = (f"api/v0/environments/{urllib.parse.quote(environment)}"
                f"/packages/{urllib.parse.quote(package)}")
    try:
        d = get_json(base, pkg_path)
    except Exception:                                   # noqa: BLE001
        return {}
    vid = d.get("versionId") if isinstance(d, dict) else None
    if not isinstance(vid, str) or not vid:
        return {"id": None}
    out: dict[str, Any] = {"id": vid, "latest": vid == d.get("latestVersion"),
                           "contentHash": None, "archived": None}
    try:
        v = get_json(base, f"{pkg_path}/versions/{urllib.parse.quote(vid)}")
        out["contentHash"] = v.get("contentHash")
        out["latest"] = bool(v.get("latest", out["latest"]))
        out["archived"] = v.get("archived") is True
    except Exception:                                   # noqa: BLE001
        pass
    return out


def entity_hits(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Every returned entity with the provenance the response carries.

    `entity_ids` answers "what came back". This answers "how", and the two
    facts it adds are the ones the scorer needs and never had:

    - `relevance`, the server's own score, kept for a response from an older
      server. A current Publisher sends no score (None here): the order of
      the response is the ranking.
    - `matched_targets`, naming WHICH of the caller's search targets matched
      this entity and how well. Without it a required entity that never came
      back is indistinguishable from one the agent never asked for -- the
      distinction between a retrieval defect and a phrase-detection defect,
      and the whole reason retrieval scoring could not attribute a miss.

    `position` is the entity's index in the flattened response, card by card.
    On a current Publisher that IS the ranking: `sources` are best first and
    each card's entities are best first, so `position` orders by source and
    then by entity, and `position_in_source` is the rank within its card. An
    older server sorted globally by `relevance` and then bucketed into cards,
    so there `position` interleaves and `relevance` is the rank to read.

    A `source:` hit takes the card's own `matched_targets`: the `source`
    targets whose search found it. A card without them (an older server, a
    listing, or no source target asked) has no attribution to report, so the
    hit says `matched_targets: None`.
    """
    hits: list[dict[str, Any]] = []
    seen: set[str] = set()

    def add(ident: str, source: str, ent: dict[str, Any] | None,
            in_card: int | None, card: dict[str, Any] | None = None) -> None:
        if ident in seen:
            return
        seen.add(ident)
        own = ent if ent is not None else card or {}
        mt = own.get("matched_targets")
        hits.append({
            "entity_id": ident,
            "source": source,
            "relevance": own.get("relevance"),
            # None and [] are different claims: None is "this path publishes
            # no attribution" (a source hit, or a lexical run), [] is "the
            # server attributed it to no target".
            "matched_targets": ([{"search_text": m.get("search_text"),
                                  "relevance": m.get("relevance")}
                                 for m in mt if isinstance(m, dict)]
                                if isinstance(mt, list) else None),
            "position": len(hits) + 1,
            "position_in_source": in_card,
        })

    for node in payload.get("sources") or []:
        if not isinstance(node, dict):
            continue
        info = node.get("source_info")
        rid = info.get("resource_id") if isinstance(info, dict) else None
        src = rid.get("source") if isinstance(rid, dict) else None
        if not isinstance(src, str) or not src:
            continue
        add(f"source:{src}:{src}", src, None, 0, node)
        for i, ent in enumerate(node.get("entities") or [], 1):
            if not isinstance(ent, dict):
                continue
            # The same id rule `entity_ids` uses, so the two cannot disagree
            # about what an entity is called.
            eid = ent.get("entity_id")
            if not (isinstance(eid, str) and eid):
                name, kind = ent.get("name"), ent.get("entity_type")
                if not (isinstance(name, str) and name and isinstance(kind, str)):
                    continue
                eid = f"{kind.lower()}:{src}:{name}"
            add(eid, src, ent, i)
    return hits


def send(mcp_url: str, arguments: dict[str, Any], timeout: int = 60) -> dict[str, Any]:
    """One get_context call with `arguments`."""
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "get_context", "arguments": arguments}}
    req = urllib.request.Request(
        mcp_url, data=json.dumps(body).encode(),
        headers={"content-type": "application/json",
                 "accept": "application/json, text/event-stream", **auth_headers(mcp_url)})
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
    (auth_headers). A local Publisher takes none."""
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


def model_text(model_path: pathlib.Path | None) -> str:
    """Every .malloy byte under `--model`, for a name-presence check.

    More text means fewer false alarms, so a directory is walked recursively:
    a package keeps models in subdirectories and an id may name a field defined
    in one of them.
    """
    if not model_path or not model_path.exists():
        return ""
    files = [model_path] if model_path.is_file() else config.malloy_files(model_path)
    return "\n".join(f.read_text() for f in files)


# ---------------------------------------------------------------- driver
