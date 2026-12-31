"""Pin's rules, in one place. Stdlib only.

Pin fixes what is measured and what it is measured on, and changes nothing
(reference/boxes.md). These are the rules it owns, so every runner asks here
instead of keeping a copy:

- whether the server is ready to measure (`ready`): search answers the way it
  will for the whole run, and the model it serves is not stale;
- which items go in (`items`): a question whose golden cannot be scored is left
  out, by asking Key;
- what identifies a run (`write_pins`): one writer for every runner's run.json;
- whether a set may be measured (`set_audit`): the set audit, and which of its
  gaps stop a recorded quality run.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import pathlib
import time
from typing import Any, Callable, Iterable

# ---------------------------------------------------------------- ready

# Semantic answers in a row before search counts as ready. One semantic answer
# says a call WAS semantic; a sync finishing can move the index under a call
# that straddles it, so two in a row say the next one will be. Earned: four
# runs came back inconclusive to a start during the changeover.
CONFIRMATIONS = 2
# Seconds the embedded count may stand still before the wait gives up. There
# is no fixed total wait: a large package can take many minutes to embed, and a
# wait that gave up after twelve probes failed one whose count was still
# rising. Only a build that has stopped moving is a failure. The length is
# chosen by judgement, not measured.
STALL_WINDOW_S = 120.0
# Seconds between probes while the index builds. Chosen by judgement, not
# measured: one cheap get_context every ten seconds.
PROBE_PAUSE_S = 10.0

# get_context answers `retrieval: "indexing"` with empty `sources` and
# `retrieval_progress` while the index builds; that is the only state worth
# waiting on. After a failure it answers `retrieval: "error"` with a
# `retrieval_reason`, and waiting does not change it. The rule is the
# server's own, stated in get_context's tool description.
RETRY_MODE = "indexing"

# What to do about each `retrieval_reason` an error result can carry.
ERROR_ADVICE = {
    "too-many-entities": ("the package has more entities than an older "
                          "Publisher will embed. Upgrade Publisher: current "
                          "releases have no entity cap"),
    "cooldown": ("the embedding provider failed and the package is waiting "
                 "out a cool-down (about 60 seconds). Wait, then re-run"),
    "provider-error": ("the embedding provider rejected the request (often a "
                       "bad PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY or embedding model). Fix the "
                       "provider settings and re-run"),
    "unavailable": ("semantic search cannot serve this package. Read the "
                    "Publisher log for the cause, fix it and re-run"),
    "no-credential": ("the Publisher has no embedding key: the file named by "
                      "retrieval.embedding.credentialFile is missing, cannot "
                      "be read, or holds no golden. Write the key to it and "
                      "re-run; no restart is needed"),
}


class AuthRequired(Exception):
    """The MCP endpoint refused the probe for want of credentials.

    Its own class because it is the one probe failure that waiting cannot fix,
    and it is not a fact about search at all. The probe is a raw HTTP POST from
    this process: it carries no token beyond the headers it is given, and no
    CLI login reaches it.
    """

    def __init__(self, code: int, url: str):
        self.code, self.url = code, url
        super().__init__(f"{url} returned {code}")


def withheld_key_message(reason: str | None) -> str:
    """The stop message for a lexical result that says why it is lexical.

    `credential-withheld`: the credential file says there is no golden for now.
    `vectors-rebuild-failed`: a golden arrived, building the vectors with it
    failed, and the build waits to be tried again. Either way every search would
    be lexical until the operator acts, so the wait stops.
    """
    if reason == "vectors-rebuild-failed":
        return ("the Publisher's index has no vectors: building them with its "
                "new embedding key failed (retrieval_reason "
                "'vectors-rebuild-failed'). "
                "Read the Publisher log, fix the provider, and re-run")
    return (f"the Publisher has no embedding key for now (retrieval_reason "
            f"{reason!r}), so every search would be lexical. Re-run once its "
            f"credential file holds a golden")


def retrieval_error_message(reason: str | None) -> str:
    """The stop message for a `retrieval: "error"` result."""
    advice = ERROR_ADVICE.get(reason or "", "read the Publisher log for the cause")
    return (f"retrieval_reason {reason or 'not given'!r}: {advice}. "
            f"Waiting does not change it")


def sign_in_message(e: AuthRequired) -> str:
    """The one answer to a probe the server refused for want of credentials."""
    return (f"the server refused the probe's sign-in ({e.url} returned {e.code}), so "
            f"search was not checked. Waiting does not change it")


def retrieval_of(payload: Any) -> tuple[str | None, str | None]:
    """(mode, detail) out of a `get_context` payload, however it was fetched.

    Mode is `retrieval` as the server sent it: "semantic", "indexing",
    "error", "lexical", or None for a server with no embedding provider.
    Detail depends on the mode: for "indexing" the progress as
    "embedded/total"; for "error" and "lexical" the `retrieval_reason`;
    otherwise None.

    No embedding provider reads two ways. An older server left `retrieval`
    out. A current one answers "lexical" with no reason, names its
    `judge_model`, and names no `retrieval_model`, because there is no
    embedding model to name. A bare "lexical" from a server that names
    neither model stays "lexical": that is an old server that could answer
    so while a configured provider was still warming, and `ready` refuses it.
    A "lexical" answer whose reason is "vectors-rebuilding" (a golden arrived
    and the vectors are being built behind the index that answered) reads as
    "indexing", so `ready` waits for it.
    """
    if not isinstance(payload, dict):
        return None, "get_context returned no object"
    mode = payload.get("retrieval")
    if (mode == "lexical"
            and payload.get("retrieval_reason") == "vectors-rebuilding"):
        mode = "indexing"
    if mode == "indexing":
        prog = payload.get("retrieval_progress")
        if isinstance(prog, dict):
            return mode, f"{prog.get('embedded', '?')}/{prog.get('total', '?')}"
        return mode, None
    if (mode == "lexical" and not payload.get("retrieval_reason")
            and payload.get("judge_model") is not None
            and payload.get("retrieval_model") is None):
        return None, None
    if mode in ("error", "lexical"):
        return mode, payload.get("retrieval_reason")
    return mode, None


def index_reading(index: Any) -> tuple[str | None, str | None]:
    """(mode, detail) out of a package's embedding-index object (`GET
    …/embedding-index`, or `embeddingIndex` on the package resource), read the
    way `retrieval_of` reads a get_context answer, so a reader of the index and
    a reader of search answers mean one thing by each state.

    `ready` is semantic; `indexing` is indexing, with "embedded/total"; `error`
    carries its reason; `lexical` with no reason, and
    no index object at all, is a server with no embedding provider (mode None);
    `lexical` with a reason is a provider that has no usable golden now."""
    if not isinstance(index, dict) or index.get("status") is None:
        return None, None
    status, reason = index["status"], index.get("reason")
    if status == "ready" and index_engine(index).get("status") == "indexing":
        # The engine's own state says a build is running: the index is not the one the next answer reads.
        status = "indexing"
    if status == "ready":
        return "semantic", None
    if status == "lexical" and reason == "vectors-rebuilding":
        status = "indexing"
    if status == "indexing":
        done, total = index.get("embeddedRows"), index.get("totalRows")
        return "indexing", (f"{done}/{total}" if total else None)
    if status == "lexical":
        return ("lexical", reason) if reason else (None, None)
    if status == "error":
        return "error", reason
    return status, reason


# ---------------------------------------------------------------- the index a measurement ran on
# A measurement keeps the state of the search index it ran on: the embedding-index object as the server gave
# it (`report`, whole: its fields change between server versions), and a few counts R prints. The engine's
# build report is under `fcj.build` (the server's engine_state.fcjStatusOf). Every field is read by presence:
# a server that says less is judged on less, and nothing here names a field the server may not send.
INDEX_PARTS = {"questions": ("nodes", "written", "reused", "missing"),
               "docParts": ("longDocs", "byModel", "byRules"),
               "vectors": ("rows", "embedded", "reused", "deleted", "dims"),
               "summaries": ("stored", "sources")}
INDEX_ROWS = ("embeddedRows", "totalRows", "embeddedEntities", "totalEntities")


def index_engine(index: Any) -> dict[str, Any]:
    """The engine's own state in an embedding-index object (`fcj`); {} when the server sends none."""
    got = index.get("fcj") if isinstance(index, dict) else None
    return got if isinstance(got, dict) else {}


def _build(index: Any) -> dict[str, Any]:
    got = index_engine(index).get("build")
    return got if isinstance(got, dict) else {}


def index_counts(index: Any) -> dict[str, Any]:
    """The few counts of an embedding-index object that R prints and a measurement keeps beside the whole
    object: its status, its rows, and each step of the build (INDEX_PARTS) with why it was skipped or failed
    when the build says. Only what the server sent."""
    if not isinstance(index, dict):
        return {}
    num = lambda x: isinstance(x, (int, float)) and not isinstance(x, bool)  # noqa: E731
    out: dict[str, Any] = {k: index[k] for k in ("status", *INDEX_ROWS) if index.get(k) is not None}
    build = _build(index)
    for part, keys in INDEX_PARTS.items():
        got = build.get(part)
        if isinstance(got, dict):
            out[part] = {**{k: got[k] for k in keys if num(got.get(k))},
                         **{k: str(got[k]) for k in ("skipped", "failure") if got.get(k)}}
    if num(build.get("ms")):
        out["ms"] = build["ms"]
    return out


def index_line(counts: dict[str, Any]) -> str:
    """One line on the index a measurement ran on, from index_counts: what R show and a check's page say."""
    if not counts.get("status"):
        return ""
    said = [f"the search index is {counts['status']}"]
    v = counts.get("vectors") or {}
    if "embeddedRows" in counts and "totalRows" in counts:
        said[0] += (f": {counts['embeddedRows']} of {counts['totalRows']} rows hold a vector"
                    + (f" ({v['dims']} dims)" if "dims" in v else ""))
    q = counts.get("questions") or {}
    if q.get("skipped"):
        said.append(f"questions: none written ({q['skipped']})")
    elif {"written", "reused", "missing", "nodes"} <= set(q):
        said.append(f"questions: {q['written']} written, {q['reused']} reused, {q['missing']} missing of "
                    f"{q['nodes']} fields")
    d = counts.get("docParts") or {}
    if {"byModel", "byRules"} <= set(d):
        said.append(f"long docs: {d['byModel']} split by the model, {d['byRules']} by rules")
    if "ms" in counts:
        said.append(f"built in {counts['ms'] / 1000:.1f} s")
    return "; ".join(said)


# What an index holds once built, for index_identity: a rebuild of the same content gives the same values.
IDENTITY_PARTS = {"questions": ("nodes", "missing"), "docParts": ("longDocs",), "vectors": ("rows", "dims")}


def index_identity(counts: dict[str, Any]) -> dict[str, Any]:
    """What an index holds, from index_counts, leaving out what differs between two builds of the same
    content: how long the build took (`ms`), how its work split between new and reused (questions written
    or reused; vectors embedded, reused, deleted, characters embedded), and how a chat model split long docs
    (byModel, byRules; how many long docs there are, longDocs, is the content's and is kept). Two builds of
    one model on one server, R's own serve between them, compare equal here while their lines differ.
    Questions `missing` is kept although it can differ between two builds of the same content (a chat call
    that failed in one build and not the other): then the two indexes do hold different questions."""
    out: dict[str, Any] = {k: counts[k] for k in ("status", *INDEX_ROWS) if k in counts}
    for part, got in counts.items():
        if not isinstance(got, dict):
            continue
        kept = {k: got[k] for k in IDENTITY_PARTS.get(part, ()) if k in got}
        kept.update({k: got[k] for k in ("skipped", "failure") if k in got})
        if kept:
            out[part] = kept
    return out


def index_record(index: Any) -> dict[str, Any] | None:
    """What a measurement stores of the index it ran on (its `index` setting): {"report": the object as the
    server gave it, "counts", "line"}. None when the server gave none."""
    if not isinstance(index, dict) or not index:
        return None
    counts = index_counts(index)
    return {"report": index, "counts": counts, "line": index_line(counts)}


# What the server says of a question step that ran out of LLM calls (index_build.ts). It sets `skipped` too.
QUESTIONS_CAPPED = "the per-sync LLM call limit ran out"


def index_faults(index: Any, mode: str | None) -> dict[str, list[str]]:
    """What makes an index not whole, in two lists. `broken`: a build that failed, has not finished or was
    capped, a field with no question written by a step that ran, rows with no vector, or no vectors at all
    in a run that ranks by embeddings (`mode`, the run's search mode). `skipped`: a step the build says it
    skipped, in a run whose server has a model: the build ran without the model, or the server is set to
    skip that step, and only a person can say which (R measure --index-as-is). A step skipped on a server
    with no model is neither: that is its mode."""
    from boxes import measure_rules
    broken: list[str] = []
    skipped: list[str] = []
    if not isinstance(index, dict):
        return {"broken": broken, "skipped": skipped}
    engine, build = index_engine(index), _build(index)
    if engine.get("status") == "error":
        err = engine.get("lastError")
        broken.append("its build failed" + (f": {err['message']}" if isinstance(err, dict) and err.get("message") else ""))
    elif engine.get("status") == "indexing":
        broken.append("its build has not finished")
    for part, got in build.items():
        if isinstance(got, dict) and got.get("failure"):
            broken.append(f"its {part} step failed: {got['failure']}")
    for name, got in [*index.items(), *build.items()]:
        if isinstance(got, dict) and got.get("capped") is True:
            broken.append(f"its {name} step was capped before it finished")
    done, total = index.get("embeddedRows"), index.get("totalRows")
    if isinstance(done, int) and isinstance(total, int) and total and done < total:
        broken.append(f"{done} of its {total} rows hold a vector")
    has_model = measure_rules.picker_of(mode) != "none"
    q = build.get("questions")
    if isinstance(q, dict):
        # A step the build skipped whole says so, and wrote and reused nothing. The server then counts every
        # field as missing, with a model or without: a step that was not run, not one that stopped part way
        # (index_build.ts). A step that ran out of calls before its first question says `skipped` too, and
        # it did run.
        not_run = (bool(q.get("skipped")) and not q.get("written") and not q.get("reused")
                   and q.get("skipped") != QUESTIONS_CAPPED)
        if not not_run and isinstance(q.get("missing"), int) and q["missing"] > 0:
            broken.append(f"{q['missing']} of its {q.get('nodes', '?')} fields have no question written")
        elif q.get("skipped") and has_model:
            skipped.append(f"no question was written, and this run's server has a model ({q['skipped']})")
    d = build.get("docParts")
    if isinstance(d, dict) and d.get("skipped") and has_model:
        skipped.append(f"its long docs were not split by the model ({d['skipped']})")
    v = build.get("vectors")
    if isinstance(v, dict) and measure_rules.ranking_of(mode) == "semantic" and (v.get("skipped") or v.get("dims") == 0):
        broken.append("it holds no vectors, and this run ranks by embeddings"
                      + (f" ({v['skipped']})" if v.get("skipped") else ""))
    return {"broken": broken, "skipped": skipped}


def index_not_whole(index: Any, mode: str | None, reason_given: bool = False) -> str | None:
    """Why no measurement is made on this index (index_faults), or None. A step skipped for want of a model
    is passed when a person gave a reason (`reason_given`): the server is set that way."""
    got = index_faults(index, mode)
    said = [*got["broken"], *([] if reason_given else got["skipped"])]
    return "; ".join(said) or None


def index_state(publisher: str, environment: str, package: str) -> dict[str, Any] | None:
    """The package's `GET …/embedding-index`, or the package resource's `embeddingIndex` on a server from
    before that route. None when neither has one (a server with no index to describe)."""
    import urllib.error
    import urllib.parse
    import publisher_rest  # noqa: E402 (eval-answer/scripts)
    root = f"api/v0/environments/{urllib.parse.quote(environment)}/packages/{urllib.parse.quote(package)}"
    try:
        got = publisher_rest.get_json(publisher, f"{root}/embedding-index")
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
        got = (publisher_rest.get_json(publisher, root) or {}).get("embeddingIndex")
    return got if isinstance(got, dict) else None


INDEX_FILE = "search_index.json"


def model_state(publisher: str, environment: str, package: str, version: str | None = None) -> dict[str, Any]:
    """Whether the server serves the package's current model, from
    `GET /api/v0/status` `loadErrors[]`. An entry for the package with
    `stale: true` means it IS answering, but from the model it compiled before
    its last reload failed (or, with `transient: true`, before the database
    refused what would bring it current), not from the files on disk. Its
    package entry and its package resource both still read serving; this
    array is the only place that says so (AGENTS.md, "stale").

    With `version` (a request pinned to one published version), an entry the
    server scoped to another version (`versionId`) is not this one's: another
    version's failed reload says nothing about the pinned one.

    `read` False when the status could not be read (an older server, a host
    that does not serve the route): unknown, never taken for current. Never
    raises."""
    import publisher_rest  # noqa: E402 (eval-answer/scripts)
    try:
        got = publisher_rest.get_json(publisher, "api/v0/status")
    except Exception as e:                                  # noqa: BLE001 - unknown, not fatal
        return {"read": False, "stale": None, "error": str(e)[:200]}
    entries = [e for e in (got.get("loadErrors") if isinstance(got, dict) else None) or []
               if isinstance(e, dict) and e.get("package") == package
               and e.get("environment") in (None, environment)
               and (version is None or e.get("versionId") in (None, version))]
    stale = [e for e in entries if e.get("stale")]
    out: dict[str, Any] = {"read": True, "stale": bool(stale)}
    if isinstance(got, dict) and got.get("bootId"):
        out["bootId"] = got["bootId"]
    if stale:
        e = stale[0]
        out.update({"message": str(e.get("message") or ""), "transient": bool(e.get("transient")),
                    "failedAt": e.get("failedAt"), "codes": e.get("codes") or []})
    return out


def other_server(publisher: str, was: str | None, now: str | None) -> str | None:
    """Why a run stops when the server's `bootId` (GET /api/v0/status, one per start) is not the one it had
    when the run began, or None. Two servers can listen on one port, one on every address and one on
    127.0.0.1, and which answers can change between requests. None too when either is unknown: an older
    server names no `bootId`."""
    if not was or not now or was == now:
        return None
    return (f"another server answered at {publisher}: it began as bootId {was} and now says {now}. Either a "
            f"second server listens on that port or this one was restarted, so some answers may be from another "
            f"model. Nothing of this run is recorded as a result. Fix: `lsof -nP -iTCP:<port> -sTCP:LISTEN` "
            f"lists who listens; leave one, then run again")


def stale_refusal(publisher: str, environment: str, package: str, st: dict[str, Any],
                  override: str | None = None) -> str:
    """The refusal for a measurement of a stale package: what the server said and the fix."""
    if st.get("transient"):
        why = ("the database refused what would bring it current, so it answers from what it served "
               "before. That is not a model fault: it clears once the database answers. Fix: wait for "
               "GET /api/v0/status to show no stale entry for it, then measure again")
    else:
        why = ("its last reload failed, so it answers from the model it compiled before that, not "
               "the files on disk. Fix: fix the model so it compiles and let the package reload (a "
               "watched package reloads on save), check GET /api/v0/status shows no stale entry for "
               "it, then measure again")
    return (f"Refused: {publisher} serves package {package} in {environment} stale: {why}. The server "
            f"says: {st.get('message') or '(no message)'}"
            + (f" (failed at {st['failedAt']})" if st.get("failedAt") else "")
            + ". A measurement now would be the old model's."
            + (f" {override}" if override else ""))


def ready(probe: Callable[[], tuple[str | None, str | None]] | None = None, *,
          model: dict[str, Any] | None = None, where: tuple[str, str, str] = ("the server", "", ""),
          stale_override: str | None = None,
          allow_stale: bool = False, seen: Iterable[tuple[str | None, str | None]] = (),
          stall_window: float = STALL_WINDOW_S, pause: float = PROBE_PAUSE_S,
          confirmations: int = CONFIRMATIONS, clock: Any = None,
          sleep: Callable[[float], None] | None = None) -> tuple[bool, str, str | None]:
    """The one readiness check: (ready, what it found, search mode).

    First the model: `model` is `model_state`'s answer for the package named
    by `where` (publisher, environment, package), or None where there is no
    status route to ask (a hosted server). A stale model
    is refused (`stale_refusal`, with `stale_override` naming the one flag that
    may override it), unless `allow_stale`.

    Then search, when there is a `probe` (one cheap get_context, reduced to
    `retrieval_of`'s (mode, detail); a latency replay searches nothing and
    passes none). Ready after `confirmations` semantic answers in a row.
    `seen` holds answers already read elsewhere (the hosted reachability
    probe's), counted before any probe is sent. Ready too, with mode
    "lexical", for a server with no embedding provider: lexical for every call
    is a consistent run. Not ready, at once, on an `error` answer, a `lexical`
    answer that carries a reason, a value it does not know, or a refused
    sign-in. While the index builds it waits as long as the embedded count
    moves, and gives up when nothing has moved for `stall_window` seconds.
    """
    if model and model.get("stale") and not allow_stale:
        return False, stale_refusal(*where, model, stale_override), None
    if probe is None:
        return True, "no search to check", None
    now = clock or time.monotonic
    sleep = sleep or time.sleep
    last, run = "no probe completed", 0
    moved_at, progress = now(), None
    queue, i = list(seen), 0
    while True:
        i += 1
        if queue:
            mode, detail = queue.pop(0)
        else:
            try:
                mode, detail = probe()
            except AuthRequired as e:
                return False, sign_in_message(e), None
            except Exception as exc:  # noqa: BLE001 -- a server still starting
                run, last = 0, f"probe failed: {exc}"
                mode, detail = "_failed", None
        if mode is None:
            return True, ("no embedding provider configured, so every call "
                          "is lexical; the run is consistent"), "lexical"
        if mode == "semantic":
            run += 1
            if run >= confirmations:
                return True, (f"semantic retrieval ready ({run} consecutive probes"
                              + (f", {i} total)" if i != run else ")")), "semantic"
            last = f"semantic {run}/{confirmations}"
            continue          # no pause between confirmations
        if mode != "_failed":
            run = 0
            if mode == "error":
                return False, retrieval_error_message(detail), None
            if mode == "lexical" and detail:
                return False, withheld_key_message(detail), None
            if mode != RETRY_MODE:
                return False, (f"unrecognised retrieval value {mode!r} "
                               f"({detail or 'no detail'}); expected semantic, "
                               f"indexing or error"), None
            last = f"indexing ({detail} rows embedded)" if detail else "indexing"
            if detail != progress:
                progress, moved_at = detail, now()
        if now() - moved_at >= stall_window:
            return False, f"no progress for {stall_window:.0f}s ({i} probes): {last}", None
        if not queue:
            sleep(pause)


# ---------------------------------------------------------------- which items go in

def unscorable_reason(case: dict[str, Any]) -> str | None:
    """Why this question's key cannot be scored, as `golden_<status>`, or None.

    No golden is `golden_missing`. Whether a golden can be scored is Golden's rule
    (golden_rules.scorable); a golden with no status reads as provisional."""
    from boxes import golden_rules
    golden = case.get("golden")
    if not golden:
        return "golden_missing"
    status = golden_rules.status_of(golden)
    return None if golden_rules.scorable(status) else f"golden_{status}"


def items(cases: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """(the questions to measure, {qid: why} for the ones left out).

    A question whose golden cannot be scored takes no verdict whatever the answer
    says, so measuring it spends an answer for nothing: one was answered 13
    times in a night. When EVERY question is unscorable none is left out: that
    is a set being bootstrapped, whose answers are what keys get derived from.
    """
    why_not = {c["qid"]: unscorable_reason(c) for c in cases}
    left = {q: why for q, why in why_not.items() if why}
    if not left or len(left) == len(cases):
        return cases, {}
    return [c for c in cases if c["qid"] not in left], left


# ---------------------------------------------------------------- pins

# The pins every runner writes into run.json, whatever it measures, so any two
# runs can be told apart by the same fields. A value may be null where the
# runner cannot know it (a hosted server serves no model file), but the golden is
# always written: a missing golden and an unknown value are different facts.
PIN_KEYS = ("runId", "started", "environment", "package", "modelPath",
            "datasetSha", "packageVersion", "packageSha", "servedRevision", "modelSha",
            "harnessVersion")


def served_pins(publisher: str | None, environment: str | None, package: str | None,
                model: bytes | None = None) -> dict[str, Any]:
    """packageSha and servedRevision as the server states them, and modelSha,
    the hash of the served model file's bytes (`model`) when they are known. Each is
    None when it cannot be read; never raises."""
    out: dict[str, Any] = {"packageSha": None, "servedRevision": None, "modelSha": None}
    if publisher and environment and package:
        try:
            import publisher_rest  # noqa: E402
            ident = publisher_rest.package_identity(publisher, environment, package)
            out["packageSha"] = ident.get("sourceContentSha")
            out["servedRevision"] = ident.get("servedRevision")
        except Exception:  # noqa: BLE001 -- a pin it cannot read is null, not fatal
            pass
    if model is not None:
        out["modelSha"] = hashlib.sha256(model).hexdigest()
    return out


def release_said(before: str | None, after: str | None) -> str | None:
    """A measurement's `serverRelease`: the release that answered, or both when the server changed release while
    it ran ("0.30.1 then 0.31.0"), which matches neither. None when the server did not say."""
    return f"{before} then {after}" if before and after and before != after else before or after


def release_moved(check: int, on: list[str]) -> str:
    """How the server changed release during an open check whose runs were made `on` these releases, "" when it did
    not: such a check can never be compared (compare_rules.SETTING_RULES), whatever is served next."""
    if len(on) < 2 and not any(" then " in r for r in on):
        return ""
    return (f"the server changed release during check {check} ({'; '.join(on)}), so its runs cannot be compared: a "
            f"difference would not be the model's alone")


def release_ways(open_check: bool, moved: bool, on: list[str], other: list[str]) -> str:
    """The ways out once the server changed release, only those that work. `on`: the releases the run's measurements
    were made on; `other`: those outside the open check. An open check the release changed under (`moved`) is
    abandoned, and what the other measurements stand on has to be served again. With nothing else measured, the
    check begins again on the release served now."""
    end = ("R end --status stopped --reason blocked, and begin another run, whose baseline is measured on the release "
           "served now")
    drop = "R check --abandon, then R measure, R measure"
    if open_check and not other:
        return f"{drop}: both runs of the check on the release served now" + (
            "" if moved else f"; or serve release {on[0]} again, then R measure")
    if not other or " then " in other[0]:
        return end
    return f"serve release {other[0]} again, then {drop if moved else 'go on'}; or {end}"


def on_release(publisher: str | None, measure: Any) -> Any:
    """`measure()`'s Measurement with the release of the server that answered it in its settings, as the server
    itself says it (GET /api/v0/status) before and after. Left out when the server does not say."""
    import publisher_rest  # noqa: E402
    before = publisher_rest.server_version(publisher) if publisher else None
    m = measure()
    said = release_said(before, publisher_rest.server_version(publisher) if publisher else None)
    return dataclasses.replace(m, settings={**m.settings, "serverRelease": said}) if said else m


def write_pins(out: pathlib.Path, pins: dict[str, Any], indent: int = 1) -> dict[str, Any]:
    """Write a run's pins to `<out>/run.json` and return what was written.

    Refuses a runner that left a PIN_KEYS key out, so no runner can drop a pin
    the others write. The record itself is ledger.run_config's. Written whole
    or not at all: a run.json is what makes a folder a run."""
    import ledger  # noqa: E402
    missing = [k for k in PIN_KEYS if k not in pins]
    if missing:
        raise ValueError(f"write_pins: run.json would lack {', '.join(missing)}. Fix: pass each, "
                         f"None when it cannot be known")
    record = ledger.run_config(**pins)
    tmp = pathlib.Path(out) / f".run.json.{os.getpid()}.tmp"
    try:
        tmp.write_text(json.dumps(record, indent=indent) + "\n")
        tmp.replace(pathlib.Path(out) / "run.json")
    finally:
        tmp.unlink(missing_ok=True)
    return record


# ---------------------------------------------------------------- the set audit

def set_audit(set_dir: pathlib.Path, *, baseline: list[dict] | None = None,
              declared: dict[str, set[str]] | None = None, growing: bool = False
              ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Whether this set may be measured: the set audit over its cases
    (set_audit.audit, which says what each check finds), and the gaps that stop
    a recorded quality run (collect_rules.stopping_gaps: all of them, except
    the ones more questions close when the run grows the set). R begin and
    eval.py check both ask here. Raises OSError or ValueError when the cases
    cannot be read: a set nobody could audit is not passed."""
    import set_audit as audit_  # eval-loop/scripts, on the path through boxes/__init__
    from boxes.collect_rules import stopping_gaps
    r = audit_.audit(audit_.read_cases(set_dir), baseline, declared=declared)
    return r, stopping_gaps(r["gaps"], growing)


# ---------------------------------------------------------------- routes

# The version of the rule of the stored fact measurement.routes_id (routes_read). 2: routes that stand in for ones
# never stored are of the same questions and goldens, not only of the same model version.
ROUTES_OF_VERSION = 2


def newest_routes(rows: Iterable[dict[str, Any]], subject_id: str,
                  workload_id: str | None = None) -> dict[str, Any] | None:
    """The newest `routes` row stored for this Subject (and this Workload, when named), or None. On a tie, the
    first read."""
    got = [r for r in rows if r.get("subject_id") == subject_id
           and (workload_id is None or r.get("workload_id") == workload_id)]
    return max(got, key=lambda r: str(r.get("at") or "")) if got else None


CHANGE_ROUTES_VERSION = 3  # 2: only the routes the change's own run wrote; 3: or that its Scorecards read


def change_routes(candidates: Iterable[dict[str, Any]], measurements: Iterable[dict[str, Any]],
                  routes: Iterable[dict[str, Any]], route_rows: Iterable[dict[str, Any]],
                  scorecards: Iterable[dict[str, Any]] = ()) -> dict[tuple[str, str], str]:
    """{(candidate_id, qid): routes_id}: for each change and each question whose routes were written again for its
    edit (the candidate row's comma-joined `routes_written`), the newest Routes value the change's own workflow run
    stored, or read, for a model version (Subject) the change itself was measured on, never its baseline's, that
    holds a route of the question. Read: a Scorecard of one of the change's own measurements in that run names it
    (`routes_id`). R does not store a Routes value the record already holds under the same id, so a change whose
    routes equal an earlier run's stores none and reads that one. Another run's routes for the same version are
    not the ones written for this edit.

    Newest by when the run last touched it: the `at` of a Scorecard of the run that read it, or of the routes row
    when the run stored it. Both are the run's own rows, so a folder of that run and the whole record give the same
    answer. Two in the same second: the smallest routes_id, so every reader takes the same one."""
    subjects: dict[str, set[str]] = {}
    mine: dict[str, set[str]] = {}   # candidate -> the measurement ids of its own runs (not its baseline's)
    for m in measurements:
        if (m.get("candidate_id") or "") and (m.get("role") or "") != "baseline":
            if m.get("subject_id"):
                subjects.setdefault(m["candidate_id"], set()).add(m["subject_id"])
            mine.setdefault(m["candidate_id"], set()).add(f'{m.get("workflow_run_id") or ""}|{m.get("measurement_id") or ""}')
    run_of_measurement = {m.get("measurement_id"): m.get("workflow_run_id") or "" for m in measurements}
    read: dict[str, list[dict[str, Any]]] = {}   # measurement id -> the Scorecards made of it that name routes
    for sc in scorecards:
        if sc.get("routes_id") and sc.get("measurement_id"):
            read.setdefault(sc["measurement_id"], []).append(sc)
    of_subject: dict[str, list[dict[str, Any]]] = {}
    for r in routes:
        if r.get("subject_id"):
            of_subject.setdefault(r["subject_id"], []).append(r)
    has: dict[str, set[str]] = {}
    for x in route_rows:
        if x.get("qid"):
            has.setdefault(x.get("routes_id") or "", set()).add(x["qid"])
    out: dict[tuple[str, str], str] = {}
    for c in candidates:
        cid, written = c.get("candidate_id") or "", [q for q in str(c.get("routes_written") or "").split(",") if q]
        wf = c.get("workflow_run_id") or ""
        touched: dict[str, float] = {}
        for s in subjects.get(cid, ()):
            for r in of_subject.get(s, []):
                if (r.get("workflow_run_id") or "") == wf:
                    touched[r["routes_id"]] = max(touched.get(r["routes_id"], float("-inf")), _seconds(r.get("at")))
        for key in mine.get(cid, ()):
            run, mid = key.split("|", 1)
            if run != wf:
                continue
            for sc in read.get(mid, []):
                if run_of_measurement.get(mid) == wf:
                    touched[sc["routes_id"]] = max(touched.get(sc["routes_id"], float("-inf")), _seconds(sc.get("at")))
        for q in written:
            held = [rid for rid in touched if q in has.get(rid, ())]
            if held:
                out[(cid, q)] = min(held, key=lambda rid: (-touched[rid], rid))
    return out


def _seconds(at: Any) -> float:
    """A stored time as seconds since 1970, UTC when it names no zone; an empty one is the oldest."""
    if not at:
        return float("-inf")
    import datetime
    d = datetime.datetime.fromisoformat(str(at).replace("Z", "+00:00"))
    return (d if d.tzinfo else d.replace(tzinfo=datetime.timezone.utc)).timestamp()


def asked(item: dict[str, Any]) -> str:
    """What a Workload item asks, as one text to compare: a question under the same qid that differs in it is another
    question. Its split, its tags, whose searches it is measured with and how many tries it takes are not part."""
    return json.dumps({k: v for k, v in item.items() if v and k not in ("qid", "split", "tags", "searchesFrom", "tries")},
                      sort_keys=True)


def routes_read(routes_id: str | None, subject_id: str | None, rows: list[dict[str, Any]],
                scored: dict[str, tuple[str, str]], checked: dict[str, dict[str, tuple[str, str]]]) -> str | None:
    """The Routes value a page reads for a Scorecard: the one Score read (`routes_id`) when it is stored. An older
    Scorecard scored from the set's routes files names a Routes value that was never stored; the newest stored for
    its Subject stands in, when each question in both is the same question with the same golden. `scored` gives each
    question the Scorecard scored as (asked, golden_sha), and `checked` the same for each Routes value; "" is not
    known, and matches nothing. Otherwise None: routes of another set's question, or of a golden repaired since, are
    not how these questions were scored."""
    if routes_id and any(r.get("routes_id") == routes_id for r in rows):
        return routes_id
    for r in sorted((r for r in rows if subject_id and r.get("subject_id") == subject_id),
                    key=lambda r: str(r.get("at") or ""), reverse=True):
        both = [(it, scored[q]) for q, it in (checked.get(r["routes_id"]) or {}).items() if q in scored]
        if both and all(all(a) and a == b for a, b in both):
            return r["routes_id"]
    return None
