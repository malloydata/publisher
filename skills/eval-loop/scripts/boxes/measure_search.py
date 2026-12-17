"""Measure, search instrument: each stored try's get_context calls, sent again as they were. Stdlib only.

In: the workload's items, which carry no golden, and a Subject. Out: a
Measurement holding, per item and per try, each request sent, the `tool_call`
event it became (what came back, in order) and how long it took. It never
reads a golden and never scores.

An item's `tries` are the calls an answerer really made for the question, one
try per run that searched for it, each call with the targets and the scope it
was sent under (chain.searched_workload): ranked searches, listings and
enumerations alike. Each is sent again on its own. So the check reads, with no
answer run paid for, what an answer run on this model would read if the agent searched the
same way. An item with no tries and its own `searchTargets` (a set that
authored them) is one try of one call, named "set".

The request, the call and the event are the search-only run's own
(`retrieval_replay.py`): they were lifted here, and that script now calls
this module, so the two cannot drift.
"""
from __future__ import annotations

import sys
import time
import urllib.error
from typing import Any, Callable

from boxes import measure_rules, values

import ledger  # noqa: E402
from mcp_payload import (doc_tokens, entity_hits, entity_ids,  # noqa: E402
                         search_targets, search_terms, target_shapes)

PHASE = "replay"
INSTRUMENT = "search"
# The name of the one try an item with its own `searchTargets` has.
SET_TRY = "set"
# What a stored call names (values.ITEM_FIELDS `tries`).
CALL_FIELDS = ("search_targets", "scopes")


def request_for(case: dict[str, Any], scope: dict[str, str]) -> dict[str, Any]:
    """The get_context arguments for one case. The question goes along as
    `user_prompt`, which the server records and does not match on."""
    sent = []
    for t in case["searchTargets"]:
        target = {"target_type": t["target_type"]}
        if t.get("search_text"):
            target["search_text"] = t["search_text"]
        # The values the agent named, as it sent them. Publisher takes them on a dimension target
        # only, and refuses them on any other type.
        if t["target_type"] == "dimension" and t.get("example_values"):
            target["example_values"] = list(t["example_values"])
        sent.append(target)
    # A case's own scope replaces the set's: a set built from real requests
    # spans packages, model files and pinned sources, and the search check's
    # items carry the scope the answerer sent (chain.searched_workload).
    args: dict[str, Any] = {"search_targets": sent}
    # `"scopes": []` on a case is a call that names no scope at all: the host
    # searches everything the caller can read. It is sent with no `scopes` field.
    if case.get("scopes") != []:
        args["scopes"] = list(case.get("scopes") or [case.get("scope") or scope])
    if isinstance(case.get("question"), str) and case["question"].strip():
        args["user_prompt"] = case["question"]
    # Values a host needs to read a source's rows: a model that scopes its data
    # by a given returns no stored values without it.
    for key in ("givens", "filter_params"):
        if case.get(key):
            args[key] = case[key]
    return args


def call_request(call: dict[str, Any], item: dict[str, Any], scope: dict[str, str]) -> dict[str, Any]:
    """The get_context arguments for one stored call of a try, as it was
    sent: its targets and its own scopes. A call with no target is a listing
    and is sent with none. A call whose run recorded no scope goes under the
    Measurement's. The question and the item's givens go along as for a
    case's own targets (request_for)."""
    args = request_for({**{k: item[k] for k in ("question", "givens", "filter_params") if item.get(k)},
                        "searchTargets": call.get("search_targets") or [],
                        **({"scopes": call["scopes"]} if isinstance(call.get("scopes"), list) else {})}, scope)
    if not args["search_targets"]:
        del args["search_targets"]
    return args


def tries_of(item: dict[str, Any], scope: dict[str, str]) -> list[dict[str, Any]]:
    """What Measure sends for one item: [{"run", "calls": [arguments]}], one
    entry per stored try; one try of one call for an item with its own
    `searchTargets`; none for an item with neither."""
    if item.get("tries"):
        return [{"run": t.get("run") or "", "calls": [call_request(c, item, scope) for c in t.get("calls") or []]}
                for t in item["tries"]]
    if item.get("searchTargets"):
        return [{"run": SET_TRY, "calls": [request_for(item, scope)]}]
    return []


def call_event(qid: str, args: dict[str, Any], payload: Any, error: str | None,
               sample: int | None = None) -> dict[str, Any]:
    """The `tool_call` ledger event for one replayed request, shaped as an answer run writes it.
    `sample` is the try it belongs to (1 is the first), so a question's tries stay apart."""
    ranked = None
    if error is None:
        ids = entity_ids(payload or {})
        ranked = {"entityIds": ids, "hits": entity_hits(payload or {}), "resultCount": len(ids),
                  "docTokens": doc_tokens(payload or {}), "cards": cards_of(payload or {})}
    mode = payload.get("retrieval") if isinstance(payload, dict) else None
    warnings = payload.get("warnings") if isinstance(payload, dict) else None
    extra: dict[str, Any] = {}
    if isinstance(payload, dict) and error is None:
        # Who picked the fields, as the answer says it: the model it names, and whether its ranking step answered.
        extra.update(judge_model=payload.get("judge_model") or "off", ranking=payload.get("ranking"),
                     picked=measure_rules.picked(payload))
        # The server's own trace, when it sent one: each target's candidates, and what was served or cut.
        # What the answer cost the server's model, when it says (measure_rules.model_use).
        use = measure_rules.model_use(payload)
        if use is not None:
            extra["model_use"] = use
        trace = measure_rules.trace_of(payload, entity_ids(payload))
        if trace is not None:
            extra["trace"] = trace
    if isinstance(warnings, list):
        extra["warnings"] = [str(w) for w in warnings]
    if args.get("givens"):
        extra["givens"] = args["givens"]
    if isinstance(payload, dict) and isinstance(payload.get("returned"), int) and isinstance(payload.get("total_available"), int):
        extra["paging"] = {"returned": payload["returned"], "total_available": payload["total_available"]}
    return ledger.event("tool_call", qid=qid, sample=sample, phase=PHASE, tool="get_context",
                        targets=search_terms(args), target_shapes=target_shapes(args),
                        search_targets=search_targets(args),
                        scopes=args.get("scopes") or [], retrieval_mode=mode, rankedSummary=ranked,
                        error=error, **extra)


def cards_of(payload: Any) -> list[list[Any]]:
    """Each source card of the response, in order (measure_rules.cards_of)."""
    return measure_rules.cards_of(payload)


def ask(args: dict[str, Any], send: Callable[[dict[str, Any]], Any]) -> tuple[Any, str | None, float]:
    """Send one request: (payload, error, seconds). A response that says the
    index is still building or failed is an error: no ranking happened, so
    there is nothing to score, and a zero here would read as a miss."""
    payload, error = None, None
    t0 = time.time()
    try:
        payload = send(args)
        state = payload.get("retrieval") if isinstance(payload, dict) else None
        if state in ("indexing", "error"):
            error = f"retrieval {state} mid-run ({payload.get('retrieval_reason') or 'no reason given'})"
    except (OSError, ValueError, urllib.error.URLError) as e:
        error = f"{type(e).__name__}: {str(e)[:300]}"
    # Timed around the request alone, so it is the server's latency as a caller sees it.
    return payload, error, round(time.time() - t0, 3)


# How long a check waits for retrieval to be ready before it sends anything, and how often it asks.
READY_WAIT_S = 180
READY_EVERY_S = 3


class NotReady(Exception):
    """The server still answered `retrieval: indexing` when the wait ended: nothing was sent."""

    def __init__(self, why: str, fix: str):
        super().__init__(why)
        self.fix = fix


def wait_ready(probe: dict[str, Any], send: Callable[[dict[str, Any]], Any], where: str,
               say: Callable[[str], None], sleep: Callable[[float], None] = time.sleep,
               clock: Callable[[], float] = time.time, wait_s: float | None = None,
               every_s: float | None = None, expect: str = "") -> tuple[Any, str | None, float]:
    """Wait until the server ranks a search for this package. The signal is
    the answer itself: after a load or a reload get_context answers
    `retrieval: indexing` with nothing ranked, on a lexical server too, where
    the index status route already reads ready. So `probe`, the first call
    the check would send, is sent until its answer is ranked. It says what it
    waits for, once. Past `wait_s` it raises NotReady: nothing was sent as a
    measurement, so nothing is recorded. An answer that is an error of
    another kind is not waited on: the check's own calls will say it.
    Returns the probe's last answer as `ask` gives it, which the check keeps
    as that call's answer: every call is still sent once.

    `expect` is how the Subject was pinned as ranked. For `semantic` the
    wait ends only on an answer that says it was ranked with embeddings: with
    a provider configured, the first calls to a package answer `indexing` or
    fall back to `lexical` while its vectors are built, and a check sent then
    would mix two rankings under one name."""
    wait_s = READY_WAIT_S if wait_s is None else wait_s
    every_s = READY_EVERY_S if every_s is None else every_s
    started, told = clock(), False
    while True:
        payload, error, latency = ask(probe, send)
        mode = payload.get("retrieval") if isinstance(payload, dict) else None
        waiting = mode == "indexing" or (expect == "semantic" and isinstance(payload, dict) and mode != "semantic"
                                         and mode != "error")
        if not waiting:
            if told:
                say(f"retrieval on {where} is ready after {round(clock() - started)} s")
            return payload, error, latency
        wanted = " The Subject is pinned as ranked with embeddings." if expect == "semantic" else ""
        if clock() - started >= wait_s:
            raise NotReady(
                f"retrieval on {where} still answered `{mode or 'no ranking'}` after {wait_s} s"
                + (f" ({payload.get('retrieval_reason')})" if payload.get("retrieval_reason") else "")
                + f".{wanted} No search was sent and nothing is recorded as measured.",
                "see why the index is not built (the server's log; GET <publisher>/api/v0/status and its "
                "loadErrors), reload the package if it needs it, then run the check again")
        if not told:
            told = True
            say(f"waiting for retrieval on {where}: the server answers `{mode or 'no ranking'}` (it builds the "
                f"package's index after a load or a reload)."
                + (" Waiting for an answer ranked with embeddings." if expect == "semantic" else "")
                + f" Asking again every {every_s} s, for up to {wait_s} s")
        sleep(every_s)


def key_fields_in(item: dict[str, Any]) -> list[str]:
    """Every field of an item, of one of its targets or of one of its tries'
    calls, that is not a workload field: a golden that leaked in. Empty for a
    proper item."""
    out = [k for k in item if k not in values.ITEM_FIELDS and k != "searchTargets"]
    out += [f"context.{k}" for k in (item.get("context") or {}) if k not in values.CONTEXT_FIELDS]
    for i, t in enumerate(item.get("searchTargets") or [], 1):
        out += [f"searchTargets[{i}].{k}" for k in t if k not in values.TARGET_FIELDS]
    for n, t in enumerate(item.get("tries") or [], 1):
        out += [f"tries[{n}].{k}" for k in t if k not in ("run", "calls")]
        for i, c in enumerate(t.get("calls") or [], 1):
            out += [f"tries[{n}].calls[{i}].{k}" for k in c if k not in CALL_FIELDS]
            out += [f"tries[{n}].calls[{i}].search_targets.{k}" for x in c.get("search_targets") or []
                    for k in x if k not in values.TARGET_FIELDS]
    return out


def measure(items: list[dict[str, Any]], subject: values.Subject, workload_id: str,
            send: Callable[[dict[str, Any]], Any], progress: Callable[[int, int], None] | None = None,
            settings: dict[str, Any] | None = None, say: Callable[[str], None] | None = None,
            sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.time,
            repeats: int = 1) -> values.Measurement:
    """Send every call of every try of every item, `repeats` times. An item's `request`
    is {"tries": [{"run", "calls": [arguments]}]} and its `event` {"tries":
    [{"run", "calls": [tool_call events]}]}, call for call. With `repeats`
    above 1 the request also says {"repeats": n}, and each stored try is
    sent n times in a row: the event holds one entry per sending, each with
    `try` (the stored try, 1 is the first) and `repeat` (1 to n), and each
    call event says its `repeat` too. The same search is sent again because
    the server's field picker can answer it another way each time
    (search_repeats in measure_rules says why). Its `latency_s`
    is the time of its calls together, and its `error` the first a call met.
    An item with nothing to send is recorded with an error and nothing sent,
    so Score still sees it. Before the first call it waits until the server
    ranks a search (`wait_ready`), and raises NotReady when it never does. Refuses an item that carries a key field: the
    workload is built without them. The Measurement's settings are the scope
    a call without its own is sent with, and what the caller adds
    (`settings`, the timeout)."""
    leaked = {it.get("qid"): key_fields_in(it) for it in items if key_fields_in(it)}
    if leaked:
        qid, fields = next(iter(leaked.items()))
        raise ValueError(f"Refused: Measure was handed a golden. Item {qid} carries {', '.join(fields)}. "
                         "Fix: build the items with pin.workload, which keeps only workload fields.")
    scope = {"environment": subject.environment, "package": subject.package}
    if subject.model_path:
        scope["model_path"] = subject.model_path
    # Nothing is sent as a measurement until the server ranks a search (wait_ready).
    # The probe is the first ranked search to be sent: only a ranked answer says how it was ranked. With
    # none (every call is a listing), the first call, and no ranking mode to wait for.
    every = [c for it in items for t in tries_of(it, scope) for c in t["calls"]]
    searches = [c for c in every if any(x.get("search_text") for x in c.get("search_targets") or [])]
    probe = (searches or every or [None])[0]
    first = None
    if probe is not None:
        first = wait_ready(probe, send, f"{subject.environment}/{subject.package}",
                           say or (lambda line: print(f"# {line}", file=sys.stderr)), sleep, clock,
                           expect=measure_rules.ranking_of(subject.search_mode) if searches else "")
    started = ledger.now()
    out = []
    for n, it in enumerate(items, 1):
        tries = tries_of(it, scope)
        if not any(t["calls"] for t in tries):
            out.append({"qid": it["qid"], "request": None, "event": None, "latency_s": None,
                        "error": measure_rules.NO_SEARCH_TARGETS})
            continue
        came, first_error, total = [], None, 0.0
        for k, t in enumerate(tries, 1):
            for r in range(1, repeats + 1):
                events = []
                for args in t["calls"]:
                    # The probe was this call: its answer is kept, so the call is sent once.
                    payload, error, latency = first if first is not None and args == probe else ask(args, send)
                    first = None
                    ev = call_event(it["qid"], args, payload, error, sample=k)
                    if repeats > 1:
                        ev["repeat"] = r
                    events.append(ev)
                    first_error = first_error or error
                    total += latency
                came.append({"run": t["run"], **({"try": k, "repeat": r} if repeats > 1 else {}), "calls": events})
        out.append({"qid": it["qid"], "request": {"tries": tries, **({"repeats": repeats} if repeats > 1 else {})},
                    "event": {"tries": came},
                    "latency_s": round(total, 3), "error": first_error,
                    # Whose searches these are (the search check's items say), for Diagnose's owner.
                    **({"searches_from": it["searchesFrom"]} if it.get("searchesFrom") else {})})
        if progress:
            progress(n, len(items))
    return values.Measurement(
        instrument=INSTRUMENT, workload_id=workload_id, subject_id=subject.id,
        # What the answers said: how they were ranked, and whether the server's model picked the fields
        # (measure_rules.search_mode_said). The Subject's pinned mode stands only when no call was ranked.
        search_mode=measure_rules.search_mode_said(
            (e.get("retrieval_mode") or "", e.get("picked") or "") for it in out for e in events_of(it)
            if e.get("rankedSummary") is not None and any(x.get("search_text") for x in e.get("search_targets") or [])
        ) or subject.search_mode,
        started_at=started, ended_at=ledger.now(),
        finished=all(i["error"] is None or measure_rules.skipped(i) for i in out), items=out,
        settings={"scope": scope, **(settings or {})})


def tries(item: dict[str, Any]) -> list[dict[str, Any]]:
    """A measured item's tries, each {"run", "calls": [the tool_call events]}, one per sending: with
    repeats, each stored try once per repeat, with `try` and `repeat`; none for an item nothing was sent for."""
    return list(((item.get("event") or {}).get("tries")) or [])


def try_of(t: dict[str, Any], n: int) -> tuple[int, int]:
    """(the stored try, the repeat) of the n-th sending of an item (0 is the first). A Measurement made
    before repeats sent each stored try once: its n-th sending is stored try n + 1, repeat 1."""
    return int(t.get("try") or n + 1), int(t.get("repeat") or 1)


def events_of(item: dict[str, Any]) -> list[dict[str, Any]]:
    """Every tool_call event of a measured item, try by try, in the order sent."""
    return [e for t in tries(item) for e in t.get("calls") or []]


def said(items: list[dict[str, Any]]) -> str:
    """"80 measured, 8 skipped (no search targets), 0 errors": a skipped item is not an error."""
    skip = sum(1 for i in items if measure_rules.skipped(i))
    err = sum(1 for i in items if i.get("error") and not measure_rules.skipped(i))
    return f"{len(items) - skip - err} measured, {skip} skipped ({measure_rules.NO_SEARCH_TARGETS}), {err} errors"


# How many of the fields that came back first an item's summary keeps.
FIRST_HITS = 3


def item_summary(request: dict[str, Any] | None, event: dict[str, Any] | None) -> dict[str, Any]:
    """One item as the history app shows it, stored beside it: the searches
    its first try's first ranked call sent ("dimension: origin airport;
    measure: flights"), how many calls its tries sent in all, and the first
    FIRST_HITS fields that call got back, in rank order. A source card is not
    a field, so it is left out. None for what the item does not hold."""
    sent = [c for t in ((request or {}).get("tries") or [])[:1] for c in t.get("calls") or []]
    came = [c for t in ((event or {}).get("tries") or [])[:1] for c in t.get("calls") or []]
    at = next((i for i, c in enumerate(sent) if any(x.get("search_text") for x in c.get("search_targets") or [])), None)
    targets = [t for t in ((sent[at] if at is not None else {}).get("search_targets") or []) if isinstance(t, dict)]
    said = [f"{t.get('target_type') or '?'}" + (f": {t['search_text']}" if t.get("search_text") is not None else "")
            for t in targets]
    ids = ((came[at] if at is not None and at < len(came) else {}).get("rankedSummary") or {}).get("entityIds") or []
    hits = [str(i) for i in ids if i is not None and not str(i).startswith("source:")][:FIRST_HITS]
    calls = sum(len(t.get("calls") or []) for t in (request or {}).get("tries") or []) \
        * int((request or {}).get("repeats") or 1)
    return {"searches": "; ".join(said) or None, "searches_sent": calls, "first_hits": ", ".join(hits) or None}
