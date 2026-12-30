"""Run one query and time it, and read what the server says of how it ran. Stdlib only.

`time_one` gives a query's row: its times, the typical (median) time, a hash
of its rows and the rows themselves (the first ROWS_KEPT), what answered it
(`served_by`), and any error. It never reads a golden.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import itertools
import json
import os
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

import publisher_client
import rules

# Significant digits a float keeps in `rows_sha`: Score's rule
# (speed_rules.ROWS_SHA_DIGITS). Recorded on each replay row
# (`rows_sha_digits`): a hash made at another precision is not compared with
# this one.
from boxes.speed_rules import ROWS_SHA_DIGITS  # noqa: E402


# Rows of a query kept to compare answers with: the hash covers all of them.
ROWS_KEPT = 500


# ------------------------------------------------------------------ one query sent, and its SQL

class SignedIn(publisher_client.Package):
    """A package on a server that wants an Authorization header. `sign_in` names the environment variable that holds it,
    "" for none. Its value is never printed, sent in the clear to another machine, or passed on when the server redirects."""

    def __init__(self, base: str, environment: str, package: str, sign_in: str = ""):
        super().__init__(base, environment, package)
        self.sign_in = sign_in

    def send(self, url: str, body: Any = None, timeout: int = 60) -> str:
        if not self.sign_in:
            return publisher_client.send(url, body, timeout)
        at = urllib.parse.urlsplit(url)
        if not os.environ.get(self.sign_in):
            raise publisher_client.CannotAsk(f"{self.sign_in} is not set. It holds the Authorization header for {at.hostname}")
        if at.scheme != "https" and at.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise publisher_client.CannotAsk(f"{self.sign_in} is not sent to {at.hostname} over plain http. Fix: name the server with https://")
        req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                     headers={} if body is None else {"Content-Type": "application/json"})
        req.add_unredirected_header("Authorization", os.environ[self.sign_in])
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode()
        except urllib.error.HTTPError as e:
            said = e.read().decode(errors="replace")
            raise publisher_client.CannotAsk(f"HTTP {e.code} from {url}: {said[:400]}", publisher_client.payload_of(said), e.code) from e
        except OSError as e:
            raise publisher_client.CannotAsk(f"{url} did not answer: {getattr(e, 'reason', None) or e}") from e


def _body(malloy: str, givens: dict[str, Any] | None, version: str | None) -> dict[str, Any]:
    return {"query": malloy, "compactJson": True, **({"givens": givens} if givens else {}), **({"versionId": version} if version else {})}


def timed_query(base: str, environment: str, package: str, model: str, malloy: str, timeout: int = 180,
                givens: dict[str, Any] | None = None, version: str | None = None, sign_in: str = "") -> dict[str, Any]:
    """Run a Malloy query and keep what the server says about how it ran. Never raises.

    `executionTimeMs` is the server's own figure, and `roundTripMs` what this caller waited. `path` is the server's
    path report: which table answered, each it passed over and why, and the query's shape. It is the only proof that a
    table answered: `servedFrom` names a tier. `rowsCapped` is the server's default row limit when it cut the result
    off: the time is real, and the rows are not the whole answer. A refusal also carries `httpStatus` and, when the
    server names them, `errorReason`, `errorFindingCode`, and `errorExtract` when an extract refused."""
    out: dict[str, Any] = {"rows": [], "error": None, "roundTripMs": None, "rowsCapped": None,
                           **dict.fromkeys(("executionTimeMs", "servedFrom", "queryCostBytes", "path", "queryCorrelationId"))}
    t0 = time.perf_counter()
    try:
        got = SignedIn(base, environment, package, sign_in).post(
            f"/models/{urllib.parse.quote(model, safe='')}/query", _body(malloy, givens, version), timeout)
    except publisher_client.CannotAsk as e:
        # A refusal reads `HTTP 403: ...`: the address is the same on every query.
        return {**out, "error": re.sub(r"^(HTTP \d+) from \S+: ", r"\1: ", str(e))[:400], **refusal_of(e)}
    out["roundTripMs"] = round((time.perf_counter() - t0) * 1000, 1)
    got = got if isinstance(got, dict) else {}
    try:
        rows = json.loads(got["result"]) if isinstance(got.get("result"), str) else got.get("result")
    except ValueError:
        rows = None
    if not isinstance(rows, list):
        return {**out, "error": f"unreadable result: the answer holds no rows and no error: {json.dumps(got)[:200]}"}
    out |= {k: got.get(k) for k in ("executionTimeMs", "servedFrom", "queryCostBytes", "path", "queryCorrelationId")}
    limit = got.get("queryRowLimit") if got.get("queryRowLimitSource") == "server_default" else None
    return {**out, "rows": rows, "rowsCapped": limit if limit and len(rows) >= limit else None}


def refusal_of(e: publisher_client.CannotAsk) -> dict[str, Any]:
    """What a refusal says beside its message. Empty when nothing answered."""
    said = e.payload if isinstance(e.payload, dict) else {}
    finding = said.get("finding")
    found = {"httpStatus": e.status, "errorReason": said.get("reason"), "errorFindingCode": finding.get("code") if isinstance(finding, dict) else None,
             "errorExtract": isinstance(said.get("extract"), dict)}
    return {k: v for k, v in found.items() if v}


def compiled_sql(base: str, environment: str, package: str, model: str, malloy: str, timeout: int = 60,
                 givens: dict[str, Any] | None = None, version: str | None = None, sign_in: str = "") -> tuple[str | None, str | None]:
    """The SQL Publisher compiles a query to, and None or why not. Never raises. The query route returns no SQL. The
    compile route uses the same connections and the same built tables, so it gives the SQL a live answer ran."""
    try:
        got = SignedIn(base, environment, package, sign_in).post(
            f"/models/{urllib.parse.quote(model, safe='')}/compile" + (f"?versionId={urllib.parse.quote(version)}" if version else ""),
            {"source": malloy, "scope": "append", "includeSql": True, **({"givens": givens} if givens else {})}, timeout)
    except publisher_client.CannotAsk as e:
        return None, str(e)[:300]
    if got.get("sql"):
        return got["sql"], None
    errors = [str(p.get("message")) for p in got.get("problems") or [] if p.get("severity") == "error"]
    return None, f"compile error: {'; '.join(errors)[:200]}" if errors else "the compile route returned no sql"


def canon(v: Any) -> Any:
    """A value with float noise in the last digits removed. A persisted table
    can sum in another order and differ in the fifteenth digit, which is not a
    different answer."""
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, float):
        # A whole number as an int: a sum that lands on one arrives as 9212760
        # from one path and 9212760.0 from another, and the two hashed apart,
        # so every rollup over a float sum read as "rows changed".
        r = float(f"{v:.{ROWS_SHA_DIGITS}g}")
        return int(r) if r.is_integer() else r
    if isinstance(v, dict):
        return {str(k): canon(x) for k, x in v.items()}
    if isinstance(v, list):
        return [canon(x) for x in v]
    return v


def rows_sha(rows: list[Any]) -> str:
    """A hash of the rows that ignores their order."""
    lines = sorted(json.dumps(canon(r), sort_keys=True, default=str) for r in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16]


# --------------------------------------------------------------------------- path

def served_by(path: Any) -> dict[str, Any]:
    """What answered a query, from its path report: `kind` (`live` when no
    table did; `rollup`, `materialized`, `view`, `query`, `extract`
    otherwise), and for a table its `tableId`, `sourceName`, `origin`, `tier` and (a rollup) `grain`, the
    table's `mode` (`simulated` when the server simulates materialization)
    and `measuredOn`: `table` when the table answered, `live` when the rows,
    time and bytes came from the warehouse instead (a simulated table, which
    does not exist, or a stored run that fell back). For an extract, its
    `extracts` (each `target`, `generation` and `dataAsOf`) and `dataAsOf`,
    the oldest of theirs: how old the answer's data is. `{"kind": None}` when
    the server sent no path report (older than 0.13): unknown, not live."""
    sb = (path or {}).get("servedBy") if isinstance(path, dict) else None
    if not isinstance(sb, dict):
        return {"kind": None}
    # The report says a table's source and grain beside the tables it considered, not in `servedBy`.
    used = next((c for c in path.get("considered") or [] if isinstance(c, dict) and c.get("outcome") == "used"
                 and c.get("tableId") == sb.get("tableId")), {}) if sb.get("tableId") else {}
    out = {k: v for k, v in {**{k: used.get(k) for k in ("sourceName", "grain")},
                             **{k: sb[k] for k in ("kind", "tableId", "origin", "tier", "mode", "measuredOn", "grain") if k in sb}}.items()
           if v is not None}
    read = [{k: e.get(k) for k in ("target", "generation", "dataAsOf") if e.get(k) is not None}
            for e in sb.get("extracts") or [] if isinstance(e, dict)]
    if read:
        out["extracts"] = read
        ages = sorted(e["dataAsOf"] for e in read if e.get("dataAsOf"))
        if ages:
            out["dataAsOf"] = ages[0]
    return out


# The reasons a query on an extract is refused, never answered live
# (docs/extracts.md, "The EXTRACT_* errors"): 409 for the first three, 400
# for the last two. Publisher 0.25.0 answers the first three as 409
# SOURCE_REFUSED with an `extract` object and the finding's code, which name
# the reason in their place. Each is a failed
# query with that reason, never a slow one. Only an extract not built here is
# worth one retry (another replica may hold a newer generation; see
# retry_once); the others, an expired copy included (every replica computes
# the same instant), belong to the build, the version or the query, and no
# retry answers them.
EXTRACT_REASONS = ("EXTRACT_AWAITING_BUILD", "EXTRACT_REFUSED", "EXTRACT_EXPIRED",
                   "EXTRACT_REFINEMENT_REFUSED", "EXTRACT_TIMEZONE_REFUSED")


def extract_refusal(got: dict[str, Any]) -> str | None:
    """The EXTRACT_* reason a call was refused with, or None: the reason
    itself (Publisher before 0.25.0), or, for a SOURCE_REFUSED that carries an
    `extract` object, the one its finding's code names (`load-table-unbuilt`
    awaiting a build, `load-table-expired` expired, an `extract-*` code
    refused). A SOURCE_REFUSED with no `extract` object is a stored table's,
    and names none."""
    reason = got.get("errorReason")
    if reason == "SOURCE_REFUSED":
        code = got.get("errorFindingCode")
        if not got.get("errorExtract"):
            reason = None
        elif code == "load-table-unbuilt":
            reason = "EXTRACT_AWAITING_BUILD"
        elif code == "load-table-expired":
            reason = "EXTRACT_EXPIRED"
        elif code:
            reason = "EXTRACT_REFUSED"
        else:
            reason = None
    return reason if reason in EXTRACT_REASONS else None


def retry_once(got: dict[str, Any]) -> bool:
    """Whether a refused call is worth one retry: only a SOURCE_REFUSED whose
    finding's code is `load-table-unbuilt` and that carries an `extract`
    object (an extract with no generation bound or visible on the replica
    that answered), or, before Publisher 0.25.0, `EXTRACT_AWAITING_BUILD`
    itself. Nothing else: not expiry, not a stored `refuse` table's
    `load-table-unbuilt`, which carries no `extract` object."""
    reason = got.get("errorReason")
    if reason == "SOURCE_REFUSED":
        return got.get("errorFindingCode") == "load-table-unbuilt" and bool(got.get("errorExtract"))
    return reason == "EXTRACT_AWAITING_BUILD"


def timed_out(got: dict[str, Any]) -> bool:
    """Whether a call ended because its time ran out, here or at the server. The same call again would too."""
    return got.get("httpStatus") in (408, 504) or "timed out" in str(got.get("error") or "")


def table_time(sb: dict[str, Any]) -> bool | None:
    """Whether a query's time is a table's: True when a table answered and
    the time was measured on it, False when a table was routed to and the time
    came from live (`measuredOn: live`, as under simulated materialization),
    None when no table answered. A server older than `measuredOn` measured a
    table's answer on the table."""
    if sb.get("kind") in ("live", None):
        return None
    return sb.get("measuredOn") != "live"


def skipped(path: Any) -> list[dict[str, Any]]:
    """Each table the router passed over for this query, and why: the path
    report's `considered[]`, with its `outcome`, `reason` (GRAIN_TOO_COARSE,
    MISSING_FIELD, ROW_LEVEL_GATE, ...), the server's sentence in `detail`
    and, for a string comparison it declined, its `comparison` (`field`,
    `compare`, `why`); a server before 0.32 also sends `code` and
    `declineCode`. Every field is optional: a live answer
    has `servedFrom` null, and `measuredOn`, `mode` and `tableSql` appear
    only when a table is routed."""
    out, seen = [], set()
    for c in (path or {}).get("considered") or [] if isinstance(path, dict) else []:
        if not isinstance(c, dict) or not c.get("reason"):
            continue
        item = {k: c.get(k) for k in ("kind", "tableId", "outcome", "reason", "code", "detail",
                                      "declineCode", "comparison", "grain")
                if c.get(k)}
        key = json.dumps(item, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(item)
    return out


def shape(path: Any) -> dict[str, Any] | None:
    """The query's shape from its path report (rules.query_shape):
    what a table must hold to answer it."""
    return rules.query_shape(path)


# --------------------------------------------------------------------------- timing

def utc_now() -> str:
    """Now, in UTC to the millisecond: a call's start or end in `call_log`."""
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def time_one(q: dict[str, Any], a: argparse.Namespace, version: str | None,
             timed_query: Callable[..., dict[str, Any]] = timed_query,
             compiled_sql: Callable[..., tuple[str | None, str | None]] = compiled_sql
             ) -> dict[str, Any]:
    """One query: a warm-up, then `a.repeats` timed calls, then its SQL's hash
    (`sql_identity`). None is made after one that timed out. `timed_query` sends one call (timed_query above)
    and `compiled_sql` asks for the SQL (compiled_sql above);
    query_replay passes its own names for them, so a test that replaces those
    names still reaches every call."""
    cold = getattr(a, "cold", False) is True

    form: list[Callable[[str, str], str] | None] = [None]   # the cache-buster in use
    # Every call sent, in order, with when it started and ended (UTC), so a
    # reconcile can tie each warehouse job to its call by time when the job
    # carries no label of ours (a host behind a proxy labels jobs itself).
    made: list[dict[str, Any]] = []

    def send(text: str) -> dict[str, Any]:
        start = utc_now()
        got = dict(timed_query(a.publisher, a.environment, a.package, q["modelPath"], text,
                               timeout=a.timeout, givens=q.get("givens"), version=version))
        sb = served_by(got.get("path"))
        # Each call's own numbers, so a call can be read alone: the server's
        # time and the round trip, its id, the bytes it read, what answered it.
        made.append({"start": start, "end": utc_now(), "role": "other", "error": bool(got.get("error")),
                     "ms": got.get("executionTimeMs"), "round_trip_ms": got.get("roundTripMs"),
                     "correlation_id": got.get("queryCorrelationId"), "bytes": got.get("queryCostBytes"),
                     "table_id": sb.get("tableId"), "tier": sb.get("tier"),
                     **({"error_text": str(got["error"])[:4096]} if got.get("error") else {}),
                     **({"error_reason": got["errorReason"]} if got.get("errorReason") else {})})
        got["_call"] = len(made) - 1
        return got

    def call(i: int, bust: bool) -> dict[str, Any]:
        buster = form[0] if bust else None
        sent = q.get("sent") or q["query"]
        text = buster(sent, f"{q.get('qid') or 'q'}-{i}-{COLD_NONCE}-{next(COLD_CALLS)}") if buster else sent
        got = send(text)
        if retry_once(got):
            # One retry, never more: the first attempt stays in the log as
            # `other`, and the retry's answer is the call's.
            got = send(text)
        if str(got.get("error") or "").startswith("HTTP 401"):
            # Every other call would answer 401 too: stop at the first.
            raise SystemExit(unauthorized(a.publisher))
        return got

    # The warm-up goes as written, so its path report says what answers the
    # query. Under --cold only a query answered live is refined to miss the
    # warehouse's cache: a stored table has no such cache, and the refinement
    # can stop a rollup answering (it is a filter the rollup's grain lacks).
    calls = [call(0, False)]
    for form_, text in (q.get("as_of_forms") or [])[1:]:
        # The cutoff did not run in its first form (a refined view that
        # outputs a private field): try the next, as the cold path does, and
        # keep it only when it runs.
        if not calls[0]["error"] or timed_out(calls[0]):
            break
        was = (q["as_of_form"], q["sent"])
        q["as_of_form"], q["sent"] = form_, text
        retry = call(0, False)
        if retry["error"] and not timed_out(retry):
            q["as_of_form"], q["sent"] = was
            break
        q["as_of_reason"] = f"{was[0]} did not run: {calls[0]['error'][:160]}"
        calls = [retry]
    bust = cold and not calls[0]["error"] and served_by(calls[0].get("path")).get("kind") in ("live", None)
    cold_note = None
    if bust:
        # A refined view is checked again in query scope, so a view that
        # outputs a private field fails refined ("is private") although it
        # runs as written. Then try a buster that leaves the view alone; with
        # none that compiles, time it as written and say so.
        first = None
        for f in COLD_FORMS:
            form[0] = f
            if f(q.get("sent") or q["query"], "probe") == (q.get("sent") or q["query"]):
                continue      # this form does not apply to the query's shape
            first = call(1, True)
            if not first["error"] or timed_out(first):
                break
        if first is None or first["error"] and not timed_out(first):
            bust, form[0] = False, None
            cold_note = ("timed as written, not cold: no cache-buster compiled for this query"
                         + (f" ({first['error'][:160]})" if first and first["error"] else ""))
            first = call(1, False)
        calls.append(first)
    elif not timed_out(calls[0]):
        calls.append(call(1, False))
    for i in range(2, a.repeats + 1):
        if timed_out(calls[-1]):
            break  # the query has no time already, and each more call would take the whole time-out
        calls.append(call(i, bust))
    row: dict[str, Any] = {k: q.get(k) for k in ("qid", "tags", "query", "givens",
                                                 "modelPath", "source")}
    for k in ("surfaces", "logged", "report", "notebook", "loggedModelPath", "as_of", "as_of_form", "as_of_reason",
              "as_of_not_applied"):
        if q.get(k):
            row[k] = q[k]
    row["count"] = q.get("count") or 1
    # A call's role: the warm-up, a timed call, or `other` (a cache-buster
    # or a cut-off form that did not run, and so was sent again).
    for c in calls:
        made[c["_call"]]["role"] = "timed" if c is not calls[0] else "warmup"
    row["call_log"] = made
    # What timing it cost: the bytes of every call sent, the warm-up and a call sent again too. None when one did not say.
    read = [c["bytes"] for c in made]
    row["replay_bytes"] = None if None in read else sum(read)
    if cold_note:
        row["cold"] = False
        row["cold_reason"] = cold_note
    errors = [c for c in calls if c["error"]]
    if errors:
        # A query an extract refused failed: it has no time, so it is never
        # slow, and it was not answered live. Its reason leads the error.
        reason = extract_refusal(errors[0])
        text = str(errors[0]["error"])
        row.update(error=text if not reason or text.startswith(reason) else f"{reason}: {text}",
                   rows_sha=None, n_rows=None, median_ms=None)
        if reason:
            row["error_reason"] = reason
        return row
    timed = calls[1:]
    server = [c["executionTimeMs"] for c in timed if isinstance(c["executionTimeMs"], (int, float))]
    trip = [c["roundTripMs"] for c in timed]
    # An older server reports no executionTimeMs; the round trip stands in, and says so.
    ms = server if len(server) == len(timed) else trip
    shas = {rows_sha(c["rows"]) for c in calls}
    row.update(
        error=None,
        timing="server" if ms is server else "roundTrip",
        median_ms=round(statistics.median(ms), 1),
        max_ms=round(max(ms), 1),
        min_ms=round(min(ms), 1),
        round_trip_ms=round(statistics.median(trip), 1),
        served_from=sorted({c["servedFrom"] or "none" for c in timed}),
        # From the path report: what answered the last timed call, whether
        # every timed call was answered the same way, what was passed over
        # and why, and the query's shape.
        served_by=served_by(timed[-1].get("path")),
        served_by_stable=len({json.dumps(served_by(c.get("path")), sort_keys=True)
                              for c in timed}) == 1,
        skipped=skipped(timed[-1].get("path")),
        shape=shape(timed[-1].get("path")),
        query_cost_bytes=timed[-1]["queryCostBytes"],
        # Every call's bytes: a cold replay reads the same bytes on each call,
        # so a spread here means the query is not what was timed.
        cost_bytes_calls=[c.get("queryCostBytes") for c in timed],
        # Each timed call's id, in the same order. On BigQuery it is the job's
        # `query_id` label, so a reconcile can find the jobs these bytes came
        # from. The warm-up's id is apart: its bytes are not in the timing.
        correlation_ids=[c.get("queryCorrelationId") for c in timed],
        warmup_correlation_id=calls[0].get("queryCorrelationId"),
        rows_sha=rows_sha(calls[-1]["rows"]),
        rows_sha_digits=ROWS_SHA_DIGITS,
        n_rows=len(calls[-1]["rows"]),
        # The server's default row limit cut the result off: its hash is of
        # the first rows only, so compare() cannot say the answer held.
        rows_capped=next((c["rowsCapped"] for c in calls if c.get("rowsCapped")), None),
        # Different rows from the same query on the same model: the query is
        # not deterministic (a tie under a limit, an unordered nest), so a
        # changed hash against another replay is not evidence on its own.
        unstable_rows=len(shas) > 1,
    )
    # A server whose path report names no table but whose servedFrom says
    # extract: an extract answered it.
    if row["served_by"].get("kind") is None and "extract" in row["served_from"]:
        row["served_by"]["kind"] = "extract"
    # The router's own word on the source beats the regex on the query text,
    # which cannot read a named query or a persisted view's call.
    if row["shape"] and row["shape"].get("sourceName"):
        row["source"] = row["shape"]["sourceName"]
    # Under simulated materialization a query routed to a table is answered
    # live: the router's choice is real, the time is not the table's.
    row["table_time"] = table_time(row["served_by"])
    if row["table_time"] is False:
        row["timing"] = "live, not the table's (measuredOn: live): " + row["timing"]
    if bust:
        row["timing"] = "cold: " + row["timing"]
    else:
        if cold_note:
            row["timing"] = "not cold (no cache-buster compiled): " + row["timing"]
        row.update(result_cache(calls[0], timed, row))
    row["rows"] = calls[-1]["rows"][:ROWS_KEPT]
    row.update(empty_result(row, all(not c["rows"] for c in calls)))
    row.update(sql_identity(compiled_sql(a.publisher, a.environment, a.package, q["modelPath"],
                                         q.get("sent") or q["query"], givens=q.get("givens"),
                                         version=version)))
    if row.get("empty") and q.get("when_empty"):
        # The old text has its own cutoff, or none (apply_as_of).
        old = {k: v for k, v in q.items() if k not in ("when_empty", "when_empty_cut", "sent") and not k.startswith("as_of")}
        return fell_back(row, time_one({**old, "query": q["when_empty"], **(q.get("when_empty_cut") or {})}, a, version,
                                       timed_query, compiled_sql))
    return row


def fell_back(new: dict[str, Any], old: dict[str, Any]) -> dict[str, Any]:
    """The row of a rewritten query that returned no rows, whose caller then runs its old text (a workload line's
    `when_empty`): the old text's answer, and the time, the jobs and the bytes of both. Two queries ran, so it has no
    one SQL, and a cutoff holds only when both had it."""
    both: dict[str, Any] = {}
    if old.get("median_ms") is not None:
        # One attempt is one call of each. Where the warehouse's cache answered the repeats, one call was the query's.
        ms = [[c["round_trip_ms" if "roundTrip" in r["timing"] else "ms"] for c in r["call_log"] if c["role"] == "timed"]
              for r in (new, old)]
        tries = ([new["empty_ms"] + old[k] for k in ("min_ms", "median_ms", "max_ms")]
                 if "repeats" in (new.get("result_cache"), old.get("result_cache")) else [x + y for x, y in zip(*ms)])
        both = {"median_ms": round(statistics.median(tries), 1), "max_ms": round(max(tries), 1), "min_ms": round(min(tries), 1)}
    if not old.get("error"):
        each = (new["query_cost_bytes"], old["query_cost_bytes"])
        both.update(query_cost_bytes=None if None in each else sum(each),
                    **{k: new[k] + old[k] for k in ("cost_bytes_calls", "correlation_ids")})
    spent = (new.get("replay_bytes"), old.get("replay_bytes"))
    both["replay_bytes"] = None if None in spent else sum(spent)
    if new.get("as_of_not_applied"):
        old = {**{k: v for k, v in old.items() if not k.startswith("as_of")}, "as_of_not_applied": True}
    elif old.get("as_of") and new.get("as_of_form") == "extend":
        both["as_of_form"] = "extend"
    return {**old, **both, "query": new["query"], "fell_back": True, "call_log": new["call_log"] + old["call_log"],
            "sql_sha": None, "sql_said": "two queries ran"}


def sql_identity(got: tuple[str | None, str | None]) -> dict[str, Any]:
    """What a replay row keeps of the SQL its query compiles to: `sql_sha`, a
    hash of the SQL text, or None with `sql_said`, why there is none. Two
    replays whose `sql_sha` match ran the same SQL (decide_rules.untouched).
    The text sent is compiled as written, without a cold replay's
    cache-buster, so both sides hash the same query."""
    sql, why = got
    if sql:
        return {"sql_sha": hashlib.sha256(sql.encode()).hexdigest()[:16]}
    return {"sql_sha": None, "sql_said": why or "no sql"}


COLD_NONCE = format(int(__import__("time").time()), "x")
# And a number no other call of this process has: two versions of a package timed in turns send the same query, and the
# second would be answered from the result the first one left.
COLD_CALLS = itertools.count(1)


def cold_query(text: str, nonce: str) -> str:
    """`text` refined by a filter that is always true and differs per call, so
    a warehouse's result cache cannot answer it. The filter compares two equal
    string literals: it reads no column, so it changes neither the rows nor the
    bytes scanned. It can change which table answers (a rollup does not take
    it), so it is sent only to a query its warm-up showed answered live."""
    tag = re.sub(r"[^A-Za-z0-9-]", "-", nonce)
    return f"{text.rstrip()} + {{ where: 'cold-{tag}' = 'cold-{tag}' }}"


SOURCE_RUN = re.compile(r"^(\s*run:\s*)([A-Za-z_][\w.]*)(\s*->)", re.S)


def cold_source(text: str, nonce: str) -> str:
    """`run: <source> -> ...` with the always-true filter on the source
    instead of on the view, so the view is not refined (a refined view that
    outputs a private field fails). The text unchanged when the query is not
    that shape."""
    tag = re.sub(r"[^A-Za-z0-9-]", "-", nonce)
    return SOURCE_RUN.sub(lambda m: f"{m.group(1)}{m.group(2)} extend {{ where: 'cold-{tag}' = "
                                    f"'cold-{tag}' }}{m.group(3)}", text, count=1)


# The cache-busters, in the order tried: refine the query, else filter the
# source it runs on.
COLD_FORMS = (cold_query, cold_source)


def empty_result(row: dict[str, Any], none: bool) -> dict[str, Any]:
    """What to change in a row whose query found no data here.

    `none`: every call returned no rows. How long nothing takes is not how long the query takes for the people
    who run it, so the row keeps its rows' hash (an answer that turns empty is still a changed answer) and has
    no time: `empty_ms` is what the call took. An aggregate over nothing returns one row, of zeros and nulls.
    That row is also a true answer sometimes ("0 refunds"), so it is only marked (`maybe_empty`) and stays
    timed. A null or a zero beside a real value, or an empty nest, is not seen at all."""
    if none:
        return {"empty": True, "empty_ms": row["median_ms"], "median_ms": None, "max_ms": None, "min_ms": None}
    rows = row.get("rows") or []
    if row.get("n_rows") == 1 and all(v in (None, 0, "0", []) for v in rows[0].values()):
        return {"maybe_empty": True}
    return {}


def result_cache(first: dict[str, Any], timed: list[dict[str, Any]],
                 row: dict[str, Any]) -> dict[str, Any]:
    """What to change in a row when a warehouse's result cache answered calls.

    BigQuery keeps a query's result for a day and serves an identical query from
    it, reading 0 bytes. Then the warm-up is the only call that ran the query:
    when it read bytes and every timed call read none, the warm-up's time and
    bytes are the query's, and the timed calls' median is kept as
    `cached_median_ms`. When the warm-up read none either, an earlier call
    (another replay, or production) left the result, so no call here timed the
    query: the row says so, and its time is the cache's.
    """
    fb = first.get("queryCostBytes")
    tb = [c.get("queryCostBytes") for c in timed]
    by = row.get("served_by") or {}
    if not all(b == 0 for b in tb) or by.get("kind") != "live" and by.get("tier") != "database":
        return {}       # a table in the source's own warehouse is cached like any other. A lake's copy is not
    if isinstance(fb, (int, float)) and fb > 0:
        ft = first.get("executionTimeMs")
        ft = ft if isinstance(ft, (int, float)) else first.get("roundTripMs")
        return {"timing": "first call (the result cache answered the rest)",
                "cached_median_ms": row["median_ms"], "median_ms": round(ft, 1),
                "max_ms": round(ft, 1), "min_ms": round(ft, 1), "query_cost_bytes": fb,
                "result_cache": "repeats"}
    if fb == 0:
        return {"result_cache": "every call"}
    return {}


def unauthorized(publisher: str) -> str:
    """What a 401 means here: the token, which is read only from
    EVAL_PUBLISHER_TOKEN (token_sign_in), is missing or is not
    one that host takes."""
    host = urllib.parse.urlsplit(publisher).netloc or publisher
    held = (" (one is set, and that host refused it)"
            if os.environ.get("EVAL_PUBLISHER_TOKEN") else "")
    return f"401 from {host}: set EVAL_PUBLISHER_TOKEN to a token for that host{held}"


# --------------------------------------------------------------------------- the box

# The Measurement setting that says how the server was materializing when a replay ran.
MATERIALIZATION_MODE = "materialization_mode"
SIMULATED = "simulated"


def simulated(settings: dict[str, Any] | None, rows: list[dict[str, Any]]) -> bool:
    """Whether a replay ran under simulated materialization, which builds no
    table: its run says so (the Measurement's `materialization_mode`), or a
    row was routed to a table in `simulated` mode. The one test: Score's
    `simulated` total is this, and the keep rule reads that total."""
    return (settings or {}).get(MATERIALIZATION_MODE) == SIMULATED or any(
        isinstance(r.get("served_by"), dict) and r["served_by"].get("mode") == SIMULATED for r in rows)
