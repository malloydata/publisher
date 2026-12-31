#!/usr/bin/env python3
"""The one direct path from a script to a Publisher. Stdlib only.

    from publisher_rest import query, try_query, get_json

An eval reaches a server two ways and there is no third. Agents go through the
Claude CLI's own MCP config, because the whole point of an answerer is that it
holds the tools a real user's agent holds. Scripts come here.

WHY THIS FILE EXISTS

`verify_goldens.query` and `run_baseline.execute` were two implementations of
one operation -- POST a Malloy query, uncell the result. Publisher answers with
Malloy's typed cell envelope, which nests: a `record_cell` holds cells and an
`array_cell` holds cells. verify_goldens walked that recursively; run_baseline
took the first key ending `_value` at the top level and stopped.

Measured, on the three shapes a query actually returns: they agree on flat
scalars and on nulls (`null_cell` has no `_value` key, so the shallow version's
default returned None and was right by accident). They disagree on a `nest:`,
where the shallow version handed back the raw envelope -- `[{"kind":
"record_cell", "record_value": [...]}]` -- as the cell's value. Those rows went
to the judge as the re-executed evidence for a verdict, so a nested result was
judged against a golden it could not match.

The recursive uncelling is therefore the one kept here, and both callers get it.

The request also asks for `compactJson`, and that is what recovers the field
names INSIDE a nest. The typed envelope names only the top level, so a nested
record came back keyed `c0`, `c1` -- and a golden written the way its author
ran the query, with the real column names, then read as DRIFT, which blocks an
arm. That was called a limit here; it was not. Publisher has answered plain
rows all along, and the request simply never asked. `rows_from_result` handles
both shapes (compact answers with `result` as a JSON string), so the envelope
walk stays as the fallback for a server that ignores the flag.

TWO ERROR CONVENTIONS, ON PURPOSE

`query` raises: a golden that cannot be re-derived must stop the run, and
verify_goldens is that stop. `try_query` returns `(rows, error)`: re-executing
an answerer's query is evidence-gathering, and a query the ANSWERER wrote
failing is a fact about the attempt, not a harness fault. Same request, same
parse, different contract, so neither caller has to remember which exception to
swallow.

WHAT AN ANSWER MEANS

A reader that decides something from a query (a golden's status, a route's
state) asks `outcome(timed_query(...))` before it reads the rows. No rows, a
refusal, a cut result and no reply are different facts, and `try_query` hands
three of them back as an empty list. `rows_or_error` is `try_query` for such a
reader: only a readable, whole result is rows.

One raise crosses both: InsecureToken, from auth_headers, before any request is
sent. A token that would travel in the clear is a setup fault, not a fact about
an attempt, so the query functions (`try_query`, `timed_query`, `compiled_sql`
included) let it stop the run. A helper that answers None on any failure, such
as `server_version`, answers None; either way the token is never sent.
"""
from __future__ import annotations

import ipaddress
import json
import os
import pathlib
import posixpath
import re
import time
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

# The scalar cell kinds, in the order Publisher may emit them. Checked by key
# presence rather than by `kind`, because older servers omitted `kind` on
# scalars while always naming the value key.
SCALAR_KEYS = ("number_value", "string_value", "boolean_value", "date_value",
               "timestamp_value", "json_value")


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


def _query_url(base: str, environment: str, package: str, model: str) -> str:
    return (f"{base.rstrip('/')}/api/v0/environments/"
            f"{urllib.parse.quote(environment)}"
            f"/packages/{urllib.parse.quote(package)}"
            f"/models/{urllib.parse.quote(model, safe='')}/query")


def uncell(cell: Any, names: list[str] | None = None) -> Any:
    """Collapse Malloy's typed cell envelope into plain values, recursively."""
    if not isinstance(cell, dict):
        return cell
    kind = cell.get("kind")
    if kind == "record_cell":
        vals = cell.get("record_value", [])
        ns = names or [f"c{i}" for i in range(len(vals))]
        return {n: uncell(v) for n, v in zip(ns, vals)}
    if kind == "array_cell":
        return [uncell(v, names) for v in cell.get("array_value", [])]
    if kind == "null_cell":
        return None
    for key in SCALAR_KEYS:
        if key in cell:
            return cell[key]
    return cell


def rows_from_result(body: Any) -> list[dict[str, Any]]:
    """Plain row dicts out of a query response body.

    The field names live in `schema.fields` and the values in `data`,
    positionally -- the envelope does not repeat the names per row.
    """
    return _read_rows(body) or []


def _read_rows(body: Any) -> list[dict[str, Any]] | None:
    """rows_from_result, or None when the body holds no result this can read, which is not "no rows"."""
    result = body.get("result", body) if isinstance(body, dict) else body
    if isinstance(result, str):
        result = json.loads(result)
    if isinstance(result, dict) and "data" in result:
        names = [f.get("name") for f in
                 (result.get("schema") or {}).get("fields") or []]
        data = result["data"]
        records = (data.get("array_value", []) if isinstance(data, dict)
                   else data)
        return [uncell(rc, names) for rc in records] if isinstance(records, list) else None
    return result if isinstance(result, list) else None


class RowCapped(ValueError):
    """The server's default row limit cut a result off: the query set no
    `limit:` and got exactly that many rows back, so rows were probably left
    behind and the result cannot be checked against anything. `rows` are the
    rows that came back and `cap` the limit, for a reader told they are cut."""

    def __init__(self, message: str, rows: list[Any] | None = None, cap: int | None = None):
        super().__init__(message)
        self.rows, self.cap = rows or [], cap


def row_cap(payload: Any, rows: list[Any]) -> int | None:
    """The default row limit that cut this result off, or None. Only a limit
    the server applied (`queryRowLimitSource: server_default`) counts: a
    query's own `limit:` returning that many rows is a complete answer."""
    if not isinstance(payload, dict) or payload.get("queryRowLimitSource") != "server_default":
        return None
    n = payload.get("queryRowLimit")
    return n if isinstance(n, int) and not isinstance(n, bool) and len(rows) >= n else None


def capped_said(n: int) -> str:
    return (f"the result stopped at {n} rows, the server's default row limit for a query with no "
            f"`limit:`, so rows were probably left out and it cannot be checked. Fix: give the "
            f"query a `limit:` above its row count, or start the server with a higher "
            f"--query-default-row-limit")


def query(base: str, environment: str, package: str, model: str, malloy: str,
          timeout: int = 180, givens: dict[str, Any] | None = None,
          version: str | None = None) -> list[dict[str, Any]]:
    """Run a Malloy query. Raises on transport, HTTP or parse failure.

    `givens` are the model's runtime parameters, sent as the request's own
    `givens` field. `version` pins a published package version. A query written against a given and run without it returns
    unfiltered rows, so a caller re-running someone else's query passes theirs.

    A result the server's default row limit cut off raises RowCapped: a
    truncated result compared with a golden or a hash would pass or fail on
    rows nobody saw.
    """
    body: dict[str, Any] = {"query": malloy, "compactJson": True}
    if givens:
        body["givens"] = givens
    if version:
        body["versionId"] = version
    url = _query_url(base, environment, package, model)
    req = urllib.request.Request(
        url, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **auth_headers(url)})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        payload = json.loads(r.read().decode())
    rows = rows_from_result(payload)
    cap = row_cap(payload, rows)
    if cap is not None:
        raise RowCapped(capped_said(cap), rows, cap)
    return rows


def try_query(base: str, environment: str, package: str, model: str,
              malloy: str, timeout: int = 120,
              givens: dict[str, Any] | None = None,
              version: str | None = None
              ) -> tuple[list[dict[str, Any]], str | None]:
    """Run a Malloy query. Returns (rows, error); never raises.

    The error string is for a human and a judge to read, so it carries the
    server's own words rather than a class name. A result the default row
    limit cut off is an error here: a golden or a check needs every row.
    """
    rows, err, cap = try_query_cut(base, environment, package, model, malloy, timeout=timeout,
                                   givens=givens, version=version)
    return ([], capped_said(cap)) if cap is not None else (rows, err)


def try_query_cut(base: str, environment: str, package: str, model: str,
                  malloy: str, timeout: int = 120,
                  givens: dict[str, Any] | None = None,
                  version: str | None = None
                  ) -> tuple[list[dict[str, Any]], str | None, int | None]:
    """try_query for a reader that can use the first rows of a cut result:
    (rows, error, the default row limit that cut it or None)."""
    try:
        return query(base, environment, package, model, malloy,
                     timeout=timeout, givens=givens, version=version), None, None
    except RowCapped as exc:
        return exc.rows, None, exc.cap
    except InsecureToken:
        raise
    except urllib.error.HTTPError as exc:
        return [], f"HTTP {exc.code}: {exc.read().decode()[:300]}", None
    except Exception as exc:                        # noqa: BLE001
        return [], f"{exc}"[:300] or exc.__class__.__name__, None


def timed_query(base: str, environment: str, package: str, model: str,
                malloy: str, timeout: int = 180,
                givens: dict[str, Any] | None = None,
                version: str | None = None) -> dict[str, Any]:
    """Run a Malloy query and keep what the server says about how it ran. Never raises.

    `{"rows", "error", "executionTimeMs", "servedFrom", "queryCostBytes",
    "path", "queryCorrelationId", "roundTripMs", "rowsCapped"}`. `rowsCapped`
    is the server's default row limit when it cut the result off (row_cap),
    else None: the time is real, and the rows are not the whole answer. `executionTimeMs` is the server's own figure:
    compile, authorize, routing and the warehouse round trip, without
    serialization or transport. `roundTripMs` is what this caller waited, so it
    reads higher. `path` is the server's path report (0.13 and later): which
    table answered (`servedBy`, kind `live` for none), each table it passed
    over and why (`considered`), and the query's shape (`query`: source,
    grouped-by and filtered-by fields, measures). It is the only per-query
    proof that a table answered; `servedFrom` names only the tier (`database`,
    `extract`, `live_fallback`; `storage` on an older server), and is null
    for a live answer. `queryCorrelationId` is the id Publisher gives the
    query; on BigQuery it is the job's `query_id` label, which ties the call
    to its job in INFORMATION_SCHEMA.JOBS.

    `version` pins a published package version (`versionId` on the request),
    which REST can do and the MCP tools cannot.

    A refused query also carries `httpStatus` and, when the error body names
    them, its `errorReason` (`SOURCE_REFUSED`, ...), its finding's code
    (`errorFindingCode`, `load-table-unbuilt`, ...), `errorExtract` (True when
    the body carries an `extract` object, so an extract refused the query): a
    caller branches on the reason, the finding's code and `errorExtract`,
    never on the message.
    """
    body: dict[str, Any] = {"query": malloy, "compactJson": True}
    if givens:
        body["givens"] = givens
    if version:
        body["versionId"] = version
    url = _query_url(base, environment, package, model)
    req = urllib.request.Request(
        url, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **auth_headers(url)})
    out: dict[str, Any] = {"rows": [], "error": None, "executionTimeMs": None,
                           "servedFrom": None, "queryCostBytes": None, "path": None,
                           "queryCorrelationId": None, "roundTripMs": None, "rowsCapped": None}
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            payload = json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        text = exc.read().decode(errors="replace")
        out["error"] = f"HTTP {exc.code}: {text[:300]}"
        out["httpStatus"] = exc.code
        try:
            parsed = json.loads(text)
            reason = parsed.get("reason")
            # Since 0.25.0 Publisher answers an extract's refusal as
            # SOURCE_REFUSED, with its `finding` and an `extract` object.
            finding = parsed.get("finding")
            code = finding.get("code") if isinstance(finding, dict) else None
            extract = isinstance(parsed.get("extract"), dict)
        except (ValueError, AttributeError):
            reason, code, extract = None, None, False
        if isinstance(reason, str) and reason:
            out["errorReason"] = reason
        if isinstance(code, str) and code:
            out["errorFindingCode"] = code
        if extract:
            out["errorExtract"] = True
        return out
    except Exception as exc:                        # noqa: BLE001
        out["error"] = f"{exc}"[:300] or exc.__class__.__name__
        return out
    out["roundTripMs"] = round((time.perf_counter() - t0) * 1000, 1)
    try:
        rows = _read_rows(payload)
        if rows is None:
            out["error"] = f"unreadable result: the answer holds no rows and no error: {json.dumps(payload)[:200]}"
        out["rows"] = rows or []
    except (ValueError, TypeError, AttributeError) as exc:
        out["error"] = f"unreadable result: {exc}"[:300]
    if isinstance(payload, dict):
        for k in ("executionTimeMs", "servedFrom", "queryCostBytes", "path", "queryCorrelationId"):
            out[k] = payload.get(k)
    out["rowsCapped"] = row_cap(payload, out["rows"])
    return out


# What one answer of timed_query is (outcome). Only ROWS, EMPTY and CUT ran.
ROWS = "rows"                  # every row the query gives
EMPTY = "no_rows"              # it ran and found nothing
CUT = "cut"                    # the server's default row limit cut it: `rows` are the first ones
DENIED = "denied"              # refused for access: this says nothing of the data or the query
REFUSED = "refused"            # the query does not compile, or is not one the server takes
NOT_FOUND = "not_found"        # the server has no such package, file or source
ERROR = "error"                # no usable answer: a timeout, no connection, a server or database fault
OTHER_SERVER = "other_server"  # it is not the model the caller asked about that answered (held_to)
# Those that are no evidence, for or against: ask again, or say it is not known.
UNKNOWN = (DENIED, ERROR, OTHER_SERVER)
HTTP_ERROR = re.compile(r"HTTP (\d{3})\b")
HTTP_OUTCOMES = {400: REFUSED, 422: REFUSED, 401: DENIED, 403: DENIED, 404: NOT_FOUND}


def outcome(got: dict[str, Any]) -> str:
    """Which of the outcomes above one answer of timed_query is. Any failure not known to be the query's own
    is ERROR, so a status this does not name is never read as evidence."""
    if got.get("otherServer"):
        return OTHER_SERVER
    if got.get("error"):
        m = HTTP_ERROR.match(str(got["error"]))
        return HTTP_OUTCOMES.get(got.get("httpStatus") or (int(m.group(1)) if m else 0), ERROR)
    if got.get("rows") is None:
        return ERROR
    return CUT if got.get("rowsCapped") else ROWS if got["rows"] else EMPTY


def held_to(got: dict[str, Any], asked: str, serves: str | None) -> dict[str, Any]:
    """`got`, or an OTHER_SERVER answer with no rows when the server no longer serves the model the caller
    asked about: another server took its port, or the model was loaded again from other files. `asked` and
    `serves` are the package's `sourceContentSha` before and after the query (package_identity)."""
    if asked == serves:
        return got
    now = f"serves model version {serves[:12]}" if serves else "does not say what it serves"
    return {**got, "rows": [], "path": None, "otherServer": True,
            "error": f"the server now {now}, and the query was for {asked[:12]}, so its answer was not read"}


def rows_or_error(base: str, environment: str, package: str, model: str, malloy: str, timeout: int = 120,
                  givens: dict[str, Any] | None = None,
                  version: str | None = None) -> tuple[list[dict[str, Any]], str | None]:
    """try_query for a reader that takes "no rows" as evidence: an answer it cannot read is an error too."""
    got = timed_query(base, environment, package, model, malloy, timeout=timeout, givens=givens, version=version)
    if outcome(got) == CUT:
        return [], capped_said(got["rowsCapped"])
    return got["rows"], got["error"]


def compiled_sql(base: str, environment: str, package: str, model: str, malloy: str, timeout: int = 60,
                 givens: dict[str, Any] | None = None, version: str | None = None) -> tuple[str | None, str | None]:
    """The SQL Publisher compiles a query to, and None or why not. Never raises.

    The query route returns no SQL, so this asks the compile route
    (`POST …/models/{model}/compile`, scope `append`, `includeSql`) with the
    same text, givens and `versionId`. That route compiles with the package's
    connections and its fresh build manifest, the persist routing execution
    uses (compile_source.ts), so a query answered live compiles to the SQL
    it ran. Returns (sql, None), or (None, the reason): an HTTP error, no
    `sql` in the answer (the text holds no runnable query, or an older
    server), or a compile error."""
    url = _query_url(base, environment, package, model).removesuffix("/query") + "/compile" + (
        f"?versionId={urllib.parse.quote(version)}" if version else "")
    body: dict[str, Any] = {"source": malloy, "scope": "append", "includeSql": True}
    if givens:
        body["givens"] = givens
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", **auth_headers(url)})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            payload = json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        return None, f"HTTP {exc.code}: {exc.read().decode(errors='replace')[:200]}"
    except Exception as exc:                        # noqa: BLE001
        return None, f"{exc}"[:200] or exc.__class__.__name__
    sql = payload.get("sql") if isinstance(payload, dict) else None
    if isinstance(sql, str) and sql:
        return sql, None
    errors = [p.get("message") for p in (payload.get("problems") or []) if isinstance(p, dict)
              and p.get("severity") == "error"] if isinstance(payload, dict) else []
    return None, ("compile error: " + "; ".join(map(str, errors))[:200] if errors
                  else "the compile route returned no sql")


def server_version(base: str) -> str | None:
    """The Publisher release answering at `base`, from `GET /api/v0/status`.
    None when the server does not say or cannot be reached. Never raises.
    Kept beside a replay so a byte count the server left null can be traced
    to a server too old to report it."""
    try:
        v = get_json(base, "api/v0/status").get("version")
    except Exception:                                   # noqa: BLE001
        return None
    return v if isinstance(v, str) else None


def materialization_state(base: str, environment: str, package: str,
                          version: str | None = None) -> dict[str, Any]:
    """What the package persists and whether its tables are bound. Never raises.

    Read from `GET …/build-plan` (the persist sources a build makes, and the
    ones it refuses), `GET …/status` (`manifestBindingStatus`,
    `manifestEntryCount`, `storageServeBindings`) and the newest
    `GET …/materializations` entry, whose manifest gives `builds`: what each
    built table cost (`build_costs`). A golden the server could not answer is absent.

    `persistSources` with `bound` false is the state to warn about: the model
    declares persisted tables, and queries still compute live, because no build
    ran since the last load or reload. `extractSources` are the extracts among
    them: an extract is never live, so before its build its readers fail
    (`EXTRACT_AWAITING_BUILD`).
    """
    pkg_path = (f"api/v0/environments/{urllib.parse.quote(environment)}"
                f"/packages/{urllib.parse.quote(package)}")
    q = f"?versionId={urllib.parse.quote(version)}" if version else ""
    out: dict[str, Any] = {}
    try:
        plan = get_json(base, f"{pkg_path}/build-plan{q}")
        if isinstance(plan, dict):
            out["persistSources"] = sorted(str(k).split("@")[0]
                                           for k in (plan.get("sources") or {}))
            out["refusedSources"] = sorted(str(k).split("@")[0]
                                           for k in (plan.get("refusedSources") or {}))
            # The plan's extracts, among persistSources: an extract is never
            # live, so before its build its readers fail, not compute live.
            out["extractSources"] = sorted(str(k).split("@")[0]
                                           for k, s in (plan.get("sources") or {}).items()
                                           if isinstance(s, dict) and s.get("extract"))
    except Exception:                                   # noqa: BLE001
        pass
    try:
        st = get_json(base, f"{pkg_path}/status{q}")
        if isinstance(st, dict):
            for k in ("manifestBindingStatus", "manifestEntryCount"):
                if k in st:
                    out[k] = st[k]
            ssb = st.get("storageServeBindings")
            if isinstance(ssb, list):
                out["storageServeBindings"] = len(ssb)
            if st.get("boundManifestDigest"):
                out["boundManifestDigest"] = st["boundManifestDigest"]
            bound = [i for i in (st.get("materializationSummary") or {}).get("items") or [] if i.get("state") == "bound"]
            if bound:
                # Each bound table with when it was built, so a table built again in place is told from the one before.
                out["boundTables"] = {str(i.get("sourceID") or i.get("name")): [
                    next((f.get("value") for f in i.get("facts") or [] if f.get("fact") == k), None)
                    for k in ("table", "builtAt")] for i in bound}
            digest = st.get("materializationDigest")
            if isinstance(digest, dict) and digest.get("mode"):
                # `simulated` on a server simulating materialization.
                out["mode"] = digest["mode"]
            verdicts = serve_verdicts(st.get("serveVerdicts"))
            if verdicts:
                out["serveVerdicts"] = verdicts
                out["notServing"] = sorted(v["source"] for v in verdicts
                                           if v["verdict"] != "serves")
    except Exception:                                   # noqa: BLE001
        pass
    try:
        runs = get_json(base, f"{pkg_path}/materializations?limit=1"
                        + (f"&versionId={urllib.parse.quote(version)}" if version else ""))
        if isinstance(runs, list) and runs and isinstance(runs[0], dict):
            m = runs[0]
            out["latestMaterialization"] = {k: m.get(k) for k in
                                            ("id", "status", "completedAt")}
            if not isinstance(m.get("manifest"), dict) and m.get("id"):
                # A listing may leave the manifest out; the record itself has it.
                full = get_json(base, f"{pkg_path}/materializations/"
                                      f"{urllib.parse.quote(str(m['id']))}{q}")
                m = full if isinstance(full, dict) else m
            builds = build_costs(m.get("manifest"))
            if "persistSources" in out:
                # The newest run may predate the model now served: a replay of
                # the model before a candidate, after the candidate's build,
                # would otherwise report the candidate's tables as its own.
                planned = {*out["persistSources"], *out.get("refusedSources", [])}
                builds = [b for b in builds if b.get("source") in planned]
            for b in builds:
                if b.get("error") or not b.get("table") or not b.get("connection"):
                    continue
                if b.get("rows") is None or b.get("storedBytes") is None:
                    size = table_size(base, environment, package, b["connection"], b["table"], version)
                    if b.get("rows") is None and size.get("rows") is not None:
                        b["rows"] = size["rows"]
                    b["storedBytes"] = size.get("bytes")
            if builds:
                out["builds"] = builds
    except Exception:                                   # noqa: BLE001
        pass
    if out.get("extractSources"):
        # Each extract's own state is on the server's /status, never on the
        # package's binding fields, which stay `unbound` on a standalone
        # server after an extract binds.
        ext = extract_states(base, environment, package)
        if ext is not None:
            out["extracts"] = ext
    if "serveVerdicts" in out:
        # Per table, and it covers v2 tables, which the package-wide binding
        # status does not.
        out["bound"] = not out["notServing"]
    elif out.get("extractSources") and set(out["persistSources"]) <= set(out["extractSources"]) \
            and "extracts" in out:
        out["bound"] = bool(out["extracts"]) and all(x.get("state") == "bound" for x in out["extracts"])
    elif "persistSources" in out:
        out["bound"] = (out.get("manifestBindingStatus") == "bound"
                        or bool(out.get("storageServeBindings")))
    return out


def table_size(base: str, environment: str, package: str, connection: str, table: str,
               version: str | None = None) -> dict[str, Any]:
    """A built table's `rows` and `bytes`, from the package's table stats
    route (`GET …/packages/{pkg}/connections/{conn}/schemas/{schema}/tables/
    {table}/stats`). One metadata read: on DuckDB it counts the table, on a
    warehouse it reads the catalog. A row count the route gives only as an
    estimate (`rowCountBand`) is left out: a stored row count is exact or
    absent. `{}` when the route cannot say, the table is gone, or the server
    is older than the route. Never raises. A table named `schema.table` is
    read in that schema; a bare name in `main`."""
    schema, _, name = str(table).rpartition(".")
    path = (f"api/v0/environments/{urllib.parse.quote(environment)}/packages/{urllib.parse.quote(package)}"
            f"/connections/{urllib.parse.quote(connection)}/schemas/{urllib.parse.quote(schema or 'main')}"
            f"/tables/{urllib.parse.quote(name)}/stats{version_query(version)}")
    try:
        st = get_json(base, path)
    except Exception:                                   # noqa: BLE001
        return {}
    if not isinstance(st, dict) or st.get("status") != "answered":
        return {}
    rows = st.get("rowCount") if not st.get("rowCountBand") else None
    return {k: v for k, v in (("rows", rows), ("bytes", st.get("bytes")))
            if isinstance(v, int) and not isinstance(v, bool)}


def extract_states(base: str, environment: str, package: str) -> list[dict[str, Any]] | None:
    """Each extract of the package as the server reports it (`GET
    /api/v0/status`, the package's `extracts`): `source`, `state` (`bound`,
    `awaiting_build`, `refused`, `expired`), and while bound its
    `generation` and `dataAsOf`. None when the server could not say."""
    try:
        st = get_json(base, "api/v0/status")
    except Exception:                                   # noqa: BLE001
        return None
    entries = [pkg for env in ((st or {}).get("environments") or [] if isinstance(st, dict) else [])
               if isinstance(env, dict) and env.get("name") == environment
               for pkg in env.get("packages") or [] if isinstance(pkg, dict) and pkg.get("name") == package]
    if not entries:
        return None
    # One entry per loaded version: the latest one's is what a query reads.
    pkg = next((e for e in entries if e.get("versionId") and e.get("versionId") == e.get("latestVersion")),
               entries[0])
    return [{"source": x.get("sourceName") or x.get("queryName") or x.get("target"),
             **{k: x.get(k) for k in ("state", "generation", "dataAsOf", "problem") if x.get(k) is not None},
             **({"finding": (x.get("finding") or {}).get("code")} if x.get("finding") else {})}
            for x in pkg.get("extracts") or [] if isinstance(x, dict)]


def serve_verdicts(raw: Any) -> list[dict[str, Any]]:
    """Whether each table the package declares serves queries, from `…/status`
    (or a dry-run publish): one row per table with `source`, `origin`
    (`persist`, `materialize`, `rollup`, `view`, `query`), `tier`, `verdict`
    (`serves`, `awaiting_build`, `live`), `reason` when it is live, and the
    server's `message`. A `serves` table can still be passed over for one
    query; only the path report says which table answered a query."""
    out = []
    for v in raw if isinstance(raw, list) else []:
        if not isinstance(v, dict):
            continue
        row = {"source": v.get("sourceName"), "origin": v.get("origin"),
               "tier": v.get("tier"), "verdict": v.get("verdict"),
               "message": v.get("message")}
        for k in ("reason", "notServedIn", "fixes"):
            if v.get(k):
                row[k] = v[k]
        out.append(row)
    return sorted(out, key=lambda r: str(r["source"]))


def build_costs(manifest: Any) -> list[dict[str, Any]]:
    """What each built table cost, from a materialization's manifest.

    One row per source the build made a table for: `rows`, `buildMs` (wall
    clock for that one table) and `scannedBytes` (warehouse bytes the build
    read, which is the recurring cost of keeping the source materialized).
    Each is null when the server did not report it: a reused table was not
    built again, and DuckDB reports no bytes. Null is not zero. The server
    reports no size on disk in the manifest: `materialization_state` reads
    each built table's rows and bytes from the table stats route when the
    manifest left them out (`table_size`). Each row names its table
    (`table`, the physicalTableName, and `tableId`) and its `connection`:
    two tables of one source are two rows.
    """
    entries = (manifest or {}).get("entries") if isinstance(manifest, dict) else None
    out = []
    for e in (entries or {}).values() if isinstance(entries, dict) else []:
        if not isinstance(e, dict):
            continue
        if e.get("error"):
            # A table that failed to build costs a build and serves nothing:
            # kept, so a failed candidate is never read as free.
            out.append({"source": e.get("sourceName"), "origin": e.get("origin") or "persist",
                        "table": e.get("physicalTableName"), "tableId": e.get("materializedTableId"),
                        "error": str(e.get("error"))[:300]})
            continue
        ex = e.get("extract") if isinstance(e.get("extract"), dict) else None
        out.append({"source": e.get("sourceName"),
                    # An extract's entry says `origin: persist`; its `extract`
                    # block is what makes it one (docs/extracts.md, "Manifest
                    # entries"), and it names its destination `destination`.
                    "origin": "extract" if ex else e.get("origin") or "persist",
                    "table": e.get("physicalTableName"),
                    "tableId": e.get("materializedTableId"),
                    "storage": e.get("storageDestinationName") or e.get("destination"),
                    "connection": e.get("connectionName"),
                    **({"generation": ex.get("generation"), "target": ex.get("target")} if ex else {}),
                    "rows": e.get("rowCount"),
                    "buildMs": e.get("buildDurationMs"),
                    "scannedBytes": e.get("queryCostBytes"),
                    "dataAsOf": e.get("dataAsOf"),
                    "builtAt": e.get("builtAt"),
                    "mode": e.get("mode")})
    return sorted(out, key=lambda b: (str(b["source"]), str(b.get("table"))))


def get_json(base: str, path: str, timeout: int = 30) -> Any:
    with urllib.request.urlopen(urllib.request.Request(
            f"{base.rstrip('/')}/{path.lstrip('/')}", headers=auth_headers(base)),
                                timeout=timeout) as resp:
        return json.loads(resp.read())


def package_names(base: str, environment: str) -> list[str]:
    """Every package a Publisher serves in an environment."""
    root = f"api/v0/environments/{urllib.parse.quote(environment)}/packages"
    return [p["name"] for p in get_json(base, root) or [] if isinstance(p, dict) and p.get("name")]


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


def report_paths(base: str, environment: str, package: str, version: str | None = None) -> list[str] | None:
    """The path of every report a Publisher serves for a package. A report with layout="linear" answers queries
    at its own path, and model_paths leaves it out. None on a server without the route (HTTP 404, 405
    or 501). Any other failure raises: it says nothing about which reports there are."""
    try:
        got = get_json(base, f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
                             f"{urllib.parse.quote(package)}/reports{version_query(version)}")
    except urllib.error.HTTPError as e:
        if e.code in (404, 405, 501):
            return None
        raise
    return [r["path"] for r in got or [] if isinstance(r, dict) and r.get("path")]


def notebook_text(base: str, environment: str, package: str, path: str) -> str:
    """What a served `.malloynb` holds, each cell by its type and text: no model route answers for one, and its report
    does. "" when the server does not give it."""
    try:
        got = get_json(base, f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
                             f"{urllib.parse.quote(package)}/reports/{urllib.parse.quote(path, safe='')}")
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            raise
        return ""
    book = got.get("notebook") if isinstance(got, dict) else None
    return "\n".join(f">>>{c.get('type')}\n{c.get('text')}" for c in (book or {}).get("notebookCells") or [])


def skill_sets(base: str, environment: str, package: str) -> dict[str, str] | None:
    """Each skill set a Publisher serves of a package, with the hash of its files. None when it does not say."""
    try:
        return {x["name"]: str(x.get("digest")) for x in get_json(
            base, f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
                  f"{urllib.parse.quote(package)}/skill-sets") or []}
    except (OSError, ValueError, KeyError, TypeError):
        return None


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


def shown_models(base: str, environment: str, package: str) -> tuple[dict[str, str], bool]:
    """(package_models, whether the hidden files are among them): a server refuses to show those (400), or shows
    them only to someone who may edit the package (403)."""
    try:
        return package_models(base, environment, package, hidden=True), True
    except urllib.error.HTTPError as exc:
        if exc.code not in (400, 403):
            raise
        return package_models(base, environment, package), False


GIVEN_READ = re.compile(r"\$([A-Za-z_]\w*)")
DENIED_SOURCE = re.compile(r'Access denied for source \\?"([^"\\]+)')


def model_doc(base: str, environment: str, package: str, model: str, version: str | None = None) -> dict[str, Any]:
    """One model file as the server describes it (its `givens`, and each source's gates)."""
    return get_json(base, f"api/v0/environments/{urllib.parse.quote(environment)}/packages/"
                          f"{urllib.parse.quote(package)}/models/{urllib.parse.quote(model, safe='')}"
                          f"{version_query(version)}") or {}


def as_givens(raw: Any) -> dict[str, Any] | None:
    """`givens` as a non-empty dict, else None. A client may send the object as a JSON string; anything that
    does not parse to an object is dropped rather than recorded as one."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return None
    return raw if isinstance(raw, dict) and raw else None


def givens_taken(base: str, environment: str, package: str, model: str, givens: dict[str, Any] | None,
                 version: str | None = None) -> dict[str, Any] | None:
    """The question's givens this model declares. A server answers 400 to one it does not know, and a truth
    package of raw tables declares none: its query writes the filter itself. A model that cannot be read is
    sent them all, so the server says what is wrong."""
    if not givens:
        return None
    try:
        known = {g.get("name") for g in model_doc(base, environment, package, model, version).get("givens") or []}
    except (OSError, ValueError):
        return givens
    return {k: v for k, v in givens.items() if k in known} or None


def access_refusal(error: str | None, givens: dict[str, Any] | None, base: str, environment: str, package: str,
                   model: str, version: str | None = None) -> str | None:
    """Why the server refused a question's query for access, naming the givens the source's gates read; None
    when the error is no access refusal. The server's own answer names the source and no given."""
    if not (error or "").startswith("HTTP 403") or "ACCESS_DENIED" not in (error or ""):
        return None
    m = DENIED_SOURCE.search(error or "")
    source = m.group(1) if m else ""
    try:
        src = next((x for x in model_doc(base, environment, package, model, version).get("sources") or []
                    if x.get("name") == source), {})
    except (OSError, ValueError):
        src = {}
    reads = list(dict.fromkeys(GIVEN_READ.findall(" ".join(
        str(x) for k in ("authorize", "accessFilter") for x in src.get(k) or []))))
    missing = [g for g in reads if g not in (givens or {})]
    what = f"access to the source {source or 'it reads'} was refused, so this says nothing of the value: "
    if missing:
        return (f"{what}the question sends no value for the given {', '.join(missing)}. Fix: put it in the "
                f"case's `givens`, {{\"{missing[0]}\": <a value a real caller has>}}")
    if givens:
        return (f"{what}its gate does not let in the value the question sends for {', '.join(reads or givens)}. "
                f"Fix: give the case's `givens` a value a real caller has")
    return f"{what}the question sends no givens. Fix: put the ones the source's gate reads in the case's `givens`"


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


def package_skill_names(base: str, environment: str, package: str) -> list[str]:
    """Skills the server says this package ships, or [] if it ships none.

    Read from the server rather than from the working tree, because those are
    two different questions: a host serves a COPY of the package. What the
    answerer can actually reach is what this returns.

    An unreachable or older server returns [] rather than raising: the caller
    decides whether "the server serves none" contradicts what it asked for.
    """
    try:
        rows = get_json(
            base,
            f"api/v0/environments/{urllib.parse.quote(environment)}"
            f"/packages/{urllib.parse.quote(package)}/skills")
    except (OSError, ValueError):                       # unreachable or non-JSON
        return []
    return sorted(r["name"] for r in rows
                  if isinstance(r, dict) and r.get("origin") == "package"
                  and isinstance(r.get("name"), str))


def hidden_model(base: str, environment: str, package: str, model_path: str) -> tuple[str, str]:
    """(the text of a file the server answered 404 for, "") when the server shows the files a package's
    `index.malloy` hides, or ("", why it cannot be read): hidden, or not there at all."""
    try:
        text = package_models(base, environment, package, [model_path], hidden=True)[model_path]
        if text:
            return text, ""
    except (OSError, ValueError):       # not a file of the package, or a server that does not show hidden ones
        pass
    try:
        listed = model_paths(base, environment, package)
    except (OSError, ValueError):
        listed = []
    if "index.malloy" not in listed:
        return "", "the server has no such model file in the package (HTTP 404)"
    return "", ("the package does not publish the file: its index.malloy hides it, or it is not there (HTTP 404). "
                "Fix: name the file agents query, \"targetModelPath\": \"index.malloy\" in the set's set.json, or "
                "start the server with PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true")


def served_model(base: str, environment: str, package: str,
                 model_path: str) -> tuple[bytes | None, str]:
    """(the model file the running Publisher answers from, "") or (None, why
    it is unknown).

    Asked of the server, never read from the working tree: a judge shown the
    working tree may be reading a model the run never used. When the server
    gives no text, only a published version's own folder is read, because a
    version never changes. No other folder is: a watched package is mounted
    from one no route names, and what sits under the server's root in its
    name may be a copy an earlier start left.
    """
    try:
        text = package_models(base, environment, package, [model_path])[model_path]
        if text:
            return text.encode(), ""
        why = "the server withholds the file's text"
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            text, why = hidden_model(base, environment, package, model_path)
            if text:
                return text.encode(), ""
        else:
            why = f"the server refused the file (HTTP {exc.code})"
    except (OSError, ValueError) as exc:
        cause = getattr(exc, "reason", None) or exc
        why = ("the server did not answer in time" if isinstance(cause, TimeoutError) else
               "the server's reply is not JSON" if isinstance(exc, ValueError) else
               f"the server could not be reached ({cause})")
    try:
        if package_version(base, environment, package).get("id"):
            root = served_package_dir(base, environment, package)
            if root:
                return (root / model_path).read_bytes(), ""
    except Exception:            # noqa: BLE001 - absence is reported, not fatal
        pass
    return None, why


def served_model_bytes(base: str, environment: str, package: str,
                       model_path: str) -> bytes | None:
    """served_model's file, or None with a line that says why it is unknown."""
    got, why = served_model(base, environment, package, model_path)
    if got is None:
        print(f"  ! served model unknown: {model_path} of {package}: {why}", file=sys.stderr)
    return got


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


def package_versions(base: str, environment: str, package: str) -> list[dict[str, Any]]:
    """Every version the package holds, highest first, archived ones included
    (`GET …/packages/{pkg}/versions`). [] when unversioned or unreachable."""
    try:
        rows = get_json(base, f"api/v0/environments/{urllib.parse.quote(environment)}"
                              f"/packages/{urllib.parse.quote(package)}/versions")
    except Exception:                                   # noqa: BLE001
        return []
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


def package_loading(base: str, environment: str, package: str) -> bool:
    """Whether the server says it is loading the package again now, which a watching one does a moment after a
    save. False as well when it does not say (an older server)."""
    try:
        d = get_json(base, f"api/v0/environments/{urllib.parse.quote(environment)}"
                           f"/packages/{urllib.parse.quote(package)}/status")
        return bool((d.get("status") or {}).get("loading"))
    except Exception:                                   # noqa: BLE001
        return False


def package_identity(base: str, environment: str, package: str) -> dict[str, str]:
    """What the server says it is serving: `sourceContentSha`, `servedRevision`,
    read from the package's serving state (`GET …/packages/{pkg}/status`).

    Take these rather than computing your own. `sourceContentSha` is a content
    hash over EVERY model path in the package, so it moves when an imported file
    moves -- which a sha of the one `--model-path` does not. `servedRevision`
    also moves with the schemas, the bound tables and an upgrade that compiles
    again, so it is a poor pin on its own. Before 0.31.0 every load had a new
    one, also of identical bytes: only compare it for equality.

    Measured on a live server: bumping `version` in publisher.json does not move
    `sourceContentSha`, and neither does adding a non-model file to the package
    directory. On an unversioned package `publisher.json`'s version pins
    nothing; on a published one, `package_version` reads the version and its
    `contentHash`, which covers every file.
    """
    keys = ("sourceContentSha", "servedRevision")
    pkg_path = (f"api/v0/environments/{urllib.parse.quote(environment)}"
                f"/packages/{urllib.parse.quote(package)}")
    # The package's serving state; for a versioned package, its `latest`'s.
    try:
        d = get_json(base, f"{pkg_path}/status")
        if any(isinstance(d.get(k), str) for k in keys):
            return {k: d[k] for k in keys if isinstance(d.get(k), str)}
    except Exception:                                   # noqa: BLE001
        pass
    # A server from before that route: the package's `/status` entry carries
    # them, one entry per version held, and the one serving `latest` answers.
    try:
        status = get_json(base, "api/v0/status")
        for env in status.get("environments") or []:
            if env.get("name") != environment:
                continue
            entries = [p for p in env.get("packages") or []
                       if p.get("name") == package]
            entry = next((p for p in entries
                          if p.get("versionId") in (None, p.get("latestVersion"))),
                         entries[0] if entries else None)
            if entry and any(isinstance(entry.get(k), str) for k in keys):
                return {k: entry[k] for k in keys if isinstance(entry.get(k), str)}
    except Exception:                                   # noqa: BLE001
        pass
    # Older still: on the package resource.
    try:
        d = get_json(base, pkg_path)
    except Exception:                                   # noqa: BLE001
        return {}
    return {k: d[k] for k in keys if isinstance(d.get(k), str)}


# A Publisher with the logs store writes each query, tool call and table
# build it handles to publisher_data/logs/logs.duckdb and serves them as the
# `logs` package in the `logs` environment. These read it through the
# ordinary query route. Every row carries the store's own `event_id` and
# `recorded_at`, so a reader keys its rows on `event_id`, and pulling the
# same window twice adds nothing twice.
LOGS_ENVIRONMENT = "logs"
LOGS_PACKAGE = "logs"
LOGS_MODEL = "logs.malloy"
LOGS_PAGE = 1000


class LogsStoreMissing(RuntimeError):
    """The server answered 404 for the logs environment or package."""


def logs_missing_said(base: str, fallback: str) -> str:
    """The one-line fix for a server with no logs package to read."""
    return (f"{base} has no logs package to read (404 for environment `{LOGS_ENVIRONMENT}`, "
            f"package `{LOGS_PACKAGE}`): the logs store is off there (PUBLISHER_LOGS_ENABLED or "
            f"PUBLISHER_LOGS_PACKAGE_ENABLED is false; serve.py turns the store off on the "
            f"servers it starts), or the release is older than the store. Fix: read its log "
            f"instead, with {fallback}")


def malloy_literal(text: str) -> str:
    """A Malloy string literal, quotes included.

    Single quotes and backslashes are escaped rather than stripped: an id is an
    opaque token from a host, and silently rewriting one produces a query for a
    DIFFERENT row that returns data and looks like a success.
    """
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def logs_page_query(source: str, fields: list[str], where: str | None,
                    after: str | None, page: int) -> str:
    """One page of a logs `source`: rows after `after` in `event_id` order."""
    conds = ([f"({where})"] if where else []) + (
        [f"event_id > {malloy_literal(after)}"] if after is not None else [])
    return ("run: " + source + " -> {\n"
            + (f"  where: {' and '.join(conds)}\n" if conds else "")
            + f"  select: {', '.join(fields)}\n"
            + "  order_by: event_id\n"
            + f"  limit: {page}\n}}")


def logs_rows(base: str, source: str, fields: list[str], where: str | None = None,
              fallback: str = "--log", page: int | None = None) -> list[dict[str, Any]]:
    """Every row of `source` in the server's logs package, in `event_id` order.

    Pages on `event_id` with an explicit `limit:` a page, so a long history is
    never cut at the server's default row limit. `fields` must include
    `event_id`. Raises LogsStoreMissing, whose message is the fix and names
    `fallback`, when the server answers 404."""
    if "event_id" not in fields:
        raise ValueError("fields must include event_id: the pages are keyed on it")
    page = page or LOGS_PAGE
    out: list[dict[str, Any]] = []
    after = None
    while True:
        try:
            batch = query(base, LOGS_ENVIRONMENT, LOGS_PACKAGE, LOGS_MODEL,
                          logs_page_query(source, fields, where, after, page))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise LogsStoreMissing(logs_missing_said(base, fallback)) from None
            raise
        out.extend(batch)
        if len(batch) < page:
            return out
        after = batch[-1]["event_id"]
