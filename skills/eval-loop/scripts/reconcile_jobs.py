#!/usr/bin/env python3
"""Compare the bytes a run's timed queries reported with what BigQuery's own
job log says they scanned and billed. Read-only and optional. Stdlib only.

  python3 reconcile_jobs.py --loop DIR --run ID [--region us] [--project P]

DIR is the folder that holds loop.toml. The loop keeps each timed call of a
run about speed there, in `calls-<run>.jsonl`; "replay" below means those calls.
`--project` names the project to read the log from. It is needed when the
package reaches BigQuery through a proxy: `bq` then asks that project directly.

It reads `region-<region>.INFORMATION_SCHEMA.JOBS` and ties each job to the
replayed call that ran it, in one of two ways. Each match says which
(`matched_by`):

1. `query_id`. Publisher labels each BigQuery job it runs with `query_id`,
   the `queryCorrelationId` the query's answer carries, and a replay keeps
   one id per timed call (`correlation_ids`).
2. `tables_and_time`, for a query none of whose calls matched by label.
   Through a proxy the host labels each job itself, with its own query_id,
   and drops ours. Then a job is tied by what it read and when: the tables
   in the query's compiled SQL must be exactly the job's
   `referenced_tables`, and the job must start inside the call's time.
   A replay that kept a `call_log` gives each call's start and end. An
   older one gives only the run's window: then a query's jobs must be
   exactly one per call it made, and they are taken in order (the warm-up
   first). A job two replayed queries could have run is left unmatched,
   with the reason. So is every job that matched nothing.

Each query's matched jobs are added up and set beside the bytes the calls
reported (`cost_bytes_calls`). A call no job matched is counted, never read
as 0 bytes.

It needs direct BigQuery access (bigquery_access). Without it, it skips and
says why.
Reading the job log is a real query: BigQuery bills it at its minimum.
"""
from __future__ import annotations

import argparse
import datetime
import fnmatch
import json
import pathlib
import re
import shutil
import subprocess
import sys
import urllib.parse
from typing import Any, Callable

import publisher_client

# An id is written into the SQL as a string, so only these characters pass.
SAFE_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
SAFE_REGION = re.compile(r"^[a-z0-9-]{2,40}$")
SAFE_PROJECT = re.compile(r"^[a-z0-9.:-]{4,64}$")
SAFE_DATASET = re.compile(r"^[A-Za-z0-9_]{1,1024}$")

QUERY_ID = "query_id"
TABLES_AND_TIME = "tables_and_time"
# How far a job's start may sit outside its call's window and still be
# tied to it, for the clock difference between this machine and BigQuery.
# A job inside exactly one call's own window is tied without it.
SLACK_S = 1.0
# The read of the job log reaches this far either side of the replay.
FETCH_MARGIN = datetime.timedelta(minutes=10)


def bigquery_access(base: str, environment: str, package: str,
                    project: str | None = None) -> tuple[str | None, str | None]:
    """(the project whose job log to read, None) when this machine can reach
    the package's BigQuery, else (None, why not). Read from the
    connections the server lists for the environment, then the package.
    Through a proxy, `project` (--project) says this machine can reach
    BigQuery itself, so the log is asked for directly with `bq`."""
    if not shutil.which("bq"):
        return None, "the bq command is not installed, so BigQuery cannot be asked"
    conns: list[dict[str, Any]] = []
    env = f"api/v0/environments/{urllib.parse.quote(environment)}"
    for path in (f"{env}/connections", f"{env}/packages/{urllib.parse.quote(package)}/connections"):
        try:
            url = f"{base.rstrip('/')}/{path}"
            got = json.loads(publisher_client.send(url, timeout=30, headers=publisher_client.token_headers(url)))
        except Exception:                                   # noqa: BLE001 - a route a server lacks
            continue
        conns += [c for c in (got if isinstance(got, list) else []) if isinstance(c, dict)]
    types = sorted({str(c.get("type")) for c in conns})
    bq = [c for c in conns if c.get("type") == "bigquery"]
    if not bq:
        if "publisher" in types:
            if project:
                return project, None
            return None, ("the package reaches its warehouse through a proxy (a publisher connection), "
                          "so this machine does not know its project. "
                          "Fix: pass --project <project> to ask BigQuery directly with bq")
        return None, (f"no BigQuery connection (the server lists {', '.join(types) or 'none'}), "
                      "so there is no job log")
    if project:
        return project, None
    for c in bq:
        cfg = c.get("bigqueryConnection") or {}
        p = cfg.get("billingProjectId") or cfg.get("defaultProjectId")
        if p:
            return p, None
    return None, ("the BigQuery connection names no project. "
                  "Fix: pass --project <project>")


def compile_sql(base: str, environment: str, package: str, model: str, malloy: str,
                givens: dict[str, Any] | None = None) -> tuple[str | None, str | None]:
    """(the SQL Publisher would run for `malloy`, None), or (None, why not).
    Compiles only; nothing runs."""
    url = (f"{base.rstrip('/')}/api/v0/environments/{urllib.parse.quote(environment)}"
           f"/packages/{urllib.parse.quote(package)}/models/{urllib.parse.quote(model, safe='')}/compile")
    body: dict[str, Any] = {"source": malloy, "includeSql": True}
    if givens:
        body["givens"] = givens
    try:
        d = json.loads(publisher_client.send(url, body, 120, publisher_client.token_headers(url)))
    except publisher_client.CannotAsk as e:
        return None, f"compile failed: {str(e)[:300]}"
    if d.get("sql"):
        return d["sql"], None
    probs = "; ".join(p.get("message", "") for p in d.get("problems") or [] if p.get("severity") == "error")
    return None, f"compile returned no SQL{': ' + probs[:200] if probs else ''}"


def correlation_ids(rows: list[dict[str, Any]]) -> dict[str, str]:
    """Each timed call's correlation id, to the query it belongs to. The
    warm-up call is left out: the replay does not count its bytes."""
    out: dict[str, str] = {}
    for r in rows:
        for cid in r.get("correlation_ids") or []:
            if isinstance(cid, str) and SAFE_ID.match(cid):
                out[cid] = r["qid"]
    return out


def warmup_ids(rows: list[dict[str, Any]]) -> dict[str, str]:
    """Each warm-up call's correlation id, to its query: two for a row that ran a second query (`when_empty`)."""
    return {cid: r["qid"] for r in rows for cid in [r.get("warmup_correlation_id"), *(
        c.get("correlation_id") for c in r.get("call_log") or [] if c.get("role") == "warmup")]
            if isinstance(cid, str) and SAFE_ID.match(cid)}


# --------------------------------------------------------------------------- times and tables

def parse_time(v: Any) -> datetime.datetime | None:
    """A UTC time from an ISO string (`...Z`, `... UTC`, an offset) or epoch
    seconds. None when it is not one."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return datetime.datetime.fromtimestamp(float(v), datetime.timezone.utc)
    if not isinstance(v, str) or not v.strip():
        return None
    s = v.strip().replace(" UTC", "+00:00")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        t = datetime.datetime.fromisoformat(s)
    except ValueError:
        try:
            return datetime.datetime.fromtimestamp(float(s), datetime.timezone.utc)
        except ValueError:
            return None
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def iso(t: datetime.datetime | None) -> str | None:
    return t.astimezone(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z") \
        if t else None


# A table after FROM or JOIN: dotted segments, each bare or in backquotes.
TABLE_REF = re.compile(r"\b(?:FROM|JOIN)\s+((?:`[^`]+`|[A-Za-z_][\w-]*)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z_*][\w*-]*))*)",
                       re.I)
# FROM inside an expression, not before a table: EXTRACT(DAY FROM x), IS DISTINCT FROM x.
NOT_A_TABLE = re.compile(r"(?:EXTRACT\s*\(\s*\w+|DISTINCT)\s*$", re.I)


def sql_tables(sql: str) -> list[str]:
    """The tables a compiled BigQuery query reads, as written in it
    (`dataset.table` or `project.dataset.table`, `*` for a wildcard table).
    A name with one part is a CTE or an alias, not a table."""
    out = set()
    for m in TABLE_REF.finditer(sql):
        if NOT_A_TABLE.search(sql[max(0, m.start() - 40):m.start()]):
            continue
        # `p.ds.t`, `p`.`ds`.`t` and p.ds.`t` all name one table.
        parts = [p for quoted, bare in re.findall(r"`([^`]+)`|([^.`\s]+)", m.group(1))
                 for p in (quoted or bare).split(".")]
        if 2 <= len(parts) <= 3:
            out.add(".".join(parts))
    return sorted(out)


def table_matches(pattern: str, table: str) -> bool:
    """Whether a table named in SQL (`ds.t`, `p.ds.t`, `ds.events_*`) is the
    job's referenced table `p.ds.t`. A name without a project matches any."""
    want, got = pattern.split("."), table.split(".")
    return len(want) <= len(got) and all(fnmatch.fnmatchcase(g, w) for w, g in zip(want, got[-len(want):]))


def same_tables(patterns: list[str], tables: list[str]) -> bool:
    """Whether a job read exactly the tables a query names: each name is a
    table the job read, and each table the job read is one of the names."""
    return bool(patterns and tables) and \
        all(any(table_matches(p, t) for t in tables) for p in patterns) and \
        all(any(table_matches(p, t) for p in patterns) for t in tables)


def job_tables(j: dict[str, Any]) -> list[str]:
    """A job row's referenced tables, from a list or a comma-joined string."""
    v = j.get("referenced_tables")
    if isinstance(v, str):
        v = v.split(",")
    out = []
    for t in v or []:
        if isinstance(t, dict):
            t = ".".join(str(t.get(k) or "") for k in ("project_id", "dataset_id", "table_id"))
        if isinstance(t, str) and t.strip():
            out.append(t.strip())
    return sorted(out)


# --------------------------------------------------------------------------- the job log read

def jobs_sql(project: str, region: str, ids: list[str], since: str | None = None,
             window: tuple[datetime.datetime, datetime.datetime] | None = None,
             datasets: list[str] | None = None) -> str:
    """The read of the job log: one row per job labelled with one of `ids`,
    and, with a `window` and `datasets`, each query job in that window that
    read a table in one of those datasets."""
    if not SAFE_PROJECT.match(project) or not SAFE_REGION.match(region):
        raise ValueError(f"Invalid BigQuery project or region: {project!r}, {region!r}")
    quoted = ", ".join(f"'{i}'" for i in ids if SAFE_ID.match(i))
    ds = ", ".join(f"'{d}'" for d in sorted(set(datasets or [])) if SAFE_DATASET.match(d))
    when = ""
    if since and re.match(r"^\d{4}-\d{2}-\d{2}([T ][\d:.]+)?(Z|[+-]\d{2}:?\d{2})?$", since):
        # A job starts after the replay does; the day before allows for clocks.
        when = f"\n  AND creation_time >= TIMESTAMP_SUB(TIMESTAMP('{since}'), INTERVAL 1 DAY)"
    either = []
    if quoted:
        either.append(f"EXISTS (SELECT 1 FROM UNNEST(j.labels) AS l WHERE l.key = 'query_id' AND l.value IN ({quoted}))")
    if window and ds:
        lo, hi = (f"{t.astimezone(datetime.timezone.utc):%Y-%m-%d %H:%M:%S.%f}+00:00" for t in window)
        either.append(f"(creation_time BETWEEN TIMESTAMP('{lo}') AND TIMESTAMP('{hi}')\n"
                      f"       AND EXISTS (SELECT 1 FROM UNNEST(j.referenced_tables) AS t WHERE t.dataset_id IN ({ds})))")
        if not when:
            when = f"\n  AND creation_time >= TIMESTAMP('{lo}')"
    if not either:
        raise ValueError("nothing to read the job log for: no correlation id, and no tables and time window")
    return ("SELECT job_id, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', creation_time) AS creation_time,\n"
            "  user_email, total_bytes_processed, total_bytes_billed, cache_hit,\n"
            "  (SELECT l.value FROM UNNEST(j.labels) AS l WHERE l.key = 'query_id' LIMIT 1) AS query_id,\n"
            "  ARRAY_TO_STRING(ARRAY(SELECT CONCAT(t.project_id, '.', t.dataset_id, '.', t.table_id)\n"
            "    FROM UNNEST(j.referenced_tables) AS t ORDER BY 1), ',') AS referenced_tables\n"
            f"FROM `{project}`.`region-{region}`.INFORMATION_SCHEMA.JOBS AS j\n"
            f"WHERE j.job_type = 'QUERY'{when}\n  AND ({' OR '.join(either)})")


def fetch(sql: str, project: str, run: Callable[..., Any] = subprocess.run) -> tuple[list[dict[str, Any]] | None, str | None]:
    """(the job rows, None), or (None, why not)."""
    try:
        p = run(["bq", f"--project_id={project}", "--format=json", "query", "--use_legacy_sql=false",
                 "--max_rows=100000", sql], capture_output=True, text=True, timeout=300)
    except Exception as e:                                  # noqa: BLE001
        return None, f"bq did not run: {str(e)[:200]}"
    if p.returncode != 0:
        return None, f"the job log read failed: {(p.stderr or p.stdout or '').strip()[-300:]}"
    for line in reversed((p.stdout or "").splitlines()):
        try:
            got = json.loads(line)
        except ValueError:
            continue
        if isinstance(got, list):
            return got, None
    return [], None


def num(v: Any) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def pct_diff(reported: float | None, logged: float | None) -> float | None:
    """How far the reported bytes are from the job log's, as a percentage of
    the log's. None when either is unknown or the log says 0."""
    if reported is None or not logged:
        return None
    return round((reported - logged) / logged * 100, 2)


def calls_unreported(rows: list[dict[str, Any]]) -> int:
    """How many timed calls reported no bytes."""
    return sum(1 for r in rows for b in r.get("cost_bytes_calls") or []
               if not isinstance(b, (int, float)))


def job_total(found: list[dict[str, Any]], key: str) -> int | None:
    """The jobs' bytes added up. None when there are no jobs, or when a job
    gives no number for `key`: one unknown makes the sum unknown."""
    got = [num(j.get(key)) for j in found]
    if not got or any(n is None for n in got):
        return None
    return sum(got)  # type: ignore[arg-type]


def job_label(j: dict[str, Any], key: str) -> Any:
    """A job's label: the column the read selects it into, else from the
    job's raw `labels` (a list of {key, value})."""
    if key in j:
        return j[key]
    for lab in j.get("labels") or []:
        if isinstance(lab, dict) and lab.get("key") == key:
            return lab.get("value")
    return None


def job_brief(j: dict[str, Any], reason: str) -> dict[str, Any]:
    return {"job_id": j.get("job_id"), "creation_time": j.get("creation_time"),
            "user_email": j.get("user_email"), "referenced_tables": job_tables(j),
            "processed_bytes": num(j.get("total_bytes_processed")), "reason": reason}


# --------------------------------------------------------------------------- matching by tables and time

def job_time(j: dict[str, Any]) -> datetime.datetime:
    return parse_time(j.get("creation_time")) or datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)


def timed_count(r: dict[str, Any]) -> int:
    return len(r.get("cost_bytes_calls") or r.get("correlation_ids") or [])


def replayed(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The rows that ran: an errored row timed nothing."""
    return [r for r in rows if not r.get("error") and timed_count(r)]


def replay_window(rows: list[dict[str, Any]], counts: dict[str, Any] | None, started: Any,
                  ended: Any) -> tuple[datetime.datetime | None, datetime.datetime | None, str]:
    """When the replay ran: from its call times when it kept them, else
    from the run's start and end."""
    times = [parse_time(c.get(k)) for r in rows for c in r.get("call_log") or [] for k in ("start", "end")]
    times += [parse_time(c.get(k)) for c in (counts or {}).values() if isinstance(c, dict) for k in ("start", "end")]
    times = [t for t in times if t]
    if times:
        return min(times), max(times), "call_log"
    return parse_time(started), parse_time(ended), "run"


def by_tables(rows: list[dict[str, Any]], jobs: list[dict[str, Any]], tables: dict[str, Any],
              counts: dict[str, Any] | None, window: tuple[Any, Any, str],
              slack_s: float = SLACK_S) -> dict[str, Any]:
    """Tie `jobs` (none of them labelled with one of the replay's ids) to the
    calls of `rows` (none matched by label) and the replay's source counts,
    by the tables each read and when. Returns each query's timed jobs or why
    it has none, the count jobs, and every job left over, with why."""
    slack = datetime.timedelta(seconds=slack_s)
    lo, hi, _ = window
    units: dict[str, dict[str, Any]] = {}
    for r in rows:
        units[r["qid"]] = {"kind": "query", "row": r, "tables": tables.get(r["qid"])}
    for src, c in (counts or {}).items():
        if isinstance(c, dict):
            units[f"source_rows:{src}"] = {"kind": "count", "source": src, "tables": tables.get(f"source_rows:{src}"),
                                           "log": [{**c, "role": "count"}]}
    # A slot is what one job can belong to: one logged call, or, with no
    # call times, the whole query over the run's window.
    slots: list[dict[str, Any]] = []
    for key, u in units.items():
        log = u.get("log") or (u["row"].get("call_log") if u["kind"] == "query" else None)
        u["per_call"] = bool(log)
        if log:
            for i, c in enumerate(log):
                start, end = parse_time(c.get("start")), parse_time(c.get("end"))
                if start and end:
                    slots.append({"unit": key, "call": i, "role": c.get("role"), "lo": start, "hi": end, "jobs": []})
        else:
            slots.append({"unit": key, "call": None, "role": None, "lo": lo, "hi": hi, "jobs": []})
        u["reasons"] = []
    left: list[dict[str, Any]] = []

    def reads(s: dict[str, Any], read: list[str]) -> bool | None:
        got = (units[s["unit"]]["tables"] or {}).get("tables")
        return None if got is None else same_tables(got, read)

    def inside(s: dict[str, Any], t: datetime.datetime, pad: datetime.timedelta) -> bool:
        return (s["lo"] is None or t >= s["lo"] - pad) and (s["hi"] is None or t <= s["hi"] + pad)

    def place(j: dict[str, Any], read: list[str], hit: list[dict[str, Any]], none_why: str) -> None:
        if len(hit) == 1 and reads(hit[0], read):
            hit[0]["jobs"].append(j)
        elif len(hit) == 1:
            u = units[hit[0]["unit"]]
            left.append(job_brief(j, f"it ran during a call of {u['row']['qid'] if 'row' in u else hit[0]['unit']}, "
                                     "whose tables are unknown"))
        elif not hit:
            left.append(job_brief(j, none_why))
        else:
            names = sorted({s["unit"] for s in hit})
            why = (f"{len(hit)} replayed calls ({', '.join(names)}) read these tables in the same window, "
                   "so which ran it is not known")
            left.append(job_brief(j, why))
            for n in names:
                units[n]["reasons"].append(f"job {j.get('job_id')} could be its or another's: {why}")

    # First the jobs that started inside exactly one call's own window. A
    # logged call whose tables are unknown could have run any job in its
    # window, so it stays a candidate: a job is never handed to a neighbour
    # of a call that might have run it.
    later = []
    for j in sorted(jobs, key=job_time):
        t, read = parse_time(j.get("creation_time")), job_tables(j)
        if not t:
            left.append(job_brief(j, "it gives no creation_time"))
            continue
        if not read:
            left.append(job_brief(j, "it lists no referenced tables (BigQuery lists none for a cache hit)"))
            continue
        cand = [s for s in slots if reads(s, read) is not False and (s["call"] is not None or reads(s, read))]
        strict = [s for s in cand if inside(s, t, datetime.timedelta(0))]
        if strict:
            place(j, read, strict, "")
        else:
            later.append((j, t, read, cand))
    # Then a job just outside every call, from the clocks' difference: it
    # can be only a call within the slack that has no job yet, since one
    # call runs one job. Each is weighed against the first pass alone, so
    # the order they are taken in changes nothing; two landing on one call
    # are caught below.
    open_ = {id(s) for s in slots if s["call"] is None or not s["jobs"]}
    unknown = sorted(k for k, u in units.items() if not u["per_call"] and (u["tables"] or {}).get("tables") is None)
    none_why = ("no replayed query or count read exactly these tables at this time"
                + (f" (the tables of {', '.join(unknown)} are unknown, so it may be theirs)" if unknown else ""))
    for j, t, read, cand in later:
        place(j, read, [s for s in cand if id(s) in open_ and inside(s, t, slack)], none_why)
    out: dict[str, Any] = {"queries": {}, "count_jobs": [], "left": left}
    for key, u in units.items():
        mine = [s for s in slots if s["unit"] == key]
        if u["tables"] is None or u["tables"].get("tables") is None:
            why = (u["tables"] or {}).get("why") or "not resolved"
            u["reasons"].insert(0, f"its tables are unknown: {why}")
        jobs_of: list[dict[str, Any]] = []
        if u["per_call"]:
            for s in mine:
                if len(s["jobs"]) > 1:
                    u["reasons"].append(f"{len(s['jobs'])} jobs started during one call")
            if u["kind"] == "count":
                if not u["reasons"] and len(mine) == 1 and len(mine[0]["jobs"]) == 1:
                    j = mine[0]["jobs"][0]
                    out["count_jobs"].append({"source": u["source"], "job_id": j.get("job_id"),
                                              "processed_bytes": num(j.get("total_bytes_processed")),
                                              "billed_bytes": num(j.get("total_bytes_billed"))})
                else:
                    left += [job_brief(j, f"the source count of {u['source']}: "
                                          + ("; ".join(u["reasons"]) or "not one job")) for s in mine for j in s["jobs"]]
                continue
            timed = [s for s in mine if s["role"] == "timed"]
            if len(timed) != timed_count(u["row"]):
                u["reasons"].append(f"its call_log has {len(timed)} timed calls with times, "
                                    f"and it reported {timed_count(u['row'])}")
            missing = sum(1 for s in timed if not s["jobs"])
            if missing and not u["reasons"]:
                u["reasons"].append(f"{missing} of its {len(timed)} timed calls have no job")
            jobs_of = [j for s in mine for j in s["jobs"] if s["role"] in ("warmup", "timed")]
            # A call that was neither (a cache-buster that failed) keeps its
            # job apart: it is listed, and in no sum.
            left += [job_brief(j, f"it ran during a call of {key} that was not timed ({s['role']})")
                     for s in mine if s["role"] not in ("warmup", "timed") for j in s["jobs"]]
            warm = [s["jobs"][0] for s in mine if s["role"] == "warmup" and len(s["jobs"]) == 1]
            timed_jobs = [s["jobs"][0] for s in timed if len(s["jobs"]) == 1]
        else:
            jobs_of = sorted(mine[0]["jobs"], key=job_time) if mine else []
            want = 1 + timed_count(u["row"])
            if len(jobs_of) != want and not u["reasons"]:
                u["reasons"].append(
                    f"{len(jobs_of)} jobs read its tables in the run's window and it made {want} calls "
                    f"(a warm-up and {want - 1} timed); the replay kept no call times to tell them apart")
            warm, timed_jobs = jobs_of[:1], jobs_of[1:]
        if u["reasons"]:
            reason = "; ".join(u["reasons"])
            left += [job_brief(j, f"read the tables of {key}, which is unmatched: {reason}") for j in jobs_of]
            out["queries"][key] = {"reason": reason}
        else:
            out["queries"][key] = {"timed": timed_jobs, "warmup": warm[0] if warm else None}
    left.sort(key=lambda b: parse_time(b["creation_time"]) or datetime.datetime.min.replace(tzinfo=datetime.timezone.utc))
    return out


# --------------------------------------------------------------------------- the reconcile

def reconcile(rows: list[dict[str, Any]], jobs: list[dict[str, Any]], tables: dict[str, Any] | None = None,
              counts: dict[str, Any] | None = None, started: Any = None, ended: Any = None,
              slack_s: float = SLACK_S) -> dict[str, Any]:
    """Per query and in total: the bytes its calls reported, and what the job
    log says its jobs processed and billed. A call no job matched is counted,
    never read as 0 bytes.

    `tables` maps each qid, and `source_rows:<source>` for each source
    count, to `{"tables": [...]}` or `{"tables": None, "why": ...}`. Without
    it, only the query_id label matches. `counts` is the replay summary's
    `source_rows_calls`; `started` and `ended` bound an older replay that
    kept no call times."""
    rows = replayed(rows)
    owner, warm = correlation_ids(rows), warmup_ids(rows)
    by_id: dict[str, list[dict[str, Any]]] = {}
    free = []
    for j in jobs:
        label = job_label(j, "query_id")
        if isinstance(label, str) and (label in owner or label in warm):
            by_id.setdefault(label, []).append(j)
        else:
            free.append(j)
    unlabelled = [r for r in rows if not any(c in by_id for c in r.get("correlation_ids") or [])]
    window = replay_window(rows, counts, started, ended)
    fallback = (by_tables(unlabelled, free, tables, counts, window, slack_s) if tables is not None
                else {"queries": {}, "count_jobs": [],
                      "left": [job_brief(j, "it carries none of the replay's query_id labels") for j in free]})
    queries = []
    for r in rows:
        ids = [c for c in r.get("correlation_ids") or [] if c in owner]
        calls = r.get("cost_bytes_calls") or []
        n = timed_count(r)
        known = [b for b in calls if isinstance(b, (int, float))]
        reported = sum(known) if known and len(known) == len(calls) else None
        q: dict[str, Any] = {"qid": r["qid"], "calls": n, "matched_by": None, "unmatched_reason": None}
        if r in unlabelled:
            got = fallback["queries"].get(r["qid"])
            if got and "timed" in got:
                found = got["timed"]
                q.update(matched_by=TABLES_AND_TIME, calls_matched=len(found),
                         job_ids=[j.get("job_id") for j in found],
                         warmup_job_id=(got.get("warmup") or {}).get("job_id"))
            else:
                found = []
                q.update(calls_matched=0, job_ids=[],
                         unmatched_reason=(got or {}).get("reason")
                         or ("no call matched by its query_id label" if ids else "it kept no correlation ids")
                         + ("" if tables is not None else ", and no tables were given to match by"))
        else:
            found = [j for c in ids for j in by_id.get(c, [])]
            q.update(matched_by=QUERY_ID, calls_matched=sum(1 for c in ids if c in by_id),
                     job_ids=[j.get("job_id") for j in found])
        processed, billed = job_total(found, "total_bytes_processed"), job_total(found, "total_bytes_billed")
        q.update(jobs=len(found), reported_bytes=reported, processed_bytes=processed, billed_bytes=billed,
                 pct_diff_processed=pct_diff(reported, processed), pct_diff_billed=pct_diff(reported, billed))
        queries.append(q)
    whole = [q for q in queries if q["calls_matched"] == q["calls"] and q["reported_bytes"] is not None
             and q["processed_bytes"] is not None and q["billed_bytes"] is not None]
    # With no query compared, every total is unknown, not 0.
    rep = sum(q["reported_bytes"] for q in whole) if whole else None
    proc = sum(q["processed_bytes"] for q in whole) if whole else None
    bill = sum(q["billed_bytes"] for q in whole) if whole else None
    by_how = {QUERY_ID: 0, TABLES_AND_TIME: 0}
    for q in queries:
        if q["matched_by"]:
            by_how[q["matched_by"]] += q["calls_matched"]
    lo, hi, source = window
    return {"calls": sum(q["calls"] for q in queries), "calls_matched": sum(by_how.values()),
            "calls_matched_by": by_how,
            "window": {"start": iso(lo), "end": iso(hi), "from": source},
            "queries": queries, "compared": len(whole),
            "source_rows_jobs": fallback["count_jobs"],
            # Jobs read from the log that no call accounts for: never guessed at.
            "unmatched_jobs": fallback["left"],
            "total": {"reported_bytes": rep, "processed_bytes": proc, "billed_bytes": bill,
                      # Timed calls that reported no bytes: what they read is unknown.
                      "calls_unreported": calls_unreported(rows),
                      "pct_diff_processed": pct_diff(rep, proc),
                      "pct_diff_billed": pct_diff(rep, bill)}}


def resolve_tables(base: str, environment: str, package: str, rows: list[dict[str, Any]],
                   counts: dict[str, Any] | None,
                   compile_: Callable[..., tuple[str | None, str | None]] = compile_sql,
                   ) -> dict[str, Any]:
    """Each replayed query's tables, and each source count's, from the SQL
    Publisher compiles for it (nothing runs). A row that already names its
    `tables` keeps them."""
    out: dict[str, Any] = {}
    seen: dict[tuple[str, str, str], dict[str, Any]] = {}

    def one(model: str | None, text: str | None, givens: Any) -> dict[str, Any]:
        if not model or not text:
            return {"tables": None, "why": "the replay kept no model path or query"}
        k = (model, text, json.dumps(givens, sort_keys=True))
        if k not in seen:
            sql, why = compile_(base, environment, package, model, text, givens)
            got = sql_tables(sql) if sql else []
            seen[k] = ({"tables": got} if got else
                       {"tables": None, "why": why or "its compiled SQL names no table"})
        return seen[k]
    for r in replayed(rows):
        out[r["qid"]] = ({"tables": sorted(r["tables"])} if isinstance(r.get("tables"), list) and r["tables"]
                         else one(r.get("modelPath"), r.get("query"), r.get("givens")))
    for src, c in (counts or {}).items():
        if isinstance(c, dict):
            out[f"source_rows:{src}"] = one(c.get("modelPath"), f"run: {src} -> {{ aggregate: rows__ is count() }}",
                                            None)
    return out


def run(base: str, environment: str, package: str, rows: list[dict[str, Any]], region: str,
        project: str | None = None, since: str | None = None,
        runner: Callable[..., Any] = subprocess.run, counts: dict[str, Any] | None = None,
        ended: str | None = None,
        compile_: Callable[..., tuple[str | None, str | None]] = compile_sql) -> dict[str, Any]:
    """Reconcile a replay against the job log, or `{"skipped": why}`.
    `counts` is the replay summary's `source_rows_calls`; `since` and
    `ended` are when the replay started and ended, for one that kept no
    call times."""
    ids = sorted(set(correlation_ids(rows)) | set(warmup_ids(rows)))
    lo, hi, _ = replay_window(replayed(rows), counts, since, ended)
    if not ids and not lo:
        return {"skipped": "the replay recorded no correlation ids and no times (a replay from before "
                           "either was kept), so no job can be tied to it"}
    proj, why = bigquery_access(base, environment, package, project)
    if proj is None:
        return {"skipped": why}
    tables = resolve_tables(base, environment, package, rows, counts, compile_)
    datasets = sorted({t.split(".")[-2] for v in tables.values() for t in v.get("tables") or []})
    fetch_window = None
    if lo:
        # With no end known, a day: what else read those tables then is
        # listed as unmatched, never tied to a call.
        fetch_window = (lo - FETCH_MARGIN, (hi or lo + datetime.timedelta(days=1)) + FETCH_MARGIN)
    try:
        sql = jobs_sql(proj, region, ids, since, fetch_window, datasets)
    except ValueError as e:
        return {"skipped": str(e)}
    jobs, err = fetch(sql, proj, runner)
    if jobs is None:
        return {"skipped": err}
    return {"project": proj, "region": region,
            **reconcile(rows, jobs, tables, counts, since, ended)}


def lines(got: dict[str, Any] | None) -> list[str]:
    """The confirm report's lines for a reconcile."""
    if not got:
        return []
    if got.get("skipped"):
        return [f"job log: skipped: {got['skipped']}"]
    t = got["total"]
    how = got.get("calls_matched_by") or {QUERY_ID: got["calls_matched"]}
    out = [f"job log ({got['project']}, region-{got['region']}): {got['calls_matched']} of "
           f"{got['calls']} timed calls matched a job: {how.get(QUERY_ID, 0)} by its query_id label, "
           f"{how.get(TABLES_AND_TIME, 0)} by the tables it read and when"]
    if got["compared"]:
        out.append(f"  {got['compared']} queries compared: reported {t['reported_bytes']:,} bytes; the log "
                   f"says {t['processed_bytes']:,} processed ({t['pct_diff_processed']:+g}%) and "
                   f"{t['billed_bytes']:,} billed ({t['pct_diff_billed']:+g}%)"
                   if t["pct_diff_processed"] is not None and t["pct_diff_billed"] is not None else
                   f"  {got['compared']} queries compared: the log says 0 bytes processed")
    else:
        out.append("  no query compared: reported bytes unknown")
    if t.get("calls_unreported"):
        out.append(f"  {t['calls_unreported']} of {got['calls']} timed calls reported no bytes "
                   "(unknown, not 0)")
    for q in got["queries"]:
        if q.get("unmatched_reason"):
            out.append(f"  unmatched {q['qid']}: {q['unmatched_reason']}")
    left = got.get("unmatched_jobs") or []
    if left:
        out.append(f"  {len(left)} jobs in the log matched no call:")
        for j in left[:10]:
            out.append(f"    {j['job_id']} at {j['creation_time']} ({j['processed_bytes']} bytes): {j['reason']}")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--loop", type=pathlib.Path, required=True, help="the folder that holds loop.toml")
    ap.add_argument("--run", required=True, help="the id of a run about speed")
    ap.add_argument("--region", default="us", help="the region of the job log (default us)")
    ap.add_argument("--project", help="the project to read the job log from, when the connection names none")
    a = ap.parse_args(argv)
    import loop_core  # noqa: PLC0415
    import loop_host_local  # noqa: PLC0415
    import loop_speed  # noqa: PLC0415
    host = loop_host_local.open_host(a.loop, loop_core.schema())
    kept = loop_speed.calls_file(host, a.run)
    if not kept.is_file():
        print(f"{kept} does not exist. The loop writes it on the computer that timed the run", file=sys.stderr)
        return 2
    place = loop_speed.Place(host.settings)
    got = run(place.publisher, place.environment, place.package,
              [json.loads(x) for x in kept.read_text().splitlines()], a.region, a.project)
    print("\n".join(lines(got)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
