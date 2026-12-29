#!/usr/bin/env python3
"""The speed part of the small loop: which stored tables would make the logged queries faster, and did they.
Stdlib only. loop.py calls it for a run of kind improve_latency or measure_latency; it has no command of its own.

A table is proposed in one run and measured in another, with a person's publish between them:

  first run    time each logged query, work out what each table would save, then wait for a person to pick one.
               The agent writes the pick into the model. A person publishes, and publishing builds the table.
  next run     time the same queries on the published model, and say keep it or go back.

What it reads from loop.toml, all of it optional:

  [speed]
  publisher = "https://..."          # where the queries are sent, when that is not the server above. A server
  environment = "..."                # that builds no tables cannot show what a table does: name the one that
  package = "..."                    # serves the published package. Every step here asks this place and no
  version = "1.2.0"                  # other. Leave version out for the latest one
  sign_in = "NAME"                   # the environment variable that holds its Authorization header, if it wants one
  queries = "queries.jsonl"          # what to time, a line each: a query, or what workload_from_logs.py writes
  log = "executions.jsonl"           # or a log of executed queries. With neither, the place's own log is read
  top = 20                           # how many queries to time, the costliest first

RULES THIS FILE KEEPS
- Nothing is built to try it. What a table would do is worked out (simulate.py) and said to be a prediction.
- A person picks the table and a person publishes it.
- No script writes Malloy.
- Slower, or different rows, is never a keep. A difference inside the spread of a query's own times is not one.
- A run that cannot measure ends, with its reason.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime
import hashlib
import io
import json
import math
import pathlib
import secrets
import statistics
import sys
import tempfile
import time
import urllib.parse
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-answer" / "scripts"))
import access_gates
import loop
import publisher_client
import simulate
import workload_from_logs
from boxes import measure_replay, speed_rules
from loop import Row, Rows, Stop, listed, now

REPEATS = 3
TOP = 20            # queries timed, unless loop.toml says another number
OPTIONS = 12        # tables shown to the person. The simulator keeps as many for one source
STEP_S = 420        # a call of `next` starts no query after this long: a host may end a command at ten minutes
QUERY_S = 600       # a query that takes longer failed
SPEC = ("kind", "source", "grain", "measures", "filters")     # what a candidate keeps of its table
KINDS = ("improve_latency", "measure_latency")


class Place:
    """Where every query of this loop is sent, and every question about the served model."""

    def __init__(self, settings: dict[str, Any]):
        said = settings.get("speed") or {}
        at = {**settings, **said}
        self.sign_in = (said if "publisher" in said else at).get("sign_in", "")     # one server's header goes to no other
        self.publisher, self.environment, self.package, self.version = (
            at["publisher"], at["environment"], at["package"], at.get("version"))
        self.served = publisher_client.Package(self.publisher, self.environment, self.package, self.sign_in)
        self.said = f"{self.environment}/{self.package}" + (f" version {self.version}" if self.version else "") + f" at {self.publisher}"

    def model(self) -> str:
        """The model version served here, whoever published it."""
        try:
            got = self.served.get("/status" + (f"?versionId={urllib.parse.quote(self.version)}" if self.version else ""))
        except publisher_client.CannotAsk as e:
            raise Stop(f"nothing answers for {self.said}: {e}") from e
        if not got.get("sourceContentSha"):
            raise Stop(f"{self.said} is not being served")
        return got["sourceContentSha"]

    def send(self, *a: Any, **k: Any) -> Row:
        return measure_replay.timed_query(*a, **k, sign_in=self.sign_in)

    def ask(self, q: Row) -> Row:
        return self.send(self.publisher, self.environment, self.package, q["model_path"], q["query_text"],
                         timeout=QUERY_S, givens=json.loads(q["givens"] or "null"), version=self.version)


# ------------------------------------------------------------------ keep it or go back: plain functions over timings

def middle(rows: Rows, field: str) -> float | None:
    got = [r[field] for r in rows if not r["error"] and r[field] is not None]
    return statistics.median(got) if got else None


def query_result(before: Rows, after: Rows) -> dict[str, Any]:
    """One query's timings on the two models: how it moved, whether its rows are the same (None: cannot be told), and
    whether a stored table answered it."""
    old, new = middle(before, "ms"), middle(after, "ms")
    hashes = [{r["rows_hash"] for r in side} for side in (before, after)]
    same = None if any(len(h) != 1 or None in h for h in hashes) else hashes[0] == hashes[1]
    table = any(r["served_from"] == "stored_table" for r in after)
    out = {"candidate_ms": new, "candidate_bytes": middle(after, "bytes"), "same_rows": same, "table": table,
           "broke": new is None and old is not None, "move": "not_measured"}
    if old is None or new is None:
        return out
    noise = max(speed_rules.spread([r["ms"] for r in side if not r["error"]]) or 0 for side in (before, after))
    way, _ = speed_rules.query_move(old, new, speed_rules.LATENCY_BAND, speed_rules.MIN_DELTA_MS, noise, "table" if table else "live")
    quiet = speed_rules.speed(old, new)     # what it would be if its times did not spread
    return {**out, "move": way if way != "within" else "same" if quiet == "within" else "noisy"}


def decide(results: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Keep the table or go back, from query_result of every query."""
    def those(test) -> list[str]:
        return [q for q, r in results.items() if test(r)]
    by_table = those(lambda r: r["table"])
    faster, slower = those(lambda r: r["move"] == "faster" and r["table"]), those(lambda r: r["move"] == "slower")
    changed, unsure = those(lambda r: r["same_rows"] is False), those(lambda r: r["same_rows"] is None and r["table"] and not r["broke"])
    broke, said = those(lambda r: r["broke"]), lambda qs: ", ".join(qs)
    if broke:
        result, why = "dropped", f"{said(broke)} ran before the table and fails now"
    elif not by_table:
        result, why = "waits", ("no stored table answered any of these queries. It may not be built yet, or the queries do not "
                                "reach it. Look at its build, then run `next` again")
    elif set(changed) - set(by_table):
        result, why = "waits", (f"the rows of {said(changed)} changed, also where no table answered. So the data changed since the "
                                f"first timing, and whether the table changes an answer cannot be told")
    elif changed:
        result, why = "dropped", f"the table answers {said(changed)} with different rows"
    elif set(slower) & set(by_table):
        result, why = "dropped", f"{said(slower)} got slower"
    elif slower:
        result, why = "waits", f"{said(slower)} got slower with no table answering, so something else changed. Run `next` again"
    elif unsure:
        result, why = "waits", (f"the rows of {said(unsure)} cannot be compared: they differ from one run of the query to the next, "
                                f"or were cut off, or depend on today's date")
    elif not faster:
        result, why = "dropped", "no query the table answers got faster by more than its times spread"
    else:
        result, why = "kept", f"{said(faster)} got faster, and every row is the same"
    return {"result": result, "gained": len(faster), "lost": len(slower), "reason": f"{why}. A stored table answered "
            f"{len(by_table)} of {len(results)} queries" + (f": {said(by_table)}" if by_table else "")}


# ------------------------------------------------------------------ where the loop stands, from its rows

class State:
    def __init__(self, host: Any):
        self.host, self.place = host, Place(host.settings)
        runs = [r for r in host.rows("run", target=host.settings["target"])]
        runs.sort(key=lambda r: (r["started_at"], r["status"] == "running", r["run_id"]))
        self.newest = runs[-1] if runs else None
        self.runs = [r for r in runs if r["kind"] in KINDS]
        self.run = self.runs[-1] if self.runs else None
        ids = {r["run_id"]: r for r in self.runs}
        self.options = [c for c in host.rows("candidate") if c["run_id"] in ids]
        self.decided = {(d["run_id"], d["candidate_n"]): d for d in host.rows("decision") if d["run_id"] in ids}
        last = max((c["run_id"] for c in self.options), key=lambda r: ids[r]["started_at"], default=None)
        self.offered = [c for c in self.options if c["run_id"] == last]            # the tables of the newest proposal
        self.undecided = [c for c in self.offered if self.of(c) is None]
        self.picked = next((c for c in self.offered if (self.of(c) or {}).get("result") == "waits"), None)
        self.queries = {q["query_id"]: q for q in host.rows("query", target=host.settings["target"])}

    def of(self, c: Row) -> Row | None:
        return self.decided.get((c["run_id"], c["candidate_n"]))

    def times(self, run_id: str) -> dict[str, Rows]:
        out: dict[str, Rows] = {}
        for r in self.host.rows("query_time", run_id=run_id):
            out.setdefault(r["query_id"], []).append(r)
        return out

    def changes(self, c: Row) -> dict[str, Row]:
        return {r["query_id"]: r for r in self.host.rows("query_change", run_id=c["run_id"], candidate_n=c["candidate_n"])}

    @property
    def confirmed(self) -> Row | None:
        """The table this run measured and decided."""
        return next((c for c in self.options if c["run_id"] != self.run["run_id"]
                     and (self.of(c) or {}).get("decided_in_run") == self.run["run_id"]), None)


def step(s: State) -> str:
    """The next step. `pick`, `publish` and `go_back` are a person's, `draft` is the agent's, the rest are done by `next`."""
    r = s.run
    if r and r["status"] == "running":
        if set(json.loads(r["query_ids"])) - set(s.times(r["run_id"])):
            return "time"
        if s.confirmed or r["kind"] == "measure_latency":
            return "end"
        if s.picked and s.picked["run_id"] != r["run_id"]:
            return "confirm"
        return "propose"
    if s.undecided:
        return "pick"
    if s.picked and not s.picked["diff"]:
        return "draft"
    if s.picked and s.place.model() == s.picked["base_model_version"]:
        return "publish"
    if r and s.confirmed and s.of(s.confirmed)["result"] == "dropped" and s.place.model() == s.confirmed["model_version"]:
        return "go_back"
    return "pin"


# ------------------------------------------------------------------ the steps a script does

def read_queries(s: State) -> Rows:
    """The queries to time as `query` rows, the costliest first: a list a person wrote, or the logs."""
    said, folder = s.host.settings.get("speed") or {}, s.host.folder
    ms: dict[str, list[float]] = {}
    try:
        if said.get("queries"):
            lines = [json.loads(x) for x in (folder / said["queries"]).read_text().splitlines() if x.strip()]
            lines = [{"query": x} if isinstance(x, str) else x for x in lines]
        else:
            where = ["--publisher", s.place.publisher]
            if said.get("log"):
                where = ["--rows", str(folder / said["log"])]
                for x in map(json.loads, filter(str.strip, (folder / said["log"]).read_text().splitlines())):
                    if x.get("query") and x.get("durationMs") is not None:
                        ms.setdefault(x["query"], []).append(x["durationMs"])
            out, notes = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(notes):
                workload_from_logs.main(["--package", s.place.package, *where])
            lines = [json.loads(x) for x in out.getvalue().splitlines()]
            if not lines:
                raise Stop(f"the log holds no query to time: {notes.getvalue().strip()[-600:]}")
    except (OSError, ValueError, SystemExit) as e:
        raise Stop(f"the queries to time cannot be read: {e}. `queries` or `log` under [speed] in loop.toml names the file") from e
    rows: dict[str, Row] = {}
    for x in lines:
        if not isinstance(x, dict) or not x.get("query"):
            raise Stop(f'each query is a text, or an object like {{"query": "run: ...", "count": 3}}. Got {str(x)[:80]}')
        path, givens = x.get("modelPath") or s.host.settings["model_path"], json.dumps(x["givens"], sort_keys=True) if x.get("givens") else None
        qid = "q" + hashlib.sha256(json.dumps([x["query"], givens, path]).encode()).hexdigest()[:10]
        runs = x.get("count")
        was = (rows.get(qid) or {}).get("runs_per_day")
        rows[qid] = {"query_id": qid, "target": s.host.settings["target"], "query_text": x["query"], "givens": givens, "model_path": path,
                     "source_name": None, "runs_per_day": runs if was is None else was + (runs or 0)}
    usual = statistics.mean(m for x in ms.values() for m in x) if ms else 1
    cost = {q: (r["runs_per_day"] or 1) * (statistics.mean(ms[r["query_text"]]) if r["query_text"] in ms else usual) for q, r in rows.items()}
    return sorted(rows.values(), key=lambda r: (-cost[r["query_id"]], r["query_id"]))


def pin(s: State, kind: str) -> str:
    """Start a run. One that cannot start is saved too, as failed, with its reason."""
    if s.newest and s.newest["status"] == "running" and s.newest["kind"] not in KINDS:
        raise Stop(f"run {s.newest['run_id']} ({s.newest['kind']}) is still going. Finish it first")
    st, kind = s.host.settings, "improve_latency" if s.picked else kind
    run = {"run_id": f"{datetime.datetime.now(datetime.timezone.utc):%Y%m%d%H%M%S}_{secrets.token_hex(3)}", "kind": kind, "target": st["target"],
           "loop_version": loop.loop_version(), "usd_per_tib": st.get("usd_per_tib"), "usd_per_compute_hour": st.get("usd_per_compute_hour"),
           "status": "running", "started_at": now()}
    try:
        if st.get("usd_per_tib") and st.get("usd_per_compute_hour"):
            raise Stop("loop.toml has usd_per_tib and usd_per_compute_hour. A warehouse bills by one of them: leave the other out")
        run["base_model_version"] = s.place.model()
        with contextlib.suppress(publisher_client.CannotAsk):
            run["server_version"] = s.place.served.server().get("version")
        if s.picked:     # the same queries as before the table
            ids, more = list(s.changes(s.picked)), 0
        else:
            found, top = read_queries(s), (st.get("speed") or {}).get("top") or TOP
            ids, more = [q["query_id"] for q in found[:top]], len(found[top:])
            s.host.load("query", [{**q, "source_name": (s.queries.get(q["query_id"]) or {}).get("source_name")} for q in found[:top]])
    except Stop as e:
        s.host.load("run", [{**run, "status": "failed", "stop_reason": str(e), "ended_at": now()}])
        raise
    s.host.load("run", [{**run, "query_ids": json.dumps(ids)},     # an earlier run that waited goes on in this one
                        *({**r, "status": "ended", "stop_reason": f"{r['stop_reason']}. Run {run['run_id']} goes on from here"}
                          for r in s.runs if r["status"] == "waiting_for_person")])
    return (f"Run {run['run_id']} started: {len(ids)} queries on {s.place.said}" + (f" ({more} cheaper ones left out)" if more else "")
            + (f", to measure the table picked in run {s.picked['run_id']}." if s.picked else "."))


def time_queries(s: State) -> str:
    """Time the queries that have no time yet, each three times after one call that is not counted. Each query is
    saved as it ends, so a run that is cut short goes on from the next one."""
    r, started, done = s.run, time.monotonic(), s.times(s.run["run_id"])
    left = [q for q in json.loads(r["query_ids"]) if q not in done]
    at = argparse.Namespace(publisher=s.place.publisher, environment=s.place.environment, package=s.place.package, timeout=QUERY_S,
                            repeats=REPEATS, cold=True)      # cold: the warehouse's cached results answer none of them
    said = []
    for qid in left:
        if time.monotonic() - started > STEP_S:
            break
        q = s.queries[qid]
        try:
            row = measure_replay.time_one({"qid": qid, "query": q["query_text"], "givens": json.loads(q["givens"] or "null"),
                                           "modelPath": q["model_path"]}, at, s.place.version, timed_query=s.place.send,
                                          compiled_sql=lambda *a, **k: (None, None))
            down = row["error"] and not str(row["error"]).startswith("HTTP") and not measure_replay.timed_out(row)
            if down or str(row["error"]).startswith(("HTTP 502", "HTTP 503", "HTTP 504")):
                raise Stop(f"{s.place.said} stopped answering: {row['error']}")
            if s.place.model() != r["base_model_version"]:
                return end(s, "the model served there changed while the queries were timed", "failed")
        except (Stop, SystemExit) as e:
            if not done and not said:
                return end(s, f"nothing could be timed. {e}", "failed")
            raise Stop(f"{e}\nWhat was timed is saved. Run `next` again when it answers") from e
        s.host.load("query_time", time_rows(row, {"run_id": r["run_id"], "model_version": r["base_model_version"], "query_id": qid}))
        s.host.load("query", [{**q, "source_name": row.get("source") or q["source_name"]}])
        said.append(f"  {qid}  {row['error'] or ms_said(row['median_ms'])}")
    still = len(left) - len(said)
    if not still and not any(middle(x, "ms") for x in s.times(r["run_id"]).values()):
        return end(s, "no query ran:\n" + "\n".join(said), "failed")
    return f"Timed {len(said)} queries." + (f" {still} still to time." if still else "") + "\n" + "\n".join(said)


def time_rows(row: Row, key: Row) -> Rows:
    """One timed query as query_time rows. Rows that differ from one call to the next, or were cut off, have no hash."""
    if row["error"] or row.get("result_cache") == "every call":
        return [{**key, "repeat_n": 1, "error": row["error"] or "the warehouse's cached result answered every call, so no call timed the query"}]
    table = speed_rules.answered_from(row) == "table" and row["table_time"] is not False
    same = {"served_from": "stored_table" if table else "database",
            "rows_hash": None if row["unstable_rows"] or row["rows_capped"] else row["rows_sha"], "error": None}
    calls = [{"ms": c["ms"] if c["ms"] is not None else c["round_trip_ms"], "bytes": c["bytes"]} for c in row["call_log"] if c["role"] == "timed"]
    if row.get("result_cache"):     # only the first call ran the query
        calls = [{"ms": row["median_ms"], "bytes": row["query_cost_bytes"]}]
    return [{**key, "repeat_n": n, **c, **same} for n, c in enumerate(calls, 1)]


def simulated(s: State, times: dict[str, Rows]) -> dict[str, Any]:
    """simulate.py over the saved times. Each query is sent once more, for what it groups and filters by."""
    rows, st, weight = [], s.host.settings, weights(s, times)
    for qid, mine in times.items():
        q, got = s.queries[qid], s.place.ask(s.queries[qid]) if middle(mine, "ms") is not None else {"error": "not timed"}
        if got["error"]:
            continue
        shape = measure_replay.shape(got["path"])
        rows.append({"qid": qid, "query": q["query_text"], "givens": json.loads(q["givens"] or "null"), "modelPath": q["model_path"],
                     "count": q["runs_per_day"] or 1, "source": (shape or {}).get("sourceName") or q["source_name"], "error": None, "rank": weight[qid],
                     "median_ms": middle(mine, "ms"), "query_cost_bytes": middle(mine, "bytes"), "n_rows": len(got["rows"]), "shape": shape,
                     "served_by": measure_replay.served_by(got["path"]), "skipped": measure_replay.skipped(got["path"])})
    with tempfile.TemporaryDirectory(prefix="loop-step-") as tmp:
        at = pathlib.Path(tmp)
        (at / "work/runs/timed").mkdir(parents=True)
        (at / "work/runs/timed/results.jsonl").write_text("".join(json.dumps(r, default=str) + "\n" for r in rows))
        (at / "work/runs/timed/run.json").write_text(json.dumps({"phase": "query-replay", "package": s.place.package, "started": s.run["started_at"]}))
        (at / "set.json").write_text(json.dumps({"name": st["target"], "targetModelPath": st["model_path"]}))
        (at / "eval.toml").write_text("\n".join([
            "[model]", *(f"{k} = {json.dumps(v)}" for k, v in {"environment": s.place.environment, "package": s.place.package,
                                                              "publisher": s.place.publisher, "repo": str(s.host.repo)}.items()),
            "[paths]", f"workdir = {json.dumps(str(at / 'work'))}", "[performance]", 'objective = "latency"', 'serving = "warehouse"']) + "\n")
        said = io.StringIO()
        try:
            with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
                simulate.main(["--set", tmp, "--from", "timed", "--count-rows", "--label", "tables",
                               *(["--target-version", s.place.version] if s.place.version else []),
                               *(["--sign-in", s.place.sign_in] if s.place.sign_in else [])])
        except (SystemExit, Exception) as e:  # noqa: BLE001
            raise Stop(f"what a table would do could not be worked out: {type(e).__name__}: {e}\n{said.getvalue()[-600:]}") from e
        return json.loads((at / "work/simulations/tables/options.json").read_text())


def table_said(t: dict[str, Any]) -> str:
    """One table in words that are enough to write it from."""
    if t["kind"] == "rollup":
        return f"a rollup of {t['source']} by {', '.join(t['grain']) or 'nothing'}, holding {', '.join(t['measures'])}"
    return f"a stored copy of {t['source']}" if t["kind"] == "materialized" else f"a {t['name']}"


def weights(s: State, times: dict[str, Rows]) -> dict[str, float]:
    """How much each query costs a day, to rank by. The bytes it reads, which do not move from one timing to the next.
    When they are not known, its fastest call to the nearest power of two, so that a slow moment does not reorder."""
    size = {q: middle(x, "bytes") for q, x in times.items()}
    if not all(size.values()):
        fastest = {q: min((r["ms"] for r in x if not r["error"]), default=1) for q, x in times.items()}
        size = {q: 2.0 ** round(math.log2(max(ms, 1))) for q, ms in fastest.items()}
    return {q: n * (s.queries[q]["runs_per_day"] or 1) for q, n in size.items()}


def helps(change: Row) -> bool:
    """Whether a table is predicted to make this query clearly faster."""
    return None not in (change["base_ms"], change["predicted_ms"]) and speed_rules.speed(change["base_ms"], change["predicted_ms"]) == "faster"


def propose(s: State) -> str:
    """Each table that would answer a query, one table an option, with its prediction. Nothing is built.
    Which tables are listed comes from what the queries group by and not from their times, so the same queries give the
    same list. A table that is not predicted to help is listed after those that are, with the reason. The simulator's
    own best set of several tables is left out: it is searched for by time, and one slow moment gives another set."""
    r, times = s.run, s.times(s.run["run_id"])
    weight, sim = weights(s, times), simulated(s, times)
    again = {c["title"] for c in s.options if (s.of(c) or {}).get("result") == "dropped" and s.of(c)["decided_in_run"] != c["run_id"]}
    found, tried = [], []
    for o in sim["options"]:
        if len(o.get("tables") or []) != 1 or not o["feasible"] or o["changes_shape"]:
            continue
        title, served = table_said(o["tables"][0]), {p["qid"]: p for p in sim["predictions"] if p["option"] == o["option"]
                                                     and p["covered"] and not p["cannot_tell"]}
        changes = [{"query_id": q, "base_ms": middle(x, "ms"), "base_bytes": middle(x, "bytes"), "move": "not_measured",
                    "predicted_ms": served[q]["predicted_ms"] if q in served else None,
                    "predicted_bytes": served[q]["bytes"] if q in served else None} for q, x in times.items()]
        if served and title in again:
            tried.append(title)
        elif served:
            found.append((not any(map(helps, changes)), -sum(weight[q] for q in served), title, o, changes))
    found.sort(key=lambda x: x[:3])
    if all(x[0] for x in found):
        why = sorted({p["why_not"] for p in sim["predictions"] if p["why_not"] and p["option"] != "baseline"}) + (sim.get("result_skips") or [])
        return end(s, f"nothing to do: no table is predicted to make any of these {len(times)} queries clearly faster. "
                   + (f"Would answer some, and not clearly faster: {'; '.join(x[2] for x in found)}. " if found else "")
                   + (f"Tried before, measured and not kept: {'; '.join(tried)}. " if tried else "") + "; ".join(why[:3]))
    offers, rows = [], []
    for n, (_, _, title, o, changes) in enumerate(found[:OPTIONS], 1):
        key, [t] = {"run_id": r["run_id"], "candidate_n": n}, o["tables"]
        offers.append({**key, "kind": "table", "base_model_version": r["base_model_version"], "title": title, "table_source": t["source"],
                       "table_spec": json.dumps({k: t[k] for k in SPEC if t.get(k)}), "stored_bytes": o["stored_bytes"],
                       "build_bytes": o["build_bytes"], "refreshes_per_day": o["refreshes_per_day"]})
        rows += [{**key, **c} for c in changes]
    s.host.load_all({"query_change": rows, "candidate": offers,
                     "run": [ended(r, "waiting_for_person", f"a person picks one of {len(offers)} tables, or none")]})
    left = [x[2] for x in found[OPTIONS:]]
    return ask_pick(State(s.host)) + (f"\nNot listed, for room: {'; '.join(left)}." if left else "")


def confirm(s: State) -> str:
    """The picked table's queries, before and now, beside what was predicted; then keep it or go back."""
    c, r = s.picked, s.run
    was, got, before = s.changes(c), s.times(r["run_id"]), s.times(c["run_id"])
    results = {q: query_result(before[q], got[q]) for q in was}
    for q in results:     # rows that depend on the day differ on another day for no fault of the table
        if workload_from_logs.RELATIVE.search(s.queries[q]["query_text"]):
            results[q]["same_rows"] = None
    verdict = decide(results)
    for q in [q for q, r in was.items() if r["predicted_ms"] is not None and not results[q]["table"] and not results[q]["broke"]]:
        why = [x.get("detail") or x["reason"] for x in measure_replay.skipped(s.place.ask(s.queries[q])["path"])]
        verdict["reason"] += f". {q} was predicted to use the table and did not" + (f": {loop.clip(why[0], 300)}" if why else "")
    columns = s.host.schema["query_change"]["columns"]
    s.host.load_all({"query_change": [{**was[q], **{k: v for k, v in x.items() if k in columns}} for q, x in results.items()],
                     "candidate": [{**c, "model_version": r["base_model_version"]}],
                     "decision": [{**s.of(c), **verdict, "decided_at": now(), "decided_by": "script", "decided_in_run": r["run_id"]}]})
    return end(State(s.host))


def end(s: State, why: str = "", status: str = "ended") -> str:
    if not why and s.confirmed:
        d = s.of(s.confirmed)
        why = {"kept": "keep the table: ", "dropped": "go back: ", "waits": "not decided: "}[d["result"]] + d["reason"]
        status = "ended" if d["result"] == "kept" else "waiting_for_person"
        why += f". If no new timing can settle it, a person may: submit {SETTLE}" if d["result"] == "waits" else ""
    save_run(s, status, why or "measured")
    s = State(s.host)
    return f"The run is over: {s.run['stop_reason']}.\n\n{summary(s)}" + (f"\n\n{GO_BACK}" if s.confirmed and s.of(s.confirmed)["result"] == "dropped" else "")


def ended(r: Row, status: str, why: str) -> Row:
    return {**r, "status": status, "stop_reason": why, "ended_at": now(), "final_model_version": r["base_model_version"]}


def save_run(s: State, status: str, why: str) -> None:
    s.host.load("run", [ended(s.run, status, why)])


# ------------------------------------------------------------------ what a person and the agent are asked, and told

GO_BACK = ("GO BACK. Take the table out of the model again (its diff is saved), and have a person publish that. Until then the "
           "served model still has the table.")


SETTLE = '{"reject": "what they said", "picked_by": "who"}, or the same with "keep"'


def ms_said(ms: float | None) -> str:
    return "not timed" if ms is None else f"{ms:,.0f} ms" if ms < 10_000 else f"{ms / 1000:,.1f} s"


def bytes_said(n: float | None) -> str:
    return "bytes not known" if n is None else next(f"{n / d:,.1f} {u}" for u, d in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3), ("bytes", 1)) if n >= d or d == 1)


def option_said(s: State, c: Row) -> list[str]:
    out = [f"{c['candidate_n']}. Store {c['title']}", f"   size {bytes_said(c['stored_bytes'])}; one build reads {bytes_said(c['build_bytes'])}; "
           f"built {c['refreshes_per_day'] or 0:g} time(s) a day"]
    served = [r for r in s.changes(c).values() if r["predicted_ms"] is not None]
    if not any(map(helps, served)):
        out.append(f"   Not predicted to help: no query gets faster by over {speed_rules.LATENCY_BAND:.0%} and {speed_rules.MIN_DELTA_MS:g} ms")
    for r in sorted(served, key=lambda r: r["predicted_ms"] - r["base_ms"]):
        q = s.queries[r["query_id"]]
        out.append(f"   {r['query_id']}: {ms_said(r['base_ms'])} now, {ms_said(r['predicted_ms'])} predicted"
                   + (f", measured {ms_said(r['candidate_ms'])} ({r['move']})" if r["candidate_ms"] is not None else "")
                   + (f", {q['runs_per_day']:g} runs a day" if q["runs_per_day"] else "") + f"  {loop.clip(q['query_text'], 110)}")
    return out


def ask_pick(s: State) -> str:
    return "\n".join([
        "PICK. This choice is a person's, not yours. Show them this list and ask which one, or none. Nothing has been built, and "
        "every number after `now` is a prediction.", "", *(x for c in s.offered for x in option_said(s, c)), "",
        "When they have answered, submit a file holding", json.dumps({"pick": 1, "picked_by": "who picked", "reason": "what they said"}),
        "or, for none, the same with", json.dumps({"pick": 0}), "If no person is here to ask, stop now. The run waits."])


def ask_draft(s: State) -> str:
    return "\n".join([
        f"DRAFT. A person picked: store {s.picked['title']}.", f"Write that into the model in {s.host.settings['repo']}, and nothing else: "
        "`#(materialize)` on a source or view, `#(rollup) grain=[...]` on a measure. The malloy-materialization skill says how. Do not "
        "build or publish it.", "Save, then submit a file holding", json.dumps({"draft": "one line: what you wrote, and where"})])


def ask_publish(s: State) -> str:
    return (f"PUBLISH. The draft of table {s.picked['candidate_n']} is saved: store {s.picked['title']}. A person publishes it, which builds it. "
            f"That is not yours to do. {s.place.said} still serves the model without it. When it is published and built, run `next` again: it "
            f"times the same queries.\nIf the person changed their mind, submit {json.dumps({'reject': 'what they said', 'picked_by': 'who'})}")


def summary(s: State) -> str:
    r = s.run
    if not r:
        return "No speed run yet. `next --kind improve_latency` starts one."
    out, times = [f"Run {r['run_id']} ({r['kind']}), {r['status']}" + (f": {r['stop_reason']}" if r["stop_reason"] else "")], s.times(r["run_id"])
    for q, x in sorted(times.items(), key=lambda t: -(middle(t[1], "ms") or 0)):
        out.append(f"  {q}  {ms_said(middle(x, 'ms'))}, read {bytes_said(middle(x, 'bytes'))}, answered from "
                   f"{'a stored table' if any(t['served_from'] == 'stored_table' for t in x) else 'the database'}"
                   + (f"  FAILED: {loop.clip(x[0]['error'], 200)}" if x[0]["error"] else "") + f"  {loop.clip(s.queries[q]['query_text'], 80)}")
    c = s.confirmed or s.picked
    if c:
        out += ["", *option_said(s, c)]
        missed = [q for q, x in s.changes(c).items() if x["predicted_ms"] is not None and x["candidate_ms"] is not None
                  and not any(t["served_from"] == "stored_table" for t in times.get(q, []))]
        out += [f"   Predicted to be answered from the table, and not: {', '.join(missed)}"] if missed else []
    return "\n".join(out)


# ------------------------------------------------------------------ what is handed in

def take_pick(s: State, given: Row) -> str:
    who, n = str(given.get("picked_by") or "").strip(), given["pick"]
    if not who or n not in [0, *(c["candidate_n"] for c in s.undecided)]:
        raise Stop(f"a pick needs picked_by, who picked, and pick, one of {', '.join(str(c['candidate_n']) for c in s.undecided)} or 0 for none")
    s.host.load("decision", [{"run_id": c["run_id"], "candidate_n": c["candidate_n"], "gained": 0, "lost": 0, "decided_at": now(), "decided_by": "person",
                              "written_reason": given.get("reason"), "result": "waits" if c["candidate_n"] == n else "dropped",
                              "reason": f"picked by {who}, to be published" if c["candidate_n"] == n else f"not picked by {who}",
                              "decided_in_run": c["run_id"]} for c in s.undecided])
    if not n:
        return end(s, f"{who} picked none of the tables")
    save_run(s, "waiting_for_person", f"table {n} is picked, and its draft is not written yet")
    return ask_draft(State(s.host))


def take_draft(s: State, what: str) -> str:
    """The table as the agent wrote it: it compiles, changes no access gate, and the server would build it."""
    c, at = s.picked, s.host.settings
    changed = [x for x in s.host.changed([]) if x[0].endswith((".malloy", "publisher.json"))]
    diff = loop.diff_of(changed)
    if not any(x.startswith("+") and ("#(materialize" in x or "#(rollup" in x) for x in diff.splitlines()):
        raise Stop(f"no #(materialize) or #(rollup) was added in {at['repo']}. Write the table, save it, then submit")
    problems = s.host.problems()
    if problems:
        raise Stop("the draft does not compile, so it was not taken:\n  " + "\n  ".join(problems[:10]))
    gate = access_gates.refusal(access_gates.last_commit(s.host.repo), access_gates.model_files(s.host.repo))
    if gate:
        raise Stop(gate)
    if simulate.local_server(at["publisher"]):     # a dry run of the publish: it says what would be built, and builds nothing
        tables, errors, _ = simulate.dry_run_tables(at["publisher"], at["environment"], f"{at['package']}-draft", s.host.repo)
        errors += [f"{t.get('source')}: {t.get('verdict_message')}" for t in tables if t.get("verdict") in ("refused", "load_fails")
                   and t.get("source") in [None, *listed(c["table_source"])]]
        if errors or not tables:
            raise Stop("the server would not build this table:\n  " + "\n  ".join(errors or ["its build plan holds no table"]))
    s.host.load("candidate", [{**c, "diff": diff}])
    save_run(s, "waiting_for_person", f"a person publishes the draft of table {c['candidate_n']}: {what}")
    return ask_publish(State(s.host))


def settle(s: State, result: str, why: str, who: str) -> str:
    """A person keeps or rejects a table that waits. Nobody keeps one that made a query slower or changed its rows."""
    c = s.picked
    if not c or not who:
        raise Stop("only a person settles a table that waits. Say who in picked_by" if c else "no table waits")
    bad = [q for q, r in s.changes(c).items() if r["move"] == "slower" or r["same_rows"] is False]
    if result == "kept" and (bad or not c["model_version"]):
        raise Stop(f"this table cannot be kept: {', '.join(bad)} got slower or changed rows" if bad else "this table was never measured")
    s.host.load("decision", [{**s.of(c), "result": result, "reason": f"{result} by {who}", "written_reason": why, "decided_at": now(), "decided_by": "person"}])
    return end(s, f"table {c['candidate_n']} was {result} by {who}")


# ------------------------------------------------------------------ the three commands

DO = {"time": time_queries, "propose": propose, "confirm": confirm, "end": end}
ASK = {"pick": ask_pick, "draft": ask_draft, "publish": ask_publish, "go_back": lambda s: GO_BACK}
TAKES = {"pick": ("pick",), "draft": ("draft", "reject"), "publish": ("draft", "reject"), "pin": ("keep", "reject")}


def cmd_next(host: Any, kind: str | None) -> str:
    s = State(host)
    name = step(s)
    if name in ASK:
        return ASK[name](s)
    said = pin(s, kind or "improve_latency") if name == "pin" else DO[name](s)
    return said if State(host).run["status"] != "running" else said + "\nRun `next` again."


def cmd_submit(host: Any, file: pathlib.Path) -> str:
    s, given = State(host), loop.handed_in(file)
    takes = TAKES.get(step(s), ())
    what = next((k for k in takes if given.get(k) is not None), None)
    if not what:
        raise Stop(f"the loop is not waiting for that. It waits for: {' or '.join(takes) or 'nothing from you'}. Run `next`")
    return (take_pick(s, given) if what == "pick" else take_draft(s, str(given["draft"])) if what == "draft" else
            settle(s, {"keep": "kept", "reject": "dropped"}[what], str(given[what]), str(given.get("picked_by") or "").strip()))


def cmd_status(host: Any) -> str:
    s = State(host)
    return summary(s) + f"\nNext: { {'pick': 'a person picks a table', 'draft': 'your draft', 'publish': 'a person publishes', 'go_back': 'going back', 'pin': 'a new run, with `next --kind improve_latency`'}.get(step(s), step(s))}."
