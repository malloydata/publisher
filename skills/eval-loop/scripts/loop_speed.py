#!/usr/bin/env python3
"""The speed part of the evaluation loop: which stored tables would make the logged queries faster, and did they.
Stdlib only. loop.py calls it for a run of kind improve_latency or measure_latency; it has no command of its own.

A table is proposed in one run and measured in another, with a person's publish between them:

  first run    time each logged query, work out what each table would save, then wait for a person to pick: one
               table, several, or none. The agent writes the picks into the model. A person publishes them
               together, and publishing builds the tables.
  next run     time the same queries on the version before the publish and on the one after, in turns, and say
               for each table: keep it or go back.

A run of kind measure_latency does the first run up to the pick: it times the queries, saves the same tables with their
predictions, names the best one and ends. Nobody is asked, and nobody decides those tables, so they have no decision.

What it reads from loop.toml:

  [speed]
  queries = "queries.jsonl"          # what to time: the file workload_from_logs.py writes
  publisher = "https://..."          # where the queries are sent, when that is not the server above. A server
  environment = "..."                # that builds no tables cannot show what a table does: name the one that
  package = "..."                    # serves the published package. Every step that sends a query asks this
  sign_in = "NAME"                   # place. sign_in: the environment variable that holds its Authorization header
  version = "1.2.0"                  # time this version, not the latest. For measure_latency only
  store = "warehouse"                # where stored tables are kept, which a person chooses: "warehouse", the source's own
                                     # database, or "managed", a managed database beside the server. No run starts without it
  store_in = "analytics"             # for "warehouse": the dataset, where a table needs one, that the connection may write to,
                                     # or "project.dataset". Not set: the connection's own place.
                                     # for "managed": the name of the managed connection
  fresh_for = "7d"                   # for "managed": how old a copy may get before it is due again. A number and s, m, h, d or w
  store_is_set = "in ..."            # where a person sets these three, in a few words with no full stop, when it is not in this file
  givens = { REPORT_ID = 7 }         # values for the givens a log names without one. A person picks them, and the times are that caller's
  goal = "faster"                    # or "cost": what a person wants from the tables. Not set: faster
  top = 20                           # how many queries to time: those run most and, where the log holds times, the slowest, in turns

Prices are at the top of loop.toml, before [speed], and a person sets what they pay:

  usd_per_tib = 6.25                 # a warehouse billed by data read. On BigQuery its list price is used when no price is set
  usd_per_compute_hour = 3.0         # or one billed by the time it runs
  store_usd_per_gb_month = 0.02      # keeping stored tables, in the store that was chosen. BigQuery's list price as above
  store_usd_per_compute_hour = 0.5   # for "managed": reading and building the copies there

A cost is counted first in what the warehouse bills, bytes read or time it works, and dollars are that times the price
(costmodel.day_cost). With no price there are no dollars. It is never a bill: a free tier, a discount or a reservation is not known here.

RULES THIS FILE KEEPS
- A person chooses where stored tables are kept. The two places are equals here: no default, and no recommendation.
- Nothing is built to try it. What a table would do is worked out (simulate.py) and said to be a prediction.
- A person picks the table and a person publishes it.
- No script writes Malloy into the model.
- Slower, or different rows, is never a keep. Rounding is not a difference (boxes/same_rows.py). A difference inside the spread of a query's own times is not one.
- A picked table gets the credit for the queries it answered, and for no other: none when the server did not say which
  table answered, unless the query calls its view or named query by name. A query that got slower, failed or changed rows
  counts against the table that answered it. With the goal cost a slower query is named and drops nothing: the table is kept when a
  day costs less with it, its builds counted. A query that looks slower, or that a table seems to make faster, is timed again
  before it counts, and two of at most three rounds have to agree (query_result). One that is still slower, and that no picked
  table answered, drops no table: they wait for a person.
- A run that cannot measure ends or waits, with its reason saved.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime
import hashlib
import itertools
import json
import pathlib
import re
import secrets
import statistics
import time
import urllib.parse
from typing import Any

import costmodel
import loop
import loop_agents
import loop_tables
import publisher_client
import rules
import simulate
from boxes import measure_replay, same_rows, speed_rules
from loop import Row, Rows, Stop, now

ROUNDS = 3         # how often a query is timed REPEATS times on both versions, at most. Two rounds that agree settle it
REPEATS = 3
TOP = 20            # queries timed, unless loop.toml says another number
OPTIONS = 12        # tables shown to the person. The simulator keeps as many for one source
STEP_S = 420        # a call of `next` sends no query after this long: a host may end a command at ten minutes
QUERY_S = 540       # a query that takes longer timed out. Its time is then "at least" this
COUNT_S = 180       # a count of a table's rows that takes longer leaves its size unknown
RETRY_S = 2
BIGQUERY_MS = 1000  # on BigQuery a small table is not read faster than the fastest query here, and is taken to need no more than this
SAVE_S = 20         # timed calls are saved when a query is done, and before that once its calls have taken this long. Less often where a save is slow
TOO_BIG = "QUERY_RESOURCES_EXHAUSTED"     # an HTTP 503 about this query, and not about the server
SPEC = ("kind", "form", "name", "view", "source", "grain", "measures", "filters", "stored_as")     # what a candidate keeps of its table
KINDS = ("improve_latency", "measure_latency")
GOALS = ("faster", "cost")
PRICES = ("usd_per_tib", "usd_per_compute_hour", "store_usd_per_gb_month", "store_usd_per_compute_hour")
NOT_LOCAL = "the draft's server is not on this machine, so whether it would build the table was not checked"
# What differs between the two places a table can be kept in. Neither is the default.
STORES = {
    "warehouse": "the tables are built in the source's own database, by #(materialize) and #(rollup). Its connection has to be allowed to write "
                 "there, and `store_in` names the dataset where a table needs one. A query that a table cannot answer, or whose table is not "
                 "built or is too old, is answered live. The data stays in the warehouse. A table can be a rollup of measures, a copy of a "
                 "source, or the result of a view or of a named query",
    "managed": "copies are kept in a managed database beside the server, by #(extract). `store_in` names its connection, and `fresh_for` how "
               'old a copy may get, such as "7d". The warehouse is only read. A query on a copy is answered from the copy and never live: it '
               "fails until the first build, and again once the copy is older than twice `fresh_for`. The copied data leaves the warehouse. A "
               "copy can be the result of a view or of a named query, or a source that is written as a query. It cannot be a rollup"}
# How long a small copy in managed storage takes to read, and its first read after a build or a server start, with how each is
# known. Nothing here is a warehouse's time: the copy is read by the server's own engine. By whether [speed] is on this machine.
MANAGED_MS = {True: (40, 100, "measured on a local Publisher with its managed database on local files: 23 to 61 ms, and 98 ms on the first read"),
              False: (170, 2500, "measured once, on one stored chart of a hosted Publisher")}


class Later(Exception):
    """This call of `next` has no time left. What it did is saved, and the next one goes on."""


class Clock:
    """The time one call of `next` has. Its first query gets its whole limit, so every call of `next` gets something done.
    A later one that is stopped only because the time is up was not timed: it raises Later, and is sent again first."""

    def __init__(self) -> None:
        self.started, self.sent = time.monotonic(), False

    def left(self) -> float:
        return self.started + max(STEP_S, QUERY_S) - time.monotonic()

    def call(self, send: Any, most: float) -> Row:
        """What `send` returns when it is given its limit in seconds, with `took_s`."""
        if self.sent and (time.monotonic() - self.started >= STEP_S or self.left() <= 0):
            raise Later()
        limit, self.sent, began = min(most, self.left()) if self.sent else most, True, time.monotonic()
        got = send(limit)
        if limit < most and got["error"] and measure_replay.timed_out(got) and got.get("httpStatus") is None:
            raise Later()
        return {**got, "took_s": time.monotonic() - began}


class Unreadable(Stop):
    """The simulator cannot read this model. Asking again gives the same."""


class Place:
    """Where every query of this loop is sent, and every question about the served model."""

    def __init__(self, settings: dict[str, Any]):
        said = settings.get("speed") or {}
        at = {**settings, **said}
        self.sign_in = (said if "publisher" in said else at).get("sign_in", "")     # one server's header goes to no other
        self.publisher, self.environment, self.package, self.version = (
            at["publisher"], at["environment"], at["package"], at.get("version"))
        self.served = measure_replay.SignedIn(self.publisher, self.environment, self.package, self.sign_in)
        self.said = f"{self.environment}/{self.package}" + (f" version {self.version}" if self.version else "") + f" at {self.publisher}"

    def status(self) -> Row:
        """What is served here now: `sourceContentSha`, `versionId`, `manifestBindingStatus`."""
        try:
            got = self.served.get("/status" + (f"?versionId={urllib.parse.quote(self.version)}" if self.version else ""))
        except publisher_client.CannotAsk as e:
            raise Stop(f"nothing answers for {self.said}: {e}") from e
        if not got.get("sourceContentSha"):
            raise Stop(f"{self.said} is not being served")
        return got

    def model(self) -> str:
        return self.status()["sourceContentSha"]

    def model_files(self, version: str | None) -> dict[str, str]:
        """The text of each .malloy file of one published version that the server shows. It keeps back a file the package hides."""
        at, out = urllib.parse.urlencode({"versionId": version} if version else {}), {}
        with contextlib.suppress(publisher_client.CannotAsk):
            for path in [m["path"] for m in self.served.get(f"/models?{at}") if m["path"].endswith(".malloy")]:
                with contextlib.suppress(publisher_client.CannotAsk):
                    out[path] = self.served.get(f"/models/{urllib.parse.quote(path)}?include=content&{at}").get("sourceText")
        return {p: text for p, text in out.items() if text is not None}

    def sources(self, version: str | None) -> dict[str, set[str]] | None:
        """The sources a query sent to each model file can read. A file that imports only some names can read only those.
        None when the server does not say."""
        at = urllib.parse.urlencode({"versionId": version} if version else {})
        try:
            return {m["path"]: {x["name"] for x in self.served.get(f"/models/{urllib.parse.quote(m['path'], safe='')}?{at}")["sources"] or []}
                    for m in self.served.get(f"/models?{at}") if m["path"].endswith(".malloy")}
        except (publisher_client.CannotAsk, KeyError, TypeError):
            return None

    def bigquery(self, repo: pathlib.Path) -> bool:
        """Whether the model reads BigQuery: a connection it names is one. False when the server does not say."""
        env = measure_replay.SignedIn(self.publisher, self.environment, self.package, self.sign_in)
        env.path = env.path.rpartition("/packages/")[0]
        try:
            got = env.get("/connections")
        except publisher_client.CannotAsk:
            return False
        kinds = {c.get("name"): c.get("type") for c in got if isinstance(c, dict)} if isinstance(got, list) else {}
        text = "\n".join(rules.code_only(f.read_text()) for f in simulate.config.malloy_files(repo))
        return "bigquery" in {kinds.get(name) for name in re.findall(r"(\w+)`?\s*\.\s*(?:table|sql)\s*\(", text)}

    def send(self, *a: Any, **k: Any) -> Row:
        """One query. A call the server failed on (HTTP 500, 502, 503, or no answer) is sent once more."""
        began, k = time.monotonic(), {"timeout": QUERY_S, **k, "sign_in": self.sign_in}
        got = measure_replay.timed_query(*a, **k)
        if got["error"] and not measure_replay.timed_out(got) and (got.get("httpStatus") or 500) >= 500:
            time.sleep(RETRY_S)
            got = measure_replay.timed_query(*a, **{**k, "timeout": max(1, k["timeout"] - (time.monotonic() - began))})
        return got

    def ask(self, q: Row, version: str | None, timeout: float = QUERY_S) -> Row:
        return self.send(self.publisher, self.environment, self.package, q["model_path"], q["query_text"],
                         timeout=timeout, givens=json.loads(q["givens"] or "null"), version=version)


    def ordered_by(self, q: Row, version: str | None, timeout: float) -> list[str]:
        """The columns the server orders this query's rows by, which only the full form of a result names."""
        if timeout <= 0:
            raise Stop("the rows come in another order, and there was no time left to ask how they are ordered")
        try:
            got = self.served.post(f"/models/{urllib.parse.quote(q['model_path'], safe='')}/query",
                                   {"query": q["query_text"], **({"givens": json.loads(q["givens"])} if q["givens"] else {}),
                                    **({"versionId": version} if version else {})}, min(timeout, QUERY_S))
            return same_rows.ordered_by(json.loads(got["result"]))
        except (publisher_client.CannotAsk, ValueError, KeyError, TypeError) as e:
            raise Stop(f"the rows come in another order, and {self.said} did not say how they are ordered: {e}") from e


# ------------------------------------------------------------------ keep it or go back: plain functions over timings

def middle(rows: Rows, field: str) -> float | None:
    got = [r[field] for r in rows if not r["error"] and r[field] is not None]
    return statistics.median(got) if got else None


# The results page looks for the start of this text.
CACHED = "the warehouse's cached result answered every call, so no call timed the query"


def timed_out(rows: Rows) -> bool:
    return any((r["error"] or "").startswith("timed out") for r in rows)


def at_least(rows: Rows) -> float | None:
    """For a query that timed out: the milliseconds it took at least. A limit, and never a measured time."""
    found = [re.match(r"timed out after ([1-9]\d*) s", r["error"] or "") for r in rows]
    return max((int(m[1]) * 1000.0 for m in found if m), default=None)


def own_failure(got: Row) -> bool:
    """Whether a call failed because of its query, and not because the server is away."""
    return measure_replay.timed_out(got) or str(got["error"]).startswith(("HTTP 4", "HTTP 500", "HTTP 504")) or TOO_BIG in str(got["error"])


def round_move(was: list[float], got: list[float], by: str) -> str:
    """How one round of timing says a query moved. `noisy`: the middle times moved beyond the band and the floor, and the
    times of the round spread wider than that. `by`: what answered it on the new version, "table" or "live"."""
    old, new = statistics.median(was), statistics.median(got)
    way, _ = speed_rules.query_move(old, new, speed_rules.LATENCY_BAND, speed_rules.MIN_DELTA_MS, max(speed_rules.spread(x) or 0 for x in (was, got)), by)
    return way if way != "within" else "same" if speed_rules.speed(old, new) == "within" else "noisy"


def query_result(before: Rows, after: Rows, mine: Any) -> dict[str, Any]:
    """One query on the two versions, timed in turns: how it moved, whether its rows are the same (None: cannot be told),
    and whether the picked table answered it. `mine` says whether a row's `answered_by` is the picked table.

    A round is REPEATS calls on each version. A server can be slow, or quick, for a minute, and then all calls of a round are:
    their middle time and their spread do not show it. So `faster` and `slower` need two rounds that say so, of at most
    ROUNDS, and one round never outweighs another by how far off it is. The rounds are not pooled for that reason. One
    exception: a gain is `faster` too when, over two rounds or more, every time with the table is under every time without.
    `open`: one more round is needed to tell (State.untimed asks for it). `noisy`: the rounds do not settle it. `doubt`:
    and one of them said slower."""
    old, new = middle(before, "ms"), middle(after, "ms")
    hashes = [{r["rows_hash"] for r in side if not r["error"]} for side in (before, after)]
    same = None if any(len(h) != 1 or None in h for h in hashes) else hashes[0] == hashes[1]
    out = {"base_ms": old, "base_bytes": middle(before, "bytes"), "candidate_ms": new, "candidate_bytes": middle(after, "bytes"),
           "same_rows": same, "table": any(mine(r["answered_by"]) for r in after), "move": "not_measured",
           "broke": any(r["error"] and r["error"] != CACHED for r in after) and (old is not None or timed_out(before))}
    if new is not None and timed_out(before) and not out["broke"]:       # it had no answer before, and has one now
        return {**out, "base_ms": None, "same_rows": None, "late": True}
    if old is None or new is None or out["broke"]:
        return out
    was, got = ([r["ms"] for r in side if not r["error"]] for side in (before, after))
    by = "table" if any(r["served_from"] == "stored_table" for r in after) else "live"
    full = min(len(was), len(got)) // REPEATS
    said = [round_move(was[i:i + REPEATS], got[i:i + REPEATS], by) for i in range(0, max(full, 1) * REPEATS, REPEATS)]
    if not out["table"]:            # the publish did not change how it runs, so its times only vary
        said = ["noisy" if x == "faster" else x for x in said]
    apart = out["table"] and len(said) > 1 and max(got) < min(was) and speed_rules.speed(old, new) == "faster"
    agreed = "faster" if apart else next((x for x in said if said.count(x) > 1), None)
    if len(said) == 1:
        more = said[0] == "slower" or out["table"] and (said[0] == "faster" or said[0] == "noisy" and new < old)
        agreed = None if said[0] in ("faster", "slower") else said[0]
    else:
        more = not agreed and len(said) < ROUNDS
    move = agreed or "noisy"
    out["times"] = f"{ms_said(old)} before ({ms_said(min(was))} to {ms_said(max(was))}), {ms_said(new)} now ({ms_said(min(got))} to {ms_said(max(got))})"
    return {**out, "move": move, "open": more, "doubt": move == "noisy" and "slower" in said}


def decide(results: dict[str, dict[str, Any]], cost: tuple[Row, Row] | None = None) -> dict[str, Any]:
    """Keep one table or go back, from query_result of every query. The two versions were timed in turns, so what
    differs between them is the publish, and not the day or the warehouse. A query marked `other` was answered by another
    table of the same publish: it counts for and against that one. A query is called slower, or faster, only when two rounds of
    timing say so (query_result). When no picked table answered a slower one, nothing in the
    publish changed how it runs: it keeps a table from being kept, and the table waits for a person. So does a table whose only
    gain the rounds do not settle, and one that a round called slower for a query it answered while the others did not agree:
    neither is shown, and it is no reason to go back.
    A query marked `unclear` was answered by a new table the server did not name, maybe this one: slower, it counts against it.
    `cost`: what a day costs without the table and with it, given when the goal is cost. That decides then, and a slower query is
    named and drops nothing. Other rows, or a query that fails, still do. `costed` counts no unclear difference in time as a saving,
    and a table with such a gain waits when nothing else pays for it. So does one that answers a query whose cost nobody knows."""
    def those(test) -> list[str]:
        return [q for q, r in results.items() if not r.get("other") and test(r)]
    by_table, broke, refused = those(lambda r: r["table"]), those(lambda r: r["broke"]), those(lambda r: r.get("refused"))
    faster, slower = those(lambda r: r["move"] == "faster" and r["table"]), those(lambda r: r["move"] == "slower")
    changed, own = those(lambda r: r["same_rows"] is False), [q for q in slower if results[q]["table"] or results[q].get("unclear")]
    hidden = those(lambda r: r["table"] and r["move"] == "noisy" and r["candidate_ms"] < r["base_ms"])
    doubt = those(lambda r: r.get("doubt") and (r["table"] or r.get("unclear")))
    unsure = those(lambda r: r.get("unread") or r["table"] and not r.get("late") and (r["same_rows"] is None or r["move"] == "not_measured"))
    late, said = those(lambda r: r.get("late") and r["table"]), lambda qs: ", ".join(qs)
    split = ("the rounds of timing do not agree on whether the table makes a query slower: "
             + "; ".join(f"{q} took {results[q]['times']}" for q in doubt) + ". That is no reason to go back, and none to keep it: a person decides")
    spread = ("A query the table answers looks faster, and its times spread too widely to show it, also when timed again: "
              + "; ".join(f"{q} took {results[q]['times']}" for q in hidden) + ". That is no reason to go back: a person decides")
    if refused:
        result, why = "dropped", (f"{said(refused)} runs without the table and is refused with it: a query on a copy in managed storage "
                                  f"is never answered live. Its error in `status` says what the copy cannot answer")
    elif set(broke) & set(by_table):
        result, why = "dropped", f"{said(sorted(set(broke) & set(by_table)))} runs without the table and fails with it"
    elif broke:
        result, why = "waits", (f"{said(broke)} failed on the new version and not on the old one, and nothing says that the table "
                                f"answered it. Run `next` again. If it fails again, see its error in `status`")
    elif not by_table:
        result, why = "waits", ("the picked table answered none of these queries. It may not be built yet, or the queries do not "
                                "reach it. Look at its build, then run `next` again")
    elif changed:
        result, why = "dropped", (f"{said(changed)} returns different rows on the new version"
                                  + "".join(f". {q}: {results[q]['differ']}" for q in changed if results[q].get("differ"))
                                  + ". If the data was loaded after the table was built, build it again before you try it again")
    elif own and not cost:
        result, why = "dropped", f"{said(own)} got slower"
    elif unsure:
        result, why = "waits", (f"{said(unsure)} cannot be compared: its rows differ from one run of the query to the next, or were cut off, or could not be read again, "
                                f"or the warehouse's cache answered every call. A cache is empty again after a day"
                                + "".join(f". {q} did differ once: {results[q]['differ']}" for q in unsure if results[q].get("differ")))
    elif cost:
        less, unit = cost[1]["builds_known"] and cost[1]["amount"] < cost[0]["amount"], cost[1]["unit"]
        untold = [q for q in by_table if q not in late and None in (results[q][f"base_{unit}"], results[q][f"candidate_{cost[1]['reads_in']}"])]
        if less:
            result, why = "kept", "a day costs less with it, and every row that can be compared is the same"
        elif untold:
            result, why = "waits", (f"what {said(untold)} costs is not known, since the server does not say {'how many bytes it reads' if unit == 'bytes' else 'how long it takes'}, "
                                    f"so whether a day costs less with the table cannot be told")
        elif not cost[1]["builds_known"]:
            result, why = "waits", "nothing says what a build of the table takes, so whether a day costs less with it cannot be told"
        elif late:
            result, why = "waits", (f"a day does not cost less with it, and what {said(late)} cost without it is not known: it timed out then, "
                                    f"and is answered now. A person decides")
        elif hidden and unit == "ms":
            result, why = "waits", (f"a day does not cost less with it by what was shown. {spread}")
        else:
            result, why = "dropped", "a day does not cost less with it"
        why += f". {said(slower)} got slower" if slower else ""
    elif doubt:
        result, why = "waits", split
    elif not faster and not late and hidden:
        result, why = "waits", spread[:1].lower() + spread[1:]
    elif not faster and not late:
        result, why = "dropped", "no query the table answers got faster"
    elif slower:
        result, why = "waits", (f"{said(slower)} got slower on the new version, also when timed again, and no picked table answered it. Nothing "
                                f"in this publish changes how it runs, so the script does not go back for it: a person decides")
    else:
        result, why = "kept", (f"{said(faster)} got faster, and every row that can be compared is the same" if faster else
                               "no query got slower, and every row that can be compared is the same")
    if result == "kept":
        why += (f". {said(late)} timed out without the table and is answered with it, so what it saves was not measured, and its rows "
                "were not compared") if late else ""
        near = {q: r["rounding"] for q, r in results.items() if r.get("rounding")}
        if near:
            q = max(near, key=lambda q: near[q][0])
            why += (f". The rows of {said(near)} are the same but for rounding. The largest difference is {near[q][0]:.1e} of the value, "
                    f"in {q}: {near[q][1]}")
    blind = those(lambda r: r["same_rows"] is None and not r.get("late") and not r["broke"])
    if blind:
        never = [q for q in blind if None in (results[q]["base_ms"], results[q]["candidate_ms"])]
        why += f". The rows of {len(blind)} of {len(results)} queries could not be compared: " + "; ".join(
            f"{said(qs)} {because}" for qs, because in ((never, "did not run on both versions"),
                                                         ([q for q in blind if q not in never], "gave no rows that can be compared")) if qs)
    return {"result": result, "gained": len(faster), "lost": len(own), "reason": f"{why}. The picked table answered "
            f"{len(by_table)} of {len(results)} queries" + (f": {said(by_table)}" if by_table else "")}


def refused_by(spec: Row, calls: Rows) -> bool:
    """Whether the server refused one of these calls for the picked copy in managed storage. Its refusal names the copy, and
    a query on a copy is never answered live. One that is only not built yet is no refusal: it answers once it is built."""
    return spec["kind"] == "extract" and any(f"the extract into {spec['stored_as']} " in (r["error"] or "")
                                             and "EXTRACT_AWAITING_BUILD" not in r["error"] for r in calls)


def answers_from(spec: Row, before: Rows) -> Any:
    """A test of a row's `answered_by`: is it the picked table? Not when that table also answered before the publish.
    A server names no source for a table behind an access gate: then a table that was not there before is taken for it."""
    old = {json.loads(r["answered_by"])["tableId"] for r in before if r["answered_by"]}

    def mine(said: str | None) -> bool:
        by = json.loads(said or "null")
        if not by or by["tableId"] in old:
            return False
        if spec["kind"] == "extract":
            return by["kind"] == "extract" and by["tableId"] == spec["stored_as"]
        kind = by["kind"] in (None, spec.get("form") if spec["kind"] == "answer" else spec["kind"])
        return kind and by["source"] in (None, spec["source"]) and (by["grain"] is None or set(by["grain"]) == set(spec.get("grain") or []))
    return mine


# ------------------------------------------------------------------ where the loop stands, from its rows

class State:
    def __init__(self, host: Any):
        self.host, self.place, self.clock = host, Place(host.settings), Clock()
        runs = [r for r in host.rows("run", target=host.settings["target"])]
        runs.sort(key=lambda r: (r["started_at"], r["status"] == "running", r["run_id"]))
        self.newest = runs[-1] if runs else None
        self.runs = [r for r in runs if r["kind"] in KINDS]
        self.run = self.runs[-1] if self.runs else None
        ids = {r["run_id"]: r for r in self.runs}
        self.options = [c for c in host.rows("candidate") if c["run_id"] in ids]
        self.decided = {(d["run_id"], d["candidate_n"]): d for d in host.rows("decision") if d["run_id"] in ids}
        last = max((c["run_id"] for c in self.options if ids[c["run_id"]]["kind"] == "improve_latency"), key=lambda r: ids[r]["started_at"], default=None)
        self.offered = [c for c in self.options if c["run_id"] == last]            # the tables of the newest proposal a person is asked about
        self.undecided = [c for c in self.offered if self.of(c) is None]
        self.picked = [c for c in self.offered if (self.of(c) or {}).get("result") == "waits"]     # a person picked these, and they are not decided
        self.first = ids[self.picked[0]["run_id"]] if self.picked else None                       # the run they were proposed in
        self.queries = {q["query_id"]: q for q in host.rows("query", target=host.settings["target"])}

    def of(self, c: Row) -> Row | None:
        return self.decided.get((c["run_id"], c["candidate_n"]))

    def times(self, run_id: str, model: str | None = None) -> dict[str, Rows]:
        """The timings of a run by query, on one model version or on every one it timed. A call the warehouse's cache
        answered counts for nothing beside one that was timed."""
        out: dict[str, Rows] = {}
        for r in sorted(self.host.rows("query_time", run_id=run_id, **({"model_version": model} if model else {})), key=lambda r: r["repeat_n"]):
            out.setdefault(r["query_id"], []).append(r)
        for q, rows in out.items():
            ran = {r["model_version"] for r in rows if r["ms"] is not None}
            out[q] = [r for r in rows if r["error"] != CACHED or r["model_version"] not in ran]
        return out

    def sides(self) -> list[tuple[str, str | None]]:
        """The (model, version) pairs this run times: the one before the picked tables were published, and the one served."""
        return [(x["base_model_version"], x["served_version"]) for x in (self.first, self.run) if x]

    def untimed(self) -> dict[str, dict[str, int]]:
        """For each query that is not timed yet, the calls saved so far on each model that still needs one. A model is
        done after REPEATS calls, or one that failed or that a cache answered: the next one would too. While the rounds a query
        has do not settle how it moved (query_result's `open`), it gets one more on both, in turns (`self.most`). The other
        queries are timed in between, so the rounds lie apart in time."""
        ids, rows, self.most = json.loads(self.run["query_ids"]), {}, {}
        for r in sorted(self.host.rows("query_time", run_id=self.run["run_id"]), key=lambda r: r["repeat_n"]):
            rows.setdefault((r["query_id"], r["model_version"]), []).append(r)
        left = {}
        for q in ids:
            sides = [rows.get((q, m), []) for m, _ in self.sides()]
            full = min(map(len, sides)) // REPEATS if len(sides) == 2 else 0
            more = full and query_result(*(x[:full * REPEATS] for x in sides), bool).get("open")
            self.most[q] = REPEATS * (full + 1 if more else max(full, 1))
            left[q] = {m: len(x) for (m, _), x in zip(self.sides(), sides) if len(x) < self.most[q] and not any(r["error"] for r in x)}
        return {q: x for q, x in left.items() if x}

    def before(self, c: Row) -> dict[str, Rows]:
        """The timings without a proposed table: beside it when it was measured, else those it was predicted from."""
        return self.times((self.of(c) or {}).get("decided_in_run") or c["run_id"], c["base_model_version"])

    def changes(self, c: Row) -> dict[str, Row]:
        return {r["query_id"]: r for r in self.host.rows("query_change", run_id=c["run_id"], candidate_n=c["candidate_n"])}

    @property
    def confirmed(self) -> Rows:
        """The tables this run measured and decided."""
        return [c for c in self.options if c["run_id"] != self.run["run_id"]
                and (self.of(c) or {}).get("decided_in_run") == self.run["run_id"]]


def step(s: State) -> str:
    """The next step. `pick`, `publish` and `go_back` are a person's, `draft` is the agent's, the rest are done by `next`."""
    r = s.run
    if r and r["status"] == "running":
        if s.untimed():
            return "time"
        if s.confirmed:
            return "end"
        if s.picked and s.first["run_id"] != r["run_id"]:
            return "confirm"
        return "propose"
    if s.undecided:
        return "pick"
    if s.picked and not all(c["diff"] for c in s.picked):
        return "draft"
    if s.picked and not_built(s):
        return "publish"
    if r and dropped(s) and s.place.model() == s.confirmed[0]["model_version"]:
        return "go_back"
    return "pin"


def dropped(s: State) -> Rows:
    """The tables this run said to go back on."""
    return [c for c in s.confirmed if s.of(c)["result"] == "dropped"]


def tables_said(tables: Rows) -> str:
    return ("table " if len(tables) == 1 else "tables ") + ", ".join(str(c["candidate_n"]) for c in tables)


def not_built(s: State) -> str:
    """What the picked tables still wait for, or "" when they can be timed."""
    got = s.place.status()
    if got["sourceContentSha"] == s.picked[0]["base_model_version"]:
        return f"{s.place.said} still serves the model without {'it' if len(s.picked) == 1 else 'them'}"
    specs = [json.loads(c["table_spec"]) for c in s.picked]
    for t in specs:
        if t["kind"] == "extract":      # the server says of each copy whether it serves. One that does not say serves a version only once it is built
            name = f"{t['source']}.{t['view']}" if t["form"] == "view" else t["view"] if t["form"] == "query" else t["source"]
            said = next((v.get("verdict") for v in got.get("serveVerdicts") or [] if v.get("sourceName") == name), "serves")
            if said != "serves":
                return f"version {got.get('versionId')} is published, and its copy in {t['stored_as']} does not serve yet ({said})"
    return (f"version {got.get('versionId')} is published, and none of its tables is built yet (manifestBindingStatus is unbound)"
            if got.get("manifestBindingStatus") == "unbound" and any(t["kind"] != "extract" for t in specs) else "")


# ------------------------------------------------------------------ the steps a script does

def choice_said(s: State) -> tuple[str, str]:
    """Where a person sets the place of this target's stored tables, and the two places they choose between, as equals."""
    where = loop.clip((s.host.settings.get("speed") or {}).get("store_is_set") or "", 120).rstrip(". ") or "under [speed] in loop.toml, or where the host keeps its settings"
    return where, (f"Set `store` {where}, then run `next` again. " + " ".join(f'"{k}": {v}.' for k, v in STORES.items())
                   + " The malloy-materialization skill has the rules of each, and its reference/extract.md those of managed storage.")


def kept(s: State) -> Row:
    """Where this target's stored tables are kept: `store`, `store_in` and for managed storage `fresh_for`, from [speed]. A person
    chooses the place, so a target without one stops here, with what differs between the two. Only a run that measures
    starts without one (pin), and it proposes no table (propose)."""
    speed = s.host.settings.get("speed") or {}
    store, place, fresh = speed.get("store"), speed.get("store_in"), speed.get("fresh_for")
    where, choice = choice_said(s)
    if store not in STORES:
        raise Stop((f"`store` is {store!r}, and it is one of two words. " if store else "")
                   + f"A person has to choose where this target's stored tables are kept, and has not yet. {choice}")
    if store == "warehouse" and place and not loop_tables.DATASET.fullmatch(str(place)):
        raise Stop(f'`store_in` is {place!r}. For store = "warehouse" it names one dataset, such as "analytics" or "my-project.analytics". It is set {where}')
    if store == "managed" and not (loop_tables.CONNECTION.fullmatch(str(place or "")) and loop_tables.FRESH.fullmatch(str(fresh or ""))):
        raise Stop(f'store = "managed" needs `store_in`, the name of the managed connection, and `fresh_for`, how old a copy may get, such as "7d". '
                   f"Got store_in = {place!r} and fresh_for = {fresh!r}. They are set {where}")
    return {"store": store, "store_in": place, "fresh_for": fresh, "where": where}


def due_per_day(fresh_for: str) -> float:
    """How often a copy that may get this old is built again."""
    return 86400 / (int(fresh_for[:-1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[fresh_for[-1]])


def spec_of(s: State, c: Row) -> Row:
    """A candidate's table as it is written. An extract's line says how old the copy may get, which is this target's setting."""
    t = json.loads(c["table_spec"])
    return {**t, "fresh_for": kept(s)["fresh_for"]} if t["kind"] == "extract" else t


def read_queries(s: State) -> tuple[Rows, str]:
    """The queries of the log as `query` rows, those run most often first, each with its logged time (`ms`), and what to say of
    the givens a log names without a value: the values of [speed] that some are timed with, and how many are left out because
    a value is not set."""
    name = (s.host.settings.get("speed") or {}).get("queries")
    if not name:
        raise Stop("`queries` under [speed] in loop.toml names the file of queries to time: what workload_from_logs.py writes")
    try:
        lines = [json.loads(x) for x in (s.host.folder / name).read_text().splitlines() if x.strip()]
    except (OSError, ValueError) as e:
        raise Stop(f"the queries to time cannot be read from {name}: {e}") from e
    rows: dict[str, Row] = {}
    set_, used, lack, out = (s.host.settings.get("speed") or {}).get("givens") or {}, set(), set(), 0
    for x in lines:
        if not isinstance(x, dict) or not x.get("query"):
            raise Stop(f'each line of {name} is an object like {{"query": "run: ...", "count": 3}}. Got {str(x)[:80]}')
        named = set(x.get("givenKeys") or ()) - set(x.get("givens") or ())
        if named - set(set_):
            lack, out = lack | (named - set(set_)), out + 1
            continue
        used |= named
        had = {**(x.get("givens") or {}), **{k: set_[k] for k in named}}
        path, givens = x.get("modelPath") or s.host.settings["model_path"], json.dumps(had, sort_keys=True) if had else None
        qid = "q" + hashlib.sha256(json.dumps([s.host.settings["target"], x["query"], givens, path]).encode()).hexdigest()[:10]
        runs = ((rows.get(qid) or {}).get("runs_per_day") or 0) + (x.get("count") or 0)
        rows[qid] = {"query_id": qid, "target": s.host.settings["target"], "query_text": x["query"], "givens": givens, "model_path": path,
                     "source_name": None, "runs_per_day": runs or None, "ms": max((rows.get(qid) or {}).get("ms") or 0, x.get("loggedMs") or 0) or None}
    left = (f"{out} queries are left out: the log names the givens {', '.join(sorted(lack))} without a value. To time them, a person sets one for "
            f"each under [speed]: givens = {{ {', '.join(f'{k} = ...' for k in sorted(lack))} }}") if out else ""
    if not rows:
        raise Stop(left or f"{name} holds no query to time")
    said = [f"The log names givens without a value, so they are timed with those of [speed]: {json.dumps({k: set_[k] for k in sorted(used)})}"] if used else []
    return sorted(rows.values(), key=lambda r: (-(r["runs_per_day"] or 0), r["query_id"])), "".join(f"\n{x}." for x in [*said, *([left] if left else [])])


def picked_to_time(found: Rows, top: int) -> dict[str, str]:
    """{query id: why it is timed}: the one run most often, then the one the log says was slowest, and so on in turns, none
    twice. A slow query that runs seldom is timed so. With no times in the log it is those run most often."""
    often = [(r, f"run {r['runs_per_day']:g} times a day" if r["runs_per_day"] else "in the file") for r in found]
    slow = [(r, f"slow: {ms_said(r['ms'])} in the log") for r in sorted((r for r in found if r["ms"]), key=lambda r: -r["ms"])]
    out: dict[str, str] = {}
    while len(out) < min(top, len(found)):
        for left in (often, slow):
            while left and left[0][0]["query_id"] in out:
                left.pop(0)
            if left and len(out) < top:
                r, why = left.pop(0)
                out[r["query_id"]] = why
    return out


def pin(s: State, kind: str) -> str:
    """Start a run. One that cannot start is saved too, as failed, with its reason."""
    if s.newest and s.newest["status"] == "running" and s.newest["kind"] not in KINDS:
        raise Stop(f"run {s.newest['run_id']} ({s.newest['kind']}) is still going. Finish it first")
    st, kind = s.host.settings, "improve_latency" if s.picked else kind
    run = {"run_id": f"{datetime.datetime.now(datetime.timezone.utc):%Y%m%d%H%M%S}_{secrets.token_hex(3)}", "kind": kind, "target": st["target"],
           "loop_version": loop.loop_version(), **{k: st.get(k) for k in PRICES}, "status": "running", "started_at": now(),
           "goal": (s.first or {}).get("goal") or (st.get("speed") or {}).get("goal") or GOALS[0]}      # a table is decided by the goal it was picked for
    try:
        if run["goal"] not in GOALS:
            raise Stop(f'`goal` under [speed] is {run["goal"]!r}. It is "faster" or "cost", and "faster" when it is not set')
        if s.place.version and kind == "improve_latency":
            raise Stop(f"[speed] in loop.toml names version {s.place.version}. A table is measured on the version a person publishes next, so "
                       f"improve_latency needs the latest one: take `version` out. measure_latency can time one version")
        # A picked table is only timed, which asks for no place. Nor does a run that measures, until somebody has chosen one.
        if not s.picked and (kind == "improve_latency" or (st.get("speed") or {}).get("store")):
            kept(s)
        if kind == "improve_latency" and not s.picked:
            no_draft_left(s, "run `next` again")
        got = s.place.status()
        run.update(base_model_version=got["sourceContentSha"], served_version=got.get("versionId"))
        if kind == "improve_latency" and not run["served_version"]:
            raise Stop(f"{s.place.said} has no published version. A table is measured by timing the version before it and the version with it, "
                       f"so [speed] has to name a place that serves published versions")
        with contextlib.suppress(publisher_client.CannotAsk):
            run["server_version"] = s.place.served.server().get("version")
        if s.picked:     # the same queries as before the tables
            ids, more, said = list(s.changes(s.picked[0])), 0, ""
        else:
            (found, said), top = read_queries(s), (st.get("speed") or {}).get("top") or TOP
            why = picked_to_time(found, top)
            ids, more = list(why), len(found) - len(why)
            said = "".join(f"\n  {q}: {why[q]}  {query_said(r, 110)}" for q in why for r in found if r["query_id"] == q) + said
            s.host.load("query", [{**{k: v for k, v in q.items() if k != "ms"}, "source_name": (s.queries.get(q["query_id"]) or {}).get("source_name")}
                                  for q in found if q["query_id"] in why])
    except Stop as e:
        s.host.load("run", [{**run, "status": "failed", "stop_reason": str(e), "ended_at": now()}])
        raise
    s.host.load("run", [{**run, "query_ids": json.dumps(ids)},     # an earlier run that waited goes on in this one
                        *({**r, "status": "ended", "stop_reason": f"{str(r['stop_reason']).rstrip('.')}. Run {run['run_id']} goes on from here"}
                          for r in s.runs if r["status"] == "waiting_for_person")])
    return (f"Run {run['run_id']} started: {len(ids)} queries on {s.place.said}" + (f" ({more} more are left out)" if more else "")
            + (f", to measure {tables_said(s.picked)}, picked in run {s.first['run_id']}. Each is timed on the version before too." if s.picked else ".") + said)


def time_queries(s: State) -> str:
    """Time the queries that have no time yet, three times each, after a call that is not counted. For a published table
    the version before it and the one with it take turns. A run that is cut short goes on from the calls that are saved,
    in the middle of a query too."""
    r, left, sides, first = s.run, s.untimed(), dict(s.sides()), s.first
    ran, done, late = s.times(first["run_id"]) if first else {}, [], False
    if first and first["served_version"] == r["served_version"]:
        return end(s, f"the model changed and its version is still {r['served_version']}, so the model without the table can no longer be timed. "
                      f"Publish the table as a new version", "waiting_for_person")
    new: dict[str, Rows] = {"query": [], "query_time": []}         # not saved yet
    saved, took = time.monotonic(), s.host.save_s

    def save() -> None:
        nonlocal saved, took
        began = time.monotonic()
        s.host.load_all(new)
        new.update(query=[], query_time=[])
        saved = time.monotonic()
        took = saved - began
    try:
        for qid, needs in left.items():
            warm: dict[str, Row] = {}
            while needs:
                model = min(needs, key=lambda m: needs[m])      # the one with fewer calls, and the older one first
                calls, source = time_call(s, s.queries[qid], sides[model], needs[model], warm if len(sides) == 1 else None)
                error = calls[0]["error"]
                if first and error not in (None, CACHED) and model == first["base_model_version"] and not error.startswith("timed out") \
                        and middle(ran.get(qid) or [], "ms") is not None:
                    return end(s, f"{qid} ran on version {first['served_version']} before the publish and fails there now, so there is nothing to "
                                  f"compare the table with: {error}. Is that version still published?", "waiting_for_person")
                if s.place.model() != r["base_model_version"]:
                    return end(s, "the model served there changed while the queries were timed", "failed")
                if source and not needs[model]:
                    new["query"] = [q for q in new["query"] if q["query_id"] != qid] + [{**s.queries[qid], "source_name": source}]
                new["query_time"] += [{**x, "run_id": r["run_id"], "query_id": qid, "model_version": model, "repeat_n": needs[model] + n} for n, x in enumerate(calls, 1)]
                needs[model] += len(calls)
                if error or needs[model] >= s.most[qid]:
                    del needs[model]
                if time.monotonic() - saved >= max(loop_agents.SAVE_EVERY * took, SAVE_S if needs else 0):
                    save()
            done.append(qid)
    except Later:
        late = True
    finally:
        if new["query_time"]:
            save()
    times = s.times(r["run_id"], r["base_model_version"])
    said = [f"  {q}  {next((x['error'] for x in times[q] if x['error']), None) or ms_said(middle(times[q], 'ms'))}" for q in done]
    if not late and not any(middle(x, "ms") or at_least(x) for x in s.times(r["run_id"]).values()):
        return end(s, "no query ran:\n" + "\n".join(said), "failed")
    if not late:
        list_prices(s)
    return f"Timed {len(done)} queries." + (f" {len(left) - len(done)} still to time." if late else "") + "\n" + "\n".join(said)


def list_prices(s: State) -> None:
    """On BigQuery, a price that nobody set is its list price, once the queries have run and show where they ran. A set price
    stays, and no other database has a price that is the same for everybody."""
    r, tib = s.run, costmodel.LIST_PRICES["usd_per_tib_scanned"]
    lacks = {**({"usd_per_tib": tib} if r["usd_per_tib"] is None and r["usd_per_compute_hour"] is None else {}),
             **({"store_usd_per_gb_month": costmodel.LIST_PRICES["usd_per_gb_month"]} if r["store_usd_per_gb_month"] is None
                and (s.host.settings.get("speed") or {}).get("store") == "warehouse" else {})}
    if lacks and on_bigquery(s, s.times(r["run_id"])):
        s.host.load("run", [{**r, **lacks}])


# What reconcile_jobs.py reads of a timed call.
CALL_KEYS = ("query", "modelPath", "givens", "error", "correlation_ids", "warmup_correlation_id", "cost_bytes_calls")


def time_call(s: State, q: Row, version: str | None, n: int, warm: dict[str, Row] | None) -> tuple[Rows, str | None]:
    """One timed call of a query after one that is not counted, as query_time rows, and the source it reads. When
    one version is timed, `warm` keeps the uncounted call for the calls after it, and it is not sent again. The first pair of a turn always gives a time: when
    no second call fits in the turn, the first one is taken, a failed one too. A later pair that does not fit is left to the next turn."""
    calls: Rows = []
    first, resent = not s.clock.sent, not warm

    def send(*a: Any, **k: Any) -> Row:
        if warm and not calls:
            calls.append(warm["call"])
            return calls[0]
        mine = calls[0] if first and calls else None
        try:
            if calls and s.clock.left() < calls[0]["took_s"]:
                raise Later()
            calls.append(s.clock.call(lambda limit: s.place.send(*a, **{**k, "timeout": limit}), QUERY_S))
        except Later:
            if mine is None:
                raise
            calls.append(mine)
        return calls[-1]
    at = argparse.Namespace(publisher=s.place.publisher, environment=s.place.environment, package=s.place.package, timeout=QUERY_S,
                            repeats=1, cold=True)      # cold: the warehouse's cached results answer none of them
    try:
        got = measure_replay.time_one({"qid": f"{q['query_id']}-{n}", "query": q["query_text"], "givens": json.loads(q["givens"] or "null"),
                                       "modelPath": q["model_path"]}, at, version, timed_query=send, compiled_sql=lambda *a, **k: (None, None))
    except SystemExit as e:
        raise Stop(f"{s.place.said} could not be asked: {e}") from e
    keep_calls(s, {**{k: got.get(k) for k in CALL_KEYS}, "qid": f"{got['qid']} {(version or '')[:12]}".strip(),
                   "call_log": got["call_log"] if resent else got["call_log"][1:]})     # the uncounted call was sent, and kept, before
    if warm is not None and not warm and not calls[0]["error"]:
        warm["call"] = calls[0]
    return [{k: v for k, v in x.items() if k != "cached"} for x in time_rows(got, calls[-1]["took_s"])], got.get("source")


def calls_file(host: Any, run_id: str) -> pathlib.Path:
    """Where a run's timed calls are kept, beside loop.toml: what reconcile_jobs.py compares with BigQuery's own job log."""
    return host.folder / f"calls-{run_id}.jsonl"


def keep_calls(s: State, row: Row) -> None:
    with calls_file(s.host, s.run["run_id"]).open("a") as f:
        f.write(json.dumps(row) + "\n")


def time_rows(row: Row, took_s: float = 0) -> Rows:
    """One timed query as query_time rows. Rows that differ from one call to the next, or were cut off, have no hash."""
    said = row.get("served_by") or next(({"tableId": c["table_id"]} for c in row["call_log"] if c["table_id"]), {})
    if said.get("kind") == "extract" and said.get("extracts"):      # a copy in managed storage has no table id: it is known by where it is kept
        said = {**said, "tableId": said["extracts"][0].get("target")}
    by = json.dumps({"tableId": said["tableId"], "kind": said.get("kind"), "source": said.get("sourceName"), "grain": said.get("grain")}) \
        if said.get("tableId") else None
    empty = dict.fromkeys(("ms", "bytes", "rows_hash", "served_from"))
    if row["error"]:
        late = measure_replay.timed_out(row) or row["error"].startswith(("HTTP 408", "HTTP 504"))
        return [{**empty, "answered_by": by, "error": (f"timed out after {took_s:.0f} s: " if late else "") + row["error"]}]
    if row.get("result_cache") == "every call":
        return [{**empty, "answered_by": by, "cached": True, "error": CACHED}]
    table = speed_rules.answered_from(row) == "table" and row["table_time"] is not False
    same = {"served_from": "stored_table" if table else "database", "answered_by": by if table else None, "error": None,
            "rows_hash": None if row["unstable_rows"] or row["rows_capped"] else row["rows_sha"]}
    calls = [{"ms": c["ms"] if c["ms"] is not None else c["round_trip_ms"], "bytes": c["bytes"]} for c in row["call_log"] if c["role"] == "timed"]
    if row.get("result_cache"):     # only the first call ran the query
        calls = [{"ms": row["median_ms"], "bytes": row["query_cost_bytes"]}]
    return [{**c, **same} for c in calls]


def table_read(times: dict[str, Rows], bigquery: bool = False) -> float:
    """How long a small stored table is predicted to take. The simulator's 40 ms was measured on a hosted warehouse. A
    server that answers a query faster than that is taken to read a small table as fast as its fastest query. On BigQuery
    even a tiny query takes several hundred ms, so there it is the fastest query, and at most BIGQUERY_MS."""
    here = [ms for ms in (middle(x, "ms") for x in times.values()) if ms is not None]
    if bigquery:
        return max(1.0, min([BIGQUERY_MS, *here]))
    return max(1.0, min([simulate.config.BUILTIN["performance", "table_read_ms"], *here]))


def managed_read(s: State, times: dict[str, Rows]) -> tuple[float, str]:
    """How long a small copy in managed storage is predicted to take, and how that is known: what a copy took in this run when
    one answered, else MANAGED_MS."""
    here = [ms for rows in times.values() if any((json.loads(x["answered_by"] or "null") or {}).get("kind") == "extract" for x in rows)
            and (ms := middle(rows, "ms")) is not None]
    if here:
        return statistics.median(here), f"what the {len(here)} of these queries that a copy already answers took in this run"
    ms, first, how = MANAGED_MS[simulate.local_server(s.place.publisher)]
    return ms, f"{how}. Its first read after a build or a server start is another matter: about {ms_said(first)}"


def on_bigquery(s: State, times: dict[str, Rows]) -> bool:
    """Whether the queries run on BigQuery. A server that does not list its connections still says the bytes a query read, and
    of the databases it can use only BigQuery gives those."""
    return any(x["bytes"] is not None for rows in times.values() for x in rows) or s.place.bigquery(s.host.repo)


def no_rows(text: str) -> list[str]:
    """A query in forms that find no rows, so that the server says at once what it groups and filters by."""
    at_source = measure_replay.SOURCE_RUN.sub(lambda m: f"{m[1]}{m[2]} extend {{ where: false }}{m[3]}", text, count=1)
    return [x for x in (at_source, f"{text.rstrip()} + {{ where: false }}") if x != text]


class Asked:
    """What the proposing step asks the served model, each reply kept in a file beside loop.toml as it comes. The step
    saves its rows only at its end, so one that is cut short starts over: it then reads these and asks only the rest.
    The file is on this computer only. On another one every query is sent once more."""

    def __init__(self, s: State):
        self.place, self.file, self.clock = s.place, s.host.folder / f"asked-{s.run['run_id']}.json", s.clock
        self.version, self.sources = s.run["served_version"], None
        try:
            self.known = json.loads(self.file.read_text())
        except (OSError, ValueError):
            self.known = {}

    def file_of(self, source: str, first: str) -> str | None:
        """The model file to ask about a source: `first` when it can read it, else one that can, else None. `first` too
        when the server does not say."""
        if self.sources is None:
            self.sources = self.place.sources(self.version) or {}
        able = [f for f, names in sorted(self.sources.items()) if source in names]
        return first if first in able or not self.sources else next(iter(able), None)

    def send(self, _publisher: Any, _environment: Any, _package: Any, model: str, malloy: str, givens: Any = None, version: str | None = None,
             sign_in: str = "", most: float = 0) -> Row:
        """One query, as measure_replay.timed_query sends it, always to this loop's place. Only the first row is kept."""
        at, key = self.place, json.dumps([model, malloy, givens, version])
        if key not in self.known:
            got = self.clock.call(lambda limit: at.send(at.publisher, at.environment, at.package, model, malloy, timeout=limit, givens=givens,
                                                        version=version), most or min(COUNT_S, QUERY_S))
            said = {"error": got["error"], "rows": got["rows"][:1], "n_rows": len(got["rows"]), "path": got["path"]}
            if got["error"] and not own_failure(got):
                return said         # the server was away: ask again another time
            self.known[key] = said
            new = self.file.with_suffix(".new")
            new.write_text(json.dumps(self.known))
            new.replace(self.file)
        return self.known[key]


def simulated(s: State, times: dict[str, Rows]) -> dict[str, Any]:
    """simulate.py over the saved times. Each query is sent once more, for what it groups and filters by. One that timed
    out counts with the time it took at least, and is sent in a form that reads no rows."""
    rows, at, version, asked, unread = [], s.place, s.run["served_version"], Asked(s), []
    for qid, mine in times.items():
        q, slow, got = s.queries[qid], at_least(mine) if middle(mine, "ms") is None else None, {"error": "not timed"}
        for text in no_rows(q["query_text"]) if slow else [q["query_text"]] if middle(mine, "ms") is not None else []:
            got = asked.send(None, None, None, q["model_path"], text, givens=json.loads(q["givens"] or "null"), version=version, most=QUERY_S)
            if not got["error"]:
                break
        if got["error"]:        # not timed, or it fails: no table is predicted for it, and a copy must not break it either
            unread.append({"qid": qid, "query": q["query_text"], "modelPath": q["model_path"], "source": q["source_name"]})
            continue
        shape = measure_replay.shape(got["path"])
        rows.append({"qid": qid, "query": q["query_text"], "givens": json.loads(q["givens"] or "null"), "modelPath": q["model_path"],
                     "count": q["runs_per_day"] or 1, "rank": q["runs_per_day"] or 1, "source": (shape or {}).get("sourceName") or q["source_name"],
                     "error": None, "median_ms": slow or middle(mine, "ms"), "query_cost_bytes": middle(mine, "bytes"), "n_rows": None if slow else got["n_rows"],
                     "shape": shape, "served_by": measure_replay.served_by(got["path"]), "skipped": measure_replay.skipped(got["path"])})
    try:
        here = s.host.settings
        ask = (lambda tables: loop_tables.refused_measures(here, s.host.repo, tables)) if simulate.local_server(here["publisher"]) else None
        managed = kept(s)["store"] == "managed"
        sim = simulate.predict(rows, s.host.repo, here["model_path"], at.publisher, at.environment, at.package, version, at.sign_in, ask,
                               managed_read(s, times)[0] if managed else table_read(times, on_bigquery(s, times)), asked.send, asked.file_of,
                               "managed" if managed else "warehouse", unread)
        return {**sim, "shapes": {x["qid"]: x["shape"] for x in rows}}
    except (Stop, Later):
        raise
    except (SystemExit, Exception) as e:  # noqa: BLE001
        s.place.status()        # a server that is down stops here, and can be asked again
        raise Unreadable(f"what a table would do could not be worked out: {type(e).__name__}: {e}") from e


def table_said(t: dict[str, Any]) -> str:
    """One table in words that are enough to write it from."""
    if t["kind"] == "rollup":
        return f"a rollup of {t['source']} by {', '.join(t['grain']) or 'nothing'}, holding {', '.join(t['measures'])}"
    if t["kind"] == "materialized":
        return f"a stored copy of {t['source']}"
    if t["kind"] == "extract":
        return (f"a copy of {t['source']}" if t["form"] == "source" else f"the result of the {t['form']} "
                + (f"{t['source']}.{t['view']}" if t["form"] == "view" else t["view"])) + ", in managed storage"
    return f"the result of the view {t['source']}.{t['view']}" if t.get("form") == "view" else f"the result of the query {t['view']}"


def base_of(change: Row, least: dict[str, float]) -> float | None:
    """A query's time now, or for one that timed out the time it took at least."""
    return change["base_ms"] if change["base_ms"] is not None else least.get(change["query_id"])


def helps(change: Row, least: dict[str, float]) -> bool:
    """Whether a table is predicted to make this query clearly faster."""
    now_ = base_of(change, least)
    return None not in (now_, change["predicted_ms"]) and speed_rules.speed(now_, change["predicted_ms"]) == "faster"


def limits(times: dict[str, Rows]) -> dict[str, float]:
    """The queries that timed out, and the milliseconds each took at least."""
    return {q: ms for q, ms in ((q, at_least(x)) for q, x in times.items()) if ms is not None}


def key_check(s: State) -> Any:
    """A test of a join, as the server makes it at a build: is its key unique in the joined source? Asked of the served
    model once for each join. False when it repeats, and when that cannot be asked."""
    code, known, asked = simulate.rules.code_only(simulate.model_text(s.host.repo)), {}, Asked(s)

    def unique(join: str, on: str) -> bool:
        key = re.search(rf'\b{join}\.[`"]?(\w+)', on)
        name = re.sub(r"_\d+$", "", join)
        # `name is other with ...` reads `other`. A join with no `is` reads the source of its own name.
        reads = {(m[2], m[3]) for m in re.finditer(rf"(\bsource:\s*)?\b{name}\s+is\s+(\w+)\s*(with\b|on\b)?", code) if not m[1]}
        joined, plain = reads.pop() if len(reads) == 1 else (name, not reads)
        if not key or not plain or on.count("=") != 1:
            return False
        if (joined, key[1]) not in known:
            file = asked.file_of(joined, s.host.settings["model_path"])
            got = {"error": "no model file can read it"} if not file else asked.send(None, None, None, file,
                             f"run: {joined} -> {{ group_by: k is `{key[1]}`; where: `{key[1]}` is not null; aggregate: n is count(); "
                             f"having: n > 1; limit: 1 }}", version=s.run["served_version"])
            known[joined, key[1]] = not got["error"] and not got["rows"]
        return known[joined, key[1]]
    return unique


def compare_rows(s: State, results: dict[str, Row], old: str, new: str, until: float) -> None:
    """Whether each query returns the same rows on the two versions, from the rows themselves. A hash cannot tell rounding
    from another answer, nor see the order, so every query is asked again but those the table did not answer whose hashes
    are equal. No call goes on after `until`: a query that is not reached by then was not read, and the step still ends."""
    def rows(q: Row, version: str) -> Rows | None:
        left = until - time.monotonic()
        got = s.place.ask(q, version, min(left, QUERY_S)) if left > 0 else {"error": "no time left"}
        return None if got["error"] or got["rowsCapped"] else got["rows"]

    todo = [q for q, r in results.items() if not r.get("late") and not r["broke"] and None not in (r["base_ms"], r["candidate_ms"])
            and (r["table"] or r["same_rows"] is not True)]
    for qid in sorted(todo, key=lambda q: (False, None, True).index(results[q]["same_rows"])):
        r, q, pair, itself, found = results[qid], s.queries[qid], None, None, {"said": None, "largest": 0}
        was = rows(q, old)
        got = rows(q, new) if was is not None else None
        if got is not None:
            try:
                found = same_rows.compare(was, got, lambda: s.place.ordered_by(q, new, until - time.monotonic()))
                pair = found["same"]
            except Stop as e:       # the order differs, and nothing says whether it may
                pair, found = False, {"said": str(e), "largest": 0}
            if not pair or r["same_rows"] is None:
                again = rows(q, old)
                itself = None if again is None else same_rows.compare(was, again, lambda: [])["same"]
        says = same_rows.verdict(r["same_rows"], pair, itself)
        r.update(same_rows={"same": True, "different": False}.get(says), unread=says == "unread",
                 differ=found["said"] if pair is False and says in ("different", "unread") else None,
                 rounding=(found["largest"], found["said"]) if says == "same" and pair and found["largest"] else None)


def propose(s: State) -> str:
    """Each table that would answer a query, one table an option, with its prediction. Nothing is built.
    Which tables are listed comes from what the queries group by and not from their times, so the same queries give the
    same list. A table the draft's server says it would not build is not listed. Only a query the table is sure to answer has a
    prediction: one that waits on what the build finds is named under `may` and counts for nothing. One that is not predicted to help is listed
    after those that are, with the reason. The set to take together is put from these tables' own predictions
    (suggested). With the goal cost a table helps when a day costs less with it, and the list is ordered by that. The simulator's own best set is left out: it is searched for by time, and one slow moment gives another set."""
    r, times, found, planned, unnamed = s.run, s.times(s.run["run_id"]), [], [], []
    least, changed = limits(times), "the model served there changed while the tables were worked out"
    if s.place.model() != r["base_model_version"]:      # the replies kept so far are the old model's
        return end(s, changed, "failed")
    if not (s.host.settings.get("speed") or {}).get("store"):       # a run that measures, and nobody has chosen a place yet
        return end(s, "the queries are timed, and no table is proposed. To see which tables would help, a person first chooses where "
                      f"stored tables are kept. {choice_said(s)[1]}")
    keep, sim = kept(s), simulated(s, times)
    managed, dataset = keep["store"] == "managed", keep["store_in"]
    cost = r["goal"] == "cost"

    def gains(q: str, p: Row) -> bool:
        """Whether a table that answers this query so is worth a person's time, by the goal of the run."""
        now_, read = middle(times[q], "ms") or least[q], middle(times[q], "bytes")
        return speed_rules.speed(now_, p["predicted_ms"]) == "faster" or cost and None not in (read, p["bytes"]) and p["bytes"] < read
    given, needs = loop_tables.given_views(s.host.repo), {}     # needs: the queries by what keeps them from a rollup
    for o in sim["options"]:
        if len(o.get("tables") or []) != 1 or not o["feasible"] or o["changes_shape"]:
            continue
        served = {p["qid"]: p for p in sim["predictions"] if p["option"] == o["option"] and p["covered"] and not p["cannot_tell"]
                  and p.get("method") != simulate.ALREADY}       # a query that a table answers today is not this table's
        [t] = o["tables"]
        if served and t["kind"] == "rollup":
            theirs = loop_tables.not_declared(s.host.repo, t)
            for q, p in [*served.items()]:
                view = loop_tables.called(s.queries[q]["query_text"])
                if not theirs and view not in given:
                    continue
                del served[q]
                if gains(q, p):
                    for kind, name, what in (("view", view, given.get(view)), *(("source" if sure else "unsure", t["source"], [m for m in theirs if theirs[m] == sure]) for sure in (True, False))):
                        if what:
                            ids, all_of = needs.setdefault((kind, name), (set(), set()))
                            ids.add(q)
                            all_of.update(what)
        if served:
            planned.append((o, served))
    if managed:     # the simulator's result of a view or a query, kept in managed storage, is an extract on it
        planned = [({**o, "tables": [{**t, "kind": "extract", "fresh_for": keep["fresh_for"]} for t in o["tables"]]}, x) for o, x in planned]
    if dataset:
        planned = [({**o, "tables": [{**t, "stored_as": loop_tables.stored_as(dataset, s.place.environment, s.place.package, t)} for t in o["tables"]]}, x) for o, x in planned]
    said, refused, built, why_none, homeless, no_gain = NOT_LOCAL, [], [o["tables"][0] for o, _ in planned], {}, [], 0
    if planned and not managed and not simulate.local_server(s.host.settings["publisher"]) and not dataset and on_bigquery(s, times):
        built, why_none = [None] * len(planned), dict.fromkeys(range(len(planned)), "needs_qualified_name")
    elif planned and simulate.local_server(s.host.settings["publisher"]):
        built, said, why_none = loop_tables.would_build(s.host.settings, s.host.repo, built)
    unique = key_check(s)
    for n, ((o, served), table) in enumerate(zip(planned, built)):
        title = table_said(o["tables"][0])
        if table is None and loop_tables.NO_DATASET.search(why_none.get(n, "")):
            now_ = {q: middle(times[q], "ms") or least[q] for q in served}
            faster = {q: p["predicted_ms"] for q, p in served.items() if gains(q, p)}
            if not faster:
                no_gain += 1
            else:
                homeless.append((-sum((now_[q] - ms) * (s.queries[q]["runs_per_day"] or 1) for q, ms in faster.items()), title + ": " + ", ".join(
                    f"{q} ({'at least ' if q in least else ''}{ms_said(now_[q])} now, {ms_said(ms)} predicted)" for q, ms in sorted(faster.items()))))
            continue
        if table is None and "extract-table-unqualified" in why_none.get(n, ""):        # only a change to the model's text would let it be built
            unnamed.append(f"{title} cannot be kept until the model names the table it reads in full, which is a change for a person to approve "
                           f"({loop.clip(why_none[n], 300)})")
            continue
        if table is None:
            refused.append(f"{title} ({loop.clip(why_none.get(n, 'no reason given'), 400)})")
            continue
        reach = {q: loop_tables.answers(table, sim["shapes"][q] or {}, unique) if table["kind"] == "rollup" else "yes" for q in served}
        hoped, may = served, sorted(q for q in served if reach[q] == "may")
        unsure = sorted(o["tables"][0].get("unsure") or {})      # of a copy: the queries that may be refused under it
        served = {q: p for q, p in served.items() if reach[q] == "yes"}
        changes = [{"query_id": q, "base_ms": middle(x, "ms"), "base_bytes": middle(x, "bytes"), "move": "not_measured",
                    "predicted_ms": served[q]["predicted_ms"] if q in served else None,
                    "predicted_bytes": served[q]["bytes"] if q in served else None} for q, x in times.items()]
        if served or may or unsure:       # first what is sure to help, then what may, then the rest
            maybe = any(gains(q, hoped[q]) for q in may)
            o = {**{k: o.get(k) for k in ("stored_bytes", "build_bytes", "build_ms", "tables")},
                 "refreshes_per_day": due_per_day(keep["fresh_for"]) if managed else o["refreshes_per_day"]}
            saves = day(s, changes)["amount"] - day(s, changes, [(o, changes)], managed)["amount"] if cost else 0
            sure = saves > 0 if cost else any(helps(x, least) for x in changes)
            found.append((0 if sure else 1 if maybe else 2, -saves if cost else -sum(s.queries[q]["runs_per_day"] or 1 for q in served), title, o, changes, may or unsure))
    if s.place.model() != r["base_model_version"]:
        return end(s, changed, "failed")
    found.sort(key=lambda x: x[:3])
    refused.sort()
    helped = {x["query_id"] for f in found for x in f[4] if helps(x, least)}
    waits = [model_said(kind, name, ids - helped, what) for (kind, name), (ids, what) in sorted(needs.items()) if ids - helped] + unnamed
    if managed:     # what one line cannot keep there, and why
        large = sorted({f"{table_said({**t, 'kind': 'extract'})}: {p['cannot_tell']}" for o in sim["options"] if len(o.get("tables") or []) == 1
                        for t in o["tables"] for p in sim["predictions"] if p["option"] == o["option"] and p["covered"] and p["cannot_tell"]})
        failing = sorted({f"{table_said({**t, 'kind': 'extract'})}: {o['queries_failing']} of these queries would fail, since a copy is never answered live"
                          for o in sim["options"] if len(o.get("tables") or []) == 1 and o.get("queries_failing") for t in o["tables"]})
        waits += [loop.clip(x, 400) for x in [*failing, *large, *sim["result_skips"]][:OPTIONS]]
    homeless.sort()
    no_place = no_place_said([x[1] for x in homeless], dataset, next((x for x in why_none.values() if loop_tables.NO_DATASET.search(x)), ""),
                             read_said(s, times), no_gain, keep["where"])
    if no_place and all(x[0] == 2 for x in found):
        return end(s, ". ".join([no_place, *waits]))
    dear = "" if managed else no_table_said(s, times, {q for f in found for q in [x["query_id"] for x in f[4] if x["predicted_ms"] is not None] + f[5]}
                                            | {q for ids, _ in needs.values() for q in ids}, sim["result_skips"])
    if all(x[0] == 2 for x in found):
        d = day(s, [{"query_id": q, "base_ms": middle(x, "ms"), "base_bytes": middle(x, "bytes")} for q, x in times.items()])
        if cost and len(d["left_out"]) == len(times):
            return end(s, f"nothing to do: what a day of these {len(times)} queries costs is not known, since the server does not say "
                          f"{'how many bytes they read' if d['unit'] == 'bytes' else 'how long they take'}")
        why = sorted({p["why_not"] for p in sim["predictions"] if p["why_not"] and p["option"] != "baseline"}) + ([] if managed else sim["result_skips"])
        return end(s, (f"nothing to do: no table is predicted to lower what a day of these {len(times)} queries costs{uncounted(s, {**d, 'unknown': []})}. " if cost else
                       f"nothing to do: no table is predicted to make any of these {len(times)} queries clearly faster. ")
                   + (f"Would answer some, and not {'at a lower cost' if cost else 'clearly faster'}: {'; '.join(x[2] for x in found)}. " if found else "")
                   + (f"{no_gain} that would need a dataset would not be clearly faster either. " if no_gain else "")
                   + (f"Left out, because the server would not build them, or could not be asked: {'; '.join(refused[:5])}. " if refused else "")
                   + "; ".join([*waits, *why[:3]]))
    offers, rows = [], []
    for n, (_, _, title, o, changes, may) in enumerate(found[:OPTIONS], 1):
        key, [t] = {"run_id": r["run_id"], "candidate_n": n}, o["tables"]
        slow = {x["query_id"]: least[x["query_id"]] for x in changes if x["base_ms"] is None and x["query_id"] in least and (x["predicted_ms"] is not None or x["query_id"] in may)}
        offers.append({**key, "kind": "table", "base_model_version": r["base_model_version"], "title": title, "table_source": t["source"],
                       "table_spec": json.dumps({**{k: t[k] for k in SPEC if t.get(k)}, **({"may": may} if may else {}),
                                              **({"at_least_ms": slow} if slow else {})}), "stored_bytes": o["stored_bytes"],
                       **{k: o[k] for k in ("build_bytes", "build_ms", "refreshes_per_day")}})
        rows += [{**key, **c} for c in changes]
    out = ([f"{no_place}."] if no_place else []) + ([f"Not listed, because the server would not build them, or could not be asked: {'; '.join(refused)}."] if refused else []) \
        + ([f"For the person to know, and nothing to pick: {'; '.join(waits)}."] if waits else []) + ([f"Tell them: {said}."] if said else [])
    if r["kind"] == "measure_latency":
        s.host.load_all({"query_change": rows, "candidate": offers})
        s = State(s.host)
        mine = [c for c in s.options if c["run_id"] == r["run_id"]]
        told = end(s, f"{len(offers)} tables are proposed, and nothing was built. {set_said(s, mine).rstrip('.')}{dear}"
                   + "".join(f". {x}" for x in [*([no_place] if no_place else []), *waits]))
        return "\n".join([told, "", *(x for c in suggested(s, mine) or mine[:1] for x in option_said(s, c)), read_said(s, times), *out])
    s.host.load_all({"query_change": rows, "candidate": offers,
                     "run": [ended(r, "waiting_for_person", f"a person picks from {len(offers)} tables, or none")]})
    s = State(s.host)       # the sets are worked out from the saved rows, and the results page shows them from the run's reason
    save_run(s, "waiting_for_person", f"a person picks from {len(offers)} tables, or none. {set_said(s).rstrip('.')}{dear}")
    left = [x[2] for x in found[OPTIONS:]]
    return (ask_pick(State(s.host)) + (f"\nNot listed, for room: {'; '.join(left)}." if left else "")
            + "".join(f"\n{x}" for x in out))


def no_place_said(tables: list[str], dataset: str | None, reason: str, predicted: str, no_gain: int, set_where: str) -> str:
    """The tables that would help and have no place to be stored, or "". None of them is offered.
    The results page reads the opening, "the dataset ... cannot be used", what follows "a new run." and the list after "The tables: ".
    It says who has to choose in words of its own, and shows this text, up to the list, in a fold."""
    if not tables:
        return ""
    place = f"the dataset {dataset} cannot be used" if dataset else "no place to store it is set, and on this warehouse a table needs a dataset"
    server = f" The server says: {loop.clip(reason, 400).rstrip('.')}." if dataset else ""
    more = f"; and {len(tables) - OPTIONS} more" if len(tables) > OPTIONS else ""
    others = f" {no_gain} {'others' if no_gain > 1 else 'other'} would not be clearly faster." if no_gain else ""
    # What a person has to do comes before the long parts: a page may show only the first 400 characters.
    return (f"{len(tables)} {'tables' if len(tables) > 1 else 'table'} would help, and none can be picked. Not checked by the server: {place}. "
            f"A person has to name one that the connection may write to, as `store_in` {set_where}. "
            f"Then start a new run.{server} {predicted}{others} The tables: {'; '.join(tables[:OPTIONS])}{more}")


def model_said(kind: str, name: str, ids: set[str], what: set[str]) -> str:
    """Queries that only a change to the model could help. This loop writes no such change, so it promises no time."""
    ids, what = f"({', '.join(sorted(ids))})", sorted(what)
    if kind == "view":
        return f"{name.split('.')[1]} {ids} cannot use a stored table made for it while {', '.join(what)} is read inside the view"
    if kind == "unsure":
        return f"this script could not tell where {', '.join(what)} is declared, so it offers no rollup for the queries on {name} {ids}"
    return (f"queries on {name} {ids} cannot use a rollup while {', '.join(what)} {'are' if len(what) > 1 else 'is'} not declared on {name} itself: "
            f"a rollup answers only the source it is written on")


def built(s: State, c: Row, ids: set[str]) -> Row:
    """What the last build of a table read and how long it took, as the server that built it says. Null when it does not."""
    out, at = {"build_bytes": None, "build_ms": None}, json.loads(c["table_spec"]).get("stored_as")
    with contextlib.suppress(publisher_client.CannotAsk, AttributeError, TypeError):
        runs = s.place.served.get("/materializations?" + urllib.parse.urlencode({"versionId": s.run["served_version"]}))
        for r in sorted(runs, key=lambda r: r.get("completedAt") or ""):
            for key, x in ((r.get("manifest") or {}).get("entries") or {}).items():
                if (key in ids or at and x.get("physicalTableName") == at) and x.get("buildDurationMs") is not None:
                    out = {"build_bytes": x.get("queryCostBytes"), "build_ms": x["buildDurationMs"]}
    return out


NOT_ITS = {"candidate_ms": None, "candidate_bytes": None, "same_rows": None, "move": "not_measured"}


def confirm(s: State) -> str:
    """The queries without the picked tables and with them, beside what was predicted; then for each table, keep it or go back.
    Every query is timed once for all of them, and each table is judged on the queries it answered."""
    r, until, specs = s.run, time.monotonic() + STEP_S, {c["candidate_n"]: json.loads(c["table_spec"]) for c in s.picked}
    was = {c["candidate_n"]: s.changes(c) for c in s.picked}
    old, new = s.times(r["run_id"], s.picked[0]["base_model_version"]), s.times(r["run_id"], r["base_model_version"])
    before = [x for rows in old.values() for x in rows]
    mine = {n: answers_from(spec, before) for n, spec in specs.items()}
    unclear: dict[str, set[int]] = {}       # the queries of which the server did not say which picked table answered

    def answered(q: str) -> set[int]:
        """The picked tables that answered a query. When the reply fits several of them, it is the one whose view or named
        query the query calls by name, and none when that settles it for not one."""
        fit = {n for n in specs if any(mine[n](x["answered_by"]) for x in new[q])}
        named = {n for n in fit if loop_tables.calls(s.queries[q]["query_text"], specs[n])} if len(fit) > 1 else fit
        if len(named) != 1 and fit:
            unclear[q] = fit
        return named if len(named) == 1 else set()
    by = {q: answered(q) for q in new}
    no = {q: {n for n in specs if refused_by(specs[n], new[q])} for q in new}                           # and those it was refused for
    results = {q: query_result(old[q], new[q], lambda said: any(m(said) for m in mine.values())) for q in next(iter(was.values()))}
    compare_rows(s, results, s.first["served_version"], r["served_version"], until)
    paths: dict[str, list[str]] = {}

    def why_missed(q: str) -> str:
        if q not in paths:
            left = until - time.monotonic()
            path = s.place.ask(s.queries[q], r["served_version"], min(left, QUERY_S))["path"] if left > 0 else None
            paths[q] = [x.get("detail") or x["reason"] for x in measure_replay.skipped(path)]
        return loop.clip(paths[q][0], 300) if paths[q] else ""
    columns, rows, decisions = s.host.schema["query_change"]["columns"], [], []
    for c in s.picked:
        n = c["candidate_n"]
        theirs = {q: {**x, "table": n in by[q], "refused": x["broke"] and n in no[q], "other": bool((by[q] | no[q]) - {n}) and n not in by[q] | no[q],
                      "unclear": n in unclear.get(q, ())} for q, x in results.items()}
        paid = built(s, c, {json.loads(x["answered_by"])["tableId"] for q in new for x in new[q] if mine[n](x["answered_by"])})
        its = [{**was[n][q], "base_ms": x["base_ms"], "base_bytes": x["base_bytes"]} for q, x in theirs.items() if not x["other"]]
        first = [was[n][x["query_id"]] for x in its]
        with_it = [{**x, "move": theirs[x["query_id"]]["move"], "predicted_ms": theirs[x["query_id"]]["candidate_ms"] if theirs[x["query_id"]]["table"] else None,
                    "predicted_bytes": theirs[x["query_id"]]["candidate_bytes"]} for x in its]
        table = {**c, **{k: v for k, v in paid.items() if v is not None}}
        cost = day(s, its), day(s, with_it, [(table, with_it)], is_managed(c))
        billed = {"build_bytes" if cost[1]["unit"] == "bytes" else "build_ms", *(["build_ms"] if is_managed(c) else [])}
        verdict = decide(theirs, cost if r["goal"] == "cost" else None)
        if r["goal"] == "cost" or cost[0]["usd"]:
            verdict["reason"] += (f". A day of the queries it was timed on costs {cost_said(cost[0])} without it and {cost_said(cost[1])} with it, measured, its builds counted"
                                  + ("" if all(paid[k] is not None for k in billed) else f" as predicted, since the server does not say what they {'read' if paid['build_bytes'] is None and 'build_bytes' in billed else 'took'}")
                                  + f" (when it was picked: {cost_said(day(s, first))}, and {cost_said(day(s, first, [(c, first)], is_managed(c)))} predicted)")
            low, high = ([d["usd"][n] for d in cost] if cost[0]["usd"] and cost[1]["usd"] else (0, 0) for n in (0, 1))
            if low[1] < low[0] and high[1] > high[0] * (1 + 1e-9):
                verdict["reason"] += ". On a warehouse that runs these queries only, a day costs more with the table, not less: see the high figures"
            verdict["reason"] += uncounted(s, cost[1]).rstrip(".")
        missed: dict[str, list[str]] = {}       # the queries by the server's reason
        for q in [q for q, x in was[n].items() if x["predicted_ms"] is not None and not theirs[q]["table"] and not theirs[q]["broke"] and not theirs[q]["other"]]:
            missed.setdefault(why_missed(q), []).append(q)
        for why, qs in missed.items():
            verdict["reason"] += f". Predicted to use the table and did not: {', '.join(qs)}" + (f" ({why})" if why else "")
        mixed = sorted(q for q, fit in unclear.items() if n in fit)
        if mixed:
            verdict["reason"] += (f". A new table answered {', '.join(mixed)}, and the server did not say which of the picked ones, so it is a gain for none. "
                                  f"Tables this server cannot tell apart cannot be measured in one publish: publish them one at a time")
        # A query that another picked table answered says nothing of this one: its row keeps the times before, and no measurement.
        rows += [{**was[n][q], **{k: v for k, v in {**x, **(NOT_ITS if x["other"] else {})}.items() if k in columns}} for q, x in theirs.items()]
        decisions.append({**s.of(c), **verdict, **paid, "decided_at": now(), "decided_by": "script", "decided_in_run": r["run_id"]})
    s.host.load_all({"query_change": rows, "candidate": [{**c, "model_version": r["base_model_version"]} for c in s.picked], "decision": decisions})
    return end(State(s.host))


def end(s: State, why: str = "", status: str = "ended") -> str:
    if not why and s.confirmed:
        said = {"kept": "keep the table: ", "dropped": "go back: ", "waits": "not decided: "}
        found = [(c, s.of(c)) for c in s.confirmed]
        why = ". ".join((f"Table {c['candidate_n']}: " if len(found) > 1 else "") + said[d["result"]] + d["reason"].rstrip(".") for c, d in found)
        status = "ended" if all(d["result"] == "kept" for _, d in found) else "waiting_for_person"
        why += f". If no new timing can settle it, a person may: submit {SETTLE}" if any(d["result"] == "waits" for _, d in found) else ""
    save_run(s, status, why or "measured")
    s = State(s.host)
    return f"The run {'is over' if status in ('ended', 'failed') else 'waits for a person'}: {s.run['stop_reason']}.\n\n{summary(s)}" + (f"\n\n{go_back(s)}" if s.confirmed and dropped(s) else "")


def ended(r: Row, status: str, why: str) -> Row:
    return {**r, "status": status, "stop_reason": why, "ended_at": now(), "final_model_version": r["base_model_version"]}


def save_run(s: State, status: str, why: str) -> None:
    s.host.load("run", [ended(s.run, status, why)])


# ------------------------------------------------------------------ what a person and the agent are asked, and told

def go_back(s: State) -> str:
    gone = [spec_of(s, c) for c in dropped(s)]
    return (f"GO BACK. Take {'this line' if len(gone) == 1 else 'these lines'} out of the model in {s.host.settings['repo']} again, by hand, and have a "
            f"person publish that as a new version. Until then the served model still has {'the table' if len(gone) == 1 else 'these tables'}."
            + ("" if len(gone) == len(s.confirmed) else " The other tables of this publish stay.")
            + (f" {tables_said(s.picked).capitalize()} still {'waits' if len(s.picked) == 1 else 'wait'}: `next` times {'it' if len(s.picked) == 1 else 'them'} again "
               f"after that publish." if s.picked else "") + "\n\n"
            + "\n".join(f"  {loop_tables.line_of(t)}   before {where_said(t)}" for t in gone))


SETTLE = '{"reject": "what they said", "picked_by": "who"}, or the same with "keep"'


def ms_said(ms: float | None) -> str:
    return "not timed" if ms is None else f"{ms:,.0f} ms" if ms < 10_000 else f"{ms / 1000:,.1f} s"


def now_said(change: Row, least: dict[str, float]) -> str:
    late = change["base_ms"] is None and change["query_id"] in least
    return ("at least " if late else "") + ms_said(base_of(change, least))


def query_said(q: Row, most: int) -> str:
    """A query and the model file it is run on, which is often not the file `model_path` in loop.toml names."""
    return f"{loop.clip(q['query_text'], most)}  (on {q['model_path']})"


def bytes_said(n: float | None) -> str:
    return "bytes not known" if n is None else next(f"{n / d:,.1f} {u}" for u, d in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3), ("bytes", 1)) if n >= d or d == 1)


def change_said(r: Row, least: dict[str, float]) -> str:
    if None in (base_of(r, least), r["predicted_ms"]):
        return ""
    way = speed_rules.speed(base_of(r, least), r["predicted_ms"])
    return "no clear change" if way == "within" else f"{way}, so it may be refused" if way == "slower" else way


NO_TABLE, DEAR = ". No table is listed", 0.1       # the start of the text below, which the run's reason holds; and the share of a day from which a query is named


def no_table_said(s: State, times: dict[str, Rows], served: set[str], skips: list[str]) -> str:
    """Why a query that is a real part of the day, by the run's goal, has no table on the list. `skips`: simulate.py's `query: reason`."""
    why, unit = dict(x.split(": ", 1) for x in skips), "bytes" if s.run["goal"] == "cost" and all(middle(x, "bytes") is not None for x in times.values()) else "ms"
    part = {q: (middle(x, unit) or 0) * (s.queries[q]["runs_per_day"] or 1) for q, x in times.items()}
    dear = sorted((q for q in part if q in why and q not in served and part[q] >= DEAR * sum(part.values()) > 0), key=lambda q: -part[q])
    told = {q: "it gives one row, and the Publisher never reads a stored table for such a query" if why[q] == simulate.ONE_ROW_WHY
            else re.split(r", which a replay| \(", why[q])[0] for q in dear}
    return "".join(f"{NO_TABLE} for `{loop.clip(' '.join(s.queries[q]['query_text'].split()), 80)}`, {part[q] / sum(part.values()):.0%} of the {'data read' if unit == 'bytes' else 'query time'} of a day: {told[q]}" for q in dear)


def not_helped(s: State) -> list[str]:
    """The slowest queries that no listed table is predicted to make faster."""
    changes, least = [s.changes(c) for c in s.offered], limits(s.before(s.offered[0])) if s.offered else {}
    left = [q for q in changes[0] if not any(helps(x[q], least) for x in changes)] if changes else []
    left.sort(key=lambda q: -(base_of(changes[0][q], least) or float("inf")))      # one with no time failed
    if not left:
        return []
    return ["", f"No table listed makes {len(left)} of the {len(changes[0])} queries clearly faster. The slowest of them:",
            *(f"   {q}: {now_said(changes[0][q], least)} now  {query_said(s.queries[q], 110)}" for q in left[:5])]


def option_said(s: State, c: Row) -> list[str]:
    out = [f"{c['candidate_n']}. Store {c['title']}", f"   size {bytes_said(c['stored_bytes'])}; one build reads {bytes_said(c['build_bytes'])}; "
           f"built {round(c['refreshes_per_day'] or 0, 2):g} time(s) a day"]
    if json.loads(c["table_spec"]).get("stored_as"):
        out.append(f"   kept as {json.loads(c['table_spec'])['stored_as']}" + (copy_said(json.loads(c["table_spec"])) if c["model_version"] is None else ""))
    least = limits(s.before(c))
    served = [r for r in s.changes(c).values() if r["predicted_ms"] is not None or r["move"] == "faster" or r["candidate_ms"] is not None and r["query_id"] in least]
    if s.run["goal"] != "cost" and not any(helps(r, least) for r in served):
        out.append(f"   Not predicted to help: no query gets faster by over {speed_rules.LATENCY_BAND:.0%} and {speed_rules.MIN_DELTA_MS:g} ms")
    # Before it is measured, only the queries that would clearly change; when none would, the three with the largest gain.
    served.sort(key=lambda r: (r["predicted_ms"] or 0) - (base_of(r, least) or 0))
    flat = [r for r in served if r["candidate_ms"] is None and r["move"] == "not_measured" and change_said(r, least) == "no clear change"]
    flat = flat[3:] if len(flat) == len(served) else flat
    for r in [r for r in served if r not in flat]:
        q = s.queries[r["query_id"]]
        out.append(f"   {r['query_id']}: " + now_said(r, least) + (" before" if r["candidate_ms"] is not None else " now")
                   + (f", {ms_said(r['predicted_ms'])} predicted" if r["predicted_ms"] is not None else "")
                   + (f" ({change_said(r, least)})" if change_said(r, least) and r["candidate_ms"] is None else "")
                   + (f", measured {ms_said(r['candidate_ms'])} ({'it timed out before' if r['base_ms'] is None and r['query_id'] in least else r['move']})" if r["candidate_ms"] is not None else "")
                   + (f", {q['runs_per_day']:g} runs a day" if q["runs_per_day"] else "") + f"  {query_said(q, 110)}")
    may = json.loads(c["table_spec"]).get("may") or []
    if may and c["model_version"] is None and json.loads(c["table_spec"])["kind"] != "extract":
        out.append(f"   It may answer {len(may)} more, which are not counted: {', '.join(may)}. The table holds their fields, and some of "
                   f"its fields come through a join, so the server says only after the build whether they can use it")
    return out + ([f"   and {len(flat)} more that it would answer, with no clear change"] if flat else [])


def copy_said(spec: Row) -> str:
    """Whether a query of the run would fail under a copy in managed storage, which is never answered live. Read from the
    model's text (simulate.copy_calls): the server says so itself only once the version is loaded."""
    if spec["kind"] != "extract":
        return ""
    if not spec.get("may"):
        return (". None of these queries would fail under it: each either does not name it, or is a call of it that the server "
                "answers from the copy. A query on it is answered from the copy only, never live")
    return (f". Whether {', '.join(spec['may'])} would still run under it, and with the same rows, cannot be told before a version with the line is loaded. "
            f"The server answers a call of it as it is, with a `limit:` added or with a later stage (`-> {{ ... }}`), on its own source, on a file that "
            f"holds the whole of the file declaring it. Any other refinement, such as a `where:`, it may refuse. A `limit:` on one that has its own can "
            f"give fewer rows than before. A query on a copy is never answered live. No other query of the run names it")


def read_said(s: State, times: dict[str, Rows]) -> str:
    """What every predicted time rests on."""
    if kept(s)["store"] == "managed":
        took, how = managed_read(s, times)
        return f"A copy of up to a million rows in managed storage is predicted to answer in {ms_said(took)}: {how}. A larger one gets no prediction."
    took, fastest = table_read(times, on_bigquery(s, times)), min((ms for x in times.values() if (ms := middle(x, "ms")) is not None), default=None)
    if fastest is not None and fastest <= took:
        return f"A small stored table is assumed to answer as fast as the fastest query of this run ({ms_said(took)})."
    return f"A small stored table is assumed to answer in {ms_said(took)}" + (", less than any query of this run took." if fastest else ".")


def recommended(s: State, offered: Rows | None = None) -> tuple[Rows, dict[str, tuple[float, float]], Rows]:
    """The tables to take together, each query they make faster with its time now and predicted, and the tables left out
    because a query may fail under them. A gain counts when it is beyond the band, the floor and the spread of that
    query's own times. A table that the others make needless is dropped, the last one listed first, so no table of the
    set is. Each table's prediction is its own, from the simulator: the tables offered answer their queries one by one, so
    the set is predicted at each query's fastest table. `offered`: the tables of a run that asks nobody."""
    offered = sorted(s.offered if offered is None else offered, key=lambda c: c["candidate_n"])
    times = s.before(offered[0])
    least, noise = limits(times), {q: speed_rules.spread([r["ms"] for r in rows if not r["error"]]) for q, rows in times.items()}
    risky = [c for c in offered if json.loads(c["table_spec"])["kind"] == "extract" and json.loads(c["table_spec"]).get("may")]
    gains = {c["candidate_n"]: {q: x for q, x in s.changes(c).items() if helps(x, least) and (x["base_ms"] is None or speed_rules.query_move(
        x["base_ms"], x["predicted_ms"], speed_rules.LATENCY_BAND, speed_rules.MIN_DELTA_MS, noise.get(q), "table")[0] == "faster")} for c in offered if c not in risky}

    def fastest(some: Rows) -> dict[str, float]:
        return {q: min(gains[c["candidate_n"]][q]["predicted_ms"] for c in some if q in gains[c["candidate_n"]]) for c in some for q in gains[c["candidate_n"]]}
    taken = [c for c in offered if c not in risky and gains[c["candidate_n"]]]
    for c in taken[::-1]:       # from the last one listed
        rest = fastest([t for t in taken if t is not c])
        if all(q in rest and speed_rules.speed(rest[q], x["predicted_ms"]) != "faster" for q, x in gains[c["candidate_n"]].items()):
            taken.remove(c)
    best = {q: (base_of(next(gains[c["candidate_n"]][q] for c in taken if q in gains[c["candidate_n"]]), least), ms) for q, ms in fastest(taken).items()}
    return taken, best, risky


def day(s: State, changes: Any, tables: Any = (), managed: bool = False) -> Row:
    """costmodel.day_cost of this run's queries: at their times before (`changes`, query_change rows), with `tables` stored, each
    a (row with its size and builds, its query_change rows)."""
    return costmodel.day_cost({**s.run, "managed": managed}, queries_of(s, changes), [costed(t, its) for t, its in tables])


def queries_of(s: State, changes: Any) -> dict[str, Row]:
    return {x["query_id"]: {"runs": s.queries[x["query_id"]]["runs_per_day"] or 1, "ms": x["base_ms"], "bytes": x["base_bytes"]} for x in changes}


def costed(table: Row, changes: Any) -> Row:
    """A stored table as costmodel.day_cost reads it, at what each query is predicted to take and read. A time that is not
    clearly another one counts as the same, and so does a measured one that is `noisy`: no saving is made of a query's own spread."""
    def takes(x: Row) -> float:
        same = x["base_ms"] is not None and (x.get("move") == "noisy" or speed_rules.speed(x["base_ms"], x["predicted_ms"]) == "within")
        return x["base_ms"] if same else x["predicted_ms"]
    return {**{k: table[k] for k in ("stored_bytes", "build_bytes", "build_ms", "refreshes_per_day")},
            "reads": {x["query_id"]: {"ms": takes(x), "bytes": x["predicted_bytes"]} for x in changes if x["predicted_ms"] is not None}}


def is_managed(c: Row) -> bool:
    return json.loads(c["table_spec"])["kind"] == "extract"


def price_said(r: Row) -> str:
    """What the warehouse bills by, and at what price."""
    tib, hour = r["usd_per_tib"], r["usd_per_compute_hour"]
    if tib is not None:
        return f"billed by data read, ${tib:g} per TiB" + (", BigQuery's list price" if tib == costmodel.LIST_PRICES["usd_per_tib_scanned"] else "")
    return f"billed by the time the warehouse runs, ${hour:g} an hour" if hour is not None else "no price is set, so no dollars"


def cost_said(d: Row) -> str:
    """A day's cost: dollars when there is a price, else what the warehouse would bill by."""
    if d["usd"]:
        return costmodel.usd_text(*d["usd"])
    return f"{bytes_said(d['bytes'])} read" if d["unit"] == "bytes" else f"{ms_said(d['work_ms'])} of warehouse time"


def cost_of(s: State, c: Row) -> list[str]:
    """What a day costs now and with this one table, in its parts, and whether its reads pay for its builds."""
    mine, managed = list(s.changes(c).values()), is_managed(c)
    now_, then = day(s, mine), day(s, mine, [(c, mine)], managed)
    how, reads, need = costmodel.build_pays({**s.run, "managed": managed}, queries_of(s, mine), costed(c, mine))
    parts = ", ".join(f"{k} {costmodel.usd_text(*v) if v else 'not known'}" for k, v in then["parts"].items()) if then["usd"] else "builds counted"
    return [f"   a day: {cost_said(now_)} now, {cost_said(then)} predicted ({parts if then['builds_known'] else parts + ', and what a build takes is not known'})",
            *([f"   pays for its builds: {how}. {reads:.3g} reads between builds" + (f"; it needs {need:.3g}" if need != float("inf") else
               "; a read of it costs no less than one of the live query, so no number pays")] if how else [])]


def cheapest(s: State, offered: Rows) -> tuple[Rows, Row, Row]:
    """The tables that together make a day cost least, what it costs now, and what it costs with them. Every combination of the
    tables listed is worked out: they are few. The smaller of two that cost the same is taken, and none when none costs less."""
    able = [c for c in sorted(offered, key=lambda c: c["candidate_n"]) if not (is_managed(c) and json.loads(c["table_spec"]).get("may"))]
    changes = {c["candidate_n"]: list(s.changes(c).values()) for c in offered}
    prices, base = {**s.run, "managed": is_managed(offered[0])}, queries_of(s, changes[offered[0]["candidate_n"]])
    tables = {c["candidate_n"]: costed(c, changes[c["candidate_n"]]) for c in able}
    taken, now_ = [], costmodel.day_cost(prices, base)
    best = now_
    for n in range(1, len(able) + 1):
        for some in itertools.combinations(able, n):
            got = costmodel.day_cost(prices, base, [tables[c["candidate_n"]] for c in some])
            if got["builds_known"] and got["amount"] < best["amount"] * (1 - 1e-9):
                taken, best = list(some), got
    return taken, now_, best


def suggested(s: State, offered: Rows | None = None) -> Rows:
    """The set to take, by the run's goal."""
    offered = s.offered if offered is None else offered
    return cheapest(s, offered)[0] if s.run["goal"] == "cost" else recommended(s, offered)[0]


def cheapest_said(s: State, offered: Rows, lead: str) -> str:
    """The set that costs least, and each query it makes slower."""
    taken, now_, then = cheapest(s, offered)
    if not taken:
        return f"{lead}: none. No table makes a day cost less than {cost_said(now_)}."
    of = {q: x for c in taken for q, x in s.changes(c).items() if x["predicted_ms"] is not None}
    fastest = {q: min(s.changes(c)[q]["predicted_ms"] for c in taken if s.changes(c)[q]["predicted_ms"] is not None) for q in of}
    slower = [f"{q} ({ms_said(of[q]['base_ms'])} now, {ms_said(ms)} predicted)" for q, ms in sorted(fastest.items())
              if of[q]["base_ms"] is not None and speed_rules.speed(of[q]["base_ms"], ms) == "slower"]
    parts = ", ".join(f"{k} {costmodel.usd_text(*v)}" for k, v in then["parts"].items() if v) if then["usd"] else ""
    return (f"{lead}: {tables_said(taken)}" + (", together" if len(taken) > 1 else "") + f". A day costs {cost_said(now_)} now and {cost_said(then)} predicted"
            + (f": {parts}" if parts else "") + f". Its queries take {ms_said(now_['query_ms'])} a day now and {ms_said(then['query_ms'])} predicted."
            + (f" It makes slower: {', '.join(slower)}." if slower else ""))


def not_counted(s: State, d: Row) -> str:
    """What these costs leave out."""
    return ("Not a bill: a free tier, a discount and a reservation are not known here."
            + (" Repeats that BigQuery answers from its cache are free, so a day may cost less than this." if d["unit"] == "bytes" else "")
            + (" The low figure is for a warehouse that already runs for others, the high one for a warehouse that runs these queries only. It is up for a day at most, so the high parts can add up to more than the whole." if d["unit"] == "ms" and d["usd"] else "")
            + uncounted(s, d).removeprefix("."))


def uncounted(s: State, d: Row) -> str:
    """What a day's cost lacks: the parts with no price or no size, and the queries whose bytes or time nobody knows."""
    late, part = limits(s.times(s.run["run_id"])), [k for k in d["unknown"] if d["usd"] or k == "storage"]
    names = [q + (" (timed out)" if q in late else "") for q in d["left_out"]]
    return ((f". Not counted, since {'its price or its size' if d['usd'] else 'its price'} is not known: {', '.join(part)}" if part else "")
            + (f". Not counted, since nothing says {'how many bytes they read' if d['unit'] == 'bytes' else 'how long they take'}: {', '.join(names)}" if names else ""))


def set_said(s: State, offered: Rows | None = None) -> str:
    """The recommended set, with what it is predicted to do as a whole. With the goal cost that is the cheapest set, and the
    fastest one is named after it. With the goal faster the cheapest is named after it when there is a price."""
    offered = s.offered if offered is None else offered
    priced = s.run["usd_per_tib"] is not None or s.run["usd_per_compute_hour"] is not None
    if s.run["goal"] == "cost":
        return f"{cheapest_said(s, offered, 'Recommended for cost')} The fastest set: {fastest_said(s, offered).removeprefix('Recommended: ')}"
    return fastest_said(s, offered) + (f" {cheapest_said(s, offered, 'The set that costs least')}" if priced else "")


def fastest_said(s: State, offered: Rows) -> str:
    """The set that makes the most queries clearly faster."""
    taken, best, risky = recommended(s, offered)
    out = "".join(f" Table {c['candidate_n']} is not in the set: whether {', '.join(json.loads(c['table_spec'])['may'])} would still run under it "
                  f"cannot be told. See its entry." for c in risky)
    if not taken:
        return "No set is recommended" + ("." if risky else ": no table is predicted to make a query faster by more than that query's own times spread.") + out
    now_, then = (sum(v[i] * (s.queries[q]["runs_per_day"] or 1) for q, v in best.items()) for i in (0, 1))
    return (f"Recommended: {tables_said(taken)}" + (", together" if len(taken) > 1 else "") + f". {'They are' if len(taken) > 1 else 'It is'} predicted to make "
            f"{len(best)} of the {len(s.changes(taken[0]))} queries faster: over a day's runs these take {ms_said(now_)} now and {ms_said(then)} predicted."
            + (" Each table helps on its own, and none needs another, so any part of the set can be taken. One publish adds all that are picked." if len(taken) > 1 else "")
            + out)


def ask_pick(s: State) -> str:
    changes, dear = list(s.changes(s.offered[0]).values()), (s.run["stop_reason"] or "").partition(NO_TABLE)[2]
    return "\n".join([
        "PICK. This choice is a person's, not yours. Show them this list and ask which: the recommended set, some of the numbers, or none. "
        "Nothing has been built, and every number after `now` is a prediction. " + read_said(s, s.times(s.offered[0]["run_id"])), "",
        f"Cost ({price_said(s.run)}). Goal: {s.run['goal']}. {not_counted(s, day(s, changes, [(s.offered[0], changes)], is_managed(s.offered[0])))}", "",
        *(x for c in s.offered for x in [*option_said(s, c), *cost_of(s, c)]), *not_helped(s), *([f"{NO_TABLE[2:]}{dear}"] if dear else []), "", set_said(s), "",
        "When they have answered, submit a file holding", json.dumps({"pick": [c["candidate_n"] for c in suggested(s)] or [1], "picked_by": "who picked", "reason": "what they said"}),
        "with the numbers they picked, or, for none, the same with", json.dumps({"pick": []}), "If no person is here to ask, stop now. The run waits."])


ANOTHER = ("If a table cannot be written so that the server builds it, take what you wrote out again and ask the person for "
           'another pick. Hand it in like the first one: the new list takes the place of the old one, and "pick": [] takes none.')


def where_said(t: Row) -> str:
    if t["kind"] == "rollup":
        return f"{'each of the measures' if len(t['measures']) > 1 else 'the measure'} {', '.join(t['measures'])} of the source {t['source']}"
    return f"the {t['form']} {t['view']}" if t.get("form") in ("view", "query") else f"the source {t['source']}"


def lines_said(s: State) -> list[str]:
    """The line of each picked table, and where it goes."""
    return [f"  {c['candidate_n']}. store {c['title']}: the line `{loop_tables.line_of(spec_of(s, c))}` before {where_said(spec_of(s, c))}" for c in s.picked]


def ask_draft(s: State) -> str:
    return "\n".join([
        f"DRAFT. A person picked {tables_said(s.picked)}. Write {'it' if len(s.picked) == 1 else 'each of them'} into the model in "
        f"{s.host.settings['repo']}, and nothing else:", *lines_said(s), "The malloy-materialization skill says how"
        + (", and its reference/extract.md has the rules of a copy in managed storage" if any(spec_of(s, c)["kind"] == "extract" for c in s.picked) else "")
        + ". Do not build or publish.", "Save, then submit a file holding", json.dumps({"draft": "one line: what you wrote, and where"}), ANOTHER])


def ask_publish(s: State) -> str:
    return (f"PUBLISH. The draft of {tables_said(s.picked)} is saved: store {'; store '.join(c['title'] for c in s.picked)}. A person commits it, publishes it "
            f"as a new version, once, and has its tables built. That is not yours to do. Now {not_built(s)}. When it is built, run `next` again: it times the "
            f"same queries on both versions.\nIf the person changed their mind, submit {json.dumps({'reject': 'what they said', 'picked_by': 'who'})}")


def summary(s: State) -> str:
    r = s.run
    if not r:
        return "No speed run yet. `next --kind improve_latency` starts one."
    out, times = [f"Run {r['run_id']} ({r['kind']}), {r['status']}" + (f": {r['stop_reason']}" if r["stop_reason"] else "")], s.times(r["run_id"], r["base_model_version"])
    for q, x in sorted(times.items(), key=lambda t: -(middle(t[1], "ms") or 0)):
        out.append(f"  {q}  {ms_said(middle(x, 'ms'))}, read {bytes_said(middle(x, 'bytes'))}, answered from "
                   f"{'a stored table' if any(t['served_from'] == 'stored_table' for t in x) else 'the database'}"
                   + (f"  FAILED: {loop.clip(x[0]['error'], 200)}" if x[0]["error"] else "") + f"  {query_said(s.queries[q], 80)}")
    for c in s.confirmed or s.picked:
        out += ["", *option_said(s, c)]
        missed = [q for q, x in s.changes(c).items() if x["predicted_ms"] is not None and x["candidate_ms"] is not None
                  and not any(t["served_from"] == "stored_table" for t in times.get(q, []))]
        out += [f"   Predicted to be answered from the table, and not: {', '.join(missed)}"] if missed else []
    return "\n".join(out)


# ------------------------------------------------------------------ what is handed in

def decider(given: Row) -> str:
    by = given.get("decided_by", "person")
    if by not in ("person", "script"):
        raise Stop(f'decided_by is "person", or "script" when a script stands in for one. Got {by!r}')
    return by


def drafted(s: State) -> list[str]:
    """The lines that ask for a table and are in the model's files, and not in its last commit."""
    return [f"{x[0]}: {line[1:].strip()}" for x in s.host.changed([]) if x[0].endswith(".malloy")
            for line in loop.diff_of([x]).splitlines() if line.startswith("+") and loop_tables.TABLE_LINE.search(line)]


def no_draft_left(s: State, then: str) -> None:
    left = drafted(s)
    if left:
        raise Stop(f"the model in {s.host.settings['repo']} still holds a table that is not committed. A later publish would build it too:\n  "
                   + "\n  ".join(left) + f"\nTake these lines out by hand and save, or have a person commit them if they are published. Then {then}")


def take_pick(s: State, given: Row) -> str:
    """The tables a person takes: a list of their numbers, or an empty one for none. One number is a list of one."""
    who, ns = str(given.get("picked_by") or "").strip(), given["pick"] if isinstance(given["pick"], list) else [given["pick"]]
    ns, numbers = [n for n in ns if n != 0], [c["candidate_n"] for c in s.offered]
    if not who or len(set(ns)) != len(ns) or any(n not in numbers for n in ns):
        raise Stop(f"a pick needs picked_by, who picked, and pick, a list of the numbers taken, each once, from {', '.join(map(str, numbers))}, or [] for none")
    if s.picked:        # another pick, after a draft that was refused
        no_draft_left(s, "submit the pick again")
    s.host.load("decision", [{"run_id": c["run_id"], "candidate_n": c["candidate_n"], "gained": None, "lost": None, "decided_at": now(), "decided_by": decider(given),
                              "written_reason": given.get("reason") if not ns or c["candidate_n"] in ns else None, "result": "waits" if c["candidate_n"] in ns else "dropped",
                              "reason": f"picked by {who}, to be published" if c["candidate_n"] in ns else f"not picked by {who}",
                              "decided_in_run": c["run_id"]} for c in s.offered])     # a second pick takes the place of the first
    if not ns:
        return end(s, f"{who} picked none of the tables")
    s = State(s.host)
    save_run(s, "waiting_for_person", f"{tables_said(s.picked)} {'is' if len(ns) == 1 else 'are'} picked, and the draft is not written yet")
    return ask_draft(s)


def check_draft(s: State) -> str:
    """Stop unless the draft compiles and the server would build every picked table. Returns what could not be checked, or ""."""
    at = s.host.settings
    if not simulate.local_server(at["publisher"]):      # a dry run names a folder, which another machine cannot read
        problems = s.host.problems()
        if problems:
            raise Stop("the draft does not compile:\n  " + "\n  ".join(problems[:10]))
        return NOT_LOCAL
    (tables, _, said), errors = loop_tables.plan(at, s.host.repo), []
    for c in s.picked:
        spec = spec_of(s, c)
        no = [f"{t['source']}: {t['verdict_message']}" for t in tables if t.get("verdict") in ("refused", "load_fails")
              and loop_tables.is_about(t["source"], spec)]
        # A server that keeps no extract cannot say whether it would build one: that table is not checked.
        if not no and not (spec["kind"] == "extract" and said == loop_tables.NO_PLACE) and not any(loop_tables.is_table(t, spec) for t in tables):
            no = [f"a person picked {c['title']}, and its build plan holds "
                  + ("; ".join(table_said(t) for t in tables if t["source"] == c["table_source"]) or f"no table on {c['table_source']}")]
        errors += [x for x in no if x not in errors]
    if errors:
        raise Stop(f"the server would not build {'this table' if len(s.picked) == 1 else 'these tables'}:\n  " + "\n  ".join(errors) + (f"\n({said})" if said else ""))
    return said


def beside_table(s: State, changed: list[tuple[str, str | None, str | None]]) -> tuple[list[str], str]:
    """What the draft holds beside the picked tables' lines, and what could not be checked, or "". Each .malloy file is compared with
    the published one, and with the model as it was before the draft when the server gives no text for it. Any other changed file is one too many."""
    has = {f.relative_to(s.host.repo).as_posix(): f.read_text() for f in simulate.config.malloy_files(s.host.repo)}
    committed = {**has, **{p: a for p, a, _ in changed if p.endswith(".malloy")}}
    published = s.place.model_files(s.run["served_version"])
    unread = sorted({*has} - {*published})
    was = {p: a for p, a in {**committed, **published}.items() if a is not None and simulate.config.is_model_file(s.host.repo, p)}
    return ([f"{p}: this file changed" for p, _, _ in changed if not p.endswith(".malloy")] + loop_tables.beside_table(was, has, [spec_of(s, c) for c in s.picked]),
            f"the published text of {', '.join(unread)} could not be read from the server, so that was compared with the model as it was before the draft" if unread else "")


def take_draft(s: State, what: str) -> str:
    """The tables as the agent wrote them: the draft is the published model with the picked tables' lines and nothing else, it
    compiles, and the server would build each of them."""
    at, named = s.host.settings, tables_said(s.picked)
    try:
        every = s.host.changed([])
        changed = [x for x in every if x[0].endswith((".malloy", "publisher.json"))]
        more = [x[0] for x in every if x not in changed]
        diff = loop.diff_of(changed)
        if not drafted(s):
            raise Stop(f"no #(materialize), #(rollup) or #(extract) was added in {at['repo']} since the last commit. Write the picked lines, save, "
                       f"then submit. Do not commit first")
        other, unread = beside_table(s, changed)
        if other:
            raise Stop("the draft holds more or less than what was picked. It may differ from the published model by these lines only:\n"
                       + "\n".join(lines_said(s)) + "\nIt differs so:\n  " + "\n  ".join(other[:10]))
        unchecked = ". ".join(x for x in (unread, more and f"these files changed too, and were not checked: {', '.join(more[:10])}", check_draft(s)) if x)
    except Stop as e:
        save_run(s, "waiting_for_person", f"the draft of {named} was not taken: {e}")
        raise Stop(f"{e}\n{ANOTHER}") from e
    s.host.load("candidate", [{**c, "diff": diff} for c in s.picked])
    save_run(s, "waiting_for_person", f"a person publishes the draft of {named}: {what.rstrip('.')}" + (f" ({unchecked})" if unchecked else ""))
    return ask_publish(State(s.host)) + (f"\nTell them: {unchecked}." if unchecked else "")


def settle(s: State, result: str, why: str, who: str, by: str) -> str:
    """A person keeps or rejects the tables that wait. Nobody keeps one that made a query it answered slower, or changed rows."""
    if not s.picked or not who:
        raise Stop("only a person settles a table that waits. Say who in picked_by" if s.picked else "no table waits")
    for c in s.picked if result == "kept" else []:
        bad = [q for q, r in s.changes(c).items() if r["same_rows"] is False]
        if bad or s.of(c)["lost"] and s.run["goal"] != "cost" or not c["model_version"]:
            raise Stop(f"table {c['candidate_n']} cannot be kept: " + (f"{', '.join(bad)} changed rows" if bad else "a query it answered got slower"
                                                                     if s.of(c)["lost"] else "it was never measured"))
    named = tables_said(s.picked)
    s.host.load("decision", [{**s.of(c), "result": result, "reason": f"{result} by {who}", "written_reason": why, "decided_at": now(), "decided_by": by} for c in s.picked])
    return end(s, f"{named} {'was' if len(s.picked) == 1 else 'were'} {result} by {who}")


# ------------------------------------------------------------------ the three commands

DO = {"time": time_queries, "propose": propose, "confirm": confirm, "end": end}
ASK = {"pick": ask_pick, "draft": ask_draft, "publish": ask_publish, "go_back": go_back}
TAKES = {"pick": ("pick",), "draft": ("draft", "pick", "reject"), "publish": ("draft", "reject"), "pin": ("keep", "reject")}


def cmd_next(host: Any, kind: str | None) -> str:
    s = State(host)
    name = step(s)
    if kind == "measure_latency" and (name in ASK or s.picked or (s.run and (s.run["status"], s.run["kind"]) == ("running", "improve_latency"))):
        r = next((x for x in reversed(s.runs) if x["status"] in ("running", "waiting_for_person")), s.run)
        raise Stop(f"nothing was measured: run {r['run_id']} ({r['kind']}) is still open: {r['stop_reason'] or r['status']}. Finish it first. "
                   f"`next` without --kind says what it waits for")
    if name in ASK:
        return ASK[name](s)
    if name == "pin":
        return pin(s, kind or "improve_latency") + "\nRun `next` again."
    try:
        said = DO[name](s)
    except Later:
        return ("The tables are not worked out yet. What the server said so far is kept on this computer. "
                "On another one every query is sent once more.\nRun `next` again.")
    except Stop as e:       # the run goes on when the cause is gone. Until then its row says what stopped it
        if name == "propose" and s.run["kind"] == "measure_latency" and (isinstance(e, Unreadable) or s.run["stop_reason"]):
            why = "the model cannot be read" if isinstance(e, Unreadable) else "this failed twice"
            return end(s, f"the queries are timed, and no table was proposed, because {why}: {e}")
        host.load("run", [{**s.run, "stop_reason": str(e)}])
        raise
    r = State(host).run
    if r["status"] != "running":
        return said
    if r["stop_reason"]:
        host.load("run", [{**r, "stop_reason": None}])
    return said + "\nRun `next` again."


def cmd_submit(host: Any, file: pathlib.Path) -> str:
    s, given = State(host), loop.handed_in(file)
    takes = TAKES.get(step(s), ())
    what = next((k for k in takes if given.get(k) is not None), None)
    if not what:
        raise Stop(f"the loop is not waiting for that. It waits for: {' or '.join(takes) or 'nothing from you'}. Run `next`")
    return (take_pick(s, given) if what == "pick" else take_draft(s, str(given["draft"])) if what == "draft" else
            settle(s, {"keep": "kept", "reject": "dropped"}[what], str(given[what]), str(given.get("picked_by") or "").strip(), decider(given)))


NEXT = {"pick": "a person picks tables", "draft": "your draft", "publish": "a person publishes", "go_back": "going back",
        "pin": "a new run, with `next --kind improve_latency`", "time": "the queries are timed", "propose": "tables are proposed",
        "confirm": "the published tables are timed", "end": "the run ends"}


def cmd_status(host: Any) -> str:
    s = State(host)
    if step(s) == "pin" and s.picked:
        return summary(s) + "\nNext: what was published is timed, with plain `next`."
    return summary(s) + f"\nNext: {NEXT[step(s)]}."
