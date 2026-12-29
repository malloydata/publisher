"""Score, replay instrument: a Measurement and the Keys in, a Scorecard out. Stdlib only.

THE KEY for a query is the answer it gave on the base model: the rows the
base replay's own Measurement recorded for it (`keys`). The answer is
checked here, item by item, against those rows; Compare then pairs two
scorecards without reading a row.

The per-query check (`answer`) is the one the query replay's comparison
uses too (boxes/chain.rows_lists). It says how a query's answer on a measurement stands
against its golden row:

  same                    the rows hash the same (`same_sha`)
  within_float_tolerance  different hashes, the same rows (score_rules.rows_close)
  data_moved              other rows, and the query's source held another
                          number of rows than in the base replay (`data_moved`)
  unstable                other rows, and the query gave different rows
                          between its own calls on one side
  rows_changed            other rows, on data that did not move
  rows_unverifiable       hashed at another precision, too few rows kept to hash again
  rows_capped             the server's default row limit cut a result off
  rows_capped_untouched   cut off, on a source the edit did not touch (only with `touched`)
  broke                   it errors here and did not in the base replay
  fixed, both_failed      the base replay's query errored: there is no golden
  query_changed           its text or givens differ from the golden's

STATUS of an item, best first (STATUSES), and its `score`:

  same          the answer is the golden's (same, within_float_tolerance)
  unstable      not shown either way, and today's rule lets it pass
  data_moved    set aside: its source's data moved between the replays, so
                its rows and its time are not compared, whatever its rows did
                (a failure or a query with no golden keeps its own status)
  unverifiable  rows_capped, rows_unverifiable
  changed       rows_changed: a wrong answer
  failed        broke
  missing       the golden has it and the measurement does not, or its row
                says `not_measured` (its command was ended first)
  undecided     no key to judge it by: the base query errored, the query
                is not the golden's, or the base replay did not run it.

`score` is minus the typical (median) time in ms, so higher is better, for
an item whose answer held and whose time is the query's own (`timed`); None
otherwise. `spread_ms` is the range of its timed calls (`calls_spread`),
part of its noise (decide_rules.query_noise). Each verdict also says what answered the query (`answered`,
`answered_from`: a stored table, live, or None when the server did not say).
A verdict with a golden also says what answered the base's query
(`base_answered`) and whether both sides ran the same SQL (`sql_same`:
True, False, or None when a side recorded no `sql_sha`).
A set-aside verdict also keeps the kind its rows had (`kind`).
Totals: `items`, each status's count, `status` (measure_rules.run_status
over the rows) and `simulated` (a table answered in simulated mode), `answers` (qid -> the kind, as
above, or added, missing, not_run), `compared` (the items an answer was
compared on (COMPARED); None when the goldens
hold nothing, so no comparison could be read), `answered` (each query that
ran without error, and what answered it: what the keep rule reads to see a
stored table answered an aimed query), `counts` (how often each query runs),
`base_answered` and `sql_same` (each
verdict's, by qid), `settings` (the Measurement's: cold, repeats, the cut-off
and the rest, which Compare holds two sides to), `rewritten` (the queries compared
across a declared rewrite), `narrowed_to` (the queries a narrowed replay set
out to run, else None), and the replay's own summary of the measurement
(`query_replay.summarize`: `weighted_ms`, the workload's time weighted by
how often each query runs, and p50, p95, total, errors).

THE SCORER (`scorer`) records the float tolerance two answers are held to,
the sources the edit touched (`touched`, None for every source), the
queries whose callers the candidate rewrote on purpose (`rewritten`), and
the queries a narrowed replay set out to run (`expected`, None when it ran
the whole workload: then every keyed query it did not run is missing). The
row hash's digits are the Measurement's (`rows_sha_digits` in its
settings), and the latency band and floor are the keep rule's: neither is
applied here.
"""
from __future__ import annotations

import json
import math
from typing import Any

from boxes import compare_rules, measure_replay, measure_rules, values
from boxes.measure_replay import rows_sha

import ledger  # noqa: E402

INSTRUMENT = "replay"
STATUSES = ["same", "unstable", "data_moved", "unverifiable", "changed", "failed", "missing"]
UNDECIDED = "undecided"
STATUS_OF = {"same": "same", "within_float_tolerance": "same", "data_moved": "data_moved",
             "unstable": "unstable", "rows_unverifiable": "unverifiable", "rows_capped": "unverifiable",
             "rows_changed": "changed", "broke": "failed", "query_changed": UNDECIDED, "both_failed": UNDECIDED,
             "fixed": UNDECIDED, "rows_capped_untouched": UNDECIDED}
# The kinds counted as compared, and those whose answer
# held, whose time is then compared.
COMPARED = ("rows_capped", "rows_unverifiable", "unstable", "rows_changed", "data_moved",
            "within_float_tolerance", "same")
ANSWER_HELD = ("data_moved", "within_float_tolerance", "same")
# The kinds a query keeps even when its source's data moved: a failure, or a
# query with no key to compare with.
NOT_SET_ASIDE = ("broke", "fixed", "both_failed", "query_changed")
# What a golden row keeps of the base replay's row: what `answer` reads.
KEY_FIELDS = ("qid", "query", "givens", "error", "rows_capped", "served_by", "served_from", "source", "rows_sha",
              "rows_sha_digits", "rows", "n_rows", "unstable_rows", "source_rows", "sql_sha")


# The same-rows rule and its tolerance live in score_rules; imported here, where
# query_replay reads them.
from boxes.score_rules import FLOAT_REL_TOL, canon_coarse, rows_close  # noqa: E402,F401


def data_moved(before: dict[str, Any] | None, after: dict[str, Any] | None) -> dict[str, list[int]]:
    """The sources whose row count differs between two replays, each with
    its count then and now. A source either replay could not count is not
    here: with nothing known, a changed answer still blocks."""
    out = {}
    for src, n in (after or {}).items():
        was = (before or {}).get(src)
        if n is not None and was is not None and n != was:
            out[src] = [was, n]
    return out


def complete_rows(r: dict[str, Any]) -> bool:
    """Whether a replay row kept every row its query returned."""
    return isinstance(r.get("rows"), list) and r.get("n_rows") == len(r["rows"])


def same_sha(a: dict[str, Any], b: dict[str, Any]) -> bool | None:
    """Whether two replay rows hash to the same rows, or None when their hashes
    cannot say: made at different precisions (a replay from before
    ROWS_SHA_DIGITS) with the rows not both kept whole to hash again."""
    if a.get("rows_sha_digits") == b.get("rows_sha_digits"):
        return a["rows_sha"] == b["rows_sha"]
    if complete_rows(a) and complete_rows(b):
        return rows_sha(a["rows"]) == rows_sha(b["rows"])
    return None



def answer(a: dict[str, Any], b: dict[str, Any], moved: dict[str, list[int]],
           touched: set[str] | None = None, rewritten: set[str] | None = None) -> tuple[str, bool]:
    """How query row `b`'s answer stands against `a`'s (the kinds above), and
    whether it was compared across a declared rewrite. `moved` is data_moved
    over the two replays' source counts; `touched` and `rewritten` are
    the replay's comparison's (decide.replay_lists)."""
    qid = b.get("qid")
    rewrote = False
    if (a.get("query"), a.get("givens")) != (b.get("query"), b.get("givens")):
        if qid not in (rewritten or set()) or a.get("givens") != b.get("givens"):
            return "query_changed", False
        rewrote = True
    if a.get("error") and b.get("error"):
        return "both_failed", rewrote
    if b.get("error"):
        return "broke", rewrote
    if a.get("error"):
        return "fixed", rewrote
    if a.get("rows_capped") or b.get("rows_capped"):
        # Only the first rows came back, on one side or both: the same
        # hash over them says nothing about the rest.
        by_table = any((x.get("served_by") or {}).get("kind") not in (None, "live") for x in (a, b))
        # Both sides' sources: a rewritten query can read a new source
        # where the old text read one the edit touched.
        if touched is None or touched & {a.get("source"), b.get("source")} or by_table:
            return "rows_capped", rewrote
        return "rows_capped_untouched", rewrote
    same = same_sha(a, b)
    if not same and complete_rows(a) and complete_rows(b) and rows_close(a["rows"], b["rows"]):
        return "within_float_tolerance", rewrote
    if same is None:
        # Hashed at another precision and too many rows kept to hash again.
        return "rows_unverifiable", rewrote
    if not same:
        if a.get("unstable_rows") or b.get("unstable_rows"):
            return "unstable", rewrote
        if (b.get("source") or a.get("source")) not in moved:
            return "rows_changed", rewrote
        return "data_moved", rewrote
    return "same", rewrote


def sql_same(a: dict[str, Any], b: dict[str, Any]) -> bool | None:
    """Whether two replay rows ran the same SQL (each row's `sql_sha`,
    measure_replay.sql_identity), or None when either side has none: a
    replay from before rows kept it, or the compile route gave no SQL."""
    x, y = a.get("sql_sha"), b.get("sql_sha")
    return None if not x or not y else x == y


def answered_from(row: dict[str, Any]) -> str | None:
    """What answered one replay row: "table" when the server says a stored
    table did (its path, or servedFrom storage, extract or database), "live"
    when it says the query ran live, None when it said neither."""
    kind = (row.get("served_by") or {}).get("kind")
    froms = [f for f in row.get("served_from") or [] if f not in (None, "none")]
    if kind not in (None, "live") or any(f in ("storage", "extract", "database") for f in froms):
        return "table"
    return "live" if (kind is not None or froms) else None


def timed(r: dict[str, Any]) -> bool:
    """Whether a row's time is its query's: not a table timed on live (simulated
    materialization), and not a result cache that answered every call."""
    return r.get("table_time") is not False and r.get("result_cache") != "every call"


# --------------------------------------------------------------------------- the box

def goldens(base: values.Measurement | None, workload_id: str) -> values.Golden:
    """The golden of each query: the row the base replay recorded for it
    (KEY_FIELDS), named with the measurement it came from. None, a base that
    could not be read, gives a Key with no items: nothing can be judged."""
    if base is None:
        return values.Golden(workload_id=workload_id, items=[])
    if base.instrument != INSTRUMENT:
        raise ValueError(f"Refused: keys come from a replay measurement, got a {base.instrument} one ({base.id}).")
    if base.workload_id != workload_id:
        raise ValueError(f"Refused: the base measurement ({base.id}) is of workload {base.workload_id}, "
                         f"not {workload_id}.")
    return values.Golden(workload_id=workload_id, items=[
        {**{k: it["event"].get(k) for k in KEY_FIELDS if k in it["event"]}, "qid": it["qid"],
         "measurement_id": base.id} for it in base.items if not it["event"].get("not_measured")])


def calls_spread(row: dict[str, Any]) -> float | None:
    """The range of a row's timed calls (its `max_ms` minus its `min_ms`, the
    same times as its median), when its time is its query's (`timed`); None
    otherwise. One timed call gives 0."""
    lo, hi = row.get("min_ms"), row.get("max_ms")
    if row.get("error") or lo is None or hi is None or not timed(row):
        return None
    return round(float(hi) - float(lo), 1)


def counts(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Each source's row count, as the rows recorded it."""
    return {r["source"]: r.get("source_rows") for r in rows if r.get("source")}


def verdict(row: dict[str, Any] | None, key: dict[str, Any] | None, moved: dict[str, list[int]],
            touched: set[str] | None, rewritten: set[str] | None = None,
            expected: set[str] | None = None) -> dict[str, Any]:
    qid = (row or key or {}).get("qid")
    if row is None:
        if expected is not None and qid not in expected:
            return {"qid": qid, "status": UNDECIDED, "score": None, "answer": None, "median_ms": None,
                    "finished": False, "error": None, "answered": None,
                    "why": "this replay was narrowed to other queries, so it did not set out to run this one"}
        return {"qid": qid, "status": "missing", "score": None, "answer": None, "median_ms": None,
                "finished": False, "error": None, "answered": None,
                "why": "the golden has this query and the replay did not run it, or was ended before it finished"}
    base = {"qid": qid, "median_ms": row.get("median_ms"), "spread_ms": calls_spread(row),
            "finished": not row.get("error"),
            "error": row.get("error"), "served_by": (row.get("served_by") or {}).get("kind"),
            "answered": None if row.get("error") else answered_from(row)}
    if key is None:
        return {**base, "status": UNDECIDED, "score": None, "answer": None,
                "why": "no golden: the base replay did not run this query"}
    kind, rewrote = answer(key, row, moved, touched, rewritten)
    base.update(base_answered=None if key.get("error") else answered_from(key), sql_same=sql_same(key, row))
    if rewrote:
        base["rewritten"] = True
    if kind not in NOT_SET_ASIDE and compare_rules.set_aside({qid: row.get("source") or key.get("source")}, moved):
        # Its source's data moved between the replays: set aside, its rows
        # and its time read on different data, whatever its rows did.
        src = row.get("source") or key.get("source")
        return {**base, "status": "data_moved", "score": None, "answer": "data_moved", "kind": kind,
                "why": f"set aside: {src} held {key.get('source_rows')} rows then and {row.get('source_rows')} "
                       f"now, so its rows and time are not compared"}
    status = STATUS_OF[kind]
    score = -row["median_ms"] if kind in ANSWER_HELD and timed(row) and row.get("median_ms") is not None \
        else None
    why = {"same": "the same rows as the golden", "within_float_tolerance": "the golden's rows, to float noise",
           "data_moved": f"other rows, and {row.get('source')} held {key.get('source_rows')} rows then and "
                         f"{row.get('source_rows')} now", "unstable": "other rows, and its rows move between calls",
           "rows_unverifiable": "hashed at another precision than the golden, and too few rows kept to check",
           "rows_capped": "the server's default row limit cut a result off",
           "rows_capped_untouched": "cut off, on a source the edit did not touch",
           "rows_changed": "other rows than the golden, on data that did not move", "broke": "it failed",
           "query_changed": "its text or givens are not the golden's",
           "both_failed": "the base query failed too, so there is no golden",
           "fixed": "the base query failed, so there is no golden"}[kind]
    return {**base, "status": status, "score": score, "answer": kind, "why": why}


# The version of the rule below (a replay Scorecard's totals), to be stored beside each fact it makes.
TOTALS_VERSION = 1


def totals(verdicts: list[dict[str, Any]], rows: list[dict[str, Any]], k: values.Golden,
           settings: dict[str, Any] | None = None) -> dict[str, Any]:
    import query_replay  # noqa: E402  (imports this module; read here, at call time)
    n = len(verdicts)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    summary = query_replay.summarize(rows, None)
    froms = sorted({x.get("measurement_id") for x in k.items})
    measured = {r.get("qid") for r in rows}
    return {"items": n, **count,
            # How each query's answer stood against its golden (`answer`'s kinds; a set-aside one keeps the
            # kind its rows had), or added (no golden), missing, or not_run (a narrowed replay left it out):
            # what decide.replay_lists reads off a Comparison.
            "answers": {v["qid"]: v.get("kind") or v.get("answer") or (
                "missing" if v["status"] == "missing" else "added" if v["qid"] in measured else "not_run")
                for v in verdicts},
            "compared": sum(1 for v in verdicts if v.get("answer") in COMPARED) if k.items else None,
            "finished": sum(1 for v in verdicts if v["finished"]),
            **{f: summary[f] for f in ("weighted_ms", "total_ms", "p50_ms", "p95_ms", "max_ms", "errors")},
            "goldens_from": froms[0] if len(froms) == 1 else froms,
            "answered": {v["qid"]: v["answered"] for v in verdicts if v["finished"]},
            # How often each query runs (its row's `count`, 1 when the workload does not say): what the
            # typical query of a comparison is weighted by (decide.replay_lists).
            "counts": {r.get("qid"): r.get("count") or 1 for r in rows},
            # What answered each query on the base side, and whether both sides ran the same SQL (True,
            # False, or None when a side has no SQL recorded): what decide_rules.untouched reads.
            "base_answered": {v["qid"]: v["base_answered"] for v in verdicts if "base_answered" in v},
            "sql_same": {v["qid"]: v["sql_same"] for v in verdicts if "sql_same" in v},
            # Measure's run status over these rows (too many errors: incomplete),
            # and whether a table answered in simulated mode (none exists): the
            # keep rule's first two tests, as R reads them off the run.
            "status": measure_rules.run_status(stopped=False, moved=False, items=len(rows), void=summary["errors"] + len(summary["not_measured"])),
            "simulated": measure_replay.simulated(settings, rows),
            # How the Measurement was made (cold or warm, how many timed calls, the cut-off): what Compare
            # holds two sides to before it pairs them (compare_rules.SETTING_RULES).
            "settings": dict(settings or {}),
            "rewritten": [v["qid"] for v in verdicts if v.get("rewritten")]}


def expected_of(m: values.Measurement) -> set[str] | None:
    """The queries a narrowed replay set out to run: every one it ran (its Measurement's `narrowed`
    setting, measure_replay.measure_run). None for a replay of its whole workload: then every keyed query
    it did not run is missing. One reading, for R's record of a replay (chain.replay_scorecard) and for
    `box.py score`."""
    return {it["qid"] for it in m.items} if (m.settings or {}).get(measure_replay.NARROWED) else None


def scorer(touched: set[str] | None = None, rewritten: set[str] | None = None,
           expected: set[str] | None = None) -> values.Scorer:
    """The replay's Scorer: what an answer is checked against its golden with."""
    return values.Scorer(instrument=INSTRUMENT, settings={
        "float_rel_tol": FLOAT_REL_TOL, "touched": sorted(touched) if touched is not None else None,
        "rewritten": sorted(rewritten or ()), "expected": sorted(expected) if expected is not None else None})


def score(m: values.Measurement, k: values.Golden, workload: values.Workload,
          touched: set[str] | None = None, by: values.Scorer | None = None,
          rewritten: set[str] | None = None, expected: set[str] | None = None) -> values.Scorecard:
    """One verdict per measured query, in the measurement's order, then one
    for each keyed query it did not measure (`missing`, or undecided when a
    narrowed replay did not set out to run it): none is dropped. `by` is the
    Scorer; its settings are used when given."""
    if by is not None:
        s = by.settings
        touched = set(s["touched"]) if s.get("touched") is not None else touched
        rewritten = set(s.get("rewritten") or ()) or rewritten
        expected = set(s["expected"]) if s.get("expected") is not None else expected
    by = by or scorer(touched, rewritten, expected)
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the goldens ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    rows = [it["event"] for it in m.items]
    moved = data_moved(counts(k.items), counts(rows))
    by_qid = {x["qid"]: x for x in k.items}
    # A query its command was ended on, each time, has no answer: it is missing here, never failed.
    ran = [it for it in m.items if not it["event"].get("not_measured")]
    measured = {it["qid"] for it in ran}
    verdicts = [verdict(it["event"], by_qid.get(it["qid"]), moved, touched, rewritten) for it in ran]
    verdicts += [verdict(None, x, moved, touched, rewritten, expected) for x in k.items if x["qid"] not in measured]
    t = totals(verdicts, rows, k, m.settings)
    t["moved_sources"] = moved
    t["narrowed_to"] = sorted(expected) if expected is not None else None
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, golden_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=t, at=ledger.now(), scorer_id=by.id,
        items_version=workload.items_version, goldens_version=workload.goldens_version)


# ------------------------------------------------------------ the instrument
def measure_cli(a: Any, w: values.Workload, s: values.Subject) -> values.Measurement:
    from boxes import measure_replay
    # No --timeout or --repeats: Measure's own (measure_rules QUERY_TIMEOUT_S, repeats).
    return measure_replay.measure(w.items, s, w.id, repeats=a.repeats, cold=a.cold,
                                  timeout=a.timeout or measure_replay.QUERY_TIMEOUT_S)


def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin_replay
    return pin_replay.workload_now(a, st, w)


def context(a: Any) -> dict[str, Any]:
    if not a.goldens_from:
        raise SystemExit("Refused: a replay is scored against the rows of a base replay: pass --goldens-from "
                         "<base measurement id> (the base's own id to score the base).")
    return {"goldens_from": a.goldens_from}


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    """`box.py score` and `box.py redo` of a replay: the Measurement against the base replay's rows, keyed
    as R keys them when it records a replay (boxes/chain.replay_keys): each query by its id, whatever
    Workload the base replayed (a narrowed one, a rewritten one, or the same queries pinned from another
    run's folder). Score says of each query whether its text is the base's. So a confirm R recorded can be
    scored again from the record, and gives the Scorecard R stored."""
    from boxes import chain  # here: chain reads this module
    return score(m, chain.replay_keys(st.measurement(ctx["goldens_from"]), w), w, by=by)


def line(sc: values.Scorecard) -> str:
    t = sc.totals
    ms = "-" if t["weighted_ms"] is None else (f"{t['weighted_ms']:.3f}" if isinstance(t["weighted_ms"], float)
                                              else str(t["weighted_ms"]))
    return (f"scored {sc.id}: weighted {ms} ms; same {t['same']}, changed {t['changed']}, "
            f"failed {t['failed']}, missing {t['missing']}, data moved {t['data_moved']}, unverifiable "
            f"{t['unverifiable']}, undecided {t['undecided']} of {t['items']}")


def stored(v: dict[str, Any]) -> str:
    """Whether a stored table answered the query: `pass` when one did, `fail`
    when it ran live, `undecided` when it failed or the server did not say.
    The reading to set beside the simulation's forecast."""
    if v.get("error") or not v.get("finished", True):
        return "undecided"
    kind = v.get("served_by")
    return "undecided" if kind is None else "fail" if kind == "live" else "pass"


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.replay_rule(a.latency_band, a.min_delta_ms, getattr(a, "changes_code", None))


def with_noise(c: values.Comparison, base: values.Scorecard, others: list[values.Scorecard],
               cand: values.Scorecard, runs: list[str] | None = None) -> values.Comparison:
    from boxes import compare  # here: compare reads the instruments
    return compare.with_noise(c, base, others, cand, runs=runs)


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="latency", statuses=tuple(STATUSES), measure=measure_cli, live=True,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(expected=expected_of(m)), context=context,
        context_of=lambda sc, w: {"goldens_from": sc.totals.get("goldens_from")}, score=score_cli, line=line,
        headline=("weighted ms", "weighted_ms"), keep_rule=keep_rule,
        readings={"answer_held": by_status(("same",), ("changed", "failed", "missing")), "stored": stored},
        # Each query's noise: its timed calls within the two replays, and its time across the other replays
        # of the base's unchanged model (compare.with_noise). R attaches it the same way (chain.replay_comparison).
        noise=with_noise)


SPEC = _spec()
