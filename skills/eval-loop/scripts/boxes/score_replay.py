"""Score, replay instrument: a Measurement and the Keys in, a Scorecard out. Stdlib only.

THE KEY for a query is the answer it gave on the base model: the rows the
base replay's own Measurement recorded for it (`keys`). The answer is
checked here, item by item, against those rows; Compare then pairs two
scorecards without reading a row.

The per-query check (`answer`) is the query replay's own comparison
(`query_replay.compare`), moved here so both use one definition; that
script now calls it. It says how a query's answer on a measurement stands
against its key row:

  same                    the rows hash the same (`same_sha`)
  within_float_tolerance  different hashes, the same rows to a relative 1e-9
  data_moved              other rows, and the query's source held another
                          number of rows than in the base replay (`data_moved`)
  unstable                other rows, and the query gave different rows
                          between its own calls on one side
  rows_changed            other rows, on data that did not move
  rows_unverifiable       hashed at another precision, too few rows kept to hash again
  rows_capped             the server's default row limit cut a result off
  rows_capped_untouched   cut off, on a source the edit did not touch (only with `touched`)
  broke                   it errors here and did not in the base replay
  fixed, both_failed      the base replay's query errored: there is no key
  query_changed           its text or givens differ from the key's

STATUS of an item, best first (STATUSES), and its `score`:

  same          the answer is the key's (same, within_float_tolerance)
  unstable      not shown either way, and today's rule lets it pass
  data_moved    not shown either way: the data moved under it
  unverifiable  rows_capped, rows_unverifiable
  changed       rows_changed: a wrong answer
  failed        broke
  missing       the key has it and the measurement does not
  undecided     no key to judge it by: the base query errored, the query
                is not the key's, or the base replay did not run it.

`score` is minus the typical (median) time in ms, so higher is better, for
an item whose answer held and whose time is the query's own (`timed`); None
otherwise. Totals: `items`, each status's count, `compared` (the items an
answer was compared on, as `query_replay.compare` counts them; None when
the keys hold nothing, so no comparison could be read), and the replay's
own summary of the measurement (`query_replay.summarize`: `weighted_ms`,
the workload's time weighted by how often each query runs, and p50, p95,
total, errors).

THE SCORER (`scorer`) records the float tolerance two answers are held to
and the sources the edit touched (`touched`, None for every source). The
row hash's digits are the Measurement's (`rows_sha_digits` in its
settings), and the latency band and floor are the keep rule's: neither is
applied here.
"""
from __future__ import annotations

import json
import math
from typing import Any

from boxes import values
from boxes.measure_replay import rows_sha

import ledger  # noqa: E402

INSTRUMENT = "replay"
STATUSES = ["same", "unstable", "data_moved", "unverifiable", "changed", "failed", "missing"]
UNDECIDED = "undecided"
STATUS_OF = {"same": "same", "within_float_tolerance": "same", "data_moved": "data_moved",
             "unstable": "unstable", "rows_unverifiable": "unverifiable", "rows_capped": "unverifiable",
             "rows_changed": "changed", "broke": "failed", "query_changed": UNDECIDED, "both_failed": UNDECIDED,
             "fixed": UNDECIDED, "rows_capped_untouched": UNDECIDED}
# The kinds `query_replay.compare` counts as compared, and those whose answer
# held, whose time is then compared.
COMPARED = ("rows_capped", "rows_unverifiable", "unstable", "rows_changed", "data_moved",
            "within_float_tolerance", "same")
ANSWER_HELD = ("data_moved", "within_float_tolerance", "same")
# What a key row keeps of the base replay's row: what `answer` reads.
KEY_FIELDS = ("qid", "query", "givens", "error", "rows_capped", "served_by", "source", "rows_sha",
              "rows_sha_digits", "rows", "n_rows", "unstable_rows", "source_rows")


FLOAT_REL_TOL = 1e-9   # two floats this close are the same answer


def rows_close(a: list[Any], b: list[Any]) -> bool:
    """The same rows, in any order, with floats equal to a relative 1e-9: a
    stored table can sum in another order and land a hair off the live sum,
    and rounding both to a number of digits can still split two such values
    across a rounding boundary."""
    if len(a) != len(b):
        return False

    def key(r: Any) -> str:     # orders rows by everything but float noise
        return json.dumps(canon_coarse(r), sort_keys=True, default=str)

    def close(x: Any, y: Any) -> bool:
        if isinstance(x, bool) or isinstance(y, bool) or x is None or y is None:
            return x == y
        if isinstance(x, (int, float)) and isinstance(y, (int, float)):
            return math.isclose(x, y, rel_tol=FLOAT_REL_TOL, abs_tol=0.0) or x == y
        if isinstance(x, dict) and isinstance(y, dict):
            return set(x) == set(y) and all(close(x[k], y[k]) for k in x)
        if isinstance(x, list) and isinstance(y, list):
            return len(x) == len(y) and all(close(p, q) for p, q in zip(x, y))
        return x == y
    return all(close(x, y) for x, y in zip(sorted(a, key=key), sorted(b, key=key)))


def canon_coarse(v: Any) -> Any:
    """A value with floats rounded to 6 significant digits: only for sorting
    rows before `rows_close` compares them exactly enough."""
    if isinstance(v, float):
        return float(f"{v:.6g}")
    if isinstance(v, dict):
        return {str(k): canon_coarse(x) for k, x in v.items()}
    if isinstance(v, list):
        return [canon_coarse(x) for x in v]
    return v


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
    query_replay.compare's."""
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


def timed(r: dict[str, Any]) -> bool:
    """Whether a row's time is its query's: not a table timed on live (simulated
    materialization), and not a result cache that answered every call."""
    return r.get("table_time") is not False and r.get("result_cache") != "every call"


# --------------------------------------------------------------------------- the box

def keys(base: values.Measurement | None, workload_id: str) -> values.Key:
    """The key of each query: the row the base replay recorded for it
    (KEY_FIELDS), named with the measurement it came from. None, a base that
    could not be read, gives a Key with no items: nothing can be judged."""
    if base is None:
        return values.Key(workload_id=workload_id, items=[])
    if base.instrument != INSTRUMENT:
        raise ValueError(f"Refused: keys come from a replay measurement, got a {base.instrument} one ({base.id}).")
    if base.workload_id != workload_id:
        raise ValueError(f"Refused: the base measurement ({base.id}) is of workload {base.workload_id}, "
                         f"not {workload_id}.")
    return values.Key(workload_id=workload_id, items=[
        {**{k: it["event"].get(k) for k in KEY_FIELDS if k in it["event"]}, "qid": it["qid"],
         "measurement_id": base.id} for it in base.items])


def counts(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Each source's row count, as the rows recorded it."""
    return {r["source"]: r.get("source_rows") for r in rows if r.get("source")}


def verdict(row: dict[str, Any] | None, key: dict[str, Any] | None, moved: dict[str, list[int]],
            touched: set[str] | None) -> dict[str, Any]:
    qid = (row or key or {}).get("qid")
    if row is None:
        return {"qid": qid, "status": "missing", "score": None, "answer": None, "median_ms": None,
                "finished": False, "error": None, "why": "the key has this query and the measurement does not"}
    base = {"qid": qid, "median_ms": row.get("median_ms"), "finished": not row.get("error"),
            "error": row.get("error"), "served_by": (row.get("served_by") or {}).get("kind")}
    if key is None:
        return {**base, "status": UNDECIDED, "score": None, "answer": None,
                "why": "no key: the base replay did not run this query"}
    kind, _ = answer(key, row, moved, touched)
    status = STATUS_OF[kind]
    score = -row["median_ms"] if kind in ANSWER_HELD and timed(row) and row.get("median_ms") is not None \
        else None
    why = {"same": "the same rows as the key", "within_float_tolerance": "the key's rows, to float noise",
           "data_moved": f"other rows, and {row.get('source')} held {key.get('source_rows')} rows then and "
                         f"{row.get('source_rows')} now", "unstable": "other rows, and its rows move between calls",
           "rows_unverifiable": "hashed at another precision than the key, and too few rows kept to check",
           "rows_capped": "the server's default row limit cut a result off",
           "rows_capped_untouched": "cut off, on a source the edit did not touch",
           "rows_changed": "other rows than the key, on data that did not move", "broke": "it failed",
           "query_changed": "its text or givens are not the key's",
           "both_failed": "the base query failed too, so there is no key",
           "fixed": "the base query failed, so there is no key"}[kind]
    return {**base, "status": status, "score": score, "answer": kind, "why": why}


def totals(verdicts: list[dict[str, Any]], rows: list[dict[str, Any]], k: values.Key) -> dict[str, Any]:
    import query_replay  # noqa: E402  (imports this module; read here, at call time)
    n = len(verdicts)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    summary = query_replay.summarize(rows, None)
    froms = sorted({x.get("measurement_id") for x in k.items})
    return {"items": n, **count,
            "compared": sum(1 for v in verdicts if v.get("answer") in COMPARED) if k.items else None,
            "finished": sum(1 for v in verdicts if v["finished"]),
            **{f: summary[f] for f in ("weighted_ms", "total_ms", "p50_ms", "p95_ms", "max_ms", "errors")},
            "keys_from": froms[0] if len(froms) == 1 else froms}


def scorer(touched: set[str] | None = None) -> values.Scorer:
    """The replay's Scorer: what an answer is checked against its key with."""
    return values.Scorer(instrument=INSTRUMENT, settings={
        "float_rel_tol": FLOAT_REL_TOL, "touched": sorted(touched) if touched is not None else None})


def score(m: values.Measurement, k: values.Key, workload: values.Workload,
          touched: set[str] | None = None, by: values.Scorer | None = None) -> values.Scorecard:
    """One verdict per measured query, in the measurement's order, then one
    `missing` for each keyed query it did not measure: none is dropped. `by`
    is the Scorer; its `touched` is used when given."""
    if by is not None and by.settings.get("touched") is not None:
        touched = set(by.settings["touched"])
    by = by or scorer(touched)
    if m.instrument != INSTRUMENT:
        raise ValueError(f"Refused: this scorer is for the {INSTRUMENT} instrument, got a {m.instrument} "
                         f"measurement ({m.id}).")
    if m.workload_id != workload.id or k.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({m.workload_id}), the keys ({k.workload_id}) and the "
                         f"workload ({workload.id}) must be one workload.")
    rows = [it["event"] for it in m.items]
    moved = data_moved(counts(k.items), counts(rows))
    by_qid = {x["qid"]: x for x in k.items}
    measured = {it["qid"] for it in m.items}
    verdicts = [verdict(it["event"], by_qid.get(it["qid"]), moved, touched) for it in m.items]
    verdicts += [verdict(None, x, moved, touched) for x in k.items if x["qid"] not in measured]
    t = totals(verdicts, rows, k)
    t["moved_sources"] = moved
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=m.id, key_id=k.id, workload_id=workload.id,
        workload_version=workload.version, subject_id=m.subject_id, search_mode=m.search_mode,
        statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=t, at=ledger.now(), scorer_id=by.id,
        items_version=workload.items_version, keys_version=workload.keys_version)


# ------------------------------------------------------------ the instrument
def measure_cli(a: Any, w: values.Workload, s: values.Subject) -> values.Measurement:
    from boxes import measure_replay
    return measure_replay.measure(w.items, s, w.id, repeats=a.repeats, cold=a.cold, timeout=a.timeout)


def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin_replay
    return pin_replay.workload_now(a, st, w)


def context(a: Any) -> dict[str, Any]:
    if not a.keys_from:
        raise SystemExit("Refused: a replay is scored against the rows of a base replay: pass --keys-from "
                         "<base measurement id> (the base's own id to score the base).")
    return {"keys_from": a.keys_from}


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    return score(m, keys(st.measurement(ctx["keys_from"]), w.id), w, by=by)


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
    return decide.replay_rule(a.latency_band, a.min_delta_ms)


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="latency", statuses=tuple(STATUSES), measure=measure_cli, live=True,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(), context=context,
        context_of=lambda sc, w: {"keys_from": sc.totals.get("keys_from")}, score=score_cli, line=line,
        headline=("weighted ms", "weighted_ms"), keep_rule=keep_rule,
        readings={"answer_held": by_status(("same",), ("changed", "failed", "missing")), "stored": stored})


SPEC = _spec()
