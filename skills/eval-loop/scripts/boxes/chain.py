"""The chain the workflow runs for one finished run: Pin, Measure, Score. Stdlib only.

`R measure` and `R begin --resume` record a finished answer run through
here, so the record holds the run as values: its Workload and Subject, its
Measurement (each item's result whole) and its Scorecard (a verdict per
item, with what search delivered). Nothing is asked of a model or a server:
the answer run's Measure reads the saved transcripts and its Score reads the
saved judge replies. A latency replay goes the same way (`replay_run`): its
Measure reads the replay's results.jsonl and rows/, and its Score checks each
query's rows against the base replay's. The search check (`search_check`)
is the one chain that asks a server: it sends the searches an answer run
sent (`searched_workload`) to the served model again. No answer run is paid for it.
"""
from __future__ import annotations

import dataclasses
import json
import pathlib
from typing import Any

from boxes import (measure_answer, measure_replay, pin, pin_replay, pin_rules, score_answer, score_replay,
                   score_rules, score_search, store as box_store, values)

import ledger  # noqa: E402


def answered(run_dir: pathlib.Path) -> set[str]:
    """The questions the run answered: an attempt event each."""
    p = run_dir / "events.jsonl"
    return {e["qid"] for e in (ledger.read_jsonl(p) if p.is_file() else []) if e.get("kind") == "attempt"}


def run_scorecard(set_dir: pathlib.Path, run_dir: pathlib.Path, w: values.Workload, k: values.Golden,
                  s: values.Subject | None = None, st: box_store.Store | None = None
                  ) -> tuple[values.Measurement, values.Scorecard, values.Scorer]:
    """Measure and Score one finished answer run, storing nothing. The
    Measurement holds the items the run answered (a focus or rerun run
    answers some); each verdict carries the question the run asked and the
    golden revision its judge read. `s` is the Subject (default: the run's
    own pins). Score reads Golden's routes for the Subject from `st`, else
    from the set's routes files (pin.routes_for)."""
    s = s or pin.subject_of_run(json.loads((run_dir / "run.json").read_text()))
    asked = answered(run_dir)
    m = measure_answer.measure_run(run_dir, [it for it in w.items if it["qid"] in asked], s, w.id, set_dir)
    by = score_answer.scorer(m)
    routes = pin.routes_now(st, set_dir, w, s)
    # A model version nobody wrote routes for has none: a Scorecard never names a Routes value that holds
    # nothing, because no row would hold it and the Scorecard could not be made again (box.py redo).
    # What the model version says each join reads, from the fields Pin stored for it (score_rules.joins_of).
    joins = score_rules.joins_of(st.fields_of_version(s.id, s.content_hash)) if st is not None else None
    return m, score_answer.score(m, k, w, by, routes=routes if routes.items else None, joins=joins), by


def keep_scorecard(st: box_store.Store, m: values.Measurement, sc: values.Scorecard, by: values.Scorer,
                   s: values.Subject, w: values.Workload, run_id: str) -> None:
    """Store a Scorecard the record does not hold yet, with what it came from
    (its Scorer, and its Measurement, Subject and Workload when they are not
    there either). accept.py reads each run again when it decides, with the
    goldens as they are then, so the Scorecard it decided on can differ from
    the one `R measure` stored (a golden repaired since): the decision's
    Comparison names this one, and it must be in the record."""
    if st.rows("scorecard", scorecard_id=sc.id):
        return
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    if not st.rows("measurement", measurement_id=m.id):
        # Under its own id, not the run's name: the workflow's row for the run stays the one R measure wrote.
        st.write_measurement(m, s, w, searches=False)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    keep_routes(st, sc, s, w, pathlib.Path(w.set_dir))
    st.write_scorecard(sc)


def keep_routes(st: box_store.Store, sc: values.Scorecard, s: values.Subject, w: values.Workload,
                set_dir: pathlib.Path) -> None:
    """The Routes value Score read is the Scorecard's parent, so it is in the record: one built from the
    set's routes files is stored the first time a run reads it (paid run 7, bug 3: a base run's
    Scorecard named a Routes value no row held, and its answer page said no route was written)."""
    if sc.routes_id and not st.rows("routes", routes_id=sc.routes_id):
        built = pin.routes_now(st, set_dir, w, s)
        if built.id == sc.routes_id and built.items:
            st.write_routes(built)


def answer_run(st: box_store.Store, set_dir: pathlib.Path, run_dir: pathlib.Path,
               bookkeeping: dict[str, Any] | None = None, batch: str = "") -> tuple[values.Measurement, values.Scorecard]:
    """Record a finished answer run as values, under the run's own name. The
    Workload is the set as it is."""
    w = pin.workload(set_dir)
    s = pin.subject_of_run(json.loads((run_dir / "run.json").read_text()))
    m, sc, by = run_scorecard(set_dir, run_dir, w, score_answer.goldens(set_dir, w.id), s, st)
    # The Workload, Subject and Scorer of the runs before it are written once.
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    st.write_measurement(m, s, w, run_id=run_dir.name, bookkeeping=bookkeeping, searches=False, batch=batch)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    st.write_scorecard(sc)
    keep_routes(st, sc, s, w, set_dir)
    # What a script can diagnose from the record alone: stale routes (SC3), never a search miss.
    from boxes import diagnose_answer
    # The Routes value the Scorecard names, read back: Diagnose tells a right answer with no route from it.
    read = st.routes(sc.routes_id) if sc.routes_id and st.rows("routes", routes_id=sc.routes_id) else None
    found = diagnose_answer.diagnose(sc, m, at=ledger.now(), routes=read)
    if found:
        st.write_findings(sc.id, found)
    return m, sc


def replay_keys(base: values.Measurement | None, w: values.Workload) -> values.Golden:
    """The golden of each query of `w`: the row the base replay recorded for
    the same query id (score_replay.KEY_FIELDS). The base may have replayed
    another workload (a rewritten one, or all of it beside a narrowed one):
    each query is keyed by its id, and Score says when its text differs."""
    if base is None:
        return values.Golden(workload_id=w.id, items=[])
    return values.Golden(workload_id=w.id, items=score_replay.goldens(base, base.workload_id).items)


def replay_base(st: box_store.Store, run_dir: pathlib.Path, base: str | None) -> values.Measurement | None:
    """The base replay's Measurement: the one the record holds under its
    name, else its folder beside this one read again (it was recorded in
    another out folder). None when there is no base, or neither is here."""
    if not base:
        return None
    rows = st.rows("measurement", run_id=base)
    mid = rows[-1].get("measurement_id") if rows else None
    if mid and rows[-1].get("instrument") == score_replay.INSTRUMENT:
        m = st.measurement(mid)
        if m.items:  # a resume's rows hold the Measurement without its queries: then the folder, when it is here
            return m
    folder = run_dir.parent / base
    if not (folder / "results.jsonl").is_file():
        return None
    meta = json.loads((folder / "run.json").read_text())
    return measure_replay.measure_run(folder, pin_replay.workload_of_run(folder), pin_replay.subject_of_run(meta))


def replay_comparison(st: box_store.Store, run_dir: pathlib.Path, base: str | None,
                      sc: values.Scorecard, band: float, min_delta_ms: float,
                      noise: list[str] | None = None) -> values.Comparison | None:
    """A replay's Scorecard `sc` beside its base replay's: the base's
    Measurement (replay_base) scored against its own rows, then Compare.
    `noise` names the other replays of the base's model in the run: each
    query's noise is measured over them, the base and the timed calls of the
    base and of `sc` (compare.with_noise). A replay that cannot be paired is
    left out and named in the base totals (`noise.refused`). Then each item's
    move by the band, the floor and its noise (decide.with_moves). None when
    the base is not here. Raises compare.CompareRefused."""
    from boxes import compare, decide

    def own(label: str) -> values.Scorecard | None:
        """A replay of the base's model scored against its own rows. It is stored when its Measurement is:
        the Comparison names it (its base, and the replays its noise was measured over), so the decision
        made on that Comparison can be made again from the record (box.py redo)."""
        m = replay_base(st, run_dir, label)
        if m is None:
            return None
        w = st.workload(m.workload_id) if st.rows("workload", workload_id=m.workload_id) else \
            pin_replay.workload_of_run(run_dir.parent / str(label))
        by = score_replay.scorer()
        sc = score_replay.score(m, score_replay.goldens(m, w.id), w, by=by)
        if st.rows("measurement", measurement_id=m.id) and not st.rows("scorecard", scorecard_id=sc.id):
            if not st.rows("scorer", scorer_id=by.id):
                st.write_scorer(by)
            st.write_scorecard(sc)
        return sc
    bsc = own(base) if base else None
    if bsc is None:
        return None
    c = compare.compare(bsc, sc)
    others, runs, refused = [], [], {}
    for label in noise or []:
        nsc = own(label)
        why = f"its replay {label} is neither recorded here nor beside it" if nsc is None else \
            compare.same_way(bsc, nsc) or (None if nsc.subject_id == bsc.subject_id else
                                          f"its replay {label} measured another model")
        if why:
            refused[label] = why.removeprefix("Refused: ")
        else:
            others.append(nsc)
            runs.append(label)
    # The instrument's own noise (score_replay.SPEC.noise, which box.py compare calls too).
    c = score_replay.SPEC.noise(c, bsc, others, sc, runs=[*runs, pathlib.Path(str(base)).name])
    if refused:
        c = dataclasses.replace(c, base_totals={**c.base_totals, "noise": {
            **c.base_totals["noise"], "refused": refused}})
    return decide.with_moves(c, bsc, sc, band, min_delta_ms)


def confirm_replay(st: box_store.Store, run_dir: pathlib.Path, base: str | None, sc: values.Scorecard,
                   aims: list[str], candidate_id: str, band: float, min_delta_ms: float,
                   noise: list[str] | None = None, bookkeeping: dict[str, Any] | None = None, at: str = "",
                   changes_code: bool | None = None) -> tuple[values.Comparison | None, values.Decision, dict[str, Any] | None, str | None]:
    """One confirm replay decided, and stored. The one path for a latency
    decision (`R measure --confirm`).

    Compare: the replay's Scorecard `sc` beside its base replay's
    (replay_comparison), stored with the workflow's names for it
    (`bookkeeping`). Decide: the replay's keep rule (decide.replay_rule, which
    is decide_rules.latency_keep) with the run's band and floor, for the
    queries the candidate aimed at (`aims`), stored under `candidate_id`.
    Every test of the rule is read from the Comparison: aborted and simulated
    are totals of the candidate's Scorecard, so no caller tests them itself.

    With no Comparison (the base is neither recorded nor beside the run, or
    Compare refused the pair) the Decision is decide.without_comparison's:
    undecided, with what is missing. Returns the Comparison (or None), the
    Decision, the Comparison as the replay's lists (decide.replay_lists; None
    when there is none to read), and why there is no Comparison or it holds
    nothing (None when it holds one)."""
    from boxes import compare, decide
    rule = decide.replay_rule(band, min_delta_ms, changes_code)
    c, error = None, None
    try:
        c = replay_comparison(st, run_dir, base, sc, band, min_delta_ms, noise=noise)
        if c is None:
            error = f"its baseline replay {base} is neither recorded here nor beside it"
    except compare.CompareRefused as exc:
        error = str(exc)
    if c is None:
        d = decide.without_comparison(rule, sc.totals, aims, candidate_id, error or "", at=at)
        st.write_decision(d, None)
        return None, d, None, error
    st.write_comparison(c, bookkeeping)
    lists = decide.replay_lists(c, band, min_delta_ms)
    if lists is None:
        error = f"its baseline replay {base} holds no query to compare with"
    d = decide.decide(c, rule, aims, candidate_id, at=at)
    st.write_decision(d, c)
    return c, d, lists, error


def replay_scorecard(run_dir: pathlib.Path, base: values.Measurement | None
                     ) -> tuple[values.Workload, values.Subject, values.Measurement, values.Scorer, values.Scorecard]:
    """A finished replay folder measured (measure_replay.measure_run) and each
    query checked against `base`'s rows (itself when None), scored as the
    replay compared itself (its run.json): the sources the edit touched, the
    callers it rewrote on purpose, and, for a replay narrowed with --only or
    --slice, the queries it set out to run (every one it ran)."""
    meta = json.loads((run_dir / "run.json").read_text())
    w = pin_replay.workload_of_run(run_dir)
    s = pin_replay.subject_of_run(meta)
    m = measure_replay.measure_run(run_dir, w, s)
    by = score_replay.scorer(touched=set(meta["touched"]) if meta.get("touched") is not None else None,
                             rewritten=set(meta.get("rewritten") or ()),
                             expected=score_replay.expected_of(m))
    return w, s, m, by, score_replay.score(m, replay_keys(base or m, w), w, by=by)


def rows_comparison(old: list[dict[str, Any]], new: list[dict[str, Any]], band: float, min_delta_ms: float,
                    before: dict[str, Any] | None = None, after: dict[str, Any] | None = None,
                    expected: set[str] | None = None, touched: set[str] | None = None,
                    rewritten: set[str] | None = None) -> values.Comparison:
    """Two replays' rows (results.jsonl, the rows put back from rows/), query
    by query: Measure each from its rows (with each source's row count,
    `before` and `after`), Score the new one against the old one's rows
    (score_replay.score, with the sources the edit touched, the callers
    rewritten on purpose and, for a narrowed replay, the queries it set out
    to run), Compare, and each query's move by `band` and `min_delta_ms`
    (decide.with_moves). Old rows that hold no query compare none
    (`compared` 0)."""
    from boxes import compare, decide

    def items(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{"qid": r.get("qid"), "query": r.get("query"), "givens": r.get("givens")} for r in rows]
    w = values.Workload(set_name="replay", version="", items=items(old))
    base = measure_replay.measurement_of(w.items, old, before or {}, "", w.id, "", "")
    cand = measure_replay.measurement_of(items(new), new, after or {}, "", w.id, "", "")
    k = score_replay.goldens(base, w.id)
    bsc = score_replay.score(base, k, w)
    csc = score_replay.score(cand, k, w, touched=touched, rewritten=rewritten, expected=expected)
    c = decide.with_moves(compare.compare(bsc, csc), bsc, csc, band, min_delta_ms)
    if c.candidate_totals.get("compared") is None:  # the old replay held no query: none was compared
        c = dataclasses.replace(c, candidate_totals={**c.candidate_totals, "compared": 0})
    return c


def rows_lists(old: list[dict[str, Any]], new: list[dict[str, Any]], band: float, min_delta_ms: float,
               before: dict[str, Any] | None = None, after: dict[str, Any] | None = None,
               expected: set[str] | None = None, touched: set[str] | None = None,
               rewritten: set[str] | None = None) -> dict[str, Any]:
    """Two replays' rows as the replay prints them: rows_comparison read back
    as lists (decide.replay_lists)."""
    from boxes import decide
    return decide.replay_lists(rows_comparison(old, new, band, min_delta_ms, before, after, expected, touched,
                                               rewritten), band, min_delta_ms)


def folder_comparison(run_dir: pathlib.Path) -> values.Comparison | None:
    """A replay folder beside the replay it was compared with (run.json
    `baselineRun`, a folder beside it), both read from their folders: the
    base scored against its own rows, then Compare. None when it names no
    base or the base's folder is gone. Raises compare.CompareRefused."""
    from boxes import compare
    base = json.loads((run_dir / "run.json").read_text()).get("baselineRun")
    folder = run_dir.parent / str(base)
    if not base or not (folder / "results.jsonl").is_file():
        return None
    bw = pin_replay.workload_of_run(folder)
    bm = measure_replay.measure_run(folder, bw, pin_replay.subject_of_run(json.loads((folder / "run.json").read_text())))
    return compare.compare(score_replay.score(bm, score_replay.goldens(bm, bw.id), bw), replay_scorecard(run_dir, bm)[4])


def replay_run(st: box_store.Store, run_dir: pathlib.Path, base: str | None = None,
               bookkeeping: dict[str, Any] | None = None, batch: str = ""
               ) -> tuple[values.Measurement, values.Scorecard]:
    """Record a finished latency replay as values, under its own name: the
    queries it ran (the Workload), what it ran against (the Subject), each
    query's replay row whole (the Measurement) and each query checked
    against the base replay's rows (the Scorecard; `base` is the base
    replay's name, none for a baseline, which is scored against itself)."""
    w, s, m, by, sc = replay_scorecard(run_dir, replay_base(st, run_dir, base) if base else None)
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    st.write_measurement(m, s, w, run_id=run_dir.name, bookkeeping=bookkeeping, searches=False, batch=batch)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    st.write_scorecard(sc)
    return m, sc


# ------------------------------------------------------------ the search check
# Where each question's searches came from (searched_workload).
FROM_RUN, FROM_SET, FROM_NONE = "run", "set", "none"


def stored_tries(st: box_store.Store, runs: list[str]) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """The get_context calls of each of these answer runs that a stored Workload holds (run -> qid -> calls): the
    search checks that sent them again kept them whole, so the same searches can be sent with no run folder here."""
    out: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for r in st.rows("workload_item"):
        for t in json.loads(r["item_json"]).get("tries") or []:
            if t.get("run") in runs:
                out.setdefault(t["run"], {})[r["qid"]] = t["calls"]
    return out


def searched_workload(set_dir: pathlib.Path, runs: list[pathlib.Path],
                      stored: dict[str, dict[str, list[dict[str, Any]]]] | None = None) -> tuple[values.Workload, values.Golden, dict[str, str]]:
    """The set's questions with the calls answerers really made, for the
    search check. Each question gets one TRY per run of `runs` that searched
    for it: every get_context call of that run's first attempt, in order,
    each as it was sent, with its own targets and its own scope
    (targets_from_run.sent_calls). Ranked searches, listings and enumerations
    alike: the check sends each again on its own, so it reads what an answer
    run on the served model would read if the agent searched the same way.
    Nothing is merged: a later call the agent scoped to one source is sent
    under that scope, and a listing is sent as a listing. (Before, every
    target of the first try went into one request under the first call's
    scope, and a listing was not sent: the study of 2026-12-14 found that
    made 7 false misses in 126 tries.) A question no run searched for keeps
    the set's own `searchTargets` and scope, as one try of one call; one with
    neither has none, and Measure skips it. Returns the Workload (its own
    id: its items differ from the set's), its goldens (one entry per
    question: Score reads the routes) and qid -> FROM_RUN, FROM_SET or
    FROM_NONE. `stored` holds the calls of a run whose folder is gone, by its
    name and question, as an earlier check's Workload kept them (stored_tries).
    Reads files only: no model and no server."""
    import sys
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "eval-import" / "scripts"))
    from targets_from_run import sent_calls  # noqa: E402
    events = [(r.name, ledger.read_jsonl(r / "events.jsonl") if (r / "events.jsonl").is_file() else []) for r in runs]
    cases = ledger.read_jsonl(set_dir / "cases.jsonl")
    set_w = pin.workload(set_dir)
    k = score_search.goldens(set_dir, set_w.id)
    keys = {x["qid"]: x for x in k.items}
    items, parts, gold, where = [], [], [], {}
    for case in cases:
        qid = case.get("qid")
        tries = [{"run": name, "calls": calls} for name, ev in events
                 for calls in [sent_calls(ev, qid) or ((stored or {}).get(name) or {}).get(qid)] if calls]
        item, part, key = pin.item_of(case), pin.fixed_part_of(set_dir, case), dict(keys.get(qid) or {"qid": qid})
        if tries:
            # As the answerers sent them. The item's own targets and scope, when the set gave it any, no longer apply.
            item["tries"] = [{"run": t["run"], "calls": [
                {"search_targets": [{f: x[f] for f in values.TARGET_FIELDS if f in x} for x in c["search_targets"]],
                 **({"scopes": c["scopes"]} if c.get("scopes") is not None else {})} for c in t["calls"]]}
                for t in tries]
            for f in ("searchTargets", "scope", "scopes"):
                item.pop(f, None)
            where[qid] = FROM_RUN
        else:
            where[qid] = FROM_SET if item.get("searchTargets") else FROM_NONE
        if where[qid] != FROM_NONE:
            item["searchesFrom"] = where[qid]
        items.append(item)
        parts.append(part)
        gold.append(key)
    shas = pin.shas_of(items, parts)
    items_version, goldens_version = values.versions(shas)
    w = values.Workload(set_name=set_w.set_name, version=set_w.version, items=items, set_dir=str(set_dir),
                        items_version=items_version, goldens_version=goldens_version, shas=shas)
    return w, values.Golden(workload_id=w.id, items=gold), where


def search_check(st: box_store.Store, w: values.Workload, k: values.Golden, s: values.Subject,
                 send: Any, run_id: str, fields: list[dict[str, Any]] | None = None,
                 bookkeeping: dict[str, Any] | None = None, batch: str = "", timeout: int | None = None,
                 index: dict[str, Any] | None = None
                 ) -> tuple[values.Measurement, values.Scorecard, list[values.Finding]]:
    """Measure, Score and Diagnose the search check of the served model `s`
    with `w`'s searches, and store each value under `run_id`. `send` asks
    the server one get_context; `fields` are the served model's fields
    (pin.fields), for Diagnose."""
    from boxes import diagnose_search, measure_search
    if not any(r.get("goldens_version") == w.goldens_version for r in st.rows("workload", workload_id=w.id)):
        st.write_workload(w)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    st.keep_subject_fields(s.id, fields)
    # `index`: the state of the search index the check ran on (pin_rules.index_record), kept as a setting.
    settings = {**({"timeout": timeout} if timeout else {}), **({"index": index} if index else {})}
    m = pin_rules.on_release(s.publisher, lambda: measure_search.measure(w.items, s, w.id, send,
                                                                         settings=settings or None))
    by = score_search.scorer()
    routes = pin.routes_for(st, w.set_dir, w, s.id)
    sc = score_search.score(m, k, w, by, routes,
                            joins=score_rules.joins_of(st.fields_of_version(s.id, s.content_hash)))
    st.write_measurement(m, s, w, run_id=run_id, bookkeeping=bookkeeping, batch=batch)
    if not st.rows("scorer", scorer_id=by.id):
        st.write_scorer(by)
    st.write_scorecard(sc)
    found = diagnose_search.diagnose(sc, m, at=ledger.now(), fields=fields, routes=routes)
    st.write_findings(sc.id, found)
    return m, sc, found
