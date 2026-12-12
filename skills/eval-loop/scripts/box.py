#!/usr/bin/env python3
"""Run the boxes one at a time, each reading and writing the record by id. Stdlib only.

  python3 box.py pin       --set <set> --record <dir>
  python3 box.py pin       --set <set> --record <dir> --check <workload-id>
  python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id>
  python3 box.py score     --set <set> --record <dir> --measurement <id>
  python3 box.py candidate --record <dir> --subject <base-subject-id> --diff <file>
                           [--aim <qid> ...] [--title "..."]
  python3 box.py compare   --record <dir> --base <scorecard-id> --candidate <scorecard-id>
  python3 box.py decide    --record <dir> --comparison <id> --candidate <candidate-id>
  python3 box.py diagnose  --record <dir> --scorecard <id>
  python3 box.py loop      --record <dir> --base <scorecard-id> [--max-candidates 10]
                           [--dropped-in-a-row 3] [--gain-points 5] [--gain-items 2]
  python3 box.py report    --record <dir> --base <scorecard-id> [--json recommendations.json]

The latency instruments (reference/boxes.md, "The replay and the simulation"):

  python3 box.py pin       --queries <workload.jsonl> --record <dir> --publisher <url>
                           --environment <env> --package <pkg> [--model-path <file>]
  python3 box.py measure   --instrument replay --record <dir> --workload <id> --subject <id>
                           [--repeats 3] [--cold]
  python3 box.py score     --record <dir> --measurement <id> --keys-from <base measurement id>
  python3 box.py candidate --record <dir> --subject <base-subject-id> --options <options.json>
                           --option <name> [--aim <qid> ...]
  python3 box.py score     --instrument simulation --record <dir> --measurement <base measurement id>
                           [--candidate <candidate-id>] [--set <set>]
  python3 box.py decide    --record <dir> --comparison <id> --candidate <id>
                           [--latency-band 0.2] [--min-delta-ms 10]

The answer run (instrument `answer`) reads a run run_baseline.py finished,
and is tried several times a side, so its scorecards are pooled:

  python3 box.py measure   --instrument answer --record <dir> --workload <id> --subject <id> --run <run>
  python3 box.py compare   --record <dir> --base <sc> [--base <sc> ...] --candidate <sc> [--candidate ...]
  python3 box.py decide    --record <dir> --comparison <id> --candidate <id> [--final] [--explanation "..."]

Each step prints one line: what it wrote and its id. There is no workflow
state: the record (`--record`, a folder of record.py's CSV batches) is the
only thing a later step reads. reference/boxes.md says what each box does.

`measure` refuses when the server no longer serves the subject's content
hash, before and after it runs, so a measurement is never filed under a
model it did not measure.

Exit 0 done, 1 refused.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from boxes import compare as compare_box  # noqa: E402
from boxes import decide as decide_box  # noqa: E402
from boxes import measure_search, pin, score_search, values  # noqa: E402
from boxes import measure_replay, pin_replay, score_replay, score_simulation  # noqa: E402
from boxes import diagnose_search, search_loop  # noqa: E402
from boxes import measure_answer, score_answer  # noqa: E402
from boxes.store import Store  # noqa: E402

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

MEASURES = {"search": measure_search, "answer": measure_answer}
SCORERS = {"search": score_search, "answer": score_answer}
MEASURES["replay"] = measure_replay
SCORERS["replay"] = score_replay
SCORERS["simulation"] = score_simulation
DIAGNOSES = {"search": diagnose_search}
# Instruments tried several times a side: their scorecards are pooled (compare.pool).
POOLED = {"answer"}


def short(x: str | None) -> str:
    return (x or "-")[:12]


def fmt(x) -> str:
    return "-" if x is None else f"{x:.3f}" if isinstance(x, float) else str(x)


def store_for(a: argparse.Namespace, target: str = "") -> Store:
    return Store(a.record, target or getattr(a, "target", "") or "")


def cmd_pin(a: argparse.Namespace) -> int:
    if a.queries:
        return pin_queries(a)
    if not a.set:
        raise SystemExit("Refused: pin needs a set (--set) or a query set (--queries).")
    w = pin.workload(a.set)
    if a.check:
        old = store_for(a).workload(a.check)
        same, now = pin.rehash(old, a.set)
        mv = pin.moved(old, w)
        which = "".join(f"; {k} changed: {', '.join(v[:10])}" for k, v in mv.items() if v)
        print(f"workload {a.check} " + ("unchanged" if same else f"CHANGED: version {short(old.version)} "
                                         f"is now {short(now)}{which}; every measurement of it is invalid"))
        return 0 if same else 1
    server = pin.server_of(a.set)
    s = pin.subject(server)
    st = store_for(a, s.package)
    st.write_workload(w)
    st.write_subject(s)
    # The served model's fields, for Diagnose: whether each has a description and is indexed.
    fields, warning = pin.fields(server)
    if fields:
        st.write_subject_fields(s.id, fields)
    print(f"pinned workload {w.id} (version {short(w.version)}, {len(w.items)} items) and subject {s.id} "
          f"(content {short(s.content_hash)}, search {s.search_mode}); "
          + (f"{len(fields)} fields of the served model" if fields else "the model's fields were not read")
          + (f" ({warning})" if warning else ""))
    return 0


def pin_queries(a: argparse.Namespace) -> int:
    if a.check:
        old = store_for(a).workload(a.check)
        same, now = pin_replay.rehash(old)
        print(f"workload {a.check} " + ("unchanged" if same else f"CHANGED: version {short(old.version)} "
                                         f"is now {short(now)}; every measurement of it is invalid"))
        return 0 if same else 1
    w = pin_replay.workload(a.queries, a.model_path)
    for flag in ("publisher", "environment", "package"):
        if not getattr(a, flag):
            raise SystemExit(f"Refused: pinning a query set needs --{flag}.")
    s = pin_replay.subject(a.publisher, a.environment, a.package, a.model_path or "")
    st = store_for(a, s.package)
    st.write_workload(w)
    st.write_subject(s)
    print(f"pinned workload {w.id} (version {short(w.version)}, {len(w.items)} queries) and subject {s.id} "
          f"(content {short(s.content_hash)})")
    return 0


def cmd_measure(a: argparse.Namespace) -> int:
    st = store_for(a)
    w, s = st.workload(a.workload), st.subject(a.subject)
    st.target = s.package
    if a.instrument == "answer":
        return measure_finished_run(a, st, w, s)
    server = argparse.Namespace(publisher=s.publisher, environment=s.environment, package=s.package)

    def served_check(when: str) -> None:
        now = pin.served_hash(server)
        if now != s.content_hash:
            raise SystemExit(f"Refused: {when} the measurement, {s.publisher} serves content {short(now)}, "
                             f"not the subject's {short(s.content_hash)}.\nFix: pin again and measure the "
                             f"new subject.")

    served_check("before")
    if a.instrument == "replay":
        m = measure_replay.measure(w.items, s, w.id, repeats=a.repeats, cold=a.cold, timeout=a.timeout)
    else:
        send = lambda args: rb.mcp_call(s.mcp_url, "get_context", args, timeout=a.timeout)  # noqa: E731
        m = MEASURES[a.instrument].measure(w.items, s, w.id, send, settings={"timeout": a.timeout})
    served_check("after")
    st.write_measurement(m, s, w)
    errors = sum(1 for i in m.items if i["error"])
    print(f"measured {m.id}: {a.instrument} on subject {s.id}, {len(m.items)} items, {errors} errors"
          + ("" if m.finished else " (not finished)"))
    return 0


def measure_finished_run(a: argparse.Namespace, st: Store, w: values.Workload, s: values.Subject) -> int:
    """The answer run: read a finished run's saved transcripts. No server is
    asked: the run says which model it answered from, and Measure refuses one
    that is not the subject's."""
    if not a.run:
        print("Refused: the answer instrument reads a finished run.\nFix: pass --run <run folder>.")
        return 1
    try:
        m = measure_answer.measure_run(a.run, w.items, s, w.id, pathlib.Path(w.set_dir))
    except ValueError as e:
        print(e)
        return 1
    st.write_measurement(m, s, w)
    errors = sum(1 for i in m.items if i["error"])
    print(f"measured {m.id}: answer run {a.run.name} on subject {s.id}, {len(m.items)} items, {errors} errors"
          + ("" if m.finished else " (not finished)"))
    return 0


def cmd_score(a: argparse.Namespace) -> int:
    st = store_for(a)
    m = st.measurement(a.measurement)
    w = st.workload(m.workload_id)
    st.target = st.subject(m.subject_id).package
    if (a.instrument or m.instrument) in ("replay", "simulation"):
        return score_latency(a, st, m, w)
    if not a.set:
        raise SystemExit("Refused: the search check reads its keys from the set: pass --set.")
    same, now = pin.rehash(w, a.set)
    w_now = pin.workload(a.set)
    mv = pin.moved(w, w_now)
    # A Measurement reads the items only: a key repair since it was measured is
    # scored with the keys as they are now. An item that changed needs measuring again.
    if mv["items"] or (not same and not w.shas) or (w.shas and w_now.id != w.id):
        print(f"Refused: {a.set} is at version {short(now)}, and the workload measured was "
              f"{short(w.version)}" + (f"; items changed: {', '.join(mv['items'][:10])}" if mv["items"] else "")
              + ", so it was not measured on the set as it is now.\n"
              f"Fix: pin and measure the set as it is now.")
        return 1
    if mv["keys"]:
        st.write_workload(w_now)
        w = w_now
    scorer = SCORERS[m.instrument]
    by = (score_search.scorer(a.credits.split(",")) if m.instrument == "search"
          else score_answer.scorer(m, tally=a.tally, veto=not a.no_veto))
    sc = scorer.score(m, scorer.keys(a.set, w.id), w, by)
    st.write_scorer(by)
    st.write_scorecard(sc)
    keys_note = (f"\nkeys changed since it was pinned, scored as they are now: {', '.join(mv['keys'][:10])}"
                 if mv["keys"] else "")
    if hasattr(scorer, "line"):
        print(scorer.line(sc) + keys_note)
        return 0
    t = sc.totals
    print(f"scored {sc.id}: exact recall {fmt(t['recall_exact'])}; ready {t['ready']}, shaky {t['shaky']}, "
          f"miss {t['miss']}, undecided {t['undecided']} of {t['items']}" + keys_note)
    return 0


def score_latency(a: argparse.Namespace, st: Store, m: values.Measurement, w: values.Workload) -> int:
    """The replay against the keys of a base replay, or the simulation of a candidate's tables over one."""
    same, now = pin_replay.rehash(w)
    if not same:
        print(f"Refused: {w.set_dir} is at version {short(now)}, and the workload measured was "
              f"{short(w.version)}.\nFix: pin and measure the query set as it is now.")
        return 1
    if (a.instrument or m.instrument) == "simulation":
        import config  # noqa: E402
        import simulate  # noqa: E402
        # The run's [performance] settings: the set's eval.toml, by default the
        # one beside the query set (its defaults when there is none).
        obj = simulate.objective(config.load(a.set or pathlib.Path(w.set_dir).parent))
        cand = st.candidate(a.candidate) if a.candidate else None
        by = score_simulation.scorer(obj)
        sc = score_simulation.score(m, w, obj, cand, by)
        st.write_scorer(by)
        st.write_scorecard(sc)
        t = sc.totals
        print(f"scored {sc.id}: simulation of {cand.title if cand else 'the baseline'}; stored {t['stored']}, "
              f"live {t['live']}, fails {t['fails']}, undecided {t['undecided']} of {t['items']}; "
              f"builds within budget {t['build_within_budget']}, cost within budget {t['cost_within_budget']}")
        return 0
    if not a.keys_from:
        raise SystemExit("Refused: a replay is scored against the rows of a base replay: pass --keys-from "
                         "<base measurement id> (the base's own id to score the base).")
    by = score_replay.scorer()
    sc = score_replay.score(m, score_replay.keys(st.measurement(a.keys_from), w.id), w, by=by)
    st.write_scorer(by)
    st.write_scorecard(sc)
    t = sc.totals
    print(f"scored {sc.id}: weighted {fmt(t['weighted_ms'])} ms; same {t['same']}, changed {t['changed']}, "
          f"failed {t['failed']}, missing {t['missing']}, data moved {t['data_moved']}, unverifiable "
          f"{t['unverifiable']}, undecided {t['undecided']} of {t['items']}")
    return 0


def cmd_candidate(a: argparse.Namespace) -> int:
    st = store_for(a)
    st.target = st.subject(a.subject).package
    if a.options:
        import json  # noqa: E402
        opts = json.loads(a.options.read_text()).get("options") or []
        option = next((o for o in opts if o.get("option") == a.option), None)
        if option is None:
            raise SystemExit(f"Refused: {a.options} has no option {a.option!r}. Fix: one of "
                             f"{', '.join(str(o.get('option')) for o in opts[:10])}.")
        c = score_simulation.candidate_of(option, a.subject, a.aim)
    elif a.diff:
        c = values.Candidate(base_subject_id=a.subject, diff=a.diff.read_text(), aims=sorted(a.aim or []),
                             title=a.title or "")
    else:
        raise SystemExit("Refused: a candidate is a diff (--diff) or a simulate option (--options, --option).")
    st.write_candidate(c)
    print(f"candidate {c.id} on subject {a.subject}: {c.title or 'untitled'}, aims "
          f"{', '.join(c.aims) or 'none'}")
    return 0


def cmd_compare(a: argparse.Namespace) -> int:
    st = store_for(a)
    bases, cands = [st.scorecard(x) for x in a.base], [st.scorecard(x) for x in a.candidate]
    base, cand = bases[0], cands[0]
    st.target = st.subject(base.subject_id).package
    if base.instrument not in POOLED and (len(bases) > 1 or len(cands) > 1):
        print(f"Refused: the {base.instrument} instrument compares one scorecard a side.\n"
              f"Fix: name one --base and one --candidate.")
        return 1
    try:
        c = (compare_box.pool(bases, cands) if base.instrument in POOLED
             else compare_box.compare(base, cand))
    except compare_box.CompareRefused as e:
        print(e)
        return 1
    st.write_comparison(c)
    g, l = compare_box.moves(c, "gained"), compare_box.moves(c, "lost")
    total = {"replay": ("weighted ms", "weighted_ms"), "simulation": ("predicted p95 ms", "p95_after_ms"),
             "answer": ("working pass rate", "working_pass_rate")}.get(
        c.instrument, ("exact recall", "recall_exact"))
    print(f"compared {c.id}: {total[0]} {fmt(c.base_totals.get(total[1]))} -> "
          f"{fmt(c.candidate_totals.get(total[1]))}; gained {len(g)}"
          + (f" ({', '.join(g)})" if g else "") + f", lost {len(l)}" + (f" ({', '.join(l)})" if l else ""))
    return 0


def cmd_decide(a: argparse.Namespace) -> int:
    st = store_for(a)
    c = st.comparison(a.comparison)
    cand = st.candidate(a.candidate)
    st.target = st.subject(c.base_subject_id).package
    if cand.base_subject_id != c.base_subject_id:
        print(f"Refused: candidate {a.candidate} applies to subject {cand.base_subject_id}, and the "
              f"comparison's base is {c.base_subject_id}.\nFix: compare the scorecard of the subject the "
              f"candidate was made on.")
        return 1
    rule = decide_box.RULES[c.instrument]
    if c.instrument == "replay":
        rule = decide_box.replay_rule(a.latency_band, a.min_delta_ms)
    elif c.instrument == "simulation":
        rule = decide_box.simulation_rule(a.latency_band, a.min_delta_ms)
    elif c.instrument == "answer":
        rule = decide_box.answer_rule(final=a.final, explanation=a.explanation or "")
    d = decide_box.decide(c, rule, cand.aims, a.candidate, at=ledger.now())
    st.write_decision(d, c)
    print(f"decided {d.id}: {d.reason}")
    return 0


def cmd_diagnose(a: argparse.Namespace) -> int:
    st = store_for(a)
    sc = st.scorecard(a.scorecard)
    st.target = st.subject(sc.subject_id).package
    box = DIAGNOSES.get(sc.instrument)
    if box is None:
        print(f"Refused: no Diagnose for the {sc.instrument} instrument yet.")
        return 1
    found = box.diagnose(sc, st.measurement(sc.measurement_id), at=ledger.now(),
                         fields=st.subject_fields(sc.subject_id))
    st.write_findings(sc.id, found)
    items = {i["qid"] for f in found for i in f.items}
    print(f"diagnosed {sc.id}: {len(found)} finding(s) over {len(items)} item(s)")
    for f in found:
        print("\n".join(box.lines(f)))
    return 0


def loop_state(a: argparse.Namespace, st: Store) -> tuple[dict, values.Scorecard]:
    """The search loop on one base, from the record: every Decision of its instrument, in the order made."""
    base = st.scorecard(a.base)
    st.target = st.subject(base.subject_id).package
    rows = sorted((r for r in st.rows("decision") if r.get("decision_id") and r.get("instrument") == base.instrument),
                  key=lambda r: (r.get("at") or "", r.get("round") or 0))
    steps = [(st.decision(r["decision_id"]), st.comparison(r["comparison_id"])) for r in rows]
    cards = {c.candidate_scorecard_id: st.scorecard(c.candidate_scorecard_id) for d, c in steps if d.result == "kept"}
    settings = {k: getattr(a, k) for k in search_loop.SETTINGS if getattr(a, k, None) is not None}
    acc = search_loop.account(base, steps, cards, search_loop.working(st.workload(base.workload_id)), settings)
    return acc, cards.get(acc["current_scorecard_id"], base)


def cmd_loop(a: argparse.Namespace) -> int:
    acc, _ = loop_state(a, store_for(a))
    print("\n".join(search_loop.account_lines(acc)))
    return 0


def cmd_report(a: argparse.Namespace) -> int:
    st = store_for(a)
    acc, final = loop_state(a, st)
    found = st.findings(final.id)
    if not found and any(v["status"] not in search_loop.FOUND for v in final.items):
        print(f"Refused: scorecard {final.id} has no Findings stored, so what is still missed cannot be reported.\n"
              f"Fix: python3 box.py diagnose --record {a.record} --scorecard {final.id}")
        return 1
    cands = {s["candidate_id"]: st.candidate(s["candidate_id"]) for s in acc["steps"]}
    rep = search_loop.report(acc, final, found, cands)
    print("\n".join(search_loop.report_lines(rep)))
    if a.json:
        a.json.write_text(json.dumps(rep, indent=2, ensure_ascii=False) + "\n")
        print(f"wrote {a.json}")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def p(name: str):
        x = sub.add_parser(name)
        x.add_argument("--record", type=pathlib.Path, required=True, help="the folder of rows")
        return x

    x = p("pin")
    x.add_argument("--set", type=pathlib.Path, default=None)
    x.add_argument("--queries", type=pathlib.Path, default=None, help="a query set (workload.jsonl) to pin")
    x.add_argument("--publisher", default=None)
    x.add_argument("--environment", default=None)
    x.add_argument("--package", default=None)
    x.add_argument("--model-path", default=None, help="for a query line with no modelPath")
    x.add_argument("--check", default=None, metavar="WORKLOAD_ID",
                   help="hash the set again and say whether this workload changed")
    x = p("measure")
    x.add_argument("--instrument", choices=sorted(MEASURES), required=True)
    x.add_argument("--workload", required=True)
    x.add_argument("--subject", required=True)
    x.add_argument("--timeout", type=int, default=120)
    x.add_argument("--repeats", type=int, default=3, help="replay: timed calls per query after a warm-up")
    x.add_argument("--cold", action="store_true", help="replay: keep the warehouse's result cache out")
    x.add_argument("--run", type=pathlib.Path, default=None,
                   help="answer instrument: the finished run folder to read")
    x = p("score")
    x.add_argument("--set", type=pathlib.Path, default=None,
                   help="the set whose keys score it; for the simulation, the set whose [performance] limits apply "
                        "(default: the folder of the query set)")
    x.add_argument("--measurement", required=True)
    x.add_argument("--instrument", choices=sorted(SCORERS), default=None,
                   help="default: the measurement's own; `simulation` scores a replay measurement")
    x.add_argument("--keys-from", default=None, metavar="MEASUREMENT_ID", help="replay: the base replay")
    x.add_argument("--candidate", default=None, help="simulation: the candidate whose tables are forecast")
    x.add_argument("--credits", default=",".join(score_search.CREDITS),
                   help="search: the delivery routes counted as found (exact, alias, in_docs)")
    x.add_argument("--tally", default="majority", choices=score_answer.TALLIES,
                   help="answer: how saved judge votes are tallied")
    x.add_argument("--no-veto", action="store_true", help="answer: do not apply the mustNotUse veto")
    x = p("candidate")
    x.add_argument("--subject", required=True, help="the subject the change applies to")
    x.add_argument("--diff", type=pathlib.Path, default=None)
    x.add_argument("--options", type=pathlib.Path, default=None, help="a simulate options.json")
    x.add_argument("--option", default=None, help="the option in --options to record")
    x.add_argument("--aim", action="append", metavar="QID")
    x.add_argument("--title", default=None)
    x = p("compare")
    x.add_argument("--base", required=True, action="append", help="repeat to pool tries (answer)")
    x.add_argument("--candidate", required=True, action="append", help="repeat to pool tries (answer)")
    x = p("decide")
    x.add_argument("--comparison", required=True)
    x.add_argument("--candidate", required=True)
    x.add_argument("--latency-band", type=float, default=0.2, help="replay and simulation: [performance] latency_band")
    x.add_argument("--min-delta-ms", type=float, default=10.0, help="replay and simulation: a change under this is noise")
    x.add_argument("--final", action="store_true",
                   help="answer instrument: no more reruns; what is short of tries stays undecided")
    x.add_argument("--explanation", default=None,
                   help="answer instrument: the written reason a trigger asks for before it is kept")
    x = p("diagnose")
    x.add_argument("--scorecard", required=True)
    for name in ("loop", "report"):
        x = p(name)
        x.add_argument("--base", required=True, help="the scorecard the loop started from")
        x.add_argument("--max-candidates", dest="max_candidates", type=int, default=None)
        x.add_argument("--dropped-in-a-row", dest="dropped_in_a_row", type=int, default=None)
        x.add_argument("--gain-points", dest="gain_points", type=float, default=None)
        x.add_argument("--gain-items", dest="gain_items", type=int, default=None)
    x.add_argument("--json", type=pathlib.Path, default=None, help="also write the report here (recommendations.json)")
    a = ap.parse_args(argv)
    try:
        return {"pin": cmd_pin, "measure": cmd_measure, "score": cmd_score, "candidate": cmd_candidate,
                "compare": cmd_compare, "decide": cmd_decide, "diagnose": cmd_diagnose,
                "loop": cmd_loop, "report": cmd_report}[a.cmd](a)
    except SystemExit as e:
        if isinstance(e.code, str):
            print(e.code)
            return 1
        raise


if __name__ == "__main__":
    sys.exit(main())
