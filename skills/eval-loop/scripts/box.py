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
from boxes import diagnose_search, search_loop  # noqa: E402
from boxes.store import Store  # noqa: E402

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

MEASURES = {"search": measure_search}
SCORERS = {"search": score_search}
DIAGNOSES = {"search": diagnose_search}


def short(x: str | None) -> str:
    return (x or "-")[:12]


def fmt(x) -> str:
    return "-" if x is None else f"{x:.3f}" if isinstance(x, float) else str(x)


def store_for(a: argparse.Namespace, target: str = "") -> Store:
    return Store(a.record, target or getattr(a, "target", "") or "")


def cmd_pin(a: argparse.Namespace) -> int:
    w = pin.workload(a.set)
    if a.check:
        old = store_for(a).workload(a.check)
        same, now = pin.rehash(old, a.set)
        print(f"workload {a.check} " + ("unchanged" if same else f"CHANGED: version {short(old.version)} "
                                         f"is now {short(now)}; every measurement of it is invalid"))
        return 0 if same else 1
    server = pin.server_of(a.set)
    s = pin.subject(server)
    st = store_for(a, s.package)
    st.write_workload(w)
    st.write_subject(s)
    print(f"pinned workload {w.id} (version {short(w.version)}, {len(w.items)} items) and subject {s.id} "
          f"(content {short(s.content_hash)}, search {s.search_mode})")
    return 0


def cmd_measure(a: argparse.Namespace) -> int:
    st = store_for(a)
    w, s = st.workload(a.workload), st.subject(a.subject)
    st.target = s.package
    server = argparse.Namespace(publisher=s.publisher, environment=s.environment, package=s.package)

    def served_check(when: str) -> None:
        now = pin.served_hash(server)
        if now != s.content_hash:
            raise SystemExit(f"Refused: {when} the measurement, {s.publisher} serves content {short(now)}, "
                             f"not the subject's {short(s.content_hash)}.\nFix: pin again and measure the "
                             f"new subject.")

    served_check("before")
    send = lambda args: rb.mcp_call(s.mcp_url, "get_context", args, timeout=a.timeout)  # noqa: E731
    m = MEASURES[a.instrument].measure(w.items, s, w.id, send)
    served_check("after")
    st.write_measurement(m, s, w)
    errors = sum(1 for i in m.items if i["error"])
    print(f"measured {m.id}: {a.instrument} on subject {s.id}, {len(m.items)} items, {errors} errors"
          + ("" if m.finished else " (not finished)"))
    return 0


def cmd_score(a: argparse.Namespace) -> int:
    st = store_for(a)
    m = st.measurement(a.measurement)
    w = st.workload(m.workload_id)
    st.target = st.subject(m.subject_id).package
    same, now = pin.rehash(w, a.set)
    if not same:
        print(f"Refused: {a.set} is at version {short(now)}, and the workload measured was "
              f"{short(w.version)}, so its keys may not be the ones it was measured for.\n"
              f"Fix: pin and measure the set as it is now.")
        return 1
    scorer = SCORERS[m.instrument]
    sc = scorer.score(m, scorer.keys(a.set, w.id), w)
    st.write_scorecard(sc)
    t = sc.totals
    print(f"scored {sc.id}: exact recall {fmt(t['recall_exact'])}; ready {t['ready']}, shaky {t['shaky']}, "
          f"miss {t['miss']}, undecided {t['undecided']} of {t['items']}")
    return 0


def cmd_candidate(a: argparse.Namespace) -> int:
    st = store_for(a)
    st.target = st.subject(a.subject).package
    c = values.Candidate(base_subject_id=a.subject, diff=a.diff.read_text(), aims=sorted(a.aim or []),
                         title=a.title or "")
    st.write_candidate(c)
    print(f"candidate {c.id} on subject {a.subject}: {c.title or 'untitled'}, aims "
          f"{', '.join(c.aims) or 'none'}")
    return 0


def cmd_compare(a: argparse.Namespace) -> int:
    st = store_for(a)
    base, cand = st.scorecard(a.base), st.scorecard(a.candidate)
    st.target = st.subject(base.subject_id).package
    try:
        c = compare_box.compare(base, cand)
    except compare_box.CompareRefused as e:
        print(e)
        return 1
    st.write_comparison(c)
    g, l = compare_box.moves(c, "gained"), compare_box.moves(c, "lost")
    print(f"compared {c.id}: exact recall {fmt(c.base_totals.get('recall_exact'))} -> "
          f"{fmt(c.candidate_totals.get('recall_exact'))}; gained {len(g)}"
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
    d = decide_box.decide(c, decide_box.RULES[c.instrument], cand.aims, a.candidate, at=ledger.now())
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
    found = box.diagnose(sc, st.measurement(sc.measurement_id), at=ledger.now())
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
    x.add_argument("--set", type=pathlib.Path, required=True)
    x.add_argument("--check", default=None, metavar="WORKLOAD_ID",
                   help="hash the set again and say whether this workload changed")
    x = p("measure")
    x.add_argument("--instrument", choices=sorted(MEASURES), required=True)
    x.add_argument("--workload", required=True)
    x.add_argument("--subject", required=True)
    x.add_argument("--timeout", type=int, default=120)
    x = p("score")
    x.add_argument("--set", type=pathlib.Path, required=True, help="the set whose keys score it")
    x.add_argument("--measurement", required=True)
    x = p("candidate")
    x.add_argument("--subject", required=True, help="the subject the change applies to")
    x.add_argument("--diff", type=pathlib.Path, required=True)
    x.add_argument("--aim", action="append", metavar="QID")
    x.add_argument("--title", default=None)
    x = p("compare")
    x.add_argument("--base", required=True)
    x.add_argument("--candidate", required=True)
    x = p("decide")
    x.add_argument("--comparison", required=True)
    x.add_argument("--candidate", required=True)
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
