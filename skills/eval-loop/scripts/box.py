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
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from boxes import compare as compare_box  # noqa: E402
from boxes import decide as decide_box  # noqa: E402
from boxes import measure_search, pin, score_search, values  # noqa: E402
from boxes import measure_answer, score_answer  # noqa: E402
from boxes.store import Store  # noqa: E402

import ledger  # noqa: E402
import run_baseline as rb  # noqa: E402

MEASURES = {"search": measure_search, "answer": measure_answer}
SCORERS = {"search": score_search, "answer": score_answer}
# Instruments tried several times a side: their scorecards are pooled (compare.pool).
POOLED = {"answer"}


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
    send = lambda args: rb.mcp_call(s.mcp_url, "get_context", args, timeout=a.timeout)  # noqa: E731
    m = MEASURES[a.instrument].measure(w.items, s, w.id, send)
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
    same, now = pin.rehash(w, a.set)
    if not same:
        print(f"Refused: {a.set} is at version {short(now)}, and the workload measured was "
              f"{short(w.version)}, so its keys may not be the ones it was measured for.\n"
              f"Fix: pin and measure the set as it is now.")
        return 1
    scorer = SCORERS[m.instrument]
    sc = scorer.score(m, scorer.keys(a.set, w.id), w)
    st.write_scorecard(sc)
    if hasattr(scorer, "line"):
        print(scorer.line(sc))
        return 0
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
    rule = (decide_box.answer_rule(final=a.final, explanation=a.explanation or "") if c.instrument == "answer"
            else decide_box.RULES[c.instrument])
    d = decide_box.decide(c, rule, cand.aims, a.candidate, at=ledger.now())
    st.write_decision(d, c)
    print(f"decided {d.id}: {d.reason}")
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
    x.add_argument("--run", type=pathlib.Path, default=None,
                   help="answer instrument: the finished run folder to read")
    x = p("score")
    x.add_argument("--set", type=pathlib.Path, required=True, help="the set whose keys score it")
    x.add_argument("--measurement", required=True)
    x = p("candidate")
    x.add_argument("--subject", required=True, help="the subject the change applies to")
    x.add_argument("--diff", type=pathlib.Path, required=True)
    x.add_argument("--aim", action="append", metavar="QID")
    x.add_argument("--title", default=None)
    x = p("compare")
    x.add_argument("--base", required=True, action="append", help="repeat to pool tries (answer)")
    x.add_argument("--candidate", required=True, action="append", help="repeat to pool tries (answer)")
    x = p("decide")
    x.add_argument("--comparison", required=True)
    x.add_argument("--candidate", required=True)
    x.add_argument("--final", action="store_true",
                   help="answer instrument: no more reruns; what is short of tries stays undecided")
    x.add_argument("--explanation", default=None,
                   help="answer instrument: the written reason a trigger asks for before it is kept")
    a = ap.parse_args(argv)
    try:
        return {"pin": cmd_pin, "measure": cmd_measure, "score": cmd_score, "candidate": cmd_candidate,
                "compare": cmd_compare, "decide": cmd_decide}[a.cmd](a)
    except SystemExit as e:
        if isinstance(e.code, str):
            print(e.code)
            return 1
        raise


if __name__ == "__main__":
    sys.exit(main())
