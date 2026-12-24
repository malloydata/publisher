#!/usr/bin/env python3
"""Run the boxes one at a time, each reading and writing the record by id. Stdlib only.

  python3 box.py pin       --set <set> --record <dir>
  python3 box.py pin       --set <set> --record <dir> --check <workload-id>
  python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id>
                           [--finish <unfinished measurement id>]
  python3 box.py score     --set <set> --record <dir> --measurement <id>
  python3 box.py candidate --record <dir> --subject <base-subject-id> --diff <file>
                           [--aim <qid> ...] [--title "..."]
  python3 box.py compare   --record <dir> --base <scorecard-id> --candidate <scorecard-id>
  python3 box.py decide    --record <dir> --comparison <id> --candidate <candidate-id>
  python3 box.py diagnose  --record <dir> --scorecard <id>
  python3 box.py agree     --record <dir> --a <scorecard-id> --b <scorecard-id>
                           [--a-reading <name>] [--b-reading <name>]
  python3 box.py subject   --record <dir> (--subject <id> | --candidate <id>) [--diff-out FILE]
  python3 box.py redo      --record <dir> --scorecard <id> [--tally first] [--no-veto]
                           [--scorer-setting key=<json> ...] [keep rule settings, as for decide]
  python3 box.py loop      --record <dir> --base <scorecard-id> [--max-candidates 10]
                           [--no-gain-in-a-row 2] [--gain-points 5] [--gain-items 2]
  python3 box.py report    --record <dir> --base <scorecard-id> [--json recommendations.json]

The latency instruments (reference/boxes.md, "The replay and the simulation"):

  python3 box.py pin       --queries <workload.jsonl> --record <dir> --publisher <url>
                           --environment <env> --package <pkg> [--model-path <file>]
  python3 box.py measure   --instrument replay --record <dir> --workload <id> --subject <id>
                           [--repeats N] [--cold]
  python3 box.py score     --record <dir> --measurement <id> --goldens-from <base measurement id>
  python3 box.py candidate --record <dir> --subject <base-subject-id> --options <options.json>
                           --option <name> [--aim <qid> ...]
  python3 box.py score     --instrument simulation --record <dir> --measurement <base measurement id>
                           [--candidate <candidate-id>] [--set <set>]
  python3 box.py compare   --record <dir> --base <scorecard> --candidate <scorecard> [--noise <scorecard> ...]
  python3 box.py decide    --record <dir> --comparison <id> --candidate <id>
                           [--latency-band <fraction>] [--min-delta-ms <ms>]

The answer run (instrument `answer`) reads a run run_baseline.py finished,
and is tried several times a side, so its scorecards are pooled:

  python3 box.py measure   --instrument answer --record <dir> --workload <id> --subject <id> --run <run>
  python3 box.py compare   --record <dir> --base <sc> [--base <sc> ...] --candidate <sc> [--candidate ...]
  python3 box.py decide    --record <dir> --comparison <id> --candidate <id> [--final] [--explanation "..."]
                           [--confirm [--search-kept]]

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
import dataclasses
import importlib
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from boxes import agree as agree_box  # noqa: E402
from boxes import compare as compare_box  # noqa: E402
from boxes import finish as finish_box  # noqa: E402
from boxes import redo as redo_box  # noqa: E402
from boxes import decide as decide_box  # noqa: E402
from boxes import decide_rules, instruments, pin, score_rules, values  # noqa: E402
from boxes import pin_replay, score_answer, score_search, score_simulation  # noqa: E402
from boxes import search_loop  # noqa: E402
from boxes.store import Store  # noqa: E402

import ledger  # noqa: E402
import rules  # noqa: E402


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
    repo = a.model_repo or server.model_repo
    s = pin.with_model(pin.subject(server), pathlib.Path(repo) if repo else None, a.set)
    st = store_for(a, s.package)
    st.write_workload(w)
    st.write_subject(s)
    # The served model's fields, for Diagnose: whether each has a description and is indexed.
    fields, warning = pin.fields(server)
    st.keep_subject_fields(s.id, fields)
    # Golden's routes and needs for this model version, as the set's routes files hold them.
    r = pin.routes(a.set, w, s)
    if r.items:
        st.write_routes(r)
    print(f"pinned workload {w.id} (version {short(w.version)}, {len(w.items)} items) and subject {s.id} "
          f"(content {short(s.content_hash)}, search {s.search_mode}{model_words(s)}); "
          + (f"{len(fields)} fields of the served model" if fields else "the model's fields were not read")
          + (f" ({warning})" if warning else "")
          + (f"; routes {r.id} for {len(r.items)} question(s)" if r.items else
             "; no routes checked on this model version (golden_routes.py rerun)"))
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
    s = pin.with_model(pin_replay.subject(a.publisher, a.environment, a.package, a.model_path or ""),
                       a.model_repo, pathlib.Path(a.queries).parent)
    st = store_for(a, s.package)
    st.write_workload(w)
    st.write_subject(s)
    print(f"pinned workload {w.id} (version {short(w.version)}, {len(w.items)} queries) and subject {s.id} "
          f"(content {short(s.content_hash)}{model_words(s)})")
    return 0


def model_words(s: values.Subject) -> str:
    if not s.model_commit:
        return "; no model commit"
    return f"; commit {short(s.model_commit)}" + (f" with a change {short(s.model_diff_sha)}" if s.model_diff else "")


def cmd_subject(a: argparse.Namespace) -> int:
    """The steps to serve a Subject's model again (pin.rebuild_steps), or a Candidate applied to it."""
    st = store_for(a)
    cand = st.candidate(a.candidate) if a.candidate else None
    s = st.subject(a.subject or (cand.base_subject_id if cand else ""))
    diff = (cand.diff if cand else s.model_diff)
    if a.diff_out:
        a.diff_out.write_text(diff)
    print(f"subject {s.id}: content {short(s.content_hash)}" + (f", with candidate {cand.id}" if cand else ""))
    print("\n".join(pin.rebuild_steps(s, cand, str(a.diff_out) if a.diff_out and not cand else "")))
    if a.diff_out:
        print(f"wrote {a.diff_out} ({len(diff.encode())} bytes)")
    return 0


def cmd_measure(a: argparse.Namespace) -> int:
    st = store_for(a)
    w, s = st.workload(a.workload), st.subject(a.subject)
    st.target = s.package
    inst = instruments.get(a.instrument)
    server = argparse.Namespace(publisher=s.publisher, environment=s.environment, package=s.package)

    def served_check(when: str) -> None:
        now = pin.served_hash(server)
        if now != s.content_hash:
            raise SystemExit(f"Refused: {when} the measurement, {s.publisher} serves content {short(now)}, "
                             f"not the subject's {short(s.content_hash)}.\nFix: pin again and measure the "
                             f"new subject.")

    old = st.measurement(a.finish) if a.finish else None
    todo = finish_box.unfinished(old, w) if old else w.items
    if a.instrument == score_search.INSTRUMENT and todo and not any(it.get("searchTargets") for it in todo):
        raise SystemExit(f"Refused: no question of workload {w.id} carries search targets, so the search check "
                         f"has nothing to send ({len(todo)} skipped, none an error).\nFix: add them from an answer "
                         f"run's get_context calls: python3 skills/eval-import/scripts/targets_from_run.py --run "
                         f"<run-dir> --set <set-dir> --write, then pin again.")
    if old is not None and old.finished:
        raise SystemExit(f"Refused: measurement {old.id} finished every item; there is nothing to finish.")
    # An instrument that reads a finished run asks no server: the run says what it answered from.
    if inst.live:
        served_check("before")
    m = inst.measure(a, dataclasses.replace(w, items=todo), s)
    if inst.live:
        served_check("after")
    if old is not None:
        try:
            m = finish_box.finish(old, m, w)
        except finish_box.FinishRefused as e:
            raise SystemExit(str(e)) from None
    st.write_measurement(m, s, w)
    from boxes import measure_search
    errors = sum(1 for i in m.items if i["error"])
    what = f"answer run {a.run.name}" if a.run else a.instrument
    counted = (measure_search.said(m.items) if a.instrument == score_search.INSTRUMENT
               else f"{len(m.items)} items, {errors} errors")
    print(f"measured {m.id}: {what} on subject {s.id}, {counted}"
          + ("" if m.finished else " (not finished)")
          + (f"; finishes {old.id}, {len(todo)} item(s) measured again" if old else ""))
    return 0


def cmd_score(a: argparse.Namespace) -> int:
    st = store_for(a)
    m = st.measurement(a.measurement)
    w = st.workload(m.workload_id)
    st.target = st.subject(m.subject_id).package
    inst = instruments.get(a.instrument or m.instrument)
    w, note = inst.workload_now(a, st, w)
    by = inst.scorer(a, st, m, w)
    sc = inst.score(st, m, w, by, inst.context(a))
    st.write_scorer(by)
    st.write_scorecard(sc)
    print(inst.line(sc) + (f"\n{note}" if note else ""))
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
        # Every edit states its kind, and a define edit its attested source (boxes/propose_rules.py).
        from boxes import propose_rules  # noqa: E402
        kind, why = propose_rules.edit_kind(a.edit_kind)
        if why:
            raise SystemExit(f"Refused: {why}.\nFix: --edit-kind <"
                             + "|".join(k["name"] for k in propose_rules.KINDS_OF_EDIT.values()) + ">.")
        source, why = propose_rules.attested_source(kind, a.attested_by)
        said = " ".join((a.why or "").split())
        if why and ((a.attested_by or "").strip() or not said):
            # Something said that names nobody is refused; nothing said asks for a reason and is flagged.
            raise SystemExit(f"Refused: {why}.\nFix: --attested-by \"<the person or the document that says "
                             f"so>\"; or, with none, --why \"<why the edit goes ahead>\": it is stored flagged "
                             f"for a person.")
        c = values.Candidate(base_subject_id=a.subject, diff=a.diff.read_text(), aims=sorted(a.aim or []),
                             title=a.title or "", edit_kind=kind, attested_source=source,
                             unattested_why=said if propose_rules.unattested(kind, source) else "")
    else:
        raise SystemExit("Refused: a candidate is a diff (--diff) or a simulate option (--options, --option).")
    st.write_candidate(c)
    print(f"candidate {c.id} on subject {a.subject}: {c.title or 'untitled'}, aims "
          f"{', '.join(c.aims) or 'none'}"
          + (f". {propose_rules.UNATTESTED_WORDS}" if getattr(c, "unattested_why", "") else ""))
    return 0


def cmd_compare(a: argparse.Namespace) -> int:
    st = store_for(a)
    bases, cands = [st.scorecard(x) for x in a.base], [st.scorecard(x) for x in a.candidate]
    base, cand = bases[0], cands[0]
    st.target = st.subject(base.subject_id).package
    inst = instruments.get(base.instrument)
    if not inst.pooled and (len(bases) > 1 or len(cands) > 1):
        print(f"Refused: the {base.instrument} instrument compares one scorecard a side.\n"
              f"Fix: name one --base and one --candidate.")
        return 1
    others = [st.scorecard(x) for x in a.noise or []]
    if others and inst.noise is None:
        print(f"Refused: the {base.instrument} instrument measures no noise, so --noise names nothing it reads.\n"
              f"Fix: leave --noise out.")
        return 1
    try:
        c = compare_box.pool(bases, cands) if inst.pooled else compare_box.compare(base, cand)
        if inst.noise is not None:
            # What each item moved with nothing changed, as R attaches it before it decides a confirm.
            c = inst.noise(c, base, others, cand)
    except compare_box.CompareRefused as e:
        print(e)
        return 1
    st.write_comparison(c)
    print(compare_line(c))
    return 0


def compare_line(c: values.Comparison) -> str:
    words, key = instruments.get(c.instrument).headline
    g, l = compare_box.moves(c, "gained"), compare_box.moves(c, "lost")
    aside = compare_box.moves(c, "set_aside")
    return (f"compared {c.id}: {words} {fmt(c.base_totals.get(key))} -> "
            f"{fmt(c.candidate_totals.get(key))}; gained {len(g)}"
            + (f" ({', '.join(g)})" if g else "") + f", lost {len(l)}" + (f" ({', '.join(l)})" if l else "")
            + (f", set aside {len(aside)} ({', '.join(aside)})" if aside else ""))


def cmd_decide(a: argparse.Namespace) -> int:
    st = store_for(a)
    c = st.comparison_to_decide(a.comparison)
    cand = st.candidate(a.candidate)
    st.target = st.subject(c.base_subject_id).package
    if cand.base_subject_id != c.base_subject_id:
        print(f"Refused: candidate {a.candidate} applies to subject {cand.base_subject_id}, and the "
              f"comparison's base is {c.base_subject_id}.\nFix: compare the scorecard of the subject the "
              f"candidate was made on.")
        return 1
    # Whether the stored edit changes more than annotations; None when the record does not hold it whole.
    code = rules.code_in_edit(next(iter(st.rows("model_edit", candidate_id=a.candidate)[-1:]), None))
    a.changes_code = None if code is None else bool(code)
    rule = instruments.get(c.instrument).keep_rule(a)
    try:
        d = decide_box.decide(c, rule, cand.aims, a.candidate, at=ledger.now())
    except ValueError as e:
        # Decide's own refusals: a rule of another instrument, or a comparison that is of another candidate
        # (decide_rules.candidate_refusal). Nothing is stored.
        print(e)
        return 1
    st.write_decision(d, c)
    print(f"decided {d.id}: {d.reason}")
    return 0


def cmd_diagnose(a: argparse.Namespace) -> int:
    st = store_for(a)
    sc = st.scorecard(a.scorecard)
    st.target = st.subject(sc.subject_id).package
    name = instruments.get(sc.instrument).diagnose
    if name is None:
        print(f"Refused: no Diagnose for the {sc.instrument} instrument yet.")
        return 1
    box = importlib.import_module(name)
    # The Routes value the Scorecard read: the search Diagnose reads a route's query and state for its causes.
    read = st.routes(sc.routes_id) if sc.routes_id and st.rows("routes", routes_id=sc.routes_id) else None
    found = box.diagnose(sc, st.measurement(sc.measurement_id), at=ledger.now(),
                         fields=st.subject_fields(sc.subject_id), routes=read)
    st.write_findings(sc.id, found)
    items = {i["qid"] for f in found for i in f.items}
    # The conductor runs this (R show prints it as the way to read a search check's evidence), so a
    # held-out question is counted and never named with its searches, its answer or how it was wrong
    # (paid run 9, item 7). The Scorecard's Workload holds each question's split. A person reads those in the
    # history app.
    hidden = frozenset(i["qid"] for i in st.workload(sc.workload_id).items if ledger.is_held_out(i))
    print(f"diagnosed {sc.id}: {len(found)} finding(s) over {len(items)} item(s)"
          + (f", {len(items & hidden)} of them held out and not shown" if items & hidden else ""))
    for f in found:
        print("\n".join(box.lines(f, hidden)))
    return 0


def cmd_agree(a: argparse.Namespace) -> int:
    st = store_for(a)
    sa, sb = st.scorecard(a.a), st.scorecard(a.b)
    st.target = st.subject(sa.subject_id).package
    try:
        g = agree_box.agree(sa, sb, a.a_reading, a.b_reading)
    except agree_box.AgreeRefused as e:
        print(e)
        return 1
    st.write_agreement(g)
    print(agree_box.line(g))
    return 0


def scorer_settings(a: argparse.Namespace) -> dict:
    """The Scorer settings a command changes: each --scorer-setting key=<JSON>, and the named flags."""
    over: dict = {}
    for kv in a.scorer_setting or []:
        k, _, v = kv.partition("=")
        try:
            over[k] = json.loads(v)
        except ValueError:
            over[k] = v
    if a.tally is not None:
        over["tally"] = a.tally
    if a.no_veto:
        over["veto"] = False
    return over


def cmd_redo(a: argparse.Namespace) -> int:
    """Make the boxes after a changed Scorer or keep rule again, from the stored Measurements (boxes/redo.py)."""
    st = store_for(a)
    if a.measurement:
        mine = [sid for t, sid in st.children(a.measurement) if t == "scorecard"]
        if not mine:
            raise SystemExit(f"Refused: measurement {a.measurement} has no Scorecard to make again.\n"
                             f"Fix: python3 box.py score --record {a.record} --measurement {a.measurement} ...")
        a.scorecard = mine[-1]
    if not a.scorecard:
        raise SystemExit("Refused: redo needs --scorecard or --measurement.")
    old = st.scorecard(a.scorecard)
    st.target = st.subject(old.subject_id).package
    over = scorer_settings(a)

    def scorer_for(m: values.Measurement, w: values.Workload, sc: values.Scorecard) -> values.Scorer:
        inst = instruments.get(sc.instrument)
        base = st.scorer(sc.scorer_id).settings if sc.scorer_id else inst.scorer(
            argparse.Namespace(tally="majority", no_veto=False, set=None),
            st, m, w).settings
        unknown = sorted(k for k in over if k not in base)
        if unknown:
            raise SystemExit(f"Invalid --scorer-setting {', '.join(unknown)}: the {sc.instrument} Scorer has no such "
                             f"setting. Fix: one of {', '.join(sorted(base))}.")
        return values.Scorer(instrument=sc.instrument, settings={**base, **over})
    changed_rule = a.final or a.explanation is not None or a.latency_band is not None or a.min_delta_ms is not None
    rule = None
    if changed_rule:
        a.latency_band = decide_rules.LATENCY_BAND if a.latency_band is None else a.latency_band
        a.min_delta_ms = decide_rules.MIN_DELTA_MS if a.min_delta_ms is None else a.min_delta_ms
        rule = instruments.get(old.instrument).keep_rule(a)
    steps = redo_box.redo(st, old.id, scorer_for, rule, at=ledger.now())
    for s in steps:
        if s.kind == "scorecard":
            print(f"{instruments.get(s.new.instrument).line(s.new)} (was {s.old_id})")
        elif s.kind == "comparison":
            print(f"{compare_line(s.new)} (was {s.old_id})")
        else:
            print(f"decided {s.new.id}: {s.new.reason} (was {s.old_id})")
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
    from boxes import diagnose_search
    if not found and any(v["status"] in diagnose_search.FELL_SHORT for v in final.items):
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
    x.add_argument("--model-repo", type=pathlib.Path, default=None,
                   help="the model's git repository (default: eval.toml's [model] repo)")
    x.add_argument("--check", default=None, metavar="WORKLOAD_ID",
                   help="hash the set again and say whether this workload changed")
    x = p("measure")
    x.add_argument("--instrument", choices=sorted(instruments.measuring()), required=True)
    x.add_argument("--workload", required=True)
    x.add_argument("--subject", required=True)
    x.add_argument("--timeout", type=int, default=None,
                   help="seconds per call (default: Measure's, boxes/measure_rules.py: SEARCH_TIMEOUT_S for "
                        "the search check, QUERY_TIMEOUT_S for the replay)")
    x.add_argument("--repeats", type=int, default=None,
                   help="replay: timed calls per query after a warm-up (default: [performance] repeats)")
    x.add_argument("--cold", action="store_true", help="replay: keep the warehouse's result cache out")
    x.add_argument("--run", type=pathlib.Path, default=None,
                   help="answer instrument: the finished run folder to read")
    x.add_argument("--finish", default=None, metavar="MEASUREMENT_ID",
                   help="measure only the items this unfinished measurement has no result for, and add them")
    x = p("score")
    x.add_argument("--set", type=pathlib.Path, default=None,
                   help="the set whose goldens score it; for the simulation, the set whose [performance] limits apply "
                        "(default: the folder of the query set)")
    x.add_argument("--measurement", required=True)
    x.add_argument("--instrument", choices=sorted(instruments.NAMES), default=None,
                   help="default: the measurement's own; `simulation` scores a replay measurement")
    x.add_argument("--goldens-from", default=None, metavar="MEASUREMENT_ID", help="replay: the base replay")
    x.add_argument("--candidate", default=None, help="simulation: the candidate whose tables are forecast")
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
    x.add_argument("--edit-kind", default="", help="a diff: describe, structure, define, curate or index")
    x.add_argument("--attested-by", default="", help="a define edit: the person or document that says so")
    x.add_argument("--why", default="", help="a define edit with no --attested-by: why it goes ahead (it is flagged)")
    x = p("compare")
    x.add_argument("--base", required=True, action="append", help="repeat to pool tries (answer)")
    x.add_argument("--candidate", required=True, action="append", help="repeat to pool tries (answer)")
    x.add_argument("--noise", action="append", metavar="SCORECARD",
                   help="replay: another replay of the base's unchanged model, scored against its own rows; "
                        "repeat. Each query's noise is its move across them and the base, and across the timed "
                        "calls of the base and the candidate, as R measure --confirm measures it")
    x = p("decide")
    x.add_argument("--comparison", required=True)
    x.add_argument("--candidate", required=True)
    x.add_argument("--latency-band", type=float, default=decide_rules.LATENCY_BAND,
                   help="replay and simulation: [performance] latency_band (default: boxes/decide_rules.py)")
    x.add_argument("--min-delta-ms", type=float, default=decide_rules.MIN_DELTA_MS,
                   help="replay and simulation: a change under this is noise (default: boxes/decide_rules.py)")
    x.add_argument("--final", action="store_true",
                   help="answer instrument: no more reruns; what is short of tries stays undecided")
    x.add_argument("--explanation", default=None,
                   help="answer instrument: the written reason a trigger asks for before it is kept")
    x.add_argument("--confirm", action="store_true",
                   help="answer instrument: decide by the confirm check's rule (the kept edits together, on every "
                        "question, against the baseline check), not the keep rule")
    x.add_argument("--search-kept", dest="search_kept", action="store_true",
                   help="with --confirm: every edit it confirms was kept at its search check, so it shows no harm "
                        "(no question lost) where another edit shows its gain (the score rises)")
    x = p("subject")
    x.add_argument("--subject", default=None, help="the Subject to serve again")
    x.add_argument("--candidate", default=None, help="or a Candidate, applied to its base Subject")
    x.add_argument("--diff-out", type=pathlib.Path, default=None,
                   help="write the stored change to apply (the Subject's uncommitted change, or the Candidate's diff)")
    x = p("agree")
    x.add_argument("--a", required=True, help="a scorecard")
    x.add_argument("--b", required=True, help="a scorecard of the same items, scored another way")
    x.add_argument("--a-reading", default=None, help="how A's verdicts read as pass or fail (default: its first)")
    x.add_argument("--b-reading", default=None, help="how B's verdicts read as pass or fail (default: its first)")
    x = p("redo")
    x.add_argument("--scorecard", default=None, help="the Scorecard whose downstream values are made again")
    x.add_argument("--measurement", default=None, help="or: a Measurement, whose latest Scorecard is used")
    x.add_argument("--scorer-setting", action="append", metavar="KEY=JSON",
                   help="a Scorer setting to change (box.py prints them in the scorer table)")
    x.add_argument("--tally", default=None, choices=score_answer.TALLIES, help="answer: how saved votes are tallied")
    x.add_argument("--no-veto", action="store_true", help="answer: do not apply the mustNotUse veto")
    x.add_argument("--latency-band", type=float, default=None, help="a changed keep rule: replay and simulation")
    x.add_argument("--min-delta-ms", type=float, default=None, help="a changed keep rule: replay and simulation")
    x.add_argument("--final", action="store_true", help="a changed keep rule: answer, no more reruns")
    x.add_argument("--explanation", default=None, help="a changed keep rule: answer, the written reason")
    x = p("diagnose")
    x.add_argument("--scorecard", required=True)
    for name in ("loop", "report"):
        x = p(name)
        x.add_argument("--base", required=True, help="the scorecard the loop started from")
        x.add_argument("--max-candidates", dest="max_candidates", type=int, default=None)
        x.add_argument("--no-gain-in-a-row", dest="no_gain_in_a_row", type=int, default=None)
        x.add_argument("--gain-points", dest="gain_points", type=float, default=None)
        x.add_argument("--gain-items", dest="gain_items", type=int, default=None)
    x.add_argument("--json", type=pathlib.Path, default=None, help="also write the report here (recommendations.json)")
    a = ap.parse_args(argv)
    try:
        return {"pin": cmd_pin, "measure": cmd_measure, "score": cmd_score, "candidate": cmd_candidate,
                "compare": cmd_compare, "decide": cmd_decide, "diagnose": cmd_diagnose, "agree": cmd_agree,
                "redo": cmd_redo, "subject": cmd_subject,
                "loop": cmd_loop, "report": cmd_report}[a.cmd](a)
    except SystemExit as e:
        if isinstance(e.code, str):
            print(e.code)
            return 1
        raise


if __name__ == "__main__":
    sys.exit(main())
