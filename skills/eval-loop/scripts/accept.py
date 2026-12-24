#!/usr/bin/env python3
"""Check an edit's runs against the acceptance rules, in one command. Stdlib only.

  python3 eval.py accept --set <set-dir> --run tip-01 --run tip-02 \
      [--baseline record [--baseline more-01 ...]] [--targets q1,q2] [--replay accept-01] [--final]

It checks the quality keep rule (reference/keep-rule.md, one table in the
order the code tests it; the code is boxes/keep_answer.py, its numbers
boxes/decide_rules.py, its tallies boxes/compare_rules.py) over the cases the
candidate runs answered. Evidence is POOLED: every baseline run
(`--baseline`, repeated, plus `--aa`) is one side, every candidate run
(`--run`, repeated) the other, and a case counts once per run that scored it.
An unsure judge is neither a pass nor a fail.

The result's `rules` hold each rule's verdict, `explain` each trigger that
asks for a written reason (`R decide` adds the flip trigger and refuses to
keep without the reason), `result` one of kept, dropped or undecided, and
`reason` its code (boxes/decide_rules.py REASONS): the first rule that failed,
`more_runs`, `doubted_golden`, or the first rule still short of tries.

MORE RUNS NEEDED. When a target has fewer tries than it needs on a side, or a
case that passed before failed with the candidate and has not had its reruns,
the check cannot say yet. It exits 4 and names what to rerun on each model
(`rerun` in the result), unless the edit has already lost: when even every
pending try going its way would not raise the score, it is dropped now.
With `--final` nothing is pending: what is still short of tries leaves the
edit UNDECIDED (exit 5), which is not a drop.

A case whose question or key changed since the baseline is SET ASIDE: it is
in no rule, and as a target it is dropped and listed, so a golden correction
alone never reads as a fix. A case on the `test` split is left out of every
rule: it is the number that is reported.

A golden the judge doubted is cleared when a candidate run matched it, and held
for repair when the judge doubted it on a baseline run too (it then blocks
only itself). One doubted only on the candidate counts as the edit's loss
where it was lost; when the decision hinges on it, the edit is
UNDECIDED (exit 5) until a person repairs the golden.

Every check that decides is appended to <set>/attempts.jsonl (attempts.py),
its outcome kept, dropped or undecided: what was tried, on which cases, and how it
went. That file is what the next edit reads.

Exit 0 kept, 1 dropped, 3 could not check (a run that is not there or did
not finish, the same run named twice, candidates that served different
models), 4 undecided for more runs, 5 undecided for another reason. The result is written to
<workdir>/acceptances/ (and to --result), with a checkpoint commit message that
names the runs.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import dataclasses
import datetime
import json
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import attempts  # noqa: E402
import config  # noqa: E402
import run_index  # noqa: E402
from flip_table import COMPARABLE, config as run_config  # noqa: E402
from ledger import read_jsonl  # noqa: E402
import ledger  # noqa: E402


class CannotCheck(Exception):
    """The check could not be made at all. Exit 3, never 1: a 1 says a rule failed."""


# Settings that change what an answer run measures and are not the model. They
# sit beside flip_table's COMPARABLE rather than in it: a noise band quoted
# across two turn caps is still a band, but an edit accepted across them is
# two changes. `packageSkillsSha` is deliberately absent: a package skill is
# part of the model's repository and an edit may be to it. A pin one side never
# recorded is not counted as moved, so a record made before the pin compares.
RUN_SETTINGS = ("maxTurns", "judgePromptSha", "effort")


def resolve(cfg: config.Config, name: str, kind: str = "run") -> pathlib.Path:
    """A run by label or path; `record` is the main line's newest full run."""
    if name == "record":
        import run_store
        run_store.sync(cfg)
        r = run_index.record(run_index.set_runs(cfg), kind)
        if r is None:
            raise CannotCheck(f"no record run: no complete, full main-line {kind} in "
                              f"{cfg.workdir() / 'runs'}. Fix: run the whole set once, "
                              f"or pull the team's (eval.py pull)")
        return pathlib.Path(r["path"])
    p = pathlib.Path(name)
    p = p if p.is_dir() else cfg.workdir() / "runs" / name
    if not (p / "run.json").exists():
        raise CannotCheck(f"no run at {p}")
    # A run that did not finish (`latest` moved mid-run, cases left open after
    # --recover) is not a measurement of anything, whoever named it.
    status = run_config(p).get("status")
    if status != "complete":
        raise CannotCheck(f"{p.name} is {status!r}, not complete, so it measures nothing. "
                          f"Fix: name a run that finished, or run it again")
    return p


@dataclasses.dataclass(frozen=True)
class StoredRun:
    """An answer run this machine holds no folder of, read from the Scorecard its workflow stored (R measure):
    its label, its `measurement` row, the Subject it measured and that Scorecard."""
    name: str
    row: dict[str, Any]
    subject: Any
    card: Any


STORED = "stored:"


def stored_run(folders: list[pathlib.Path], label: str) -> StoredRun:
    """The run named `label` from these folders of stored rows."""
    from boxes import store as box_store
    if not folders:
        raise CannotCheck(f"{STORED}{label} names a run of the record. Fix: name its folder of rows with --rows")
    st = box_store.Store(folders[0], "", also=folders[1:])
    row = st.run_scorecard_row(label)
    if row is None:
        raise CannotCheck(f"no Scorecard of {label} in {', '.join(map(str, folders))}. "
                          f"Fix: name the folder that holds the rows of its workflow run")
    m = st.measurement_row(row["measurement_id"])
    if m.get("status") != "complete":
        raise CannotCheck(f"{label} is {m.get('status')!r}, not complete, so it measures nothing. "
                          f"Fix: name a run that finished, or run it again")
    try:
        return StoredRun(label, m, st.subject(row["subject_id"]), st.scorecard(row["scorecard_id"]))
    except box_store.NoVerdicts as e:
        raise CannotCheck(str(e).removeprefix("Refused: ")) from e


def stored_card(r: StoredRun, w: Any, k: Any, s: Any) -> tuple[Any, dict[str, str]]:
    """(its Scorecard, read against the set as it is now; each question whose golden changed since it was judged, with
    the hash of the golden it was judged by).
    A folder's answers are scored again on every check, so each of its verdicts carries today's hashes. A stored
    verdict cannot be scored again: where the golden it was judged by is not today's, it says nothing about
    today's, and the question is set aside."""
    now = {x["qid"]: x for x in w.shas}
    moved = {v["qid"]: v["golden_sha"] for v in r.card.items if v["qid"] in now and v.get("golden_sha")
             and v["golden_sha"] != now[v["qid"]]["golden_sha"]}
    asked = {it["qid"] for it in w.items}
    want = {"workload_id": w.id, "workload_version": w.version, "items_version": w.items_version,
            "goldens_version": w.goldens_version, "golden_id": k.id, "subject_id": s.id,
            "items": values.stamp([v for v in r.card.items if v["qid"] in asked], w)}
    # Unchanged, it is the stored value and keeps its id.
    if all(getattr(r.card, f) == v for f, v in want.items()):
        return r.card, moved
    return dataclasses.replace(r.card, **want), moved


def identity(run: pathlib.Path | StoredRun) -> tuple:
    """What a run is, wherever its folder sits: the run id and start its
    run.json recorded. A copy of a run is the same run. A run.json with
    neither (an old or hand-made folder) is known by its resolved path."""
    if isinstance(run, StoredRun):
        return ("run", run.name)
    r = run_config(run)
    rid = r.get("runId") or r.get("label")
    return ("run", rid, r.get("started")) if rid else ("path", str(run.resolve()))


def distinct(baseline: pathlib.Path, candidates: list[pathlib.Path]) -> None:
    """Refuse one run counted twice. "Twice" is two measurements, not two names."""
    seen: dict[tuple, str] = {}
    for c in candidates:
        r = identity(c)
        if r == identity(baseline):
            raise CannotCheck(f"{c.name} is the baseline, so it cannot also be a candidate. "
                              f"Fix: name the runs made after the edit")
        if r in seen:
            raise CannotCheck(f"{c.name} is named twice. The rule is two runs, each with "
                              f"its own answers. Fix: run the edit a second time under "
                              f"another --label and name both")
        seen[r] = c.name


# The pins that name the model's bytes, by name and how to read each.
MODEL_CONTENT = (
    ("packageVersion.contentHash", lambda r: (r.get("packageVersion") or {}).get("contentHash")),
    ("packageSha", lambda r: r.get("packageSha")),
    ("modelSha", lambda r: r.get("modelSha")))


def subject_of(run: pathlib.Path | StoredRun) -> Any:
    if isinstance(run, StoredRun):
        return run.subject
    try:
        return pin.subject_of_run(run_config(run))
    except pin.PinRefused as e:
        raise CannotCheck(f"{run.name}: {e}") from e


def one_model(candidates: list[pathlib.Path]) -> None:
    """Refuse candidates that served different models. "Twice" is two runs of ONE
    edit: a run of edit A and a run of edit B are one measurement of each.

    Compared on every content pin all the candidates recorded. `modelGitSha` is
    not one: the commit moves with unrelated changes in the repository.
    """
    if any(isinstance(c, StoredRun) for c in candidates):
        # The record holds one hash of what a run measured: its Subject's.
        shared = [("the model's content", [subject_of(c).content_hash for c in candidates])]
    else:
        shared = [(k, [get(run_config(c)) for c in candidates]) for k, get in MODEL_CONTENT]
    shared = [(k, vs) for k, vs in shared if None not in vs]
    if not shared:
        raise CannotCheck(f"none of {', '.join(c.name for c in candidates)} records the model's "
                          f"content ({', '.join(k for k, _ in MODEL_CONTENT)}), so they cannot "
                          f"be shown to be runs of one edit. Fix: run the edit with "
                          f"eval.py run, which records modelSha")
    for k, vs in shared:
        if len(set(vs)) > 1:
            raise CannotCheck(f"the candidates served different models: {k} is "
                              + ", ".join(f"{v} in {c.name}" for c, v in zip(candidates, vs))
                              + ". Two runs of one edit share it. Fix: name runs of the same "
                                "edit, or run this edit a second time")


def same_measurement(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Do two runs share every pin, the model's included, and the same cases?

    The model is the same when the served package's content hash is the same.
    The repository's commit is only consulted when a run has no content hash:
    in a repository that holds more than the model, the commit moves with every
    unrelated change, and two runs of one unchanged package then never pair.
    Measured: two nights of one package, identical in every other pin, differed
    in `modelGitSha` alone.
    """
    def content(r: dict[str, Any]) -> Any:
        return (r.get("packageVersion") or {}).get("contentHash")
    same_content = content(a) is not None and content(a) == content(b)
    pins = [k for k in (*COMPARABLE, *RUN_SETTINGS) if not (same_content and k == "modelGitSha")]
    return (all(a.get(k) == b.get(k) for k in pins)
            and (a.get("slice") or {}).get("qids") == (b.get("slice") or {}).get("qids"))


def find_aa(cfg: config.Config, baseline: pathlib.Path,
            candidates: list[pathlib.Path] = ()) -> pathlib.Path | None:
    """A second run of the baseline: the newest other complete main-line run
    with its exact pins. Two nights with no edit between them are one. Never
    the baseline or a candidate, by what the run is (identity), so a copy of
    either in another folder is passed over too."""
    base = run_config(baseline)
    not_these = {identity(baseline), *(identity(c) for c in candidates)}
    fits = [r for r in run_index.set_runs(cfg)
            if r["kind"] in ("run", "slice") and r.get("status") == "complete"
            and not r.get("experiment")
            and identity(pathlib.Path(r["path"])) not in not_these
            and same_measurement(base, run_config(pathlib.Path(r["path"])))]
    best = max(fits, key=lambda r: (r.get("started") or "", r["run"]), default=None)
    return pathlib.Path(best["path"]) if best else None


# The keep rule itself lives in boxes/keep_answer.py, so accept.py and the
# boxes' Decide run one copy; its numbers are Decide's (boxes/decide_rules.py).
# The pairing is Compare's (boxes/compare.pool): each run is Measured and
# Scored (boxes/chain.run_scorecard), and the two sides' Scorecards pooled.
from boxes import chain, compare, decide, decide_rules, keep_answer, pin, score_answer, score_rules, values  # noqa: E402
from boxes.keep_answer import CRITICAL_TAG, KEEP_RULE_VERSION  # noqa: E402,F401


def passed(v: dict[str, Any]) -> bool | None:
    """A verdict's pass (True), fail (False), or neither (None): an
    unsure judge and an answer that does not count are neither."""
    return score_rules.passed(v.get("verdict")) if v.get("counts") else None


def unstable(cards: list[Any]) -> list[str]:
    """The questions a pooled baseline's later runs disagree with its first
    run on, pass against fail. A question on the test split decides nothing."""
    first = {v["qid"]: passed(v) for v in cards[0].items if v.get("split") != "test"}
    return sorted({v["qid"] for sc in cards[1:] for v in sc.items
                   if None not in (first.get(v["qid"]), passed(v)) and first[v["qid"]] != passed(v)})


# The order of check()'s result, as it was before the rules moved.
RESULT_KEYS = ("baseline", "baselines", "candidates", "aa", "unstable", "openTargets", "namedTargets",
               "noise", "regressions", "heldOutBroke", "heldOutShort", "heldOutUnmeasured", "unstableOnBoth", "unstableAtBase", "targetsFixed", "testCasesLeftOut", "replay",
               "targets", "notDevTargets", "setAside", "setAsideTargets", "doubtedGoldens", "haltWhy",
               "doubtedWithEdit", "heldForRepair", "heldWhy", "heldTargets", "doubtedButMatched",
               "evidence", "rerun", "rerunTries", "score", "explain", "rules", "result", "reason", "questions",
               "notes", "ruleVersion")


def check(cfg: config.Config, baseline: pathlib.Path | list[pathlib.Path], candidates: list[pathlib.Path],
          targets: list[str] | None, replay: pathlib.Path | None,
          aa: pathlib.Path | None = None, final: bool = False,
          first_pin: dict[str, str] | None = None, record: pathlib.Path | None = None,
          record_names: tuple[str, str] = ("", ""), rows: list[pathlib.Path] = ()) -> dict[str, Any]:
    """Score each run, pool the two sides (Compare), and apply the keep rule
    (boxes/keep_answer.py) to the Comparison. `first_pin` is the workflow
    run's first pin of each golden: a question whose golden changed since is
    set aside, awaiting sign-off.

    The keep rule reads the Comparison and nothing else, so its reading here
    is the one Decide makes of the same Comparison (keep_answer.read). The
    result holds that Comparison whole.

    `record` is a record folder (R's out folder): each
    Scorecard read here that it does not hold is stored there, with its
    Scorer, so the Comparison's parents are in the record and the decision
    made on it can be made again (box.py redo). `record_names` are the
    target and the workflow run those rows are stored under (R's own).
    `rows` are more folders of its rows, read and never written."""
    bases = list(baseline) if isinstance(baseline, list) else [baseline]
    bases += [aa] if aa is not None else []
    try:
        w = pin.workload(cfg.set_dir)
    except pin.PinRefused as e:
        raise CannotCheck(f"the set cannot be pinned: {e}") from e
    k = score_answer.goldens(cfg.set_dir, w.id)

    st = None
    if record is not None:
        from boxes import store as box_store
        st = box_store.Store(record, record_names[0] or str(cfg.get("model", "package") or ""),
                             workflow_run_id=record_names[1], also=rows)

    def cards(runs: list[pathlib.Path]) -> list[Any]:
        # One side is one model (one_model): its runs are tries of one Subject.
        # A stored one's first, so its Scorecard is read as stored.
        s = subject_of(next((r for r in runs if isinstance(r, StoredRun)), runs[0]))
        out = []
        for r in runs:
            if isinstance(r, StoredRun):
                if (r.subject.package, r.subject.model_path) != (s.package, s.model_path):
                    raise CannotCheck(f"{r.name} measured {r.subject.package}/{r.subject.model_path}, and another run "
                                      f"of its side {s.package}/{s.model_path}. Fix: name runs of one model")
                sc, moved = stored_card(r, w, k, s)
                judged_by_another.update(moved)
                if st is not None and not st.rows("scorecard", scorecard_id=sc.id):
                    if not any(x.get("goldens_version") == w.goldens_version
                               for x in st.rows("workload", workload_id=w.id)):
                        st.write_workload(w)
                    st.write_scorecard(sc)
                out.append(sc)
                continue
            m, sc, by = chain.run_scorecard(cfg.set_dir, r, w, k, s, st)
            if st is not None:
                chain.keep_scorecard(st, m, sc, by, s, w, r.name)
            out.append(sc)
        return out
    judged_by_another: dict[str, str] = {}
    B, C = cards(bases), cards(candidates)
    # Read as a golden changed since the run's first pin: set aside until it is signed off.
    first_pin = {**(first_pin or {}), **judged_by_another}
    try:
        c = compare.pool(B, C, first_pin)
    except compare.CompareRefused as e:
        raise CannotCheck(str(e)) from e
    extra: dict[str, dict[str, Any]] = {}
    if replay is not None:
        # The replay beside the one it was compared with, through Compare (boxes/chain.folder_comparison).
        meta = run_config(replay)
        try:
            c_ = chain.folder_comparison(replay) if (replay / "run.json").is_file() else None
        except compare.CompareRefused:
            c_ = None
        cmp_ = decide.replay_lists(c_, meta.get("latencyBand") or decide_rules.LATENCY_BAND,
                                   meta.get("minDeltaMs") if meta.get("minDeltaMs") is not None
                                   else decide_rules.MIN_DELTA_MS) if c_ else None
        # A comparison over no query held nothing: every query errored, was
        # missing, or changed its text.
        extra["rows held"] = {"ok": bool(cmp_) and not cmp_.get("blocked") and cmp_.get("compared", 0) > 0,
                              "detail": ("no comparison in that replay: run it with --baseline"
                                         if not cmp_ else f"{len(cmp_['rows_changed'])} changed, "
                                         f"{len(cmp_['broke'])} broke, "
                                         f"{len(cmp_.get('missing') or [])} missing, over {cmp_['compared']}")}
    # What moved besides the model, and which doubted goldens a candidate try matched, are read from the
    # Comparison (keep_answer.settings_moved, the tries): the same facts box.py decide reads.
    r = keep_answer.from_comparison(c, targets, final=final, extra_rules=extra)
    r.update({"baseline": bases[0].name, "baselines": [b.name for b in bases],
              "candidates": [c_.name for c_ in candidates], "aa": aa.name if aa else None,
              "unstable": unstable(B), "replay": replay.name if replay else None})
    # The Comparison it decided on, whole: R decide stores it as the record's value.
    return {**{k_: r[k_] for k_ in RESULT_KEYS}, "comparison": dataclasses.asdict(c)}


def subject(what: str, width: int = 72) -> str:
    """A commit subject from an edit's description: whole when it fits, else
    cut at a word and marked, never mid-word. The full text goes in the body."""
    text = " ".join(what.split())
    if len(text) <= width:
        return text
    cut = text[:width].rsplit(" ", 1)[0].rstrip(",;:(-")
    return cut + "..."


def commit_message(r: dict[str, Any], what: str) -> str:
    full = " ".join(what.split())
    head = subject(full)
    lines = [f"checkpoint: {head}", ""] + ([full, ""] if head != full else []) + [
             f"Accepted against {r['baseline']}: " + ", ".join(
                 f"{k} ({v['detail']})" for k, v in r["rules"].items()) + ".",
             f"Targets: {', '.join(r['targets']) or 'none'}.",
             f"Runs: {', '.join(r['candidates'])}"
             + (f"; replay {r['replay']}" if r["replay"] else "") + "."]
    return "\n".join(lines)


def exit_code(r: dict[str, Any]) -> int:
    """0 kept, 1 dropped, 4 undecided for more runs, 5 undecided otherwise."""
    return {"kept": 0, "dropped": 1}.get(r["result"], 4 if r["reason"] == "more_runs" else 5)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--run", action="append", required=True,
                    help="a candidate run, by label or path; give it at least twice. `stored:<label>` is a run this "
                         "machine holds no folder of, read from the Scorecard stored for it in a --rows folder")
    ap.add_argument("--baseline", action="append", default=None,
                    help="a run of the model before the edit; repeat it to pool more (the first "
                         "is the one compared for set changes and pins). Default: record, the "
                         "newest full main-line run")
    ap.add_argument("--targets", default=None, help="comma-separated qids the edit is meant to fix")
    ap.add_argument("--replay", default=None, help="a query replay of the edit, compared with --baseline")
    ap.add_argument("--what", default=None, help="one line for the commit message")
    ap.add_argument("--rules-only", action="store_true",
                    help="print the rules, not what to do next: the caller decides (R decide)")
    ap.add_argument("--aa", default=None,
                    help="a second run of the baseline, pooled with it. Default: found by "
                         "itself, the newest other complete run with the baseline's exact pins, "
                         "when only one --baseline is named. `none` to use none")
    ap.add_argument("--final", action="store_true",
                    help="no more reruns: targets short of tries leave it undecided, a case that "
                         "failed once is noise")
    ap.add_argument("--first-pin", type=pathlib.Path, default=None,
                    help="a JSON file of qid -> golden_sha as the workflow run first pinned them: a question "
                         "whose golden changed since is set aside, awaiting sign-off")
    ap.add_argument("--result", type=pathlib.Path, default=None,
                    help="also write the result JSON here")
    ap.add_argument("--record", type=pathlib.Path, default=None,
                    help="a record folder: each Scorecard read here that it does not hold is stored there, so the "
                         "decision made on this check can be made again from the record (R decide passes its out "
                         "folder)")
    ap.add_argument("--record-target", default=None, help="with --record: the target those rows are stored under")
    ap.add_argument("--record-run", default=None, help="with --record: the workflow run that stores them")
    ap.add_argument("--rows", action="append", type=pathlib.Path, default=[],
                    help="a folder of the record's rows (repeatable), where a `stored:<label>` run is read")
    ap.add_argument("--issue", action="append", default=None,
                    help="the diagnosed issue this edit is for (recorded with the attempt)")
    ap.add_argument("--patch", type=pathlib.Path, default=None,
                    help="the edit as a diff file (recorded with the attempt, so the same "
                         "edit is recognised if it is proposed again)")
    ap.add_argument("--lesson", default=None,
                    help="one sentence about the model that the next edit should know")
    ap.add_argument("--no-record", action="store_true",
                    help="do not append this check to <set>/attempts.jsonl")
    a = ap.parse_args(argv)
    cfg = config.load(a.set_dir)
    try:
        def named(name: str) -> pathlib.Path | StoredRun:
            return stored_run(a.rows, name.removeprefix(STORED)) if name.startswith(STORED) else resolve(cfg, name)
        bases = [named(b) for b in (a.baseline or ["record"])]
        candidates = [named(r) for r in a.run]
        replay = resolve(cfg, a.replay, "perf") if a.replay else None
        for b in bases:
            distinct(b, candidates)
        one_model(candidates)
        if len(bases) > 1:
            one_model(bases)
        aa = (None if a.aa == "none" else resolve(cfg, a.aa) if a.aa
              else find_aa(cfg, bases[0], candidates) if len(bases) == 1 and not isinstance(bases[0], StoredRun) else None)
        if aa is not None and identity(aa) in {identity(c) for c in candidates}:
            raise CannotCheck(f"{aa.name} is a candidate, so it cannot also be the second "
                              f"run of the baseline")
        if aa is not None and isinstance(bases[0], StoredRun):
            raise CannotCheck(f"{bases[0].name} is read from the record, which holds not every pin of it, so {aa.name} "
                              f"cannot be shown to be a second run of it. Fix: name both with --baseline")
        if aa is not None and not same_measurement(run_config(bases[0]), run_config(aa)):
            raise CannotCheck(f"{aa.name} is not a second run of {bases[0].name}: their pins "
                              f"differ, so a case that differs between them is not noise. "
                              f"Fix: name a run made with nothing changed, or --aa none")
    except CannotCheck as e:
        print(f"could not check: {e}", file=sys.stderr)
        # The reason goes to --result too, so a caller that ran this check
        # can record it with the attempt.
        if a.result:
            a.result.parent.mkdir(parents=True, exist_ok=True)
            a.result.write_text(json.dumps({"result": "undecided", "reason": "cannot_check",
                                            "detail": str(e)}, indent=1) + "\n")
        return 3
    targets = a.targets.split(",") if a.targets else None
    first = json.loads(a.first_pin.read_text()) if a.first_pin and a.first_pin.is_file() else None
    r = check(cfg, bases, candidates, targets, replay, aa, final=a.final, first_pin=first, record=a.record,
              record_names=(a.record_target or "", a.record_run or ""), rows=a.rows)
    # What this prints is read by whoever conducts the run: a held-out question is counted, never named.
    # The result's lists keep the ids, for the record and for --rerun.
    hidden = keep_answer.held_out_of(r["comparison"])

    def names(words: Any) -> str:
        by = {w.split(" (", 1)[0]: w for w in words}
        return decide_rules.names_of(list(by), hidden, by.get)
    print(f"acceptance: {', '.join(r['candidates'])} against {', '.join(r['baselines'])}")
    for name, rule in r["rules"].items():
        tag = "ok  " if rule["ok"] else "MORE" if rule["ok"] is None else "FAIL"
        print(f"  {tag} {name:<14} {rule['detail']}")
    sc = r["score"]
    if sc["lost"]:
        print(f"  lost ({len(sc['lost'])}): {', '.join(sc['lost'])}")
    if r["unstableAtBase"]:
        print(f"  set aside, {decide_rules.UNSTABLE_WORDS}: {', '.join(r['unstableAtBase'])}")
    for k, qs in r["explain"].items():
        print(f"  EXPLAIN {k}: {names(qs)}")
    if r["unstable"]:
        print(f"  unstable in the baseline (passed in one run, failed in another): "
              f"{names(r['unstable'])}")
    if len(r["baselines"]) == 1:
        print("  noise: one baseline run only. A target that fails by itself now and then "
              "needs a second run to show anything. Fix: run the baseline once more with "
              "nothing changed, or pass --aa <run>")
    if r["testCasesLeftOut"]:
        print(f"  {r['testCasesLeftOut']} case(s) on the test split left out of every rule")
    if r["notDevTargets"]:
        print(f"  not counted as targets (holdout or test): {names(r['notDevTargets'])}")
    if r["setAside"]:
        print(f"  set aside (the question or its golden changed since the baseline, or a try of it had its fields "
              f"served unpicked): {names(r['setAside'])}")
        if r["setAsideTargets"]:
            print(f"    not counted as targets (set aside): {names(r['setAsideTargets'])}")
    if r["doubtedGoldens"]:
        print(f"  UNDECIDED: the judge doubts the golden on {names(r['doubtedGoldens'])}, and the decision "
              f"hinges on it: {r['haltWhy']}. Settle each through the golden side door first "
              f"(golden-side-door.md).")
    before = [q for q in r["heldForRepair"] if q not in r["doubtedWithEdit"]]
    if before:
        print(f"  held for repair (the judge doubted the golden before this edit too, so it blocks only "
              f"itself): {names(before)}")
    if r["doubtedWithEdit"]:
        print(f"  held for repair (doubted only with the edit; counted as the edit's loss where it was "
              f"lost, and the decision does not hinge on it): {names(r['doubtedWithEdit'])}. "
              f"Repair its golden; a person reviews it")
        if r["heldTargets"]:
            print(f"    not counted as targets (held): {names(r['heldTargets'])}")
    for q, m in sorted(r["doubtedButMatched"].items()):
        print(f"  {names([q])}: doubted, but matched in {', '.join(m)}. Not undecided: the golden was "
              f"reachable, so the case counts by its results. No repair is started for it: follow this line, "
              f"not the run's own line about a doubted golden. If its tries disagree, R show lists it as "
              f"unstable, with a finding that says whether the model or the rubric is fixed")
    out = cfg.workdir() / "acceptances"
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (out / f"{stamp}.json").write_text(json.dumps(r, indent=1) + "\n")
    if a.result:
        a.result.parent.mkdir(parents=True, exist_ok=True)
        a.result.write_text(json.dumps(r, indent=1) + "\n")
    if not a.no_record and r["reason"] != "more_runs":
        diff = None
        if a.patch:
            try:
                diff = a.patch.read_text()
            except OSError as e:
                print(f"  ! --patch {a.patch} could not be read ({e}); the attempt is "
                      f"recorded without its edit", file=sys.stderr)
        where = attempts.append(cfg.set_dir, attempts.row(
            what=a.what or "", outcome=r["result"],
            baseline=r["baseline"], aa=r["aa"], candidates=r["candidates"],
            # The next edit is proposed from this file, so no held-out question is named in it either.
            targets=[q for q in r["targets"] + r["setAsideTargets"] + r["heldTargets"] if q not in hidden],
            issue_ids=a.issue,
            # Why it was not kept: the rules that failed when it was dropped, the ones that could not be
            # read when it is undecided. A rule that could not be read is never listed as failed.
            failed={k: v["detail"] for k, v in r["rules"].items()
                    if v["ok"] is (None if r["result"] == "undecided" else False)}
            | ({"doubted goldens": names(r["doubtedGoldens"])} if r["doubtedGoldens"] else {}),
            effect={"targets": len(r["targets"]), "targetsFixed": len(r["targetsFixed"]),
                    "regressions": [names([x]) for x in r["regressions"]], "unstable": len(r["unstable"])},
            diff=diff, lesson=a.lesson))
        print(f"  recorded in {where}")
    if a.rules_only:
        return exit_code(r)
    if r["result"] == "kept" and r["explain"]:
        print("\nevery rule holds, and a trigger above fired: write down what the edit changed in "
              "behaviour and why its gains outweigh its losses before you keep it (R decide --explain).")
    if r["result"] == "kept" and a.what:
        print("\nevery rule holds. Checkpoint with:\n")
        print(commit_message(r, a.what))
    elif r["result"] == "kept":
        print('\nevery rule holds. Checkpoint: commit the edit with a message that says what it does '
              '(--what "<one line>" prints one).')
    elif r["reason"] == "more_runs":
        tb, tc = r["rerunTries"]["baseline"], r["rerunTries"]["candidate"]

        def times(t: dict[str, int]) -> str:
            return keep_answer.times_words(t, hidden)
        print("\nmore runs needed: rerun"
              + (f" {times(tb)} on the baseline model" if tb else "")
              + (" and" if tb and tc else "")
              + (f" {times(tc)} on the candidate" if tc else "")
              + ", then check again naming every run.")
        for side, t, model in (("baseline", tb, "the baseline model"), ("candidate", tc, "the candidate")):
            if t:
                n = max(t.values())
                print(f"  with {model} served, {f'{n} times' if n != 1 else 'once'}, each under its own label: eval.py "
                      f"run --rerun {out / f'{stamp}.json'} --rerun-side {side} --label <label>")
    elif r["result"] == "undecided":
        unread = [f"{k} ({v['detail']})" for k, v in r["rules"].items() if v["ok"] is None]
        print("\nundecided, not dropped: "
              + ("a doubted golden decides it" if r["doubtedGoldens"] else "; ".join(unread) or "a rule could not be read")
              + ".")
    else:
        print("\ndropped: fix the failing rule, or revert the edit.")
    return exit_code(r)


if __name__ == "__main__":
    sys.exit(main())
