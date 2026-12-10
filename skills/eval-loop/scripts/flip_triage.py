#!/usr/bin/env python3
"""Classify every question whose verdict changed between two runs of the same
model, and name who fixes it. Stdlib only, plus `claude`.

  python3 flip_triage.py --a <runs>/<run a> --b <runs>/<run b> --set <set>

Two runs of one model version, one set and one harness should agree. Where
they do not, a single run's number is a draw, not a measurement. Each flip is
one of five classes, each with its own owner:

  model_ambiguous     the two answers took different readings the model leaves
                      open (period, population, measure, grain). Owner: the
                      model, with a doc line or a default.
  question_or_rubric  the question itself is open, or the rubric is too strict
                      or vague. Owner: the set, by a person.
  key_wrong           the golden is wrong. Owner: the set, by a person.
  run_failed          timeout, error, turn limit or contamination. Owner: the
                      harness. Decided here from the run's own record, before
                      any agent is asked.
  answerer_slip       same reading, one answer simply got it wrong. Owner: the
                      answering skills; noise.

A separate agent judges each other flip, holding the question, its golden,
both answers, both final queries and the target model's text (its .malloy
files, cut at MODEL_CAP characters). With the model in hand it can tell a
reading the model leaves open from a line the wrong answer ignored, and an
`answerer_slip` must quote that line. It answers with a class and a dimension, both from fixed lists;
no prose is kept, because the agent held the golden. A reply outside the lists
leaves the flip unclassified (class ""). Writes `<b>/flips.jsonl`, which
`record.py check` reads.
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import pathlib
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import agent_harness  # noqa: E402
from ledger import read_jsonl  # noqa: E402
import ledger  # noqa: E402

from record import FLIP_CLASSES as CLASSES, FLIP_OWNER  # noqa: E402  (one definition of the classes)

OWNERS = {**FLIP_OWNER, "": ""}
DIMENSIONS = ("period", "population", "measure", "grain", "tie_order", "rounding", "unit", "other")
# The most model text one prompt carries. A model past it is cut, and says so.
MODEL_CAP = 60000

PROMPT = """Two runs of the same model, question set and harness gave different verdicts
for one question. Decide why, from the evidence below.

Classes (pick one):
- model_ambiguous: the two answers took different readings the model leaves open (which
  period, population, measure, grain).
- question_or_rubric: the question itself is open, or the rubric is too strict or vague.
- key_wrong: the answer key is wrong.
- answerer_slip: the same reading, but one answer simply got it wrong.

Both runs finished: the harness has already checked each run's record for a
timeout, an error, the turn limit and contamination, and found none. A failed
run is not one of your classes.

Two rules decide between model_ambiguous and answerer_slip. Read the two final
queries and the MODEL below:
- If the two queries differ in a field, filter, period, population, grain or
  measure, and the model text does not say which is right, the class is
  model_ambiguous.
- answerer_slip requires a line of the model that the wrong answer ignored. Put
  that line, quoted exactly, in "quote". No quote, not a slip.

`dimension` names what differed: period, population, measure, grain, tie_order, rounding,
unit, or other.

Reply with ONE JSON object and nothing else:
{{"class": "...", "dimension": "...", "quote": "the model line, for answerer_slip only"}}

EVIDENCE
{evidence}

MODEL
{model}
"""


def by_qid(run: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Each question's attempt and score events from one run."""
    out: dict[str, dict[str, Any]] = {}
    for e in read_jsonl(run / "events.jsonl"):
        q = e.get("qid")
        if q and e.get("kind") in ("attempt", "score"):
            out.setdefault(q, {})[e["kind"]] = e
    return out


def side(run: pathlib.Path, ev: dict[str, Any], qid: str) -> dict[str, Any]:
    a, s = ev.get("attempt") or {}, ev.get("score") or {}
    answer = a.get("answer_text")
    p = run / "artifacts" / qid / "answer.md"
    if not answer and p.is_file():
        answer = p.read_text()
    return {"run": run.name, "verdict": s.get("verdict"), "judge_reason": s.get("reason"),
            "final_query": a.get("final_query"), "answer": (answer or "")[:4000],
            "run_error": a.get("run_error"), "contaminated": a.get("contaminated"),
            "turns": a.get("num_turns")}


def model_text(set_dir: pathlib.Path, run: pathlib.Path, cap: int = MODEL_CAP) -> str:
    """The target model's .malloy files, each under its path, cut at `cap`.
    From the set's [model] repo; else the snapshot the run wrote."""
    files: list[tuple[str, str]] = []
    try:
        import config
        repo = config.load(set_dir).get("model", "repo")
    except Exception:  # noqa: BLE001 -- no eval.toml: fall back to the run's snapshot
        repo = None
    root = pathlib.Path(str(repo)) if repo else None
    if root is not None and not root.is_absolute():
        root = (set_dir / root).resolve()
    if root is not None and root.is_dir():
        for f in sorted(root.rglob("*.malloy")):
            rel = f.relative_to(root)
            if not any(part.startswith(".") or part == "node_modules" for part in rel.parts):
                files.append((str(rel), f.read_text(errors="replace")))
    if not files and (run / "model.malloy").is_file():
        files.append(("model.malloy", (run / "model.malloy").read_text(errors="replace")))
    if not files:
        return "(the model text could not be found)"
    text = "".join(f"--- {name}\n{body}\n" for name, body in files)
    if len(text) > cap:
        text = text[:cap] + f"\n(cut: the model is {len(text)} characters, only the first {cap} are shown)"
    return text


def classify(got: dict[str, Any]) -> tuple[str, str]:
    """The class and dimension of a classifier's reply. An answerer_slip
    without a quoted model line is not a slip: the model did not say which
    reading was right, so it is model_ambiguous. A reply of run_failed is
    left unclassified: only the run's record says a run failed."""
    # run_failed is read from the run's own record (failed_run), never from
    # an agent: on 2026-12-10 the agent called a holdout flip run_failed when
    # both runs had finished cleanly, and that one reply made the check INVALID.
    cls = got.get("class") if got.get("class") in CLASSES and got.get("class") != "run_failed" else ""
    dim = got.get("dimension") if got.get("dimension") in DIMENSIONS else ""
    if cls == "answerer_slip" and not str(got.get("quote") or "").strip():
        cls = "model_ambiguous"
    return cls, dim


def failed_run(s: dict[str, Any]) -> bool:
    """A side the harness, not the answer, explains: an error, contamination,
    or no verdict for any reason but the golden's own state (`golden_*`)."""
    if s.get("run_error") or s.get("contaminated"):
        return True
    return s.get("verdict") is None and not str(s.get("judge_reason") or "").startswith("golden_")


def prompt(evidence: dict[str, Any], model: str) -> str:
    return PROMPT.format(evidence=json.dumps(evidence, indent=1, default=str)[:24000], model=model)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--a", required=True, type=pathlib.Path)
    ap.add_argument("--b", required=True, type=pathlib.Path)
    ap.add_argument("--set", required=True, dest="set_dir", type=pathlib.Path)
    ap.add_argument("--model", default="opus")
    ap.add_argument("--parallel", type=int, default=4)
    a = ap.parse_args(argv)

    cases = {c["qid"]: c for c in ledger.read_cases(a.set_dir)}
    ra, rb = by_qid(a.a), by_qid(a.b)
    model = model_text(a.set_dir, a.b)
    import flip_table  # one definition of a flip: a move between pass and fail
    flips = sorted(q for q in set(ra) & set(rb)
                   if {flip_table.outcome((ra[q].get("score") or {}).get("verdict")),
                       flip_table.outcome((rb[q].get("score") or {}).get("verdict"))} == {"pass", "fail"})
    print(f"{len(flips)} of {len(set(ra) & set(rb))} questions moved between pass and fail in "
          f"{a.a.name} and {a.b.name}", file=sys.stderr)

    def judge(qid: str) -> dict[str, Any]:
        sa, sb = side(a.a, ra[qid], qid), side(a.b, rb[qid], qid)
        row = {"run_a": a.a.name, "run_b": a.b.name, "qid": qid,
               "split": cases.get(qid, {}).get("split"),
               "verdict_a": sa["verdict"], "verdict_b": sb["verdict"]}
        if failed_run(sa) or failed_run(sb):
            return {**row, "class": "run_failed", "dimension": "", "owner": OWNERS["run_failed"]}
        gold = ledger.gold_record(a.set_dir, qid)
        evidence = {"question": cases.get(qid, {}).get("question"),
                    "answer_key": json.loads(gold.read_text()) if gold.is_file() else cases.get(qid, {}).get("golden"),
                    "run_a": sa, "run_b": sb}
        r = agent_harness.spawn_agent(
            prompt(evidence, model),
            skills=["eval-judge"], skills_root=agent_harness.skills_roots(),
            model=a.model, turns=4, timeout=600)
        # The quote is the agent's prose and it held the golden: it decides
        # the class here and is never kept.
        cls, dim = classify(agent_harness.last_json_object(r.text or "") or {})
        return {**row, "class": cls, "dimension": dim, "owner": OWNERS[cls]}

    with futures.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as pool:
        rows = list(pool.map(judge, flips))

    with (a.b / "flips.jsonl").open("w") as f:
        for r in rows:
            f.write(json.dumps({"kind": "flip", **r}) + "\n")
    for r in rows:
        print(f"{r['qid']:<48} {r['split'] or '':<8} {r['verdict_a'] or '-':>10} -> {r['verdict_b'] or '-':<10} "
              f"{r['class'] or 'unclassified':<19} {r['owner']}")
    print(f"Wrote {a.b / 'flips.jsonl'}.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
