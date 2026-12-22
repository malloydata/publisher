#!/usr/bin/env python3
"""One scheduled pass of the main line, as one command. Stdlib only.

  python3 eval.py routine --kind quality --set <set-dir> [--serve] [--label L]
  python3 eval.py routine --kind speed   --set <set-dir> [--serve] [--label L]

For whatever runs the set on a schedule or after a publish (a person, CI, an
agent). There are two kinds, and each reports one number:

  quality   answers every case and scores it. The number is the pass rate.
    1. check       the set and the servers are ready
    2. verify      every golden still re-derives from the truth package
    3. run         every case, against the model server's package as served.
                   A case cut off at the turn cap, or whose isolation broke,
                   is answered once more (run --recover)
    4. diagnose    each failure, then cluster them
    5. package     the run's page, on the truth server
    6. history     the set's history page, rebuilt

  speed     times the stored queries again. The number is their total time.
    1. check
    2. query-replay  the last record replay's queries, compared with it (the
                     first time: the passing queries of the last record run)
    3. diagnose      slow, refused and unbuilt sources, with no agent
    4. package       the replay's page
    5. history

`--mode improve` goes on after the number: for the largest diagnosed cluster the
model's repository owns (`--max-edits` of them), one agent makes one edit, the
edit is re-asked twice as an experiment beside the main package, and the
acceptance rules decide. When they need more tries, the reruns they name are
run on both models, for at most two rounds, and the last check is --final.
It decides each edit the way R decide does (boxes/decide.py decide, with
decide.answer_rule): an edit a trigger asks a written reason for is left
undecided, since nobody is there to write it. A kept edit is left as a
commit on the branch eval/<label> in the model's repository; a dropped or
undecided one is taken off and recorded. It stops trying edits as the loop's
stop rules say (boxes/loop_rules.py): `--max-edits`, `--max-cost-usd`, and
`--max-dropped` dropped in a row (an undecided edit is not a drop). Nothing
is pushed or published (improve_mode.py).

For speed, `--mode improve` tries a `#(rollup)` or a `#(materialize)` on the
source that costs most, builds it as an experiment, replays twice, and keeps
it only if the latency keep rule (boxes/decide_rules.py latency_keep) keeps
it on both replays. Each replay is compared and decided by the functions
`R measure --confirm` uses (boxes/chain.py confirm_replay). `--queries
<file>` times a file of logged queries in place of the stored ones.

`--max-cost-usd` bounds a quality routine's model spend: answering stops once
answerers have cost that much, and a run that reached it is not diagnosed.

It stops at the first step that fails, so a broken server or a drifted key
never produces a number. The run is shared last, once everything about it is
written, when [store] is set and it is a record. `--serve` starts the servers
the kind needs and stops the ones it started. It publishes nothing: run
`eval.py publish` first when the model on disk is what should be measured.

What happened is written to <workdir>/routines/<label>.json, and its path is
the last line printed. Each decision `--mode improve` makes on a speed edit is
a stored Decision, with its Comparison, in <workdir>/routines/<label>.record:
the record's own rows, written by the writer R uses (boxes/store.py). The exit status says whether the number can be used:

  0  done: the number is recorded
  1  a step failed; nothing after it ran
  3  could not start (the set's config, or no run to take queries from)
  4  done, and something needs a person: a case was voided twice and left
     out, the diagnosis was skipped at the cost cap, a stored answer's rows
     changed, a query errored, or improve made an edit that something stopped
     before it was measured. The number is recorded
  5  the run did not finish, stopped at the cost cap, more than half its
     cases are voided or could not be judged, or no case was decided, so
     there is no number
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import datetime
import json
import pathlib
import subprocess
import sys
import time
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
EVAL = HERE / "eval.py"
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))
import ledger  # noqa: E402
import rules  # noqa: E402
from score_retrieval import split_line  # noqa: E402
from boxes import decide_rules, loop_rules, score_rules  # noqa: E402

DONE, STEP_FAILED, CANNOT_START, NEEDS_A_LOOK, NO_NUMBER = 0, 1, 3, 4, 5
KINDS = ("quality", "speed")


def step(name: str, *args: str) -> int:
    print(f"\n== {name}: eval.py {' '.join(args)}", flush=True)
    return subprocess.run([sys.executable, str(EVAL), *args]).returncode


def read_json(path: pathlib.Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def by_split(run: pathlib.Path, set_dir: pathlib.Path | None) -> dict[str, dict[str, Any]]:
    """The pass rate on each split. When the set has a `test` split, that is
    the number to quote: no edit was chosen or accepted on those cases, so it
    is the one rate the loop has not been tuned against."""
    from flip_table import verdicts
    from ledger import read_jsonl
    if set_dir is None or not (run / "events.jsonl").is_file():
        return {}
    split = {c.get("qid"): c.get("split") or "dev"
             for c in ledger.read_cases(set_dir)}
    out: dict[str, dict[str, Any]] = {}
    for q, v in verdicts(run).items():
        if v["passed"] is None:
            continue
        s = out.setdefault(split.get(q, "dev"), {"passed": 0, "decided": 0})
        s["decided"] += 1
        s["passed"] += bool(v["passed"])
    for s in out.values():
        s["passRate"] = round(score_rules.rate(s["passed"], s["decided"] - s["passed"]), 4)
    return dict(sorted(out.items()))


def quality_number(run: pathlib.Path, set_dir: pathlib.Path | None = None) -> dict[str, Any]:
    """What a quality routine reports: the pass rate over the cases with a verdict."""
    import run_index
    meta = read_json(run / "run.json")
    passed, decided = run_index.score_of(run)
    return {"passed": passed, "decided": decided,
            "passRate": round(score_rules.rate(passed, decided - passed), 4) if decided else None,
            "bySplit": by_split(run, set_dir),
            # Whether search found everything each answer needed, and how many
            # of those were right: score_retrieval.SPLIT, as the run stored it.
            "retrieval": meta.get("retrievalSplit"),
            "truncated": meta.get("truncated") or [],
            "contaminated": meta.get("contaminated") or [],
            # The third void (measure_rules.VOID_KINDS): the environment failed.
            "failed": meta.get("failed") or [],
            "judgeErrors": meta.get("judgeErrors") or [],
            "recovered": meta.get("recovered") or [],
            "costUsd": {"answerer": meta.get("answererCostUsd"),
                        "judge": meta.get("judgeCostUsd"),
                        "diagnose": ledger.diagnoser(run).get("cost_usd")},
            **secondary(run, set_dir)}


def median(xs: list[float]) -> float | None:
    return rules.percentile(xs, 0.5)


def secondary(run: pathlib.Path, set_dir: pathlib.Path | None) -> dict[str, Any]:
    """The numbers beside the pass rate. Coverage: the share of decided cases
    the model can answer at all (the golden is not `unanswerable`). Refusals: of
    the decided cases it cannot answer, how many the agent correctly refused.
    Effort: what a right answer took, at the median: tool calls, failed
    queries, turns and tokens. Fewer is better."""
    from flip_table import passed
    from ledger import read_jsonl
    events = read_jsonl(run / "events.jsonl") if (run / "events.jsonl").is_file() else []
    cases = {c["qid"]: c for c in ledger.read_cases(set_dir)} if (
        set_dir and (set_dir / "cases.jsonl").is_file()) else {}
    scores = {e["qid"]: e.get("verdict") for e in events if e.get("kind") == "score"
              and passed(e.get("verdict")) is not None}
    unans = {q for q, c in cases.items() if (c.get("golden") or {}).get("kind") == "unanswerable"}
    decided_unans = [q for q in scores if q in unans]
    right = {q for q, v in scores.items() if passed(v)}
    att = [e for e in events if e.get("kind") == "attempt" and e.get("qid") in right]
    # A question with no golden yet, as a set written before launch starts: no
    # verdict, but whether the agent got to an answer through a query that ran
    # is already a measurement.
    bare = [q for q, c in cases.items() if not c.get("golden")]
    bare_att = [e for e in events if e.get("kind") == "attempt" and e.get("qid") in set(bare)]
    answered = [e for e in bare_att if e.get("submitted") and e.get("final_query")
                and e.get("answer_captured")]
    return {"unkeyed": {"cases": len(bare), "answered": len(answered),
                        "toolCalls": median([(e.get("n_get_context") or 0) + (e.get("n_execute") or 0)
                                             for e in answered]),
                        "failedQueries": median([e.get("n_execute_errors") or 0 for e in answered])},
            "coverage": round(1 - len(decided_unans) / len(scores), 4) if scores else None,
            "refusals": {"right": sum(1 for q in decided_unans if q in right),
                         "decided": len(decided_unans)},
            "effortToRight": {
                "toolCalls": median([(e.get("n_get_context") or 0) + (e.get("n_execute") or 0) for e in att]),
                "failedQueries": median([e.get("n_execute_errors") or 0 for e in att]),
                "turns": median([e.get("num_turns") for e in att]),
                "tokens": median([(e.get("input_tokens") or 0) + (e.get("output_tokens") or 0)
                                  if e.get("input_tokens") is not None else None for e in att])}}


def improve_said(imp: dict[str, Any]) -> str:
    """One sentence on what the improve half left behind."""
    said = improve_outcome(imp)
    if imp.get("edits"):
        said += f". The edits cost ${imp.get('costUsd') or 0:.2f}"
        if imp.get("capped"):
            said += f". {imp['capped'][0].upper()}{imp['capped'][1:]}"
    return said


def improve_blocked(imp: dict[str, Any] | None) -> bool:
    """An edit was tried and none reached the acceptance check: something
    stopped it (the golden's check, a doubted golden, a leaked answer) that
    a person has to settle, so the routine exits 4, not 0. An agent that
    looked and made no edit (`noEdit`) is a correct no-op, not a block. A
    night whose every edit was undecided is blocked too: the check could
    not decide, and the same cause comes back every night until fixed."""
    stopped = [e for e in (imp or {}).get("edits") or [] if not e.get("noEdit")]
    decided = [e for e in stopped if e.get("outcome") in ("kept", "dropped")]
    return bool(stopped and not decided)


def improve_outcome(imp: dict[str, Any]) -> str:
    if not imp.get("edits"):
        return f"No edit was tried: {imp.get('capped') or imp.get('why')}"
    n, tried = imp.get("kept", 0), len(imp["edits"])
    if imp.get("branch") and n:
        return (f"{n} of {tried} edit(s) kept, on the branch {imp['branch']}. Nothing is "
                f"pushed or published: open a pull request from it")
    if imp.get("measured"):
        return (f"{imp['measured']} edit(s) measured and none kept"
                + (f"; the attempt is recorded on the branch {imp['branch']}"
                   if imp.get("branch") else ""))
    # Nothing reached the acceptance check. Say why, for the first: it is
    # usually the thing a person has to do next.
    return f"No edit was measured: {imp['edits'][0].get('why')}"


def speed_number(run: pathlib.Path) -> dict[str, Any]:
    """What a speed routine reports: the stored queries' time, and what moved."""
    s = read_json(run / "summary.json")
    c = s.get("compare") or {}
    return {"queries": s.get("queries"), "errors": s.get("errors"),
            "p50Ms": s.get("p50_ms"), "p95Ms": s.get("p95_ms"), "totalMs": s.get("total_ms"),
            "weightedMs": s.get("weighted_ms"),
            "slow": s.get("slow") or [],
            "build": ({"tables": b["tables"], "buildMs": b["build_ms"],
                       "scannedBytes": b["scanned_bytes"], "rows": b["rows"]}
                      if (b := s.get("build")) else None),
            "compare": {"baseline": c.get("baseline"),
                        "rowsChanged": c.get("rows_changed") or [],
                        "broke": c.get("broke") or [],
                        "faster": len(c.get("faster") or []),
                        "slower": len(c.get("slower") or []),
                        "totalBeforeMs": c.get("total_before_ms"),
                        "totalAfterMs": c.get("total_after_ms")} if c else None}


def speed_source(cfg) -> tuple[str | None, bool]:
    """(the run whose queries to time, whether a record replay exists to compare with)."""
    import run_index
    rows = run_index.set_runs(cfg)
    rec = run_index.record(rows, "perf")
    if rec:
        # A fixed workload: the last record replay's own queries, so the two
        # time the same work. Fresh answers word their queries differently, and
        # a replay of a new run's queries compared only 5 of 18 with the record.
        return rec["path"], True
    run = run_index.record(rows, "run")
    return (run["path"] if run else None), False


def servers(cfg) -> list[str]:
    """The servers a routine needs. The model server answers. The truth server
    re-derives goldens and serves the pages, for a set that has one."""
    return ["model", *(["truth"] if cfg.has_truth else [])]


class Routine:
    def __init__(self, a: argparse.Namespace, cfg, label: str):
        self.a, self.cfg, self.label = a, cfg, label
        self.s = ["--set", a.set_dir]
        self.run_dir = cfg.workdir() / "runs" / label
        self.started: list[str] = []
        self.result: dict[str, Any] = {
            "label": label, "kind": a.kind, "mode": a.mode, "set": cfg.set_name,
            "started": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "run": label, "steps": [], "number": None, "shared": None}

    def do(self, name: str, *args: str) -> int:
        t = time.monotonic()
        code = step(name, *args)
        self.result["steps"].append({"step": name, "exit": code,
                                     "seconds": round(time.monotonic() - t, 1)})
        return code

    def serve(self) -> int:
        import check_set
        for role in servers(self.cfg):
            if check_set.ours(self.cfg, role, self.cfg.get(role, "port")):
                continue          # already ours and up: use it, and leave it up
            code = self.do(f"serve {role}", "serve", role, *self.s)
            # serve exits 2 (a package did not load) and 3 (retrieval not
            # ready) with the server up and its pidfile kept. Left out of
            # `started`, it outlived the routine and the next --serve reused it.
            if code == 0 or check_set.ours(self.cfg, role, self.cfg.get(role, "port")):
                self.started.append(role)
            if code != 0:
                return code
        return 0

    def stop(self) -> None:
        for role in reversed(self.started):
            step(f"stop {role}", "serve", role, *self.s, "--stop")

    def share(self) -> None:
        """Last, so the shared copy holds the diagnosis. A shared run never changes.
        Only a record is shared (run_index.not_a_record): a replay whose stored
        answers changed rows stays here, so it never becomes the next baseline."""
        import run_index
        import run_store
        if run_store.kind(self.cfg) is None:
            self.result["shared"] = "no [store]: the run stays in the workdir"
            return
        why = run_index.why_not_record(self.cfg, self.run_dir)
        if why:
            self.result["shared"] = f"not shared: {why}"
            print(f"\n  {self.result['shared']}")
            return
        try:
            print(run_store.push(self.cfg, self.run_dir))
            self.result["shared"] = "in the store"
        except SystemExit as e:
            self.result["shared"] = f"not shared: {e}"
            print(f"\n! {self.result['shared']}")

    def pages(self, *steps: tuple) -> tuple:
        """The steps that build the run's page and the history page, unless
        --no-pages: a machine that is thrown away after the run has no one to
        read them, and may not hold their templates."""
        return () if self.a.no_pages else steps

    def quality(self) -> tuple[int, str]:
        cap = (("--max-cost-usd", str(self.a.max_cost_usd))
               if self.a.max_cost_usd is not None else ())
        # With no truth package, run's own golden check would fall back to the
        # server under test and refuse it as not isolated. The goldens are scored
        # as stored, and verify below records that they were not re-checked.
        unchecked = () if self.cfg.has_truth else ("--skip-golden-check",)
        for name, *args in (("check", "check", *self.s), ("verify", "verify", *self.s),
                            ("run", "run", *self.s, "--label", self.label, "--no-share", "--recover",
                             "--max-turns", self.a.max_turns, "--parallel", self.a.parallel,
                             *cap, *unchecked)):
            code = self.do(name, *args)
            if name == "verify" and code == 3 and not self.cfg.has_truth:
                # No truth package to re-derive the goldens from, as on a machine
                # that cannot serve one beside the model. The run still scores
                # against the goldens as stored; it says they were not re-checked.
                self.result["keysVerified"] = False
                continue
            if code != 0 and name == "run" and read_json(
                    self.run_dir / "run.json").get("abortReason") == "max_cost":
                self.result["number"] = quality_number(self.run_dir, self.cfg.set_dir)
                return NO_NUMBER, (f"the run stopped at --max-cost-usd {self.a.max_cost_usd:g} "
                                   f"before every case was answered. No number is recorded")
            if code != 0:
                return STEP_FAILED, f"stopped at {name} (exit {code}); nothing after it ran"
        status = read_json(self.run_dir / "run.json").get("status")
        self.result["number"] = quality_number(self.run_dir, self.cfg.set_dir)
        if status != "complete":
            # A diagnosis of a run that did not finish reads harness faults as
            # model failures, so it is not made.
            n = self.result["number"]
            return NO_NUMBER, (f"the run is {status}: {len(n['truncated'])} truncated, "
                               f"{len(n['contaminated'])} contaminated, {len(n['failed'])} failed, "
                               f"{len(n['judgeErrors'])} the judge could not judge. No number is recorded")
        if not self.result["number"]["decided"]:
            # A pass rate of 0 of 0 is not a number: nothing is diagnosed or
            # shared.
            n = self.result["number"]
            return NO_NUMBER, (f"no case was decided ({len(n['judgeErrors'])} the judge could not "
                               f"judge). No number is recorded")
        spent = sum(self.result["number"]["costUsd"].get(k) or 0 for k in ("answerer", "judge"))
        # The number is in hand. A diagnosis costs an agent per failure, so with
        # the cap already reached it waits for a person to ask for it, and the
        # run's page, which is built from the diagnosis, waits with it.
        capped = self.a.max_cost_usd is not None and spent >= self.a.max_cost_usd
        later = () if capped else (
            ("diagnose", "diagnose", *self.s, "--label", self.label,
             "--verdicts", "no_match"),
            *self.pages(("package", "package", *self.s, "--label", self.label)))
        for name, *args in later + self.pages(("history", "history", *self.s)):
            code = self.do(name, *args)
            if code != 0:
                # The steps before it ran and were paid for: read the number
                # again, so a diagnosis before a failed package keeps its cost.
                self.result["number"] = quality_number(self.run_dir, self.cfg.set_dir)
                return STEP_FAILED, f"stopped at {name} (exit {code}); nothing after it ran"
        self.result["number"] = quality_number(self.run_dir, self.cfg.set_dir)      # with the diagnosis cost
        self.share()
        n = self.result["number"]
        # Retrieval first: if search returned the right data, most of the
        # work is done, and a miss is the part the model owner can fix.
        said = (split_line(n["retrieval"], "case") + " " if (n.get("retrieval") or {}).get("checked") else "")
        said += f"Pass rate: {n['passed']} of {n['decided']} decided cases passed"
        bare = n.get("unkeyed") or {}
        if bare.get("cases"):
            said += (f"; {bare['cases']} question(s) have no golden yet, and the agent "
                     f"answered {bare['answered']} of them with a query that ran. Derive their goldens "
                     f"(skill:eval-import) to score them")
        eff = n.get("effortToRight") or {}
        if eff.get("toolCalls") is not None:
            said += f" (a right answer took {eff['toolCalls']:g} tool calls at the median"
            if n["refusals"]["decided"]:
                said += (f"; {n['refusals']['right']} of {n['refusals']['decided']} unanswerable "
                         f"questions correctly refused")
            said += ")"
        if self.result.get("keysVerified") is False:
            said += (" (the goldens were not re-derived: eval.toml has no [truth], "
                     "so a golden that drifted with the data would not be caught)")
        if "test" in n["bySplit"]:
            t = n["bySplit"]["test"]
            said += f" ({t['passed']} of {t['decided']} on the test split, the number to quote)"
        if self.a.mode == "improve" and not capped:
            import improve_mode
            self.result["improve"] = imp = improve_mode.improve_quality(self)
            said += ". " + improve_said(imp)
            if imp.get("branch"):
                body = self.cfg.workdir() / "routines" / f"{self.label}.pr.md"
                body.parent.mkdir(parents=True, exist_ok=True)
                body.write_text(improve_mode.pr_body(self, imp))
                imp["prBody"] = str(body)
                said += f". The pull request body is {body}"
        if capped:
            return NEEDS_A_LOOK, (f"{said}. The run and its judging cost ${spent:.2f}, at or "
                                  f"over --max-cost-usd {self.a.max_cost_usd:g}, so it was not "
                                  f"diagnosed. Fix: eval.py diagnose --set {self.a.set_dir} "
                                  f"--label {self.label}")
        if improve_blocked(self.result.get("improve")):
            return NEEDS_A_LOOK, said
        voided = n["truncated"] + n["contaminated"] + n["failed"]
        if voided:
            # Each was answered twice and is still voided. The number stands
            # over the rest; a person reads why these will not finish.
            return NEEDS_A_LOOK, (f"{said}. {len(voided)} case(s) voided twice and left "
                                  f"out: {', '.join(voided)}")
        return DONE, said

    def speed(self) -> tuple[int, str]:
        # Timing the day's logged queries asks no questions, so the set may
        # hold none: a speed set built from logs is a workload, not cases.
        code = self.do("check", "check", *self.s,
                       *(("--workload-only",) if self.a.queries else ()))
        if code != 0:
            return STEP_FAILED, f"stopped at check (exit {code}); nothing after it ran"
        source, compared = speed_source(self.cfg)
        # The day's logged queries when given: what people ran, counted as
        # often as they ran it. Compared with the record by query, so a query
        # in both days' files is timed against itself.
        workload = (("--queries", self.a.queries) if self.a.queries
                    else ("--from", source) if source else ())
        if not workload:
            return CANNOT_START, ("no run to take queries from: a speed routine times the "
                                  "queries of passing answers. Fix: run "
                                  "`eval.py routine --kind quality` once first, or pass "
                                  "--queries <a file of logged queries>")
        code = self.do("query-replay", "query-replay", *self.s, *workload,
                       *(("--baseline", "record") if compared else ()),
                       "--label", self.label, "--no-share")
        status = read_json(self.run_dir / "run.json").get("status")
        if status is None:
            return STEP_FAILED, f"stopped at query-replay (exit {code}); it wrote no run"
        # The replay exits 1 for a run it wrote and judged: every query errored,
        # or the comparison blocked. Any other failure is the step failing.
        blocked = (read_json(self.run_dir / "summary.json").get("compare") or {}).get("blocked")
        if code != 0 and not (code == 1 and (status != "complete" or blocked)):
            return STEP_FAILED, f"stopped at query-replay (exit {code}); nothing after it ran"
        self.result["number"] = n = speed_number(self.run_dir)
        if status != "complete":
            return NO_NUMBER, (f"the replay is {status}: {n['errors']} of {n['queries']} "
                               f"queries errored. No number is recorded")
        for name, *args in (("diagnose", "diagnose", *self.s, "--label", self.label),
                            *self.pages(("package", "package", *self.s, "--label", self.label),
                                        ("history", "history", *self.s))):
            code = self.do(name, *args)
            if code != 0:
                return STEP_FAILED, f"stopped at {name} (exit {code}); nothing after it ran"
        self.share()
        said = f"{n['queries']} queries in {n['totalMs']} ms"
        if self.a.mode == "improve":
            import improve_mode
            self.result["improve"] = imp = improve_mode.improve_speed(self)
            said += ". " + improve_said(imp)
        c = n["compare"] or {}
        if c.get("rowsChanged") or c.get("broke"):
            # After an edit meant to change answers this is expected. Either way
            # a person reads it: a speed edit must not change an answer.
            return NEEDS_A_LOOK, (f"{said}. {len(c['rowsChanged'])} stored answer(s) changed "
                                  f"rows and {len(c['broke'])} now error, against {c['baseline']}")
        if n["errors"]:
            return NEEDS_A_LOOK, f"{said}. {n['errors']} query(ies) errored"
        if improve_blocked(self.result.get("improve")):
            return NEEDS_A_LOOK, said
        return DONE, said

    def improve_unready(self) -> str | None:
        if self.a.mode != "improve":
            return None
        repo = self.cfg.get("model", "repo")
        if repo is None:
            return (f"no [model] repo in {self.cfg.file_hint}, so there is no repository "
                    f"to leave an edit in. Fix: add `repo = \"<path to the package>\"` "
                    f"under [model]")
        import improve_mode
        return improve_mode.repo_not_ready(pathlib.Path(repo)) or self.proxied()

    def proxied(self) -> str | None:
        """Why this server cannot serve the edits improve mode makes, or None (also when it cannot be asked
        yet: improve.py asks again before it starts an agent)."""
        import publish
        try:
            found = publish.proxy_connections(self.cfg.model_publisher(), self.cfg.get("model", "environment"))
        except (OSError, ValueError, SystemExit):
            return None
        return (f"the model server reaches its data through a proxy to a host ({', '.join(found)}), and each "
                f"edit is served and queried there, at the host's cost. Fix: run without --mode improve, then, "
                f"if that cost is fine, `eval.py improve --experiment <name> {publish.ALLOW_PROXY}`"
                if found else None)

    def go(self) -> int:
        code, reason = CANNOT_START, "did not start"
        try:
            unready = self.improve_unready()
            if unready:
                # Before anything is spent: improve mode would otherwise run
                # and diagnose, then find it has nowhere to leave an edit.
                code, reason = CANNOT_START, f"improve mode cannot start: {unready}"
            elif self.a.serve and self.serve() != 0:
                code, reason = STEP_FAILED, "a server did not start"
            else:
                code, reason = self.quality() if self.a.kind == "quality" else self.speed()
        finally:
            self.stop()
            self.result.update(
                exit=code, reason=reason,
                finished=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"))
            out = self.cfg.workdir() / "routines" / f"{self.label}.json"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(self.result, indent=1) + "\n")
            print(f"\nroutine {self.label} ({self.a.kind}): {reason}. Exit {code}.\n{out}")
        return code


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True)
    ap.add_argument("--kind", required=True, choices=KINDS,
                    help="quality: answer and score every case. speed: time the stored queries")
    ap.add_argument("--mode", choices=("run", "improve"), default="run",
                    help="run: report the number. improve: then try to close what the "
                         "diagnosis found, and leave each kept edit on a branch")
    ap.add_argument("--max-edits", type=int, default=loop_rules.ROUTINE_MAX_EDITS,
                    help="improve mode: how many diagnosed clusters to try an edit for, "
                         "largest first. Each costs an improving agent and two runs of "
                         "the cases it aimed at")
    ap.add_argument("--max-dropped", type=int, default=loop_rules.ROUTINE_MAX_DROPPED_IN_A_ROW,
                    help="improve mode: stop trying edits after this many in a row were "
                         "dropped (an undecided edit is not a drop), and say so. 0 means "
                         "never stop for that")
    ap.add_argument("--label", default=None,
                    help="default: <kind>-<UTC date and time, to the second>. A label "
                         "already used is refused")
    ap.add_argument("--serve", action="store_true",
                    help="start the servers this kind needs, and stop the ones it started")
    ap.add_argument("--queries", default=None,
                    help="speed only: a workload file to time in place of the stored "
                         "queries, one JSON object per line with `query` and optionally "
                         "`count`, `modelPath`, `givens`. The day's queries from a host's logs")
    ap.add_argument("--max-cost-usd", type=float, default=None,
                    help="stop answering once answerers have cost this much (no number), "
                         "skip the diagnosis when the run and its judging already reached "
                         "it, and in improve mode try no further edit once the run and the "
                         "edits so far reached it. Checked before each edit, so the last "
                         "edit can pass it by what one edit costs")
    ap.add_argument("--no-pages", action="store_true",
                    help="skip building the run's page and the history page (eval.py "
                         "package and history), as on a hosted machine that is thrown "
                         "away after the run")
    ap.add_argument("--max-turns", default="40")
    ap.add_argument("--parallel", default="4")
    a = ap.parse_args(argv)
    import config
    cfg = config.load(pathlib.Path(a.set_dir))
    label = a.label or f"{a.kind}-" + datetime.datetime.now(
        datetime.timezone.utc).strftime("%Y%m%d-%H%M%S")
    # A label names one routine and its run. Reused, a step refuses the
    # directory that is already there and the routine reported the old run's
    # number as today's.
    held = [p for p in (cfg.workdir() / "runs" / label, cfg.workdir() / "routines" / f"{label}.json")
            if p.exists()]
    if held:
        print(f"Invalid --label {label!r}: it is already used ({', '.join(map(str, held))}). "
              f"Fix: pass a new --label, or leave it out for one with the date and time",
              file=sys.stderr)
        return CANNOT_START
    return Routine(a, cfg, label).go()


if __name__ == "__main__":
    sys.exit(main())
