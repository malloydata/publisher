#!/usr/bin/env python3
"""The small improvement loop: one command that does the next step, from the saved rows alone. Stdlib only.

  python3 loop.py next   --loop DIR                    # do the next step, or print the one task that is yours
  python3 loop.py submit --loop DIR FILE               # hand in what `next` asked for
  python3 loop.py status --loop DIR                    # where the run stands

DIR holds `loop.toml` (what is measured, where; the host file says its keys). The rows live where the host
keeps them, in the tables of schema.sql: the one definition, from which they are created and checked.

A run is two stages. Both go Measure, Diagnose, Propose, Compare, Decide.

  first     every question answered three times on the model as it is, and judged.
  search    no answering agent. The searches the agents of the first measurement sent are sent again on an
            edit, and an edit is kept when more questions gain than lose. A try found its fields when its
            searches returned every field in golden.needs. Up to three edits.
  answer    always reached. The kept search edits are answered together as one candidate, then up to three
            answer edits, each with three tries. Answers decide what the run keeps: search edits that lose on
            answers are put back.

RULES THIS FILE KEEPS
- `next` starts from the rows and nothing else. Every row is saved under its key, so a step cut short is done
  again and saves the same rows. No folder has to survive between two calls.
- No command writes `golden`. A person imports the set.
- The folder an answering agent is started from holds questions only: no golden, no needed fields.
- The conducting agent reads the goldens of working questions. A held-out question is counted, never named.
- An edit that holds an answer value is refused.
- A doubt about a golden stops nothing. The decision is worked out with the doubted questions and without
  them: the same result stands, a different one waits for a person.
- Scripts never edit the model. A dropped edit is put back from its saved diff.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime
import difflib
import hashlib
import importlib
import io
import json
import pathlib
import re
import secrets
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterable
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "eval-improve" / "scripts"), str(HERE.parents[1] / "eval-answer" / "scripts")]

import golden_leak  # noqa: E402
import ledger  # noqa: E402
import run_baseline  # noqa: E402
from boxes import compare_rules, golden_rules, keep_answer, measure_answer, measure_search, propose_rules, score_rules, score_search  # noqa: E402
from boxes import decide_rules as dr  # noqa: E402
from boxes.diagnose_rules import CODES, OTHER  # noqa: E402

TRIES = 3            # tries of each question on each model. Nothing is asked again to settle a decision.
MIN_TRIES = 2        # with fewer judged tries on a side a question is not compared
EDITS = 3            # edits each stage may make
OWNERS = ("model", "set", "agent", "engine")
CAUSES = tuple(sorted(c for c, kind in CODES.items() if kind == "quality")) + (OTHER,)
APPROVED = ("This golden was approved by the set's owner. Score the answer against it. If you doubt it, say so, and "
            "score against it all the same. ")
Row = dict[str, Any]
Rows = list[Row]


class Stop(Exception):
    """What was asked for cannot be done, with what to do instead."""


# ------------------------------------------------------------------ the schema

def schema(path: pathlib.Path = HERE / "schema.sql") -> dict[str, dict[str, Any]]:
    """{table: {"columns": {name: type}, "key": [names]}} from schema.sql: the key is in [brackets] beside the
    table's name."""
    out: dict[str, dict[str, Any]] = {}
    for m in re.finditer(r"^create table (\w+) \(\s*-- \[([^\]]+)\](.*?)^\);", path.read_text(), re.M | re.S):
        cols = re.findall(r"^  (\w+)\s+(varchar|integer|bigint|double|boolean|timestamp)\b", m.group(3), re.M)
        out[m.group(1)] = {"columns": dict(cols), "key": [k.strip() for k in m.group(2).split(",")]}
    return out


def current_goldens(rows: Rows) -> dict[str, Row]:
    """Each question's golden in force. Exactly one version is neither replaced nor retired: two is refused."""
    out: dict[str, Row] = {}
    for g in rows:
        if g["status"] in ("replaced", "retired"):
            continue
        if g["question_id"] in out:
            raise Stop(f"{g['question_id']} has two goldens in force, versions {out[g['question_id']]['version']} and "
                       f"{g['version']}. A person marks the older one replaced")
        out[g["question_id"]] = g
    return out


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def listed(text: str | None) -> list[str]:
    return [x.strip() for x in (text or "").split(",") if x.strip()]


# ------------------------------------------------------------------ the needed fields (search)

def routes_of(needs: str | None) -> dict[str, Any] | None:
    """golden.needs as the routes score_rules reads: ways to the answer split by `|`, fields by `,`."""
    ways = [w for w in (listed(p) for p in (needs or "").split("|")) if w]
    return {"routes": [route(w) for w in ways]} if ways else None


def route(fields: list[str]) -> dict[str, Any]:
    # `field` is the kind that matches a dimension, a measure or a view alike (score_rules.same_field).
    return {"needs": ["field:" + f.replace(".", ":", 1) for f in fields], "state": "reproduces",
            "source": fields[0].split(".", 1)[0]}


def short(entity: str) -> str:
    kind, source, name = score_rules.split_id(entity)
    return source or name if kind == "source" else f"{source}.{name}"


def search_rows(key: Row, events: Rows, requests: Rows, needs: str | None, joins: dict[str, dict[str, str]] | None,
                sent_by: str) -> Rows:
    """One row per search of one try. `events` are its get_context calls as an answer run records them. `found`
    is what this search returned of the fields needed; `missing` is what the try still lacked after it."""
    calls = score_search.calls_of(events, errored=True)
    routes, rows = routes_of(needs), []
    for n, call in enumerate(calls, 1):
        found: list[str] = []
        lacks: list[str] = []
        if routes:
            so_far = score_rules.search_outcome(calls[:n], routes, joins)
            wanted = so_far["needs"] or routes["routes"][0]["needs"]
            lacks = so_far["missing"] if so_far["needs"] else wanted
            alone = score_rules.search_outcome([call], {"routes": [route([short(x) for x in wanted])]}, joins)
            found = [x for x in wanted if alone["needs"] and x not in alone["missing"]]
        lost = call["unmeasured"] or call["error"]
        rows.append({**key, "search_n": n, "sent_by": sent_by, "targets": json.dumps(requests[n - 1], sort_keys=True),
                     "returned": None if lost else json.dumps([short(x) for x in call["ids"]]),
                     "found": ", ".join(map(short, found)) or None, "missing": ", ".join(map(short, lacks)) or None})
    return rows


def last_search(rows: Rows) -> Row:
    return max(rows, key=lambda r: r["search_n"])


def search_said(rows: Rows, needs: str | None) -> str:
    """How one try's searches got the needed fields, in words."""
    if not needs:
        return "the golden names no field to search for: the model may not have one yet"
    if not rows:
        return f"it sent no search. Needed: {needs}"
    if any(r["returned"] is None for r in rows):
        return "what one of its searches returned was not recorded"
    if last_search(rows)["missing"]:
        return f"never returned {last_search(rows)['missing']}"
    return "every needed field came back, " + ("on a later search" if min(rows, key=lambda r: r["search_n"])["missing"]
                                               else "on the first search")


# ------------------------------------------------------------------ compare and decide: plain functions over tallies

Tally = tuple[int, int, int]   # right, wrong, tries
NONE: Tally = (0, 0, 0)


def tally_of(verdicts: Iterable[Row]) -> Tally:
    return compare_rules.tally({"right": "pass", "wrong": "fail", "not_sure": "neither"}.get(v["outcome"])
                               for v in verdicts)


def decide_answers(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally], aims: list[str],
                   doubted: Iterable[str] = (), earlier: Rows = ()) -> dict[str, Any]:
    """The keep rule over the judged tries of both sides, worked out twice when a golden is doubted: with every
    question, and without the doubted ones. `earlier` are the question_change rows of this run's kept changes."""
    split = {q: {"working": "dev"}.get(s, s) for q, s in split.items()}
    both = [q for q in split if min(base.get(q, NONE)[2], cand.get(q, NONE)[2]) >= MIN_TRIES]
    before = {way: {c["question_id"]: f"candidate {c['candidate_n']}" for c in earlier if c["move"] == way}
              for way in ("gained", "lost")}

    def once(asked: list[str]) -> dict[str, Any]:
        r = keep_answer.keep(split, base, cand, asked, [q for q in aims if q in asked], candidates=TRIES, final=True,
                             numbers={"min_attempts": MIN_TRIES, "min_attempts_one_target": MIN_TRIES})
        rules = r["rules"].values()
        why = next((v["detail"] for ok in (False, None) for v in rules if v["ok"] is ok), r["rules"]["score rises"]["detail"])
        undone = [q for q in keep_answer.flips(before["gained"], before["lost"], r["questions"]) if split[q] == "dev"]
        return {"result": {"undecided": "waits"}.get(r["result"], r["result"]), "reason": why.replace("dev question", "working question"),
                "explain": {**r["explain"], **({"flip": undone} if undone else {})},
                "gained": len(r["score"]["gained"]), "lost": len(r["score"]["lost"])}

    full, doubts = once(both), [q for q in both if q in set(doubted)]
    if doubts:
        rest = once([q for q in both if q not in doubts])
        if rest["result"] != full["result"]:
            return {**full, "result": "waits", "explain": {}, "reason": (
                f"it depends on {len(doubts)} question(s) whose golden the judge doubts: with them it would be "
                f"{full['result']}, without them {rest['result']}. A person looks at those goldens")}
        full["reason"] += f"; {len(doubts)} golden(s) doubted, and the result is the same without them"
    return full


def decide_search(split: dict[str, str], base: dict[str, Tally], cand: dict[str, Tally],
                  only_descriptions: bool = False) -> dict[str, Any]:
    """Kept when every needed field comes back on more tries for more questions than it does on fewer. An edit
    that changes only descriptions and loses nothing goes on to the answers when no question gained: a
    description also changes what an agent does with a field it already sees, which no search can show."""
    moves = {q: compare_rules.moved(base[q], cand[q]) for q in split if base.get(q, NONE)[2] and cand.get(q, NONE)[2]}
    up, down = ([q for q in moves if moves[q] == way] for way in ("gained", "lost"))
    hidden = {q for q, s in split.items() if s != "working"}
    said = (f"every needed field came back on more tries for {dr.names_of(up, hidden) or 'no question'} and on "
            f"fewer for {dr.names_of(down, hidden) or 'none'}, of {len(moves)} questions searched again")
    out = {"gained": len(up), "lost": len(down), "explain": {}, "reason": said}
    if len(up) > len(down):
        return {**out, "result": "kept", "explain": {"movement": [q for q in down if q not in hidden]} if down else {}}
    if only_descriptions and not down:
        return {**out, "result": "kept", "reason": f"{said}. It changes only descriptions, so the answers decide it"}
    return {**out, "result": "dropped"}


# ------------------------------------------------------------------ where the run stands, from its rows

class State:
    """One run read from the rows, and every question the loop asks of them."""

    def __init__(self, host: Any):
        self.host = host
        t = host.settings["target"]
        self.questions = {q["question_id"]: q for q in host.rows("question", target=t) if q["status"] == "active"}
        self.goldens = current_goldens([g for g in host.rows("golden") if g["question_id"] in self.questions])
        runs = sorted(host.rows("run", target=t), key=lambda r: (r["started_at"], r["run_id"]))
        self.last = runs[-1] if runs else None
        self.run = self.last if self.last and self.last["status"] == "running" else None
        for name in ("answer", "verdict", "search_result", "finding", "candidate", "question_change", "decision"):
            setattr(self, name + "s", host.rows(name, run_id=self.last["run_id"]) if self.last else [])
        self.candidates.sort(key=lambda c: c["candidate_n"])
        self.decided = {d["candidate_n"]: d for d in self.decisions}
        self.working = [q for q, x in self.questions.items() if x["split"] == "working"]
        self.hidden = set(self.questions) - set(self.working)

    def set_version(self) -> str:
        known = [[{k: v for k, v in x.items() if k != "times_asked"}, self.goldens.get(q)]
                 for q, x in sorted(self.questions.items())]
        return hashlib.sha256(json.dumps(known, sort_keys=True, default=str).encode()).hexdigest()[:16]

    # -- candidates. One with no diff is not an edit: the agent said none can help, or a person's word is needed.
    def edits(self, stage: str, result: str | None = None) -> Rows:
        return [c for c in self.candidates if c["stage"] == stage and c["diff"]
                and (result is None or (self.decided.get(c["candidate_n"]) or {}).get("result") == result)]

    @property
    def open(self) -> Row | None:
        return next((c for c in self.candidates if c["candidate_n"] not in self.decided), None)

    def together(self) -> Row | None:
        """The answer candidate that is the kept search edits, answered together: its model is the last one's."""
        kept = self.edits("search", "kept")
        return next((c for c in self.edits("answer") if kept and c["model_version"] == kept[-1]["model_version"]), None)

    def in_model(self) -> Rows:
        """The kept changes the model holds now, oldest first."""
        return ([] if self.together() else self.edits("search", "kept")) + self.edits("answer", "kept")

    def best(self) -> str:
        return (self.in_model() or [{"model_version": self.last["base_model_version"]}])[-1]["model_version"]

    def answered_best(self) -> str:
        """The model whose answers are the "before" of the next answer edit."""
        return (self.edits("answer", "kept") or [{"model_version": self.last["base_model_version"]}])[-1]["model_version"]

    def edits_left(self, stage: str) -> int:
        gave_up = any(c["stage"] == stage and not c["diff"] and self.decided[c["candidate_n"]]["result"] == "dropped"
                      for c in self.candidates)
        return 0 if gave_up else EDITS - sum(c is not self.together() for c in self.edits(stage))

    def for_a_person(self) -> set[str]:
        """Questions whose fix needs a business meaning neither the model nor a golden states."""
        return {q for c in self.candidates if not c["diff"] and self.decided[c["candidate_n"]]["result"] == "waits"
                for q in listed(c["aims"])}

    # -- answers and verdicts
    def missing_answers(self, version: str) -> dict[int, list[str]]:
        have = {(a["question_id"], a["try_n"]) for a in self.answers if a["model_version"] == version}
        out = {n: [q for q in self.questions if (q, n) not in have] for n in range(1, TRIES + 1)}
        return {n: qs for n, qs in out.items() if qs}

    def unjudged(self, version: str) -> Rows:
        have = {(v["question_id"], v["try_n"]) for v in self.verdicts if v["model_version"] == version}
        return [a for a in self.answers if a["model_version"] == version and a["status"] == "ok"
                and (a["question_id"], a["try_n"]) not in have]

    def judged(self, version: str) -> dict[str, Rows]:
        out: dict[str, Rows] = {q: [] for q in self.questions}
        for v in self.verdicts:
            if v["model_version"] == version and v["question_id"] in out:
                out[v["question_id"]].append(v)
        return out

    def tallies(self, version: str) -> dict[str, Tally]:
        return {q: tally_of(vs) for q, vs in self.judged(version).items()}

    def right(self, version: str) -> set[str]:
        return {q for q, (p, _, n) in self.tallies(version).items() if n >= MIN_TRIES and p == n}

    def unusable(self, version: str) -> str | None:
        none = [q for q, t in self.tallies(version).items() if not t[2]]
        if len(none) <= score_rules.MAX_UNSCORED_SHARE * len(self.questions):
            return None
        return f"{len(none)} of {len(self.questions)} questions got no verdict on any try, so it is not a measurement"

    def not_right(self, version: str) -> list[str]:
        right = self.right(version)
        return [q for q in self.working if q not in right]

    def undiagnosed(self, version: str) -> list[str]:
        have = {f["question_id"] for f in self.findings if f["model_version"] == version}
        return [q for q in self.not_right(version) if q not in have]

    def to_fix(self, version: str) -> list[str]:
        wrong = set(self.not_right(version)) - self.for_a_person()
        return [f["question_id"] for f in self.findings if f["model_version"] == version and f["owner"] == "model"
                and f["question_id"] in wrong]

    # -- searches
    def searches(self, version: str) -> dict[tuple[str, int], Rows]:
        """The requests the first measurement's agents sent, as `version` answered them. On the run's own base
        those are the agents' own rows; on an edit, the same requests sent again."""
        by = "agent" if version == self.last["base_model_version"] else "loop"
        out: dict[tuple[str, int], Rows] = {}
        for r in self.search_results:
            if r["model_version"] == version and r["sent_by"] == by and self.needs(r["question_id"]):
                out.setdefault((r["question_id"], r["try_n"]), []).append(r)
        return out

    def needs(self, qid: str) -> str | None:
        return (self.goldens.get(qid) or {}).get("needs")

    def search_tallies(self, version: str) -> dict[str, Tally]:
        out: dict[str, Tally] = {}
        for (q, _), rows in self.searches(version).items():
            if any(r["returned"] is None for r in rows):
                continue   # what one of its searches returned is not known: not a try
            p, f, n = out.get(q, NONE)
            out[q] = (p, f + 1, n + 1) if last_search(rows)["missing"] else (p + 1, f, n + 1)
        return out

    def not_found(self) -> list[str]:
        """Working questions answered wrong whose needed fields search did not return on some try, on the best
        model so far, and which no search edit has aimed at."""
        aimed = {q for c in self.candidates if c["stage"] == "search" for q in listed(c["aims"])}
        found = self.search_tallies(self.best())
        return [q for q in self.not_right(self.last["base_model_version"])
                if q not in aimed and q in found and found[q][0] < found[q][2]]


def step(s: State, served: str | None = None) -> tuple[str, dict[str, Any]]:
    """The next step, from the rows and the model being served. `diagnose`, `propose`, `served` and a `decide`
    that asks for a reason are the conducting agent's; the rest are done by `next`."""
    if not s.run:
        return "pin", {}
    if s.set_version() != s.run["set_version"]:
        return "end", {"status": "failed", "why": "the questions or goldens changed during the run"}
    if s.host.server_version() != s.run["server_version"]:
        return "end", {"status": "failed", "why": "the server was upgraded during the run, and answers from two releases "
                                                  "are not compared"}
    base, open_, served = s.run["base_model_version"], s.open, served or s.host.served()
    undone = next((c for c in reversed(s.candidates) if c["diff"] and c["model_version"] == served != s.best()
                   and (s.decided.get(c["candidate_n"]) or {}).get("result") in ("dropped", "waits")), None)
    if undone and not open_:
        return "put_back", {"candidate": undone}
    want = open_["model_version"] if open_ else s.best()
    if served != want:
        return "served", {"candidate": open_}

    def measured(version: str) -> tuple[str, dict[str, Any]] | None:
        left = s.missing_answers(version)
        if left:
            return "answer", {"version": version, "try_n": min(left), "questions": left[min(left)]}
        return ("judge", {"version": version}) if s.unjudged(version) else None

    # The first measurement: both stages read it.
    todo = None if s.candidates else measured(base)
    if todo:
        return todo
    if s.unusable(base):
        return "end", {"status": "failed", "why": s.unusable(base)}
    if s.run["kind"] == "measure_quality":
        return "end", {"why": "measured"}
    # LATENCY GOES HERE: a run of kind measure_latency or improve_latency has its own steps over `query`,
    # `query_time` and `query_change`, and the same candidate and decision rows. Not built; `pin` refuses it.

    if open_:
        if open_["stage"] == "search":
            first, have = s.searches(base), s.searches(open_["model_version"])
            left = [k for k in first if len(have.get(k, [])) < len(first[k])]
            if left:
                return "search", {"version": open_["model_version"], "tries": left}
        elif measured(open_["model_version"]):
            return measured(open_["model_version"])
        compared = any(c["candidate_n"] == open_["candidate_n"] for c in s.question_changes)
        return "decide" if compared else "compare", {"candidate": open_}
    if not s.edits("answer"):
        if s.undiagnosed(base):
            return "diagnose", {"version": base, "questions": s.undiagnosed(base)}
        if s.edits_left("search") > 0 and s.not_found():
            return "propose", {"stage": "search", "questions": s.not_found()}
        if s.edits("search", "kept"):
            return "together", {}
    before = s.answered_best()
    if not s.not_right(before):
        return "end", {"why": "every working question is right on every try"}
    if s.edits_left("answer") <= 0:
        return "end", {"why": f"{EDITS} answer edits were tried" if len(s.edits("answer")) >= EDITS else
                       "the conducting agent has no edit left to try"}
    if s.undiagnosed(before):
        return "diagnose", {"version": before, "questions": s.undiagnosed(before)}
    if s.to_fix(before):
        return "propose", {"stage": "answer", "questions": s.to_fix(before)}
    return "end", {"why": "nothing is left that an edit of the model can fix"}


# ------------------------------------------------------------------ the steps a script does

def pin(s: State, kind: str) -> str:
    st = s.host.settings
    if kind not in ("improve_quality", "measure_quality"):
        raise Stop(f"{kind} is not built yet. Fix: --kind improve_quality or measure_quality")
    if st.get("usd_per_tib") and st.get("usd_per_compute_hour"):
        raise Stop("loop.toml has usd_per_tib and usd_per_compute_hour. A warehouse bills by one of them: leave the other out")
    if not s.questions:
        raise Stop(f"no active question for {st['target']}. A person imports the set first")
    unapproved = [q for q in s.questions if (s.goldens.get(q) or {}).get("status") != "approved"]
    if unapproved:
        raise Stop(f"{len(unapproved)} question(s) have no approved golden: {dr.names_of(unapproved, s.hidden)}. A person "
                   f"approves or retires them")
    if s.host.changed([]):
        raise Stop("the model has edits that are not committed, so a dropped edit could not be put back. Commit them first")
    problems = s.host.problems()
    if problems:
        raise Stop("the model does not compile:\n  " + "\n  ".join(problems[:10]))
    started = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")
    run = {"run_id": f"{started}_{secrets.token_hex(3)}", "kind": kind, "target": st["target"],
           "base_model_version": s.host.served(), "set_version": s.set_version(), "answerer": st["answerer"],
           "judge": st["judge"], "search_mode": s.host.search_mode(), "server_version": s.host.server_version(),
           "loop_version": ledger.skills_git_sha(), "usd_per_tib": st.get("usd_per_tib"),
           "usd_per_compute_hour": st.get("usd_per_compute_hour"), "status": "running", "started_at": now()}
    s.host.load("run", [run])
    return (f"Run {run['run_id']} started: {len(s.working)} working questions and {len(s.hidden)} held out, on model "
            f"{run['base_model_version'][:12]}. Search is {run['search_mode']}.")


@contextlib.contextmanager
def work_folder():
    """A folder only this user can read, gone when the step ends however it ends."""
    folder = pathlib.Path(tempfile.mkdtemp(prefix="loop-step-")).resolve()
    try:
        yield folder
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def set_folder(s: State, folder: pathlib.Path, questions: list[str], goldens: bool) -> None:
    """The set as run_baseline.py reads one. For answering it holds the question texts and nothing else."""
    (folder / "set").mkdir(parents=True)
    cases = []
    for q in questions:
        case: Row = {"qid": q, "question": s.questions[q]["question_text"], "split": "dev", "tags": []}
        if goldens:
            g, rest = s.goldens[q], json.loads(s.goldens[q]["scoring_notes"] or "{}")
            rubric = rest.get("rubric") if isinstance(rest.get("rubric"), dict) else {"notes": rest.get("rubric") or ""}
            case["golden"] = {**rest, "status": "verified", "value": json.loads(g["golden_value"] or "null"),
                              "canonicalQuery": g["golden_query"],
                              "rubric": {**rubric, "notes": APPROVED + (rubric.get("notes") or "")}}
        cases.append(case)
    (folder / "set" / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
    (folder / "set" / "set.json").write_text(json.dumps({"name": s.host.settings["target"],
                                                         "targetModelPath": s.host.settings["model_path"]}))


def harness(s: State, folder: pathlib.Path, *words: str) -> tuple[dict[str, dict[str, Rows]], dict[str, Any]]:
    """One run of run_baseline.py over `folder`/set into `folder`/run: its events by question and kind, and its
    run.json. What it prints is about held-out questions too, so it is kept off the screen."""
    said, out = io.StringIO(), folder / "run"
    try:
        with contextlib.redirect_stdout(said):
            run_baseline.main(["--set", str(folder / "set"), "--out", str(out), "--conducted", "--skip-golden-check",
                               "--model", s.run["answerer"], "--judge-model", s.run["judge"], *s.host.answer_flags(), *words])
    except (SystemExit, Exception) as e:  # noqa: BLE001
        cause = e.code if isinstance(e, SystemExit) and isinstance(e.code, str) else f"{type(e).__name__}: {e}"
        raise Stop(f"the answers could not be taken or judged, and nothing of this step was saved: {hide(s, cause)}\n"
                   f"Fix what it names, then run `next` again") from e
    events: dict[str, dict[str, Rows]] = {}
    for e in ledger.read_jsonl(out / "events.jsonl"):
        events.setdefault(e.get("qid") or "", {}).setdefault(e["kind"], []).append(e)
    return events, json.loads((out / "run.json").read_text())


def steps_of(events: Rows) -> Rows:
    """An agent's transcript as transcript_step rows. The results of calls made together are put in the order the
    calls were made, so the transcript can be read back without the calls' ids."""
    out: Rows = []
    calls: dict[str, tuple[int, str]] = {}
    results: list[tuple[int, Row]] = []

    def flush() -> None:
        out.extend(r for _, r in sorted(results, key=lambda x: x[0]))
        results.clear()
    for e in events:
        for b in ((e.get("message") or {}).get("content") or []) if e.get("type") in ("assistant", "user") else []:
            if isinstance(b, dict) and b.get("type") == "tool_result":
                at, tool = calls.get(b.get("tool_use_id") or "", (len(calls), ""))
                results.append((at, {"kind": "tool_result", "tool": tool, "is_error": bool(b.get("is_error")),
                                     "text": measure_answer.result_text(b)}))
            elif isinstance(b, dict) and b.get("type") == "tool_use":
                flush()
                calls[b["id"]] = (len(calls), b["name"])
                out.append({"kind": "tool_call", "tool": b["name"], "is_error": None, "text": json.dumps(b.get("input") or {})})
            elif isinstance(b, dict) and b.get("type") == "text" and b["text"].strip() and e["type"] == "assistant":
                flush()
                out.append({"kind": "said", "tool": None, "is_error": None, "text": b["text"]})
    flush()
    return [{"step_n": n, **r} for n, r in enumerate(out, 1)]


def transcript_of(steps: Rows) -> Rows:
    """The transcript again, as the judge's script reads one. `host_log` false: whether the agent kept to its own
    tools was checked when it answered, and an answer that did not was saved as not counted."""
    events: Rows = [{"type": measure_answer.PROVENANCE, "host_log": False, "answer_captured": True}]
    asked: list[tuple[str, str]] = []
    for r in sorted(steps, key=lambda r: r["step_n"]):
        if r["kind"] == "tool_result":
            at = next((i for i, (tool, _) in enumerate(asked) if tool == r["tool"]), None)
            block = {"type": "tool_result", "tool_use_id": "" if at is None else asked.pop(at)[1], "is_error": bool(r["is_error"]),
                     "content": [{"type": "text", "text": r["text"] or ""}]}
        elif r["kind"] == "tool_call":
            asked.append((r["tool"], f"call-{r['step_n']}"))
            block = {"type": "tool_use", "id": asked[-1][1], "name": r["tool"], "input": json.loads(r["text"] or "{}")}
        else:
            block = {"type": "text", "text": r["text"]}
        events.append({"type": "user" if r["kind"] == "tool_result" else "assistant", "message": {"content": [block]}})
    return events + [{"type": "result", "subtype": "success", "is_error": False, "total_cost_usd": 0}]


def is_outage(s: State, failed: int) -> bool:
    """One agent that fails is a try lost. Several at once is a usage limit or a server that is down, and says
    nothing about the model: those tries are not saved, and the next `next` asks them again."""
    return failed > max(1, score_rules.MAX_UNSCORED_SHARE * len(s.questions))


def answer(s: State, version: str, try_n: int, questions: list[str]) -> str:
    """Measure: one try at each question given, each by a fresh agent. A try that did not finish is asked once more
    (run_baseline.recover_voided); one that failed again is saved as what it was, and is not a try."""
    steps, searches, answers = [], [], []
    with work_folder() as folder:
        set_folder(s, folder, questions, goldens=False)
        events, run = harness(s, folder, "--no-judge", "--include-unscorable", "--label", f"try-{try_n}")
        if run.get("packageSha") != version or s.host.served() != version:
            raise Stop("the served model changed while the questions were answered, so the answers were not saved. "
                       "Leave the model alone while `next` works, and run it again")
        joins = s.host.joins()
        for q in questions:
            attempt = (events.get(q, {}).get("attempt") or [None])[-1]
            if not attempt:
                continue
            key = {"run_id": s.run["run_id"], "model_version": version, "question_id": q, "try_n": try_n}
            said = folder / "run" / "artifacts" / q / "answerer.jsonl"
            mine = steps_of(ledger.read_jsonl(said)) if said.exists() else []   # none when the agent never started
            steps += [{**key, **r} for r in mine]
            sent = [json.loads(r["text"]) for r in mine if r["kind"] == "tool_call" and r["tool"].endswith("get_context")]
            calls = [e for e in events[q].get("tool_call", []) if e.get("tool") == "get_context"]
            searches += search_rows(key, calls, sent, s.needs(q), joins, "agent")
            why = attempt.get("run_error")
            status = ("cut_off" if why == "error_max_turns" else "error" if why else
                      "not_counted" if attempt.get("contaminated") is True else "ok")
            answers.append({**key, "status": status, "answer_text": attempt.get("answer_text"), "final_query": attempt.get("final_query"),
                            "answer_seconds": attempt.get("wall_seconds"), "usd": attempt.get("cost_usd")})
    failed = {a["question_id"] for a in answers if a["status"] == "error"}
    outage = is_outage(s, len(failed))
    if outage or not answers:
        steps, searches, answers = ([r for r in rows if r["question_id"] not in failed] for rows in (steps, searches, answers))
    # The answers go last: an answer row says its try is whole.
    for table, rows in (("transcript_step", steps), ("search_result", searches), ("answer", answers)):
        s.host.load(table, rows)
    if outage or not answers:
        raise Stop(f"{len(questions) - len(answers)} of {len(questions)} agents could not run: a usage limit, or a server that is "
                   f"down. The other answers are saved. Find out why, then run `next` again")
    off = sum(a["status"] != "ok" for a in answers)
    return f"Answered {len(answers)} questions, try {try_n} of {TRIES}" + (f"; {off} did not finish." if off else ".")


def judge(s: State, version: str) -> str:
    """Score: every answer of this model with no verdict, one try at a time, from the saved transcripts."""
    todo = s.unjudged(version)
    for try_n in sorted({a["try_n"] for a in todo}):
        left, rows = [a["question_id"] for a in todo if a["try_n"] == try_n], {}
        steps = s.host.rows("transcript_step", run_id=s.run["run_id"], model_version=version, try_n=try_n)
        for _ in range(2):   # an unreadable reply is asked for once more, then saved with no outcome: not a try
            ask = [q for q in left if (rows.get(q) or {}).get("outcome") is None]
            if not ask:
                break
            with work_folder() as folder:
                set_folder(s, folder, ask, goldens=True)
                for q in ask:
                    at = folder / "run" / "artifacts" / q
                    at.mkdir(parents=True)
                    (at / "answerer.jsonl").write_text("".join(json.dumps(e) + "\n" for e in transcript_of(
                        [r for r in steps if r["question_id"] == q])))
                events, _ = harness(s, folder, "--rebuild", "--rejudge")
            for q in ask:
                v = (events.get(q, {}).get("score") or [{}])[-1]
                doubt = v.get("judge_doubt") in score_rules.DOUBTED
                rows[q] = {"run_id": s.run["run_id"], "model_version": version, "question_id": q, "try_n": try_n,
                           "golden_version": s.goldens[q]["version"],
                           "outcome": {"match": "right", "no_match": "wrong", "needs_human": "not_sure"}.get(v.get("verdict") or ""),
                           "reason": v.get("reason"), "doubt": doubt, "doubt_reason": v.get("judge_doubt_note") if doubt else None,
                           "usd": (v.get("judge_cost_usd") or 0) + ((rows.get(q) or {}).get("usd") or 0)}
        none = [q for q, v in rows.items() if v["outcome"] is None]
        s.host.load("verdict", [v for q, v in rows.items() if q not in none or not is_outage(s, len(none))])
        if is_outage(s, len(none)):
            raise Stop(f"{len(none)} of {len(rows)} answers of try {try_n} got no verdict: a usage limit, or a judge that cannot run. "
                       f"The other verdicts are saved. Find out why, then run `next` again")
    return f"Judged {len(todo)} answers."


def search(s: State, version: str, tries: list[tuple[str, int]]) -> str:
    """Stage 1's Measure: the first measurement's searches sent again, as they were, to the model with the edit."""
    first, joins, seen = s.searches(s.run["base_model_version"]), s.host.joins(), {}
    rows: Rows = []
    for q, n in tries:
        events: Rows = []
        sent: Rows = []
        for r in sorted(first[(q, n)], key=lambda r: r["search_n"]):
            args = json.loads(r["targets"])
            if r["targets"] not in seen:
                # The server builds its search index after a load, so the first request waits for it.
                try:
                    seen[r["targets"]] = measure_search.ask(args, s.host.search) if seen else measure_search.wait_ready(
                        args, s.host.search, s.host.settings["target"], print, expect=s.run["search_mode"] or "")
                except measure_search.NotReady as e:
                    raise Stop(f"{e}\nFix: {e.fix}") from e
            payload, error, _ = seen[r["targets"]]
            events.append(measure_search.call_event(q, args, payload, error, n))
            sent.append(args)
        rows += search_rows({"run_id": s.run["run_id"], "model_version": version, "question_id": q, "try_n": n},
                            events, sent, s.needs(q), joins, "loop")
    if s.host.served() != version:
        raise Stop("the served model changed while the searches were sent, so they were not saved. Run `next` again")
    s.host.load("search_result", rows)
    return f"Sent {len(rows)} saved searches again ({len(seen)} different ones). No agent was asked for anything."


def together(s: State) -> str:
    """Stage 2 starts by answering the best model of stage 1: its kept edits become one answer candidate."""
    kept = s.edits("search", "kept")
    n = save_candidate(s, "answer", "the kept search edits, answered together: " + "; ".join(c["title"] for c in kept),
                       diff_of(s.host.changed([])), list(dict.fromkeys(q for c in kept for q in listed(c["aims"]))),
                       kept[-1]["model_version"], s.run["base_model_version"])
    return f"Stage 1 is done: {len(kept)} search edit(s) kept. Candidate {n} is all of them, and answers now decide it."


def compare(s: State, candidate: Row) -> str:
    n, searching = candidate["candidate_n"], candidate["stage"] == "search"
    read, move = (s.search_tallies, compare_rules.moved) if searching else (s.tallies, compare_rules.counted)
    base, cand, aims = read(candidate["base_model_version"]), read(candidate["model_version"]), listed(candidate["aims"])
    rows, doubts = [], set() if searching else doubted(s, candidate)
    for q in s.questions:
        b, c = base.get(q, NONE), cand.get(q, NONE)
        way = move(b, c) if min(b[2], c[2]) >= (1 if searching else MIN_TRIES) else ""
        rows.append({"run_id": s.run["run_id"], "candidate_n": n, "question_id": q, "base_right": b[0], "base_tries": b[2],
                     "candidate_right": c[0], "candidate_tries": c[2], "aimed": q in aims, "doubted": q in doubts,
                     "move": {"": "not_compared", "unstable": "same"}.get(way, way)})
    s.host.load("question_change", rows)
    return f"Compared {sum(r['move'] != 'not_compared' for r in rows)} of {len(rows)} questions."


def doubted(s: State, candidate: Row) -> set[str]:
    """Goldens the judge doubts with the edit in the model. A doubt from before it is not one of these: the judge
    also doubts a golden that the model contradicts, and that is what an edit of a wrong model puts right. Counted,
    it would leave every repair waiting for a person."""
    return {v["question_id"] for v in s.verdicts if v["doubt"] and v["model_version"] == candidate["model_version"]}


def result_of(s: State, candidate: Row) -> dict[str, Any]:
    """What the rule says of a measured candidate."""
    split = {q: x["split"] for q, x in s.questions.items()}
    old, new = candidate["base_model_version"], candidate["model_version"]
    if candidate["stage"] == "search":
        only = propose_rules.only_describes(s.host.changed([c["diff"] for c in s.edits("search", "kept")]))
        return decide_search(split, s.search_tallies(old), s.search_tallies(new), only)
    if s.unusable(new):
        return {"result": "waits", "reason": s.unusable(new), "explain": {}, "gained": 0, "lost": 0}
    kept = {c["candidate_n"] for c in s.edits("answer", "kept")}
    return decide_answers(split, s.tallies(old), s.tallies(new), listed(candidate["aims"]), doubted(s, candidate),
                          [c for c in s.question_changes if c["candidate_n"] in kept])


def decide(s: State, candidate: Row, written: str | None = None, reject: bool = False) -> str:
    """Decide, once: the decision row, then the files when it is not kept."""
    got, n = result_of(s, candidate), candidate["candidate_n"]
    if reject:
        got = {**got, "result": "dropped", "reason": "the conducting agent rejected it"}
    elif got["result"] == "kept" and got["explain"]:
        lacks = dr.reason_missing(got["explain"], written)
        if lacks:
            raise Stop(ask_reason(s, candidate, got, lacks))
    if s.together() is candidate and got["result"] == "dropped":
        got["reason"] = "the search edits do not help the answers, so they are put back. " + got["reason"]
    save_decision(s, n, got, written, "agent" if written else "script")
    said = {"kept": "kept", "dropped": "dropped", "waits": "waits for a person"}[got["result"]]
    text = f"Candidate {n} {said}: gained {got['gained']}, lost {got['lost']}. {got['reason']}"
    return text if got["result"] == "kept" else text + "\n" + put_back(s, candidate)


def save_decision(s: State, n: int, got: dict[str, Any], written: str | None, by: str) -> None:
    s.host.load("decision", [{"run_id": s.run["run_id"], "candidate_n": n, "result": got["result"], "reason": got["reason"],
                              "gained": got.get("gained", 0), "lost": got.get("lost", 0), "written_reason": written, "decided_at": now(),
                              "decided_by": by, "decided_in_run": s.run["run_id"]}])


def put_back(s: State, candidate: Row) -> str:
    if s.host.changed([c["diff"] for c in s.in_model()]):   # not when a stopped step had put them back already
        s.host.put_back(candidate["diff"])
    s.host.wait_served(not_this=candidate["model_version"])
    return f"The files are as they were before candidate {candidate['candidate_n']}. Its diff is saved."


def end(s: State, why: str, status: str = "ended") -> str:
    waits = [str(d["candidate_n"]) for d in s.decisions if d["result"] == "waits"]
    if status == "ended" and waits:
        status, why = "waiting_for_person", f"{why}; candidate {', '.join(waits)} waits for a person"
    s.host.load("run", [{**s.run, "status": status, "stop_reason": why, "ended_at": now(), "final_model_version": s.answered_best()}])
    return f"The run is over: {why}.\n\n" + summary(State(s.host))


# ------------------------------------------------------------------ what the conducting agent is asked, and told

def hide(s: State, text: str | None) -> str:
    """Text with every held-out question's id, golden query and golden value taken out."""
    text = text or ""
    held = [s.goldens[q] for q in s.hidden if q in s.goldens]
    for x in [*sorted(s.hidden, key=len, reverse=True), *(g["golden_query"] for g in held)]:
        text = text.replace(x, "[held out]") if x else text
    # A short value (a count of 3) is in any text: only one that says something is taken out.
    return golden_leak.redact(text, [(v, "") for v in (json.loads(g["golden_value"] or "null") for g in held)
                                     if len(json.dumps(v)) > 6], mark="[held out]") if held else text


def clip(text: str | None, n: int) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= n else text[:n] + " ..."


def meaning(g: Row) -> str:
    """What a working question's golden says it means: its scoring notes, in words."""
    notes = json.loads(g["scoring_notes"] or "{}")
    more = notes.get("definitions")
    return clip(golden_rules.rubric_text(notes) + (f" Definitions: {json.dumps(more)}" if more else ""), 1500)


def ask_diagnose(s: State, version: str, questions: list[str]) -> str:
    out = [f"DIAGNOSE. {len(questions)} questions are not right on every try. Find why each one is, then hand in a finding for each.", ""]
    said = {(a["question_id"], a["try_n"]): a for a in s.answers if a["model_version"] == version}
    for q in questions:
        vs, g = sorted(s.judged(version)[q], key=lambda v: v["try_n"]), s.goldens[q]
        out += [f"## {q}", s.questions[q]["question_text"], f"right on {sum(v['outcome'] == 'right' for v in vs)} of {len(vs)} tries",
                f"golden: {clip(g['golden_value'], 400)}", f"what it means: {meaning(g)}", f"fields it needs: {g['needs'] or 'none named'}"]
        for v in [v for v in vs if v["outcome"] != "right"][:2]:
            a = said.get((q, v["try_n"])) or {}
            mine = [r for r in s.search_results if (r["model_version"], r["question_id"], r["try_n"], r["sent_by"]) == (version, q, v["try_n"], "agent")]
            out += [f"- try {v['try_n']}: {v['outcome'] or 'no verdict'}. Judge: {clip(v['reason'], 700)}",
                    f"  answer: {clip(a.get('answer_text'), 500)}", f"  last query: {clip(a.get('final_query'), 700)}",
                    f"  search: {search_said(mine, g['needs'])}"]
        out.append("")
    return "\n".join(out + ["Submit a file holding", json.dumps({"findings": [{
        "question_id": "...", "cause": "...", "owner": "model", "evidence": "what you saw that shows it"}]}),
        f"owner is one of: {', '.join(OWNERS)}. cause is one of: {', '.join(CAUSES)}.",
        "The eval-diagnose skill explains each cause."])


def ask_propose(s: State, stage: str, questions: list[str]) -> str:
    version = s.run["base_model_version"] if stage == "search" else s.answered_best()
    found = {f["question_id"]: f for f in s.findings if f["model_version"] == version}
    what = ("make search return the needed fields. No agent answers in this stage: the saved searches are sent again"
            if stage == "search" else "make the answers right. Every question is answered again three times")
    out = [f"PROPOSE, {stage} stage ({s.edits_left(stage)} edits left). Make one small edit to the model that will {what}.",
           f"The model is in {s.host.settings['repo']}. Write in what a thing means. Never write in an answer.", "", "What is wrong:"]
    for q in questions:
        f = found.get(q) or {}
        out += [f"- {q}: {s.questions[q]['question_text']}", f"  finding: {f.get('cause')}. {f.get('evidence')}",
                f"  what it means: {meaning(s.goldens[q])}"]
        if stage == "search":
            tries = [rows for (x, _), rows in s.searches(s.best()).items() if x == q]
            lacks = sorted({m for rows in tries for m in listed(last_search(rows)["missing"])})
            asked = list(dict.fromkeys(t for rows in tries for r in rows for t in searched(r)))
            out += [f"  search never returned: {', '.join(lacks)}", f"  agents searched for: {'; '.join(asked[:12])}"]
    tried = [c for c in s.candidates if c["candidate_n"] in s.decided]
    if tried:
        out += ["", "Tried so far:"] + [f"- {c['candidate_n']} ({c['stage']}) {c['title']}: {s.decided[c['candidate_n']]['result']}. "
                                        f"{s.decided[c['candidate_n']]['reason']}" for c in tried]
    return "\n".join(out + ["", "Save the edit, then submit a file holding",
                            json.dumps({"edit": {"title": "one line: what changed", "aims": questions[:2]}}),
                            "aims are the questions above it is meant to fix. If a fix needs a business meaning that neither the model "
                            "nor a golden states, do not invent it. Submit", json.dumps({"needs_person": "what is not stated", "aims": questions[:1]}),
                            f"If no edit can help in the {stage} stage, submit", json.dumps({"no_edit": "why"})])


def searched(row: Row) -> list[str]:
    return [t["search_text"] for t in json.loads(row["targets"]).get("search_targets") or [] if t.get("search_text")]


def ask_reason(s: State, candidate: Row, got: dict[str, Any], lacks: str) -> str:
    out = [f"DECIDE. Candidate {candidate['candidate_n']} ({candidate['title']}) would be kept: gained {got['gained']}, lost {got['lost']}.",
           got["reason"], "It needs your judgement first:"]
    out += [f"- {dr.TRIGGER_WORDS.get(name, name)}: {dr.names_of(qs, s.hidden) or 'held-out questions only'}"
            for name, qs in got["explain"].items()]
    return hide(s, "\n".join(out + [f"Still needed: {lacks}.", "Submit " + json.dumps({"reason": "why keeping it is right"})
                                    + " or " + json.dumps({"reject": "why not"})]))


def summary(s: State) -> str:
    r = s.last
    if not r:
        return "No run yet. `next` starts one."

    def score(version: str) -> str:
        right = s.right(version)
        return f"{len(right - s.hidden)} of {len(s.working)} working questions right on every try" + (
            f", {len(right & s.hidden)} of {len(s.hidden)} held out" if s.hidden else "")
    out = [f"Run {r['run_id']} ({r['kind']}), {r['status']}" + (f": {r['stop_reason']}" if r["stop_reason"] else "")]
    base, best = r["base_model_version"], s.answered_best()
    if any(v["model_version"] == base for v in s.verdicts):
        out.append(f"Before: {score(base)}.")
    if best != base:
        out.append(f"Now: {score(best)}.")
    for c in s.candidates:
        d = s.decided.get(c["candidate_n"])
        out.append(f"Candidate {c['candidate_n']} ({c['stage']}) {c['title']}: "
                   + (f"{d['result']}, gained {d['gained']}, lost {d['lost']}. {d['reason']}" if d else "open"))
    doubts = sorted({v["question_id"] for v in s.verdicts if v["doubt"]})
    if doubts:
        out.append(f"The judge doubts the golden of {dr.names_of(doubts, s.hidden)}. A person looks at those.")
    if s.verdicts and not s.run:
        out.append(f"Still not right on every try: {', '.join(s.not_right(best)) or 'none'}.")
    return hide(s, "\n".join(out))


# ------------------------------------------------------------------ what the conducting agent hands in

def diff_of(changed: list[tuple[str, str | None, str | None]]) -> str:
    """The change as one diff `git apply` takes, from (path, text before, text after)."""
    out = []
    for path, before, after in changed:
        lines = difflib.unified_diff((before or "").splitlines(True), (after or "").splitlines(True),
                                     "/dev/null" if before is None else f"a/{path}", "/dev/null" if after is None else f"b/{path}")
        out.append(f"diff --git a/{path} b/{path}\n" + ("new file mode 100644\n" if before is None else
                   "deleted file mode 100644\n" if after is None else "")
                   + "".join(x if x.endswith("\n") else x + "\n\\ No newline at end of file\n" for x in lines))
    return "".join(out)


def next_n(s: State) -> int:
    return max((c["candidate_n"] for c in s.candidates), default=0) + 1


def save_candidate(s: State, stage: str, title: str, diff: str | None, aims: list[str], version: str, base: str) -> int:
    n = next_n(s)
    s.host.load("candidate", [{"run_id": s.run["run_id"], "candidate_n": n, "kind": "edit", "stage": stage, "base_model_version": base,
                               "model_version": version, "title": title, "diff": diff, "aims": ", ".join(aims)}])
    return n


def take_findings(s: State, version: str, questions: list[str], findings: Any) -> str:
    rows, bad = [], []
    for f in findings if isinstance(findings, list) else [None]:
        f = f if isinstance(f, dict) else {}
        q = f.get("question_id")
        why = ("it is not one of the questions asked for" if q not in questions else
               f"cause {f.get('cause')!r} is not one of {', '.join(CAUSES)}" if f.get("cause") not in CAUSES else
               f"owner {f.get('owner')!r} is not one of {', '.join(OWNERS)}" if f.get("owner") not in OWNERS else
               "it has no evidence" if not str(f.get("evidence") or "").strip() else "")
        if why:
            bad.append(f"{q}: {why}")
        rows.append({"run_id": s.run["run_id"], "model_version": version, "question_id": q, "cause": f.get("cause"),
                     "owner": f.get("owner"), "evidence": str(f.get("evidence"))})
    if bad:
        raise Stop("nothing was saved. Fix these and submit again:\n  " + "\n  ".join(bad))
    s.host.load("finding", rows)
    left = len(set(questions) - {r["question_id"] for r in rows})
    return f"Saved {len(rows)} findings." + (f" {left} still to hand in." if left else "")


def take_edit(s: State, stage: str, questions: list[str], edit: Any) -> str:
    edit = edit if isinstance(edit, dict) else {}
    title, aims = str(edit.get("title") or "").strip(), list(edit.get("aims") or [])
    if not title or not set(aims) & set(questions) or set(aims) - set(s.working):
        raise Stop("an edit needs a title, and aims that name one or more of the questions `next` listed")
    changed = s.host.changed([c["diff"] for c in s.in_model()])
    if not changed:
        raise Stop(f"the model in {s.host.settings['repo']} has not changed. Make the edit, save it, then submit")
    problems = s.host.problems()
    if problems:
        raise Stop("the edit does not compile, so it was not taken:\n  " + "\n  ".join(problems[:10]))
    diff, goldens = diff_of(changed), s.goldens.items()
    leaks = golden_leak.check(diff, {q: json.loads(g["golden_value"] or "null") for q, g in goldens},
                              {q: [g["golden_query"]] for q, g in goldens if g["golden_query"]},
                              {q: golden_leak.accepted_text(json.loads(g["scoring_notes"] or "{}")) for q, g in goldens})
    if leaks:
        raise Stop(f"the edit holds the answer to {dr.names_of(sorted({x['qid'] for x in leaks}), s.hidden)}. A model says how an "
                   f"answer is worked out, never the answer. Take out every literal result, then submit again")
    version = s.host.wait_served(not_this=s.best())
    if any(c["model_version"] == version for c in s.candidates):
        raise Stop("this is the same model as an earlier candidate. Make a different edit")
    n = save_candidate(s, stage, title, diff, aims, version, s.best() if stage == "search" else s.answered_best())
    return f"Candidate {n} is saved and served."


def take_no_edit(s: State, stage: str, questions: list[str], why: str, aims: list[str] | None = None) -> str:
    """No edit: none can help here (the stage is over), or these questions wait for a person's word (`aims`)."""
    if aims is not None and (not aims or set(aims) - set(questions)):
        raise Stop("needs_person also needs aims: the questions `next` listed that wait for it")
    if s.host.changed([c["diff"] for c in s.in_model()]):
        raise Stop(f"the model in {s.host.settings['repo']} holds an edit. Put the files back, or submit it as an edit")
    title = "no edit" if aims is None else "needs a business meaning nobody has stated"
    # Decision first: a candidate with no edit is never open.
    save_decision(s, next_n(s), {"result": "dropped" if aims is None else "waits", "reason": title}, why, "agent")
    save_candidate(s, stage, title, None, questions if aims is None else aims, s.best(), s.best())
    return f"Saved. No more {stage} edits in this run." if aims is None else f"Saved: {len(aims)} question(s) wait for a person."


# ------------------------------------------------------------------ the three commands

DO: dict[str, Callable[..., str]] = {"answer": answer, "judge": judge, "search": search, "together": together, "compare": compare,
                                     "decide": decide, "put_back": put_back, "end": end}


def cmd_next(host: Any, kind: str) -> str:
    s = State(host)
    name, args = step(s)
    if name == "pin":
        return pin(s, kind) + "\nRun `next` again."
    if name in ("diagnose", "propose"):
        return (ask_diagnose if name == "diagnose" else ask_propose)(s, **args)
    if name == "served":
        c = args["candidate"]
        raise Stop(f"the server does not serve {f'candidate {c['candidate_n']}' if c else 'the best model of this run'}. The files in "
                   f"{host.settings['repo']} were changed since. If that is your next edit, submit it. If not, put them back")
    said = hide(s, DO[name](s, **args))
    return said if name == "end" else said + "\nRun `next` again."


def cmd_submit(host: Any, file: pathlib.Path) -> str:
    try:
        given = json.loads(file.read_text())
        assert isinstance(given, dict)
    except (OSError, ValueError, AssertionError) as e:
        raise Stop(f"{file} is not a file holding one JSON object: {e}") from e
    s = State(host)
    name, args = step(s)
    if name == "served" and not args["candidate"]:
        name, args = step(s, served=s.best())   # the edit is on disk before it is submitted, so it is served already
    takes = {"diagnose": ("findings",), "propose": ("edit", "needs_person", "no_edit"), "decide": ("reason", "reject")}.get(name, ())
    what = next((k for k in takes if given.get(k)), None)
    if not what:
        raise Stop(f"the loop is not waiting for that. It waits for: {' or '.join(takes) or 'nothing from you'}. Run `next`")
    value = given[what]
    said = (take_findings(s, **args, findings=value) if what == "findings" else take_edit(s, **args, edit=value) if what == "edit" else
            take_no_edit(s, **args, why=str(value)) if what == "no_edit" else
            take_no_edit(s, **args, why=str(value), aims=list(given.get("aims") or [])) if what == "needs_person" else
            decide(s, args["candidate"], str(value), reject=what == "reject"))
    return hide(s, said) + "\nRun `next` again."


def cmd_status(host: Any) -> str:
    s = State(host)
    if not s.run:
        return summary(s)
    name = step(s)[0]
    return summary(s) + f"\nNext: { {'diagnose': 'your findings', 'propose': 'your edit', 'served': 'your edit, or the files put back'}.get(name, name)}."


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("next", "submit", "status"):
        p = sub.add_parser(name)
        p.add_argument("--loop", type=pathlib.Path, required=True, help="the folder that holds loop.toml")
        if name == "next":
            p.add_argument("--kind", default="improve_quality", help="of a new run: improve_quality or measure_quality")
        if name == "submit":
            p.add_argument("file", type=pathlib.Path)
    a = ap.parse_args(argv)
    try:
        host = importlib.import_module("loop_host_local").open_host(a.loop, schema())
        with host.one_at_a_time():
            print(cmd_next(host, a.kind) if a.cmd == "next" else cmd_submit(host, a.file) if a.cmd == "submit" else cmd_status(host))
        return 0
    except Stop as e:
        print(e)
        return 1


if __name__ == "__main__":
    import loop   # the host file raises loop.Stop, which this file run as a program would not catch
    sys.exit(loop.main())
