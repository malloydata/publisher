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
            searches returned every field the golden's query reads.
  answer    always reached. The kept search edits are answered together as one candidate, then the answer
            edits, each with three tries. The search edits stay unless the answers got worse with them: finding more
            is a gain by itself. An answer edit has to make more answers right. The rule is loop_core.decide_answers. When only questions that slipped
            stand between an edit and being kept, each is asked three more times. A question that is only sometimes wrong takes nine tries on the
            model before and nine with the edit (loop_core.settled). Those tries settle the edit, and score nothing.

Each stage goes on while questions are left to fix, and stops after NOT_KEPT edits in a row that were not kept.

RULES THIS FILE KEEPS
- `next` starts from the rows and nothing else. Every row is saved under its key, so a step cut short is done
  again and saves the same rows. No folder has to survive between two calls.
- No command here writes what a golden says. A person does, with the two commands of loop_host_local.py. Pin notes what its
  query gives (golden.query_gives), and Decide does so again for those that an edit brought back to their value.
- An edit that moves a golden's query away from its approved value is refused. A query that did not give it before is
  reported, and stops nothing.
- An answering agent is given a question and where to ask it: no golden, no needed fields (loop_agents.py).
- The conducting agent reads the goldens of working questions. A held-out question is counted, never named.
- An edit that holds an answer value is refused.
- An outage is never read as a wrong answer, and a missing verdict never as a wrong one.
- A doubt about a golden stops nothing. The decision is worked out with the doubted questions and without
  them: the same result stands, a different one waits for a person.
- Scripts never edit the model. A dropped edit is put back from its saved diff.

The rest of it: loop_core.py decides, loop_agents.py starts the agents, loop_judge.py scores, loop_host_local.py is
where the rows and the model are, and publisher_client.py asks the server.
"""
from __future__ import annotations

import argparse
import datetime
import difflib
import hashlib
import importlib
import json
import pathlib
import re
import secrets
import sys
from collections.abc import Callable, Iterable
from functools import cached_property
from typing import Any

import loop_agents
import loop_golden
import loop_judge
from loop_core import (CAUSES, MIN_JUDGED, MOVED_BY, NONE, FIX_OWNERS, PROOF, SOMETIMES, TRIES, UNSCORED_SHARE, Row, Rows, Stop, Tally, came_back, causes_of, counted, current_goldens,
                        decide_answers, decide_search, golden_content, hide, holds_answer, lacked, last_search, listed, misses, moved, names_of, notes_text,
                        read_line, schema, search_rows, search_said, settled, slipped, stored_id, tally)

NOT_KEPT = 3         # a stage ends after this many edits in a row that were not kept
RECENT_RUNS = 5      # earlier runs whose wrong tries are looked at too


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


# ------------------------------------------------------------------ where the run stands, from its rows

class State:
    """One run read from the rows, and every question the loop asks of them."""

    def __init__(self, host: Any, kinds: str = "", as_asked: bool = False):
        """Of the newest run, or the newest whose kind ends in `kinds`. With `as_asked`, a run that is over is read with the
        questions it asked, so its score stays when the set changes after it. The results pages count the same ones."""
        self.host = host
        t = host.settings["target"]
        every, goldens = {q["question_id"]: q for q in host.rows("question", target=t)}, host.rows("golden")
        self.questions = {q: x for q, x in every.items() if x["status"] == "active"}
        self.goldens = current_goldens([g for g in goldens if g["question_id"] in self.questions])
        self.runs = runs = sorted((r for r in host.rows("run", target=t) if r["kind"].endswith(kinds)), key=lambda r: (r["started_at"], r["run_id"]))
        self.last = runs[-1] if runs else None
        self.run = self.last if self.last and self.last["status"] == "running" else None
        for name in ("answer", "verdict", "search_result", "finding", "candidate", "question_change", "decision"):
            setattr(self, name + "s", host.rows(name, run_id=self.last["run_id"]) if self.last else [])
        asked = {a["question_id"] for a in self.answers}
        if as_asked and asked and not self.run and self.last["set_version"] != self.set_version():
            self.questions = {q: x for q, x in every.items() if q in asked}
            self.goldens = current_goldens([g for g in goldens if g["question_id"] in asked])
        self.read = {self.last["run_id"]: (self.answers, self.search_results)} if self.last else {}
        self.candidates.sort(key=lambda c: c["candidate_n"])
        self.decided = {d["candidate_n"]: d for d in self.decisions}
        self.working = [q for q, x in self.questions.items() if x["split"] == "working"]
        self.hidden = set(self.questions) - set(self.working)
        self.held = {q: self.goldens[q] for q in self.hidden if q in self.goldens}

    def set_version(self) -> str:
        """One stamp for what the runs of a set are scored against. Two runs with the same one can be compared, so
        it holds nothing that differs between two imports of one set."""
        known = [[q, x["question_text"], x["split"], golden_content(self.goldens.get(q)), *([x["givens"]] if x["givens"] else [])] for q, x in sorted(self.questions.items())]
        return hashlib.sha256(json.dumps(known, sort_keys=True).encode()).hexdigest()[:16]

    def givens(self, qid: str) -> Row | None:
        """Who asks the question, as the givens that go with every search and query for it. None when it does not matter."""
        return json.loads(self.questions[qid]["givens"] or "null")

    def asked(self, qid: str) -> str:
        """A question for everyone but the agent that answers it, with who asks it."""
        return self.questions[qid]["question_text"] + (
            f"\n(asked with the givens {self.questions[qid]['givens']}: every query for it carries them)" if self.givens(qid) else "")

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

    def is_together(self, candidate: Row) -> bool:
        return candidate["candidate_n"] == (self.together() or {}).get("candidate_n")

    def in_model(self) -> Rows:
        """The kept changes the model holds now, oldest first."""
        return ([] if self.together() else self.edits("search", "kept")) + self.edits("answer", "kept")

    def best(self) -> str:
        return (self.in_model() or [{"model_version": self.last["base_model_version"]}])[-1]["model_version"]

    def answered_best(self) -> str:
        """The model whose answers are the "before" of the next answer edit."""
        return (self.edits("answer", "kept") or [{"model_version": self.last["base_model_version"]}])[-1]["model_version"]

    def edits_left(self, stage: str) -> int:
        """How many more edits in a row this stage may lose. It always ends: as many edits as there are working
        questions is the most it keeps."""
        gave_up = any(c["stage"] == stage and not c["diff"] and self.decided[c["candidate_n"]]["result"] == "dropped"
                      for c in self.candidates)
        mine = [c in self.edits(stage, "kept") for c in self.edits(stage) if c is not self.together()]
        if gave_up or sum(mine) >= len(self.working):
            return 0
        return NOT_KEPT - next((n for n, kept in enumerate(reversed(mine)) if kept), len(mine))

    def for_a_person(self) -> set[str]:
        """Questions whose fix needs a business meaning neither the model nor a golden states."""
        return {q for c in self.candidates if not c["diff"] and self.decided[c["candidate_n"]]["result"] == "waits"
                for q in listed(c["aims"])}

    # -- answers and verdicts
    def missing(self, version: str, up_to: dict[str, int], first: int = 1) -> list[tuple[str, int]]:
        """The tries not answered yet of these questions, each up to its number."""
        have = {(a["question_id"], a["try_n"]) for a in self.answers if a["model_version"] == version}
        return [(q, n) for q, last in up_to.items() for n in range(first, last + 1) if (q, n) not in have]

    def unjudged(self, version: str) -> Rows:
        have = {(v["question_id"], v["try_n"]) for v in self.verdicts if v["model_version"] == version}
        return [a for a in self.answers if a["model_version"] == version and a["status"] == "ok"
                and (a["question_id"], a["try_n"]) not in have]

    def judged(self, version: str, extra: bool = False) -> dict[str, Rows]:
        """The verdicts that score a model: those of its first three tries. With `extra`, those of the others."""
        out: dict[str, Rows] = {q: [] for q in self.questions}
        for v in self.verdicts:
            if v["model_version"] == version and v["question_id"] in out and (v["try_n"] > TRIES) == extra:
                out[v["question_id"]].append(v)
        return out

    def tallies(self, version: str) -> dict[str, Tally]:
        return {q: tally(vs) for q, vs in self.judged(version).items()}

    def slips(self, candidate: Row) -> list[str]:
        """The questions to ask again before this measured edit is decided: a held-out one with fewer right tries than its
        best on any model this run has kept, so that small losses cannot add up; a working one that slipped by one try.
        None when they do not decide: the edit would not be kept even if each slip was bad luck. Read from the first tries
        only, so it stays the same as the others come in."""
        if candidate["stage"] != "answer":
            return []
        new, old = self.tallies(candidate["model_version"]), self.tallies(candidate["base_model_version"])
        kept = [self.tallies(v) for v in self.kept_versions()]
        out = [q for q in self.questions if (any(slipped(t[q], new[q]) for t in kept) if q in self.hidden else
                                             slipped(old[q], new[q]) and counted(old[q], new[q]) != "lost")]
        lucky = dict.fromkeys(out, (TRIES, 0, TRIES)), dict.fromkeys(self.sometimes(candidate), "gained")
        return out if result_of(self, candidate, lucky)["result"] == "kept" else []

    def kept_versions(self) -> list[str]:
        """The models this run started from and kept, oldest first."""
        return [self.last["base_model_version"], *(c["model_version"] for c in self.edits("answer", "kept"))]

    def again(self, candidate: Row) -> dict[str, Tally]:
        """How the extra tries of each question that slipped went."""
        extra = self.judged(candidate["model_version"], extra=True)
        return {q: tally(extra[q]) for q in self.slips(candidate)}

    # -- questions that are only sometimes wrong
    def on_model(self, version: str) -> dict[str, Rows]:
        """The latest PROOF tries of each working question on one model: this run's, extra ones too, after recent runs'."""
        mine = {q: [*vs, *self.judged(version, extra=True)[q]] for q, vs in self.judged(version).items()}
        return {q: [*self.before_now(version)[q], *mine[q]][-PROOF:] for q in self.working}

    def before_now(self, version: str) -> dict[str, Rows]:
        """The tries of recent runs on this model that the judge as it is now judged: the same loop, so the same guide."""
        same = {r["run_id"] for r in self.runs if r["loop_version"] == self.last["loop_version"]}
        return {q: [v for v in vs if v["model_version"] == version and v["run_id"] in same] for q, vs in self.past.items()}

    def missing_before(self, version: str, questions: Iterable[str]) -> list[tuple[str, int]]:
        """The tries to add, before an edit is made, to those of questions too seldom wrong for three tries to show a gain."""
        t, gain = self.tallies(version), self.can_gain(version) | (set(questions) - set(self.not_right(version)))
        old = {q: len(vs) for q, vs in self.before_now(version).items()}
        return self.missing(version, {q: PROOF - min(old[q], PROOF - TRIES) for q in questions if q not in gain and t[q][2] >= MIN_JUDGED})

    def sometimes(self, candidate: Row) -> list[str]:
        """The aims that only extra tries can settle: none was wrong often enough before to gain on three, and these were not wrong with the edit."""
        old, new, aims = candidate["base_model_version"], self.tallies(candidate["model_version"]), listed(candidate["aims"])
        if candidate["stage"] != "answer" or self.is_together(candidate) or set(aims) & self.can_gain(old):
            return []
        before = self.on_model(old)
        return [q for q in aims if q in before and tally(before[q])[1] and new[q][0] == TRIES]

    def mended(self, candidate: Row) -> dict[str, str]:
        """What the tries on both sides say of those. An edit whose agents were sent nothing it wrote mended nothing."""
        before, after = self.on_model(candidate["base_model_version"]), self.on_model(candidate["model_version"])
        return {**{q: settled(tally(before[q]), tally(after[q])) for q in self.sometimes(candidate) if any(saw(self, candidate, q)[0] or [True])},
                **dict.fromkeys(self.now_used(candidate), "used")}

    # -- does an answer use the measures the golden's query names
    def without_measure(self, version: str, said: str = "") -> dict[str, int]:
        """On how many scored tries of each question the final query did without a measure of the golden's; with `said`, only
        those where that is known of the measure: `not returned` by any search of the try."""
        out: dict[str, int] = {}
        for a in self.answers:
            if a["model_version"] == version and a["try_n"] <= TRIES and a["measures"] not in (None, "all used") and said in a["measures"]:
                out[a["question_id"]] = out.get(a["question_id"], 0) + 1
        return out

    def now_used(self, candidate: Row) -> list[str]:
        """The aims that were right before without the golden's measure, because search had not returned it, and that use it with the edit."""
        old, new = candidate["base_model_version"], candidate["model_version"]
        if candidate["stage"] != "answer":
            return []
        before, after, right = self.without_measure(old, ": not returned"), self.without_measure(new), self.right(old) & self.right(new)
        return [q for q in listed(candidate["aims"]) if q in right and before.get(q, 0) - after.get(q, 0) >= MOVED_BY]

    def missing_extra(self, candidate: Row) -> list[tuple[str, int]]:
        """The extra tries that decide a measured edit, when it could still be kept."""
        slips, mend = self.slips(candidate), self.sometimes(candidate)
        lucky = dict.fromkeys(slips, (TRIES, 0, TRIES)), dict.fromkeys(mend, "gained")
        if mend and result_of(self, candidate, lucky)["result"] != "kept":
            mend = []
        slips = [*slips, *self.search_slips(candidate)]
        return self.missing(candidate["model_version"], {**dict.fromkeys(slips, 2 * TRIES), **dict.fromkeys(mend, PROOF)}, TRIES + 1)

    # -- does an answer edit lose what search found
    def agents_found(self, version: str, extra: bool = False, asked: bool = False) -> dict[str, Tally]:
        """On how many tries every needed field came back, over all the searches the try's own agent sent. Those of its first
        three tries or, with `extra`, those of the others. A try that sent no search is not one. With `asked`, a try lacks
        only the fields that one of its searches asked for, as the judge said."""
        out, why = dict.fromkeys(self.questions, NONE), self.missed(version, extra)
        for (q, n), rows in self.agents_searches(version).items():
            if (n > TRIES) == extra and all(r["returned"] is not None for r in rows):
                p, f, of = out[q]
                left = [x for x in listed(last_search(rows)["missing"]) if not asked or why.get((q, n), {}).get(x) == "NOT-RETURNED"]
                out[q] = (p, f + 1, of + 1) if left else (p + 1, f, of + 1)
        return out

    def agents_searches(self, version: str) -> dict[tuple[str, int], Rows]:
        """The searches each try's agent sent on a model, for the questions whose needed fields are known."""
        return self.sent_by("agent", version)

    def sent_by(self, by: str, version: str) -> dict[tuple[str, int], Rows]:
        """Every search of each try whose needed fields are known: then its first search names them, found or missing. A later one names none
        when it returned none and the searches before it had found them all, so what is known is never asked of one search alone."""
        out: dict[tuple[str, int], Rows] = {}
        for r in self.search_results:
            if r["model_version"] == version and r["sent_by"] == by and r["question_id"] in self.questions:
                out.setdefault((r["question_id"], r["try_n"]), []).append(r)
        return {k: rows for k, rows in out.items() if any(r["found"] or r["missing"] for r in rows)}

    def no_longer_found(self, candidate: Row) -> dict[str, tuple[Tally, Tally]]:
        """The questions whose fields all came back on every try before this answer edit, and with it did not although a search asked: the tries on both sides."""
        if candidate["stage"] != "answer":
            return {}
        old, new = self.agents_found(candidate["base_model_version"]), self.agents_found(candidate["model_version"], asked=True)
        return {q: (old[q], new[q]) for q in self.questions if old[q][0] == TRIES and slipped(old[q], new[q])}

    def search_slips(self, candidate: Row) -> list[str]:
        """Those that lost a field on one try only, to ask again. None when they do not decide: for the kept search edits together, when the
        answers alone would not keep the edit, or when search has lost another question for sure."""
        found = self.no_longer_found(candidate)
        lucky = dict.fromkeys(self.slips(candidate), (TRIES, 0, TRIES)), dict.fromkeys(self.sometimes(candidate), "gained")
        if self.is_together(candidate):
            return []
        if any(counted(*x) == "lost" for x in found.values()) or result_of(self, candidate, lucky)["result"] != "kept":
            return []
        return list(found)

    def search_lost(self, candidate: Row) -> dict[str, str]:
        """The questions that search finds no more with an answer edit, on two tries or again when asked again, each with the fields that were
        asked for and did not come back. For the kept search edits together nothing is asked again, so one try is enough to be named."""
        again, fields = self.agents_found(candidate["model_version"], extra=True, asked=True), self.fields_lost(candidate, "NOT-RETURNED")
        return {q: fields[q] for q, x in self.no_longer_found(candidate).items() if counted(*x) == "lost" or again[q][1] or self.is_together(candidate)}

    def fields_lost(self, candidate: Row, cause: str | None) -> dict[str, str]:
        """Of the questions whose fields all came back on every try before this answer edit: the fields that a try with it lacks for this
        cause. None is a cause that is not known."""
        version, out = candidate["model_version"], dict[str, set[str]]()
        old, why = self.agents_found(candidate["base_model_version"]), self.missed(version) | self.missed(version, extra=True)
        for (q, n), rows in self.agents_searches(version).items():
            if old[q][0] == TRIES and (left := {x for x in lacked(rows, None) or [] if why.get((q, n), {}).get(x) == cause}):
                out.setdefault(q, set()).update(left)
        return {q: ", ".join(sorted(xs)) for q, xs in out.items()}

    def right(self, version: str) -> set[str]:
        """Right on every try: all of them, so a question with a try that was not scored is not one."""
        return {q for q, (p, _, _) in self.tallies(version).items() if p == TRIES}

    def unscored(self, version: str) -> set[str]:
        """Questions with a try that ended with no verdict: its agent did not end well, or no judge could be read."""
        return {r["question_id"] for r, bad in [*((a, a["status"] != "ok") for a in self.answers), *((v, not v["outcome"]) for v in self.verdicts)]
                if bad and r["model_version"] == version and r["question_id"] in self.questions and r["try_n"] <= TRIES}

    def unusable(self, version: str) -> str | None:
        none = [q for q, t in self.tallies(version).items() if not t[2]]
        if len(none) <= allowed(self):
            return None
        return f"{len(none)} of {len(self.questions)} questions got no verdict on any try, so it is not a measurement"

    def doubts(self, version: str, extra: bool = True) -> set[str]:
        """Questions whose golden the judge doubts when it judges the answers of this model, those of extra tries too
        unless not `extra`. Not one a person has
        approved since the run ended: they looked at it. Not one that is retired. The results page counts the same way."""
        ended = self.last and self.last["ended_at"]
        seen = {q for q, g in self.goldens.items() if ended and g["approved_at"] and g["approved_at"] > ended}
        tries = [self.judged(version), *([self.judged(version, extra=True)] if extra else [])]
        return {q for of in tries for q, vs in of.items() if any(v["doubt"] for v in vs) and q in self.goldens} - seen

    # -- what is not right, now or in a recent run
    @cached_property
    def past(self) -> dict[str, Rows]:
        """The scored tries of each working question in this set's recent runs, on the models they started from and ended
        on, oldest first. A set version is one version of the questions and goldens, so nothing is compared across a
        change of either. What a question did before an edit mended it is left out."""
        same = lambda r: (r["set_version"], r["judge"], r["answerer"].partition(" on ")[0])  # noqa: E731
        at = next((n for n, r in enumerate(self.runs) if r is self.last), 0)
        out: dict[str, Rows] = {q: [] for q in self.working}
        for r in [r for r in self.runs[:at] if r["kind"].endswith("_quality") and same(r) == same(self.last)][-RECENT_RUNS:]:
            self.add_tries(out, self.host.rows("verdict", run_id=r["run_id"]), [r["base_model_version"], r["final_model_version"]])
        return out

    @staticmethod
    def add_tries(out: dict[str, Rows], verdicts: Rows, versions: Iterable[str | None]) -> None:
        for version in dict.fromkeys(versions):
            for q, before in out.items():
                new = [v for v in verdicts if v["question_id"] == q and v["model_version"] == version and v["try_n"] <= TRIES and v["outcome"]]
                mended = before and before[-1]["model_version"] != version and counted(tally(before[-TRIES:]), tally(new)) == "gained"
                out[q] = [*([] if mended else before), *new]

    def of_run(self, run_id: str) -> tuple[Rows, Rows]:
        """The answers and the searches of a run, read once."""
        if run_id not in self.read:
            self.read[run_id] = (self.host.rows("answer", run_id=run_id), self.host.rows("search_result", run_id=run_id))
        return self.read[run_id]

    def seen(self, version: str) -> dict[str, Rows]:
        """The scored tries of each working question, up to this model: this run's, after those of recent runs."""
        out, kept = {q: list(vs) for q, vs in self.past.items()}, self.kept_versions()
        self.add_tries(out, self.verdicts, kept[:kept.index(version) + 1])
        return out

    def wrong_now(self, version: str) -> list[str]:
        """Working questions with something to find the cause of on this model. One that was right on each of the two or more
        tries that were scored has nothing to show, though it does not count as right on every try."""
        t = self.tallies(version)
        return [q for q in self.working if t[q][2] < MIN_JUDGED or t[q][0] < t[q][2]]

    def not_right(self, version: str) -> list[str]:
        """The questions to look at, most often wrong first: those of `wrong_now`, and those that were wrong on a try of a recent run
        or on an earlier model of this one, and that no edit has mended since."""
        now_, seen = set(self.wrong_now(version)), self.seen(version)
        often = {q: tally(vs)[1] / max(1, len(vs)) for q, vs in seen.items()}
        return sorted((q for q in self.working if q in now_ or often[q]), key=lambda q: -often[q])

    def finding(self, qid: str, version: str) -> Row | None:
        """Why a question is not right: found on this model or, for one with no wrong try on it, earlier in the run."""
        mine = {f["model_version"]: f for f in self.findings if f["question_id"] == qid}
        return mine.get(version) or (None if qid in self.wrong_now(version) else next((mine[v] for v in reversed(self.kept_versions()) if v in mine), None))

    def undiagnosed(self, version: str) -> list[str]:
        return [q for q in self.not_right(version) if not self.finding(q, version)]

    def to_fix(self, version: str) -> list[str]:
        return [q for q in self.not_right(version) if q not in self.for_a_person() and (self.finding(q, version) or {}).get("owner") == "model"]

    def can_gain(self, version: str) -> set[str]:
        """Questions wrong on enough tries for three more tries to show that an edit helped them."""
        return {q for q, t in self.tallies(version).items() if t[1] >= MOVED_BY}

    # -- searches
    def searches(self, version: str) -> dict[tuple[str, int], Rows]:
        """The requests the first measurement's agents sent, as `version` answered them. On the run's own base
        those are the agents' own rows; on an edit, the same requests sent again."""
        return self.sent_by("agent" if version == self.last["base_model_version"] else "loop", version)

    def needs(self, qid: str, version: str | None = None) -> str | None:
        """The fields a golden's query read on a model, by default the one the run started from: a try's first search holds them all, found or missing."""
        at = version or self.last["base_model_version"]
        return next((", ".join(x for x in (r["found"], r["missing"]) if x) for r in self.search_results
                     if (r["question_id"], r["model_version"], r["search_n"]) == (qid, at, 1) and (r["found"] or r["missing"])), None)

    def needed(self, version: str, questions: Iterable[str]) -> dict[str, str | None]:
        """The fields search has to find, on the model that is served, which is `version`. A query runs only when no search row of that model holds its fields yet."""
        known = {q: self.needs(q, version) for q in questions}
        run = loop_golden.audit_all(self.host, {q: (text, None, self.givens(q)) for q, x in known.items() if not x and (text := self.query_of(q, version))})
        return known | {q: c["needs"] or self.needs(q) for q, c in run.items()}

    def shorter(self, version: str) -> dict[str, str]:
        """The shorter queries that came with the edits a model holds."""
        return {q: text for c in [*self.in_model(), *self.candidates] if c in self.in_model() or c["model_version"] == version
                for q, text in json.loads(c["table_spec"] or "{}").items()}

    def query_of(self, qid: str, version: str) -> str | None:
        """A golden's query, or the shorter one that was handed in with an edit and taken."""
        return self.shorter(version).get(qid) or self.goldens[qid]["golden_query"]

    def gives(self, questions: Iterable[str]) -> dict[str, str]:
        """What the goldens' own queries give on the model that is served, as golden.query_gives holds it."""
        asked = {q: (g["golden_query"], g["golden_value"], self.givens(q)) for q in questions if (g := self.goldens[q])["golden_query"]}
        return {q: loop_golden.gives(c) for q, c in loop_golden.audit_all(self.host, asked).items()}

    def search_tallies(self, version: str, beside: str | None = None) -> dict[str, Tally]:
        """The search stage's score: of the needed fields the searches asked for, counted on each saved try, how many came back. To compare
        two models, `beside` is the other one: then both count the same tries, and the same fields of each."""
        out, skip = dict[str, Tally](), self.left_out(version, beside) if beside else self.never_asked()
        known = self.came_back_on(version)
        for k in known.keys() & self.came_back_on(beside or version).keys():
            back = known[k]
            needs = set(listed(self.needs(k[0], version))) - skip.get(k, set())
            p, f, of = out.get(k[0], NONE)
            out[k[0]] = (p + len(needs & back), f + len(needs - back), of + len(needs))
        return out

    def came_back_on(self, version: str) -> dict[tuple[str, int], set[str]]:
        """The needed fields that came back, for each saved try. A try with a search of which it is not known what it returned is not here."""
        return {(q, n): set(listed(self.needs(q, version))) - set(left) for (q, n), rows in self.searches(version).items()
                if (left := lacked(rows, None)) is not None}

    def causes(self) -> dict[tuple[str, int], dict[str, str]]:
        """Whether a saved try's searches asked for a needed field, as far as the judge was asked: of those the try lacked when it was
        measured, and of those that came or went with an edit."""
        base = self.last["base_model_version"]
        out = {k: dict(why) for k, why in (self.missed(base) | self.missed(base, extra=True)).items()}
        for r in self.search_results:
            if r["sent_by"] == "loop" and r.get("causes"):
                out.setdefault((r["question_id"], r["try_n"]), {}).update(causes_of(r["causes"]))
        return out

    def never_asked(self) -> dict[tuple[str, int], set[str]]:
        """The needed fields that no search of a saved try asked for, and those the try lacked of which nobody can say whether one did."""
        why = self.causes()
        return {k: {x for x in lacked(rows, None) or [] if why.get(k, {}).get(x) != "NOT-RETURNED"} | {x for x, c in why.get(k, {}).items() if c == "NEVER-ASKED"}
                for k, rows in self.searches(self.last["base_model_version"]).items()}

    def came_or_went(self, old: str, new: str) -> dict[tuple[str, str], dict[int, int]]:
        """{(question, needed field): {try: 1 when it came back on `new` only, -1 when on `old` only}}."""
        was, now, out = self.came_back_on(old), self.came_back_on(new), dict[tuple[str, str], dict[int, int]]()
        for q, n in sorted(was.keys() & now.keys()):
            for x in (was[q, n] ^ now[q, n]) & set(listed(self.needs(q, old))) & set(listed(self.needs(q, new))):
                out.setdefault((q, x), {})[n] = 1 if x in now[q, n] else -1
        return out

    def to_ask(self, old: str, new: str) -> dict[tuple[str, int], set[str]]:
        """The fields to ask the judge about, by try: they came back on more or on fewer tries, and no cause is known."""
        out, why = dict[tuple[str, int], set[str]](), self.causes()
        for (q, x), on in self.came_or_went(old, new).items():
            for n in on if sum(on.values()) else ():
                if x not in why.get((q, n), {}):
                    out.setdefault((q, n), set()).add(x)
        return out

    def not_settled(self, old: str, new: str) -> dict[tuple[str, str], list[int]]:
        """The tries to leave out of a field's count, because nobody can say whether a search asked for it. All that changed, when those could
        make up for the ones that are known: one lost for sure and one that may be gained say nothing."""
        out, why = dict[tuple[str, str], list[int]](), self.causes()
        for (q, x), on in self.came_or_went(old, new).items():
            unknown = [n for n in on if x not in why.get((q, n), {})]
            sure = sum(way for n, way in on.items() if why.get((q, n), {}).get(x) == "NOT-RETURNED")
            if unknown:
                out[q, x] = list(on) if sure and sure * (sure + sum(on[n] for n in unknown if on[n] * sure < 0)) <= 0 else unknown
        return out

    def left_out(self, old: str, new: str) -> dict[tuple[str, int], set[str]]:
        """What the search stage counts on neither of two models, by try."""
        out = self.never_asked()
        for (q, x), tries in self.not_settled(old, new).items():
            for n in tries:
                out.setdefault((q, n), set()).add(x)
        return out

    def less_often(self, old: str, new: str) -> dict[str, list[str]]:
        """The needed fields a search asked for that came back on fewer of the saved tries on `new` than on `old`, by question."""
        skip, out = self.left_out(old, new), dict[str, list[str]]()
        for (q, x), on in sorted(self.came_or_went(old, new).items()):
            if sum(way for n, way in on.items() if x not in skip.get((q, n), set())) < 0:
                out.setdefault(q, []).append(x)
        return out

    def sent(self, version: str, qid: str, try_n: int) -> Rows:
        """The searches one try's own agent sent."""
        return [r for r in self.search_results if (r["model_version"], r["question_id"], r["try_n"], r["sent_by"]) == (version, qid, try_n, "agent")]

    def missed(self, version: str, extra: bool = False) -> dict[tuple[str, int], dict[str, str]]:
        """Why each needed field of a scored try or, with `extra`, of an extra one did not come back, as the judge said: {(question, try): {field: cause}}."""
        return {(v["question_id"], v["try_n"]): got for v in self.verdicts
                if v["model_version"] == version and v["question_id"] in self.questions and (v["try_n"] > TRIES) == extra and (got := misses(v))}

    def not_returned(self) -> dict[str, dict[str, int]]:
        """For each question, the fields that a search asked for and that did not come back on the best model so far, with on how many saved tries."""
        out, why = dict[str, dict[str, int]](), self.causes()
        for k, rows in self.searches(self.best()).items():
            for x in (x for x in set(lacked(rows, None) or []) if why.get(k, {}).get(x) == "NOT-RETURNED"):
                on = out.setdefault(k[0], {})
                on[x] = on.get(x, 0) + 1
        return out

    def unasked(self, version: str) -> dict[str, dict[str, int]]:
        """For each working question, the needed fields that no search asked for on a model, with on how many scored tries."""
        out = dict[str, dict[str, int]]()
        for (q, _), why in self.missed(version).items():
            for x in (x for x, cause in why.items() if cause == "NEVER-ASKED" and q in self.working):
                on = out.setdefault(q, {})
                on[x] = on.get(x, 0) + 1
        return out

    def not_found(self) -> list[str]:
        """Working questions with a field that was asked for and did not come back, on the best model so far, whatever
        else their tries lacked: those answered wrong, then the others, the most misses first. A dropped edit leaves its question here, for
        another one. `edits_left` ends the stage. One that waits for a person's word is not here."""
        waits = self.for_a_person()
        found, wrong = self.not_returned(), self.not_right(self.last["base_model_version"])
        return sorted((q for q in self.working if q in found and q not in waits), key=lambda q: (q not in wrong, -sum(found[q].values())))


def step(s: State, served: str | None = None) -> tuple[str, dict[str, Any]]:
    """The next step, from the rows and the model being served. `diagnose`, `propose` and `served` are
    the conducting agent's; the rest are done by `next`."""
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
        left = s.missing(version, dict.fromkeys(s.questions, TRIES))
        if left:
            first = min(n for _, n in left)
            return "answer", {"version": version, "tries": [x for x in left if x[1] == first]}
        return ("judge", {"version": version}) if s.unjudged(version) else None

    # The first measurement: both stages read it.
    todo = None if s.candidates else measured(base)
    if todo:
        return todo
    if s.unusable(base):
        return "end", {"status": "failed", "why": s.unusable(base)}
    if s.run["kind"] == "measure_quality":
        return "end", {"why": "measured"}

    if open_:
        if open_["stage"] == "search":
            first, have = s.searches(base), s.searches(open_["model_version"])
            left = [k for k in first if len(have.get(k, [])) < len(first[k])]
            if left:
                return "search", {"version": open_["model_version"], "tries": left}
        else:
            version = open_["model_version"]
            todo, more = measured(version), None
            if not todo or todo[0] == "judge" and all(a["try_n"] > TRIES for a in s.unjudged(version)):
                more = s.missing_extra(open_)
            if more:
                return "answer", {"version": version, "tries": more}
            if todo:
                return todo
        compared = any(c["candidate_n"] == open_["candidate_n"] for c in s.question_changes)
        return "decide" if compared else "compare", {"candidate": open_}
    def propose(stage: str, version: str, questions: list[str]) -> tuple[str, dict[str, Any]]:
        # Only on the model that is served: once a search edit is kept, no agent can be asked on the one before it.
        more = s.missing_before(version, questions) if version == s.best() else []
        if more or s.unjudged(version):
            return ("answer", {"version": version, "tries": more}) if more else ("judge", {"version": version})
        return "propose", {"stage": stage, "questions": questions}

    if not s.edits("answer"):
        if s.undiagnosed(base):
            return "diagnose", {"version": base, "questions": s.undiagnosed(base)}
        if s.edits_left("search") > 0 and s.not_found():
            return propose("search", base, s.not_found())
        if s.edits("search", "kept"):
            return "together", {}
    before = s.answered_best()
    if not s.not_right(before):
        return "end", {"why": "every working question is right on every try" if set(s.working) <= s.right(before) else
                       "no working question was judged wrong, and not every try was scored"}
    if s.edits_left("answer") <= 0:
        tries = [s.decided[c["candidate_n"]]["result"] for c in s.edits("answer") if c is not s.together()]
        return "end", {"why": f"the last {NOT_KEPT} answer edits were not kept" if len(tries) >= NOT_KEPT and "kept" not in tries[-NOT_KEPT:] else
                       "the conducting agent has no edit left to try"}
    if s.undiagnosed(before):
        return "diagnose", {"version": before, "questions": s.undiagnosed(before)}
    left = s.to_fix(before)
    return propose("answer", before, left) if left else ("end", {"why": "nothing is left that an edit of the model can fix"})


# ------------------------------------------------------------------ the steps a script does

def loop_version() -> str:
    """What the loop is made of, as one short hash: its scripts, and what the judge is told."""
    here = pathlib.Path(__file__).resolve().parent
    files = [*sorted(p for p in here.glob("loop*.py") if "test" not in p.name), here / "publisher_client.py", loop_judge.GUIDE]
    return hashlib.sha256(b"".join(p.read_bytes() for p in files)).hexdigest()[:12]


def pin(s: State, kind: str) -> str:
    st = s.host.settings
    if kind not in ("improve_quality", "measure_quality"):
        raise Stop(f"{kind} is not built yet. Fix: --kind improve_quality or measure_quality")
    if not s.questions:
        raise Stop(f"no active question for {st['target']}. A person imports the set first")
    unapproved = [q for q in s.questions if (s.goldens.get(q) or {}).get("status") != "approved"]
    if unapproved:
        raise Stop(f"{len(unapproved)} question(s) have no approved golden: {names_of(unapproved, s.hidden)}. A person "
                   f"approves them in the set, or takes them out of it, and imports the set again")
    if s.host.changed([]):
        raise Stop("the model has edits that are not committed, so a dropped edit could not be put back. Commit them first")
    problems = s.host.problems()
    if problems:
        raise Stop("the model does not compile:\n  " + "\n  ".join(problems[:10]))
    started = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")
    run = {"run_id": f"{started}_{secrets.token_hex(3)}", "kind": kind, "target": st["target"],
           "base_model_version": s.host.served(), "set_version": s.set_version(), "answerer": f"{st['answerer']} on {loop_agents.version()}",
           "judge": st["judge"], "search_mode": s.host.search_mode(), "server_version": s.host.server_version(),
           "loop_version": loop_version(), "usd_per_tib": st.get("usd_per_tib"),
           "usd_per_compute_hour": st.get("usd_per_compute_hour"), "status": "running", "started_at": now()}
    # A note beside the golden, not a change of it: nothing it says, or that an answer is scored against, is touched.
    s.host.load_all({"golden": [{**s.goldens[q], "query_gives": x} for q, x in s.gives(s.questions).items()], "run": [run]}, by_a_person=True)
    s = State(s.host)
    return "\n".join([f"Run {run['run_id']} started: {len(s.working)} working questions and {len(s.hidden)} held out, on model "
                      f"{run['base_model_version'][:12]}. Search is {run['search_mode']}.{without_fields(s)}", *about_goldens(s)])


def about_goldens(s: State) -> list[str]:
    """What a person should know of the goldens' queries: how many the model answers, which do not give their value on the best model so far, and which hold custom logic."""
    own = [q for q, g in s.goldens.items() if g["own_logic"]]
    return [loop_golden.counts(s.goldens.values()), *loop_golden.told({q: g["query_gives"] for q, g in s.goldens.items()}, s.hidden)] + (
        [f"The query has custom logic, which is not defined in the model: {names_of(own, s.hidden)}."] if own else [])


def without_fields(s: State) -> str:
    """What the search stage leaves out, said when a run starts and in `status`."""
    none = [q for q in s.questions if not (s.goldens[q]["query_gives"] or "nothing").startswith((loop_golden.GIVES, loop_golden.OTHER))]
    if not none:
        return ""
    rubric = sum(loop_golden.answered(s.goldens[q]) == "only a rubric" for q in none)
    why = [f"{n} {said}" for n, said in ((rubric, "with only a rubric"), (len(none) - rubric, "with no query that runs on this model")) if n]
    return ((" The search stage is skipped" if len(none) == len(s.questions) else
             f" The search stage leaves out {len(none)} of {len(s.questions)} questions") + f", by their goldens: {', '.join(why)}.")


def allowed(s: State) -> float:
    """How many questions may lack something before what is left is no measurement."""
    return max(1, UNSCORED_SHARE * len(s.questions))


def is_outage(s: State, failed: int) -> bool:
    """One agent that fails is a try lost. Several at once is a usage limit or a server that is down, and says
    nothing about the model: those tries are not saved, and the next `next` asks them again."""
    return failed > allowed(s)


def answer(s: State, version: str, tries: list[tuple[str, int]]) -> str:
    """Measure: the tries given, (question, number), each by a fresh agent, saved in batches (loop_agents.as_they_end): a
    `next` that is cut off loses what is not saved yet, and it is asked again. One that did not end well is asked
    once more (loop_agents.answer). One that ended for a reason outside it is asked again after the others. If a limit or a refusal still stands, nothing is
    saved of it and the step waits. If it failed for another reason it is saved as what it was: a try not scored."""
    st, fields = s.host.settings, s.host.fields()

    def same_model() -> None:
        if s.host.served() != version:
            raise Stop("the served model changed. Leave the model alone while `next` works, and run it again")

    def save(ended: dict[str, Row]) -> None:
        tables: dict[str, Rows] = {"transcript_step": [], "search_result": [], "answer": []}    # the answer last: with it, the try counts
        for (q, n), a in ended.items():
            key = {"run_id": s.run["run_id"], "model_version": version, "question_id": q, "try_n": n}
            calls = loop_agents.calls_to(a["steps"], "get_context")
            got = [None if not x or x["is_error"] else loop_agents.payload_of(x["text"]) for _, x in calls]
            tables["transcript_step"] += [{**key, **r} for r in a["steps"]]
            needs = needed[q]
            rows = search_rows(key, [x for x, _ in calls], got, needs, fields, s.run["search_mode"], "agent")
            tables["search_result"] += rows
            left = lacked(rows, needs)
            tables["answer"].append({**key, **{k: a[k] for k in ("status", "answer_text", "final_query", "answer_seconds", "usd")},
                                     "measures": loop_golden.measures_used(needs, a["final_query"], left, fields)})
        s.host.load_all(tables)
    same_model()
    mode = s.host.search_mode(s.run["search_mode"])
    if mode != s.run["search_mode"]:
        raise Stop(f"the server ranks a search by {mode} now, and by {s.run['search_mode']} when the run started, so new answers could not be "
                   f"compared. Nothing was asked. Start the server as it was, then run `next` again")
    needed = s.needed(version, {q for q, _ in tries})
    off, failed = 0, dict.fromkeys(tries, {})
    for _ in range(2):
        ask, failed = {x: (s.questions[x[0]]["question_text"], s.givens(x[0])) for x in failed}, {}
        if not ask:
            break
        for ended in loop_agents.answer_all(ask, {k: st[k] for k in ("environment", "package", "mcp_url")},
                                           s.run["answerer"].partition(" on ")[0], int(st.get("parallel", 4)), s.host):
            same_model()
            for x in ended:
                del ask[x]
            # The claude that answered, when it is not the one the run started with: the answers of two are told apart by it.
            for cli in {a.get("cli") for a in ended.values()} - {None}:
                if cli not in s.run["answerer"].partition(" on ")[2].split(" and "):
                    s.run["answerer"] += f" and {cli}"
                    s.host.load("run", [s.run])
            failed |= {x: a for x, a in ended.items() if a["status"] == "error"}
            ended = {x: a for x, a in ended.items() if a["status"] != "error"}
            off += sum(a["status"] != "ok" for a in ended.values())
            save(ended)
        if ask:
            raise Stop(time_is_up(len(ask) + len(failed), "answered"))
        if is_outage(s, len(failed)):
            break
    off += len(failed)
    if is_outage(s, len(failed)) or any(a.get("refused") for a in failed.values()):
        raise Stop(f"{len(failed)} of {len(tries)} agents could not run: {hide(failed[min(failed)]['why'], s.held)}\n"
                   f"The other answers are saved. Fix what it names, then run `next` again")
    save(failed)
    asked = len({q for q, _ in tries})
    return (f"Answered {asked} questions, try {tries[0][1]} of {TRIES}" if tries[0][1] <= TRIES else
            f"Whether the edit is kept rests on {asked} question(s) that three tries cannot settle. Asked {len(tries)} extra tries" if s.open else
            f"{asked} question(s) are only sometimes wrong. Asked {len(tries)} extra tries, so that an edit can be seen to mend them") + (
            f"; {off} did not finish." if off else ".")


def time_is_up(n: int, what: str) -> str:
    return f"This command's time was nearly up. What had ended is saved, and {n} not {what} yet are for the next `next`"


def ask_all(s: State, do: Callable[[Any], Row], items: Iterable[Any], save: Callable[[dict[Any, Row]], None], what: str) -> dict[Any, Row]:
    """{item: do(item)} of those the judge could not be read on, whose `unread` holds what it said, each asked again once after the others. All
    others are saved in batches. When a limit or a refusal still stands, or too many are left, nothing is saved of them and the step waits."""
    items, none = list(items), dict[Any, Row]()
    ask = items
    for _ in range(2):
        none = {}
        for ended in loop_agents.as_they_end(do, ask, int(s.host.settings.get("parallel", 4)), s.host):
            ask = [x for x in ask if x not in ended]
            none |= {x: v for x, v in ended.items() if v["unread"]}
            save({x: v for x, v in ended.items() if not v["unread"]})
        if ask:
            raise Stop(time_is_up(len(ask) + len(none), what))
        ask = list(none)
        if not ask or is_outage(s, len(none)):
            break
    refused = [x for x, v in none.items() if loop_agents.REFUSED.search(v["unread"])]
    if refused or is_outage(s, len(none)):
        v = none[min(refused or none)]
        # Words of the judge that are no limit may name what only a held-out question needs.
        said = hide(v["unread"], s.held) if refused or v["question_id"] not in s.hidden else "a reply that could not be read"
        raise Stop(f"{len(none)} of {len(items)} {'answers' if what == 'judged' else 'tries'} got no verdict: {said}\n"
                   f"The others are saved. Fix what it names, then run `next` again")
    return none


def judge(s: State, version: str) -> str:
    """Score: every answer of this model with no verdict, from the saved transcripts, the verdicts saved in batches too."""
    files, todo = s.host.model_files(), s.unjudged(version)
    if s.host.served() != version:
        raise Stop("the served model changed. Leave the model alone while `next` works, and run it again")
    # Read before the judges start: only this thread touches the rows.
    steps: dict[tuple[str, int], Rows] = {(a["question_id"], a["try_n"]): [] for a in todo}
    for r in s.host.rows("transcript_step", run_id=s.run["run_id"], model_version=version):
        steps.get((r["question_id"], r["try_n"]), []).append(r)
    needs = {q: s.needs(q, version) or s.needs(q) for q, _ in steps}

    def one(n: int) -> Row:
        a = todo[n]
        q, unread = a["question_id"], ""
        v = loop_judge.judge(s.asked(q), s.goldens[q], a, steps[(q, a["try_n"])], files, s.run["judge"])
        if v["outcome"] is not None and (left := lacked(sent := s.sent(version, q, a["try_n"]), needs[q])):
            v["missed"], usd, unread = loop_judge.why_missed(s.asked(q), left, sent, files, s.run["judge"])
            v["usd"] = (v["usd"] or 0) + usd
        return {**{k: a[k] for k in ("run_id", "model_version", "question_id", "try_n")}, "golden_version": s.goldens[q]["version"], **v,
                "unread": v["reason"] if v["outcome"] is None else unread}

    def save(got: dict[int, Row]) -> None:
        s.host.load("verdict", [{k: x for k, x in v.items() if k != "unread"} for v in got.values()])
    save(ask_all(s, one, range(len(todo)), save, "judged"))
    return f"Judged {len(todo)} answers."


def search(s: State, version: str, tries: list[tuple[str, int]]) -> str:
    """Stage 1's Measure: the first measurement's searches sent again, as they were, to the model with the edit."""
    first, fields, mode = s.searches(s.run["base_model_version"]), s.host.fields(), s.run["search_mode"]
    seen: dict[str, Any] = {}
    needed, rows = s.needed(version, {q for q, _ in tries}), []
    for q, n in tries:
        asked = sorted(first[(q, n)], key=lambda r: r["search_n"])
        for r in asked:
            if r["targets"] not in seen:
                seen[r["targets"]] = s.host.search(json.loads(r["targets"]), mode)
        new = search_rows({"run_id": s.run["run_id"], "model_version": version, "question_id": q, "try_n": n},
                          [json.loads(r["targets"]) for r in asked], [seen[r["targets"]] for r in asked], needed[q], fields, mode, "loop")
        if any(a["returned"] and not b["returned"] for a, b in zip(asked, new)):
            raise Stop("a search that was answered before is not answered now, which says nothing about the model, so nothing was "
                       "saved. See the server's log, then run `next` again")
        rows += new
    if s.host.served() != version:
        raise Stop("the served model changed while the searches were sent, so they were not saved. Run `next` again")
    s.search_results += rows
    # Whether a search asked for a field that came or went is asked of the judge once, and saved on the row of the try's last search.
    base = next(c["base_model_version"] for c in s.candidates if c["model_version"] == version)
    ask = {k: sorted(xs) for k, xs in s.to_ask(base, version).items() if k in tries}
    s.host.load("search_result", [r for r in rows if (r["question_id"], r["try_n"]) not in ask])
    files = s.host.model_files() if ask else {}

    def cause(k: tuple[str, int]) -> Row:
        why, _, unread = loop_judge.why_missed(s.asked(k[0]), ask[k], first[k], files, s.run["judge"])
        return {"question_id": k[0], "causes": why, "unread": unread}

    def save(got: dict[tuple[str, int], Row]) -> None:
        of = {k: [r for r in rows if (r["question_id"], r["try_n"]) == k] for k in got}
        for k, v in got.items():
            last_search(of[k])["causes"] = v["causes"]
        s.host.load("search_result", [r for on in of.values() for r in on])
    if ask:
        save(ask_all(s, cause, sorted(ask), save, "searched again"))
    return f"Sent {len(rows)} saved searches again ({len(seen)} different ones). No question was answered again." + (
        f" On {len(ask)} tries a needed field came or went, and the judge was asked whether a search had asked for it." if ask else "")


def together(s: State) -> str:
    """Stage 2 starts by answering the best model of stage 1: its kept edits become one answer candidate."""
    kept, diff = s.edits("search", "kept"), diff_of(s.host.changed([]))
    if not diff:      # a candidate with no diff is not an edit, so this step would come up again for ever
        raise Stop(f"{len(kept)} search edit(s) were kept, and the model in {s.host.settings['repo']} is the same as its last commit. An edit that was "
                   f"committed counts as no change. Undo the commit and keep the files, then run `next` again")
    title = kept[0]["title"] if len(kept) == 1 else f"search edits together: {'; '.join(c['title'] for c in kept)}"
    n = save_candidate(s, "answer", title, diff, list(dict.fromkeys(q for c in kept for q in listed(c["aims"]))),
                       kept[-1]["model_version"], s.run["base_model_version"], s.shorter(kept[-1]["model_version"]))
    return f"Stage 1 is done: {len(kept)} search edit(s) kept. Candidate {n} is all of them, and is tested on answers now. It stays unless they get worse."


def compare(s: State, candidate: Row) -> str:
    n, searching = candidate["candidate_n"], candidate["stage"] == "search"
    old, new, aims = candidate["base_model_version"], candidate["model_version"], listed(candidate["aims"])
    move = moved if searching else counted
    base, cand = (s.search_tallies(old, new), s.search_tallies(new, old)) if searching else (s.tallies(old), s.tallies(new))
    rows, doubts = [], set() if searching else doubted(s, candidate)
    worse = set() if searching else {q for q, t in s.again(candidate).items() if t[1]}
    won = set() if searching else {q for q, x in s.mended(candidate).items() if x in ("gained", "used")}
    for q in s.questions:
        b, c = base.get(q, NONE), cand.get(q, NONE)
        way = "lost" if q in worse else "gained" if q in won else move(b, c)
        rows.append({"run_id": s.run["run_id"], "candidate_n": n, "question_id": q, "base_right": b[0], "base_tries": b[2],
                     "candidate_right": c[0], "candidate_tries": c[2], "aimed": q in aims, "doubted": q in doubts,
                     "move": way or "not_compared"})
    s.host.load("question_change", rows)
    return f"Compared {sum(r['move'] != 'not_compared' for r in rows)} of {len(rows)} questions."


def doubted(s: State, candidate: Row) -> set[str]:
    """Goldens the judge doubts with the edit in the model. A doubt from before it is not one of these: the judge
    also doubts a golden that the model contradicts, and that is what an edit of a wrong model puts right. Counted,
    it would leave every repair waiting for a person."""
    return s.doubts(candidate["model_version"])


def named(s: State, fields: dict[str, str]) -> str:
    """Fields by question, for a reason. A held-out question is only counted."""
    shown = [f"{q} ({xs})" for q, xs in fields.items() if q not in s.hidden]
    held = len(fields) - len(shown)
    return "; ".join([*shown, *([f"{held} held out"] if held else [])])


def result_of(s: State, candidate: Row, lucky: tuple[dict[str, Tally], dict[str, str]] | None = None) -> dict[str, Any]:
    """What the rule says of a measured candidate. With `lucky`, as if the extra tries had gone so."""
    split = {q: x["split"] for q, x in s.questions.items()}
    old, new = candidate["base_model_version"], candidate["model_version"]
    if candidate["stage"] == "search":
        got, fewer = decide_search(split, s.search_tallies(old, new), s.search_tallies(new, old)), s.less_often(old, new)
        if got["result"] == "kept" and fewer:
            got["reason"] += f". Came back less often than before: {named(s, {q: ', '.join(xs) for q, xs in fewer.items()})}"
        unknown = dict[str, list[str]]()
        for q, x in sorted(s.not_settled(old, new)):
            unknown.setdefault(q, []).append(x)
        if unknown:
            got["reason"] += (f". Came back on other tries than before, and on some it is not known whether a search asked for it, so those count neither way: "
                              f"{named(s, {q: ', '.join(xs) for q, xs in unknown.items()})}")
        return got
    if s.unusable(new):
        return {"result": "waits", "reason": s.unusable(new), "gained": 0, "lost": 0}
    again, mended = lucky or (s.again(candidate), s.mended(candidate))
    got = decide_answers(split, s.tallies(old), s.tallies(new), listed(candidate["aims"]), s.doubts(new, extra=lucky is None), again, mended,
                         {q: tally(vs) for q, vs in s.on_model(old).items()}, s.is_together(candidate))
    # `lucky` asks what the answers alone say. An edit that they would keep and that lost what a search asked for is a person's to decide. The
    # kept search edits together stay all the same: search improved, and answers that are no worse make that a gain. The loss is named.
    if lucky or got["result"] != "kept":
        return got
    if lost := s.search_lost(candidate):
        if s.is_together(candidate):
            got["reason"] += (f". For a person to see: the agents' own searches no longer returned, on every try, every field that {len(lost)} question(s) need, "
                              f"as they did before: {named(s, lost)}. The answers are no worse, so the edits stay")
        else:
            got.update(result="waits", reason=(
                f"the answers would keep it, and search no longer returns every field that {len(lost)} question(s) need, as it did on every try before: "
                f"{named(s, lost)}. {got['reason']}"))
    # A field that no search asked for says nothing about the edit, so it holds nothing back.
    if unasked := s.fields_lost(candidate, "NEVER-ASKED"):
        got["reason"] += (f". Came back on every try before, and not on every try now, because no search asked for it: {named(s, unasked)}. "
                          "That does not count against the edit. The search guidance is what mends it")
    if unknown := s.fields_lost(candidate, None):
        got["reason"] += f". Came back on every try before, and not on every try now, and why is not known: {named(s, unknown)}. That does not count against the edit"
    return got


def saw(s: State, candidate: Row, qid: str) -> tuple[list[bool], list[set[str]]]:
    """For each try of a question with an edit: whether what its agent was sent, by search or as a guide, held anything the
    edit wrote, and the names its searches returned. No list of the first when no reply can show the edit."""
    at = {"run_id": s.run["run_id"], "model_version": candidate["model_version"], "question_id": qid}
    sent = [r for r in s.host.rows("transcript_step", **at) if r["kind"] == "tool_result" and (r["tool"] or "").endswith(("__get_context", "__get_skill"))]
    tries = [a["try_n"] for a in s.answers if (a["model_version"], a["question_id"]) == (at["model_version"], qid) and a["status"] == "ok"]
    got = [{x for r in s.search_results if (r["model_version"], r["question_id"], r["try_n"], r["sent_by"]) == (at["model_version"], qid, n, "agent")
            for x in json.loads(r["returned"] or "[]")} for n in tries]
    out = [came_back(candidate["diff"], [r["text"] for r in sent if r["try_n"] == n], names) for n, names in zip(tries, got)]
    return ([] if None in out else out), got


def not_seen(s: State, candidate: Row) -> str:
    """Which questions an edit aims at did not gain while the replies their agents were sent, by search or as a guide, held
    nothing the edit wrote, on all tries but one or on all. Such an edit was not tested there, and `gained 0` alone does not say so."""
    out, where = [], []
    before, after = s.tallies(candidate["base_model_version"]), s.tallies(candidate["model_version"])
    for q in listed(candidate["aims"]):
        seen, got = saw(s, candidate, q)
        if not seen or sum(seen) >= MOVED_BY or counted(before[q], after[q]) == "gained":
            continue
        out.append(f"{q} ({sum(seen)} of {len(seen)} tries)")
        always = sorted(x for x in set.intersection(*got) if "." in x)
        where.append(f"{q}: {', '.join(always[:8]) or 'no field came back on every try'}")
    return "" if not out else (f"what the edit wrote did not come back to the agents that answered {', '.join(out)}, so there it was not tested. "
                               f"Put the rule on a field those agents do get back ({'; '.join(where)})")


def decide(s: State, candidate: Row) -> str:
    """Decide, once: the decision row, then the files when it is not kept."""
    got, n = result_of(s, candidate), candidate["candidate_n"]
    if s.is_together(candidate) and got["result"] != "waits":
        up, down = got["gained"], got["lost"]
        got["reason"] = ("the answers got worse with the search edits, so they are put back. " if got["result"] == "dropped" else
                         "search found more, answers stayed the same. " if not up and not down else
                         "search found more, and more answers are right. " if up > down else
                         "search found more, and as many answers got better as got worse. ") + got["reason"]
    if candidate["stage"] == "answer" and (unseen := not_seen(s, candidate)):
        got["reason"] += f"; {unseen}"
    if candidate["stage"] == "answer" and got["result"] == "kept":     # a golden that this edit mended is guarded from the next edit on
        now_ = s.gives(q for q, g in s.goldens.items() if g["query_gives"] != loop_golden.GIVES)
        s.host.load_all({"golden": [{**s.goldens[q], "query_gives": x} for q, x in now_.items()]}, by_a_person=True)
    save_decision(s, n, got, None, "script")
    said = {"kept": "kept", "dropped": "dropped", "waits": "waits for a person"}[got["result"]]
    text = f"Candidate {n} {said}: gained {got['gained']}, lost {got['lost']}. {got['reason']}"
    text += broken(s, candidate)
    return text if got["result"] == "kept" else text + "\n" + put_back(s, candidate)


def broken(s: State, candidate: Row) -> str:
    """What an agent answered to each working question that an answer edit broke: one wrong try of each. A held-out one is only counted."""
    out, version = "", candidate["model_version"]
    if candidate["stage"] == "answer":
        lost = [r["question_id"] for r in s.question_changes if r["candidate_n"] == candidate["candidate_n"] and r["move"] == "lost"]
        for q in (q for q in lost if q in s.working):
            tries = [*s.judged(version)[q], *s.judged(version, extra=True)[q]]
            v = next((v for v in tries if v["outcome"] == "wrong"), None)
            a = next((a for a in s.answers if v and all(a[k] == v[k] for k in ("model_version", "question_id", "try_n"))), None)
            if v and a:
                out += (f"\n{q} got worse: {s.asked(q)}\n  a wrong answer with the edit, try {v['try_n']}: {clip(a['answer_text'], 500)}\n"
                        f"  judge: {clip(v['reason'], 500)}\n  last query: {clip(a['final_query'], 700)}")
    return out


def save_decision(s: State, n: int, got: dict[str, Any], written: str | None, by: str) -> None:
    s.host.load("decision", [{"run_id": s.run["run_id"], "candidate_n": n, "result": got["result"], "reason": got["reason"],
                              "gained": got.get("gained", 0), "lost": got.get("lost", 0), "written_reason": written, "decided_at": now(),
                              "decided_by": by, "decided_in_run": s.run["run_id"]}])


def put_back(s: State, candidate: Row) -> str:
    if s.host.changed([c["diff"] for c in s.in_model()]):   # not when a stopped step had put them back already
        s.host.put_back(candidate["diff"])
    s.host.wait_served(not_this=candidate["model_version"])
    return f"The files are as they were before candidate {candidate['candidate_n']}. Its diff is saved."


def lines_of(diff: str) -> set[str]:
    """The lines a diff takes out and puts in, each with its file."""
    out, path = set(), ""
    for x in diff.splitlines():
        if x.startswith("diff --git "):
            path = x
        elif x[:1] in ("+", "-") and x[1:].strip() and not x.startswith(("+++ ", "--- ")):
            out.add(f"{path}\n{x}")
    return out


def settle(s: State) -> None:
    """A waiting edit asks a person nothing when a later kept edit made it again, line for line, or when the questions it was to
    mend, each wrong on enough tries for three to show it, are right on every try with the edits kept after it. It is not needed any more.
    The search edits together are never mended so: finding more is a gain by itself."""
    for c in s.edits("answer", "waits"):
        later = [k for k in s.edits("answer", "kept") if k["candidate_n"] > c["candidate_n"]]
        again = next((k for k in later if lines_of(c["diff"]) <= lines_of(k["diff"])), None)
        aims, was = set(listed(c["aims"])), s.decided[c["candidate_n"]]
        mended = bool(later) and not s.is_together(c) and aims <= s.can_gain(c["base_model_version"]) & s.right(s.answered_best())
        if again or mended:
            save_decision(s, c["candidate_n"], {**was, "result": "dropped", "reason": "not needed any more: " + (
                f"candidate {again['candidate_n']} made the same edit later and was kept" if again else
                "the questions it was to mend are right on every try with the edits kept after it") + f". It had waited: {was['reason']}"},
                was["written_reason"], "script")


def end(s: State, why: str, status: str = "ended") -> str:
    settle(s)
    s = State(s.host)
    waits = [str(d["candidate_n"]) for d in s.decisions if d["result"] == "waits"]
    doubts = s.doubts(s.answered_best())
    more = [f"candidate {', '.join(waits)} waits for a person"] if waits else []
    more += [f"a person has to check the golden of {names_of(sorted(doubts), s.hidden)}, which the judge doubts"] if doubts else []
    status, why = "waiting_for_person" if status == "ended" and more else status, "; ".join([why, *more])
    # What no answers have decided does not stay in the model: an open candidate, or search edits still to be answered.
    if s.open or s.edits("search", "kept") and not s.together():
        served, left = s.host.served(), s.host.changed([c["diff"] for c in s.edits("answer", "kept")])
        if left:
            s.host.put_back(diff_of(left))
            s.host.wait_served(not_this=served)
        if s.open:
            save_decision(s, s.open["candidate_n"], {"result": "dropped", "reason": "the run ended before it was decided"}, None, "script")
    s.host.load("run", [{**s.run, "status": status, "stop_reason": why, "ended_at": now(), "final_model_version": s.answered_best()}])
    kept = "\n\nThe kept edits are in the files, not committed. Leave that to a person." if s.edits("answer", "kept") else ""
    return (f"The run is over: {why}.\n\n" + summary(State(s.host, as_asked=True)) + kept
            + "\n\nWhat to tell a person, and how: the eval-loop skill, reference/reporting.md.")


def golden_is_right(host: Any, question: str, who: str, asks: Callable[[str], bool]) -> str:
    """A person's word that a golden the judge doubts is right. It is the same version, approved again now, by them.
    `asks` shows a person the golden and the doubt, and gives their answer. It must never be an agent's."""
    s = State(host, "_quality")
    if any(r["status"] == "running" for r in host.rows("run", target=host.settings["target"])):
        raise Stop("a run is going on. Finish it first, or its own doubts would come after this")
    doubts = s.doubts(s.answered_best()) if s.last else set()
    question = question if question in s.questions else stored_id(host.settings["target"], question)    # as the set writes it
    if question not in doubts:
        raise Stop(f"no doubt about the golden of {question} waits. Those that wait: {', '.join(sorted(doubts)) or 'none'}")
    g = s.goldens[question]
    if g["status"] != "approved":
        raise Stop(f"the golden of {question} is {g['status']}, not approved yet. Mark it verified in the set and import the set again: "
                   f"that says it is right too")
    why = [v["doubt_reason"] for v in s.verdicts if v["question_id"] == question and v["doubt"] and v["model_version"] == s.answered_best()]
    if not asks(f"{s.asked(question)}\n\nThe golden: {g['golden_value']}\nIts query: {g['golden_query']}\n"
                f"What counts as right: {g['scoring_notes']}\n\nWhy the judge doubts it:\n" + "\n".join(f"- {x}" for x in why if x)):
        return "Nothing was saved. To change a golden, change it in the set and import the set again."
    rows = {"golden": [{**g, "approved_by": who, "approved_at": now()}]}
    if doubts == {question} and s.last["status"] == "waiting_for_person" and all(d["result"] != "waits" for d in s.decisions):
        rows["run"] = [{**s.last, "status": "ended", "stop_reason": f"{s.last['stop_reason']}. A person has looked since, and nothing waits any more"}]
    host.load_all(rows, by_a_person=True)
    return f"Saved: {who} looked at the golden of {question}, and it is right."


# ------------------------------------------------------------------ what the conducting agent is asked, and told

def clip(text: str | None, n: int) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= n else text[:n] + " ..."


def meaning(g: Row) -> str:
    """What a working question's golden says it means."""
    return clip(notes_text(g["scoring_notes"]), 1500)


def tries_not_right(s: State, version: str, qid: str) -> list[tuple[Row, Row, Rows]]:
    """(verdict, answer, its searches) of the tries to find the cause in: this model's, then the latest of those before it. Two at most."""
    now_ = sorted(s.judged(version)[qid], key=lambda v: v["try_n"])
    out = []
    for v in [v for v in [*now_, *(v for v in reversed(s.seen(version)[qid]) if v not in now_)] if v["outcome"] != "right"][:2]:
        answers, searches = ([r for r in rows if all(r[k] == v[k] for k in ("model_version", "question_id", "try_n"))] for rows in s.of_run(v["run_id"]))
        out.append((v, next(iter(answers), {}), [r for r in searches if r["sent_by"] == "agent"]))
    return out


def ask_diagnose(s: State, version: str, questions: list[str]) -> str:
    st = s.host.settings
    out = [f"DIAGNOSE. {len(questions)} questions are not right on every try. Find why each one is, then hand in a finding for each. "
           "How: the eval-loop skill, reference/diagnose.md.",
           *about_misses(s, version),
           f"The model is in {st['repo']}. Queries go to {st['publisher']}: environment {st['environment']}, package {st['package']}, model {st['model_path']}.", ""]
    for q in questions:
        vs, g = s.judged(version)[q], s.goldens[q]
        old = [v for v in s.seen(version)[q] if v not in vs]
        query, start = s.query_of(q, version), g["query_gives"] or ""
        out += [f"## {q}", s.asked(q), f"right on {sum(v['outcome'] == 'right' for v in vs)} of {len(vs)} tries"
                + (f", and on {sum(v['outcome'] == 'right' for v in old)} of {len(old)} before, on this model or an earlier one" if old else ""),
                f"golden: {clip(g['golden_value'], 400)}", f"what counts as right: {meaning(g)}",
                f"the query that gives it: {clip(query, 900) or 'none'}", f"fields it reads: {s.needs(q) or 'not known'}"]
        out += [f"{loop_golden.NOT_DEFINED}: {own}"] if (own := loop_golden.own_logic(query)) else []
        out += [f"said to belong in the model: {belongs}"] if (belongs := loop_golden.for_the_model(g)) else []
        out += [f"on this model that query gives {start}"] if start not in ("", loop_golden.GIVES) else []
        for v, a, mine in tries_not_right(s, version, q):
            out += [f"- try {v['try_n']}{'' if v in vs else ' of an earlier measurement'}: {v['outcome'] or 'no verdict'}. Judge: {clip(v['reason'], 700)}",
                    f"  answer: {clip(a.get('answer_text'), 500)}", f"  last query: {clip(a.get('final_query'), 700)}",
                    f"  the measures of the golden's query: {a.get('measures') or 'nothing to compare'}",
                    f"  search: {search_said(mine, s.needs(q), misses(v))}",
                    f"  it searched for: {clip('; '.join(dict.fromkeys(t for r in mine for t in searched(r))), 600) or 'nothing'}"]
        out.append("")
    right = s.right(version)
    around = [f"- {a['question_id']}, try {a['try_n']}: {a['measures']}" for a in s.answers if a["question_id"] in right - s.hidden
              and a["model_version"] == version and a["try_n"] <= TRIES and a["measures"] not in (None, "all used")]
    if around:
        out += ["Right, but the answer did not use the measure of the golden's query. No finding is asked for. Where search had returned the measure, "
                "its name or its description did not say that it is the one:", *around, ""]
    return "\n".join(out + ["Submit a file holding", json.dumps({"findings": [{
        "question_id": "...", "cause": "...", "owner": "model", "evidence": "what you saw that shows it"}]}),
        f"owner is one of: {', '.join(FIX_OWNERS)}. cause is one of:", *(f"  {c}: {means}" for c, means in CAUSES.items())])


def ask_propose(s: State, stage: str, questions: list[str]) -> str:
    version = s.run["base_model_version"] if stage == "search" else s.answered_best()
    what = ("make search return the needed fields. No agent answers in this stage: the saved searches are sent again"
            if stage == "search" else "make the answers right. Every question is answered again three times")
    out = [f"PROPOSE, {stage} stage (it ends after {s.edits_left(stage)} more edits in a row that are not kept). Make one small edit to the model that will {what}. "
           "How: the eval-loop skill, reference/improve.md.",
           f"The model is in {s.host.settings['repo']}. Write in what a thing means. Never write in an answer.", "", "What is wrong:"]
    rebuilt = s.without_measure(version, ": not returned")
    for q in questions:
        f, sure = s.finding(q, version) or {}, q not in s.not_right(version)
        now_ = tally(s.on_model(version)[q])
        out += [f"- {q}: {s.asked(q)}", f"  right on {now_[0]} of {now_[2]} tries now" + (
                    "" if q in s.can_gain(version) else ". The answers did not use the measure of the golden's query, and search did not return it" if q in rebuilt else "" if sure else f". Only sometimes wrong, and still to be mended: aim an edit at it alone, or with others like it. "
                    f"It is kept when all of {PROOF} tries are right" + ("" if now_[1] >= SOMETIMES else ", if a person agrees: it was wrong too seldom for tries to show it")),
                *([] if sure else [f"  finding: {f.get('cause')}. {f.get('evidence')}"]), f"  what counts as right: {meaning(s.goldens[q])}",
                f"  the query that gives it: {clip(s.query_of(q, version), 900) or 'none'}"]
        if own := loop_golden.own_logic(s.query_of(q, version)):
            out += [f"  {loop_golden.NOT_DEFINED}: {own}"]
        if stage == "search":
            tries = [rows for (x, _), rows in s.searches(s.best()).items() if x == q]
            lacks = [f"{x} (on {n} of {len(tries)} tries)" for x, n in sorted(s.not_returned().get(q, {}).items())]
            asked = list(dict.fromkeys(t for rows in tries for r in rows for t in searched(r)))
            out += [f"  asked for, and not returned: {', '.join(lacks)}", f"  agents searched for: {'; '.join(asked[:12])}"]
    tried = [c for c in s.candidates if c["candidate_n"] in s.decided]
    if tried:
        out += ["", "Tried so far:"] + [f"- {c['candidate_n']} ({c['stage']}) {c['title']}: {s.decided[c['candidate_n']]['result']}. "
                                        f"{s.decided[c['candidate_n']]['reason']}" for c in tried]
    if stage == "answer" and s.edits("search", "dropped"):
        out += ["An edit the search stage dropped may be handed in once more here, as it was: a better description can change an answer "
                "without changing a search. Save it and submit it, without a `next` between: `next` puts it back."]
    if unasked := s.unasked(version):
        out += ["", "No search asked for these fields (NEVER-ASKED). Do not edit the model for them. What mends them is the search guidance the agents read before they search:",
                *(f"- {q}: {', '.join(f'{x} (on {n} of {TRIES} tries)' for x, n in sorted(on.items()))}" for q, on in unasked.items()),
                "The guidance all packages share is not yours to edit: tell a person, at the end of the run, what it should say. The package's own guidance (the `default` skill set "
                "in its publisher.json) you may edit" + (", in the answer stage: here the same searches are sent again, so it cannot show a gain." if stage == "search" else
                                                        ". Say what kind of thing to search for, never a question of the set.")]
    if stage == "search":
        out += ["", "An edit is kept when more of the fields that were asked for come back, for more questions than fewer do.", "This stage sees only the fields the goldens name. A new field cannot show a gain here: keep it for the answer stage."]
    out += ["", "What kind of edit. A description is enough when the model has a field that gives the answer, and the agents did not find it or read it "
            "wrongly. It is not enough when no field holds the rule, so that each agent has to write the filter, the ratio or the grain by itself "
            "from a sentence, or when agents that were sent the sentence still answered wrongly. Then add a new field or measure that "
            "holds the rule, documented, under a name close to the words of the question, on the source the agents use. Never add one for a filter value that a "
            "question names: a measure with that filter in the query is right as it is. `malloy-model` (reference/analysis-to-model.md) says what belongs in the "
            "model and what in the query. Do not change what a field gives "
            "that others may use when a new one will do. Mend it only when its own definition is wrong."]
    return "\n".join(out + ["", "Save the edit, then submit a file holding",
                            json.dumps({"edit": {"title": "one line: what changed", "aims": questions[:2]}}),
                            "When a new field takes the place of logic in a golden's query, add the shorter query beside title and aims, as "
                            '"queries": {"<question>": "run: ..."}. It is taken when it gives the approved value, and a person sees it at the end.',
                            "aims are the questions above it is meant to fix. If a fix needs a business meaning that neither the model "
                            "nor a golden states, do not invent it. Submit", json.dumps({"needs_person": "what is not stated", "aims": questions[:1]}),
                            f"If no edit can help in the {stage} stage, submit", json.dumps({"no_edit": "why"})])


def searched(row: Row) -> list[str]:
    return [t["search_text"] for t in json.loads(row["targets"]).get("search_targets") or [] if t.get("search_text")]


def about_search(s: State, version: str) -> list[str]:
    """What the agents' own searches brought back on a model, and why fields are missing. For information: the search
    stage decides by its own score. `field_recall` is as in reference/search-check.md, over the first search of each scored try."""
    tries = {k: rows for k, rows in s.agents_searches(version).items() if k[1] <= TRIES}
    if not tries:
        return []
    first = [min(rows, key=lambda r: r["search_n"]) for rows in tries.values()]
    hits, of = sum(len(listed(r["found"])) for r in first), sum(len(listed(r["found"])) + len(listed(r["missing"])) for r in first)
    found, known = s.agents_found(version), {q for q, _ in tries}
    out = [f"Search: every needed field came back on every try for {sum(found[q][0] == TRIES for q in known)} of {len(known)} questions. "
           f"field_recall of each try's first search: {hits / of:.3f} ({hits} of {of})."]
    return out + about_misses(s, version)


def about_misses(s: State, version: str) -> list[str]:
    """The needed fields that did not come back on the scored tries of a model, those no search asked for apart from those search did not
    return, each with the answers it came with."""
    said = {(v["question_id"], v["try_n"]): v["outcome"] for v in s.verdicts if v["model_version"] == version}
    out = []
    for cause, means in (("NOT-RETURNED", "asked for, and search did not return it"), ("NEVER-ASKED", "no search asked for it, so the search guidance is what mends it, not the model")):
        of = [(q, said[(q, n)]) for (q, n), got in s.missed(version).items() for why in got.values() if why == cause]
        by = [f"with a {o.replace('_', ' ')} answer: {names_of(sorted({q for q, x in of if x == o}), s.hidden)}" for o in ("wrong", "right", "not_sure") if any(x == o for _, x in of)]
        out += [f"Needed fields missing from a try, {cause} ({means}): {len(of)}, {'; '.join(by)}."] if of else []
    unknown = {q for (q, n), rows in s.agents_searches(version).items() if n <= TRIES and lacked(rows, None) and (q, n) in said and (q, n) not in s.missed(version)}
    return out + ([f"Why a field is missing is not known: {names_of(sorted(unknown), s.hidden)}."] if unknown else [])


def summary(s: State) -> str:
    r = s.last
    if not r:
        return "No run yet. `next` starts one."

    def score(version: str) -> str:
        right = s.right(version)
        return f"{len(right - s.hidden)} of {len(s.working)} working questions right on every try" + (
            f", {len(right & s.hidden)} of {len(s.hidden)} held out" if s.hidden else "") + (
            f", {len(s.unscored(version))} not scored on every try ({names_of(sorted(s.unscored(version)), s.hidden)})" if s.unscored(version) else "")
    out = [f"Run {r['run_id']} ({r['kind']}), {r['status']}" + (f": {r['stop_reason']}." if r["stop_reason"] else ".") + without_fields(s)]
    base, best = r["base_model_version"], s.answered_best()
    if any(v["model_version"] == base for v in s.verdicts):
        out.append(f"Before: {score(base)}.")
    if best != base:
        out.append(f"Now: {score(best)}.")
    out += about_search(s, best)
    out += about_goldens(s)
    around = [q for q in s.working if q in s.right(best) and s.without_measure(best).get(q)]
    if around:
        out.append(f"Right, though the answer did not use the measure of the golden's query: "
                   f"{', '.join(f'{q} ({s.without_measure(best)[q]} of {TRIES} tries)' for q in around)}.")
    then = (s.decided.get((s.together() or {}).get("candidate_n")) or {}).get("result")      # what became of the search edits on answers
    for c in s.candidates:
        d = s.decided.get(c["candidate_n"])
        out_now = c in s.edits("search", "kept") and not s.run and then != "kept"
        out.append(f"Candidate {c['candidate_n']} ({c['stage']}) {c['title']}: "
                   + (f"{('waits' if then == 'waits' else 'kept on search, then taken out') if out_now else d['result']}, gained {d['gained']}, lost {d['lost']}. {d['reason']}" if d else "open"))
    waiting = [c["candidate_n"] for c in s.edits("answer", "waits")]
    if waiting and not s.run:
        out += [s.host.how_to_take(r["run_id"], waiting)]
    shorter = [f"  {q}: {text}" for q, text in s.shorter(best).items()]
    if shorter:
        out += ["The model now holds logic that these goldens' queries wrote themselves. A shorter query gives the same approved value. A person puts it in the set, or not:", *shorter]
    now = s.doubts(best)
    then = {q for m in {v["model_version"] for v in s.verdicts} for q in s.doubts(m)} - now
    if now:
        out.append(f"The judge doubts the golden of {names_of(sorted(now), s.hidden)}. A person looks at those.")
    if then:
        out.append(f"With another version of the model, and not with this one, it doubted the golden of {names_of(sorted(then), s.hidden)}.")
    asked = len(s.host.rows("transcript_step", run_id=r["run_id"], kind="asked"))
    if asked:
        out.append(f"{asked} of {len(s.host.rows('answer', run_id=r['run_id']))} answers had to be asked for: the agent had ended its turn without its final query.")
    if s.verdicts and not s.run:
        out.append(f"Still not right on every try: {', '.join(q for q in s.working if q not in s.right(best)) or 'none'}.")
    return hide("\n".join(out), s.held)


# ------------------------------------------------------------------ what the conducting agent hands in

def block_at(heading: str, after: str) -> str:
    """The line that opened the block annotation a hunk starts in the middle of, or "". It goes in the hunk's heading, where
    git keeps such a line too: without it the text of a long description cannot be told from code."""
    at = re.search(r"\+(\d+)(,0)?", heading)
    inside, opened = "", ""
    for line in after.splitlines()[:int(at[1]) - (0 if at[2] else 1)]:
        was, (inside, _) = inside, read_line(inside, line)
        opened = line.strip() if inside and not was else opened
    return opened if inside else ""


def diff_of(changed: list[tuple[str, str | None, str | None]]) -> str:
    """The change as one diff `git apply` takes, from (path, text before, text after)."""
    out = []
    for path, before, after in changed:
        lines = difflib.unified_diff((before or "").splitlines(True), (after or "").splitlines(True),
                                     "/dev/null" if before is None else f"a/{path}", "/dev/null" if after is None else f"b/{path}")
        lines = [f"{x.rstrip()} {opened}\n" if x.startswith("@@ ") and path.endswith(".malloy") and (opened := block_at(x, after or "")) else x for x in lines]
        out.append(f"diff --git a/{path} b/{path}\n" + ("new file mode 100644\n" if before is None else
                   "deleted file mode 100644\n" if after is None else "")
                   + "".join(x if x.endswith("\n") else x + "\n\\ No newline at end of file\n" for x in lines))
    return "".join(out)


def next_n(s: State) -> int:
    return max((c["candidate_n"] for c in s.candidates), default=0) + 1


def save_candidate(s: State, stage: str, title: str, diff: str | None, aims: list[str], version: str, base: str, shorter: dict[str, str] | None = None) -> int:
    n = next_n(s)
    s.host.load("candidate", [{"run_id": s.run["run_id"], "candidate_n": n, "kind": "edit", "stage": stage, "base_model_version": base,
                               "model_version": version, "title": title, "diff": diff, "aims": ", ".join(aims),
                               "table_spec": json.dumps(shorter) if shorter else None}])
    return n


def take_findings(s: State, version: str, questions: list[str], findings: Any) -> str:
    rows, bad = [], []

    def unsent(q: str) -> str:
        """The needed fields that an agent asked for and search did not return, on a try to find the cause in. No agent can pick what it was not sent."""
        return next((", ".join(left) for v, _, mine in tries_not_right(s, version, q)
                     if mine and (left := [x for x in lacked(mine, None) or [] if misses(v).get(x) != "NEVER-ASKED"])), "")
    for f in findings if isinstance(findings, list) else [None]:
        f = f if isinstance(f, dict) else {}
        q = f.get("question_id")
        why = ("it is not one of the questions asked for" if q not in questions else
               f"cause {f.get('cause')!r} is not one of {', '.join(CAUSES)}" if f.get("cause") not in CAUSES else
               f"owner {f.get('owner')!r} is not one of {', '.join(FIX_OWNERS)}" if f.get("owner") not in FIX_OWNERS else
               "it has no evidence" if not str(f.get("evidence") or "").strip() else
               f"search did not return {unsent(q)}, so it is not the agent's to fix, and WRONG-PICK is not the cause. Say why the field did not come back"
               if (f["owner"] == "agent" or f["cause"] == "WRONG-PICK") and unsent(q) else "")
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
        raise Stop(f"the model in {s.host.settings['repo']} has not changed since the last kept edit. Make the edit, save it, then submit. "
                   f"An edit that was committed counts as no change: undo the commit and keep the files")
    problems = s.host.problems()
    if problems:
        raise Stop("the edit does not compile, so it was not taken:\n  " + "\n  ".join(problems[:10]))
    diff = diff_of(changed)
    leaks = holds_answer(diff, s.goldens)
    if leaks:
        raise Stop(f"the edit holds the answer to {names_of(leaks, s.hidden)}. A model says how an answer is worked out, never the "
                   f"answer. Take out every literal result, then submit again")
    version = s.host.wait_served(not_this=s.best())
    if any(c["model_version"] == version and c["stage"] == stage for c in s.candidates):
        raise Stop("this is the same model as an earlier candidate of this stage. Make a different edit")
    shorter = edit.get("queries") or {}
    check_goldens(s, version, shorter)
    n = save_candidate(s, stage, title, diff, aims, version, s.best() if stage == "search" else s.answered_best(), shorter)
    return f"Candidate {n} is saved and served."


def check_goldens(s: State, version: str, shorter: dict[str, str]) -> None:
    """Every golden's query on the model with an edit, and the shorter ones, those handed in with it and those of kept edits. Refused when
    a golden's query that gives its approved value gives it no more, or when a shorter one does not give it."""
    if wrong := [q for q in shorter if q not in s.working or not s.goldens[q]["golden_query"]]:
        raise Stop(f"`queries` names {', '.join(wrong)}: it may name only working questions whose golden has a query")
    lost = {q: x for q, x in s.gives(s.questions).items() if s.goldens[q]["query_gives"] == loop_golden.GIVES}
    if told := loop_golden.told(lost, s.hidden):
        raise Stop("the edit changes what a golden's query gives, so it was not taken. The approved values stand:\n" + "\n".join(told))
    bad = []
    for q, text in {**s.shorter(version), **shorter}.items():
        g = s.goldens[q]
        check = loop_golden.audit_all(s.host, {q: (text, g["golden_value"], s.givens(q))})[q]
        if check["result"] != loop_golden.GIVES:
            bad.append(f"  {q}: it gives {loop_golden.gives(check)}")
        elif not loop_golden.drops_logic(text, g["golden_query"], json.loads(g["logic"] or "[]")):
            bad.append(f"  {q}: it writes as much logic itself as the golden's query")
    if bad:
        raise Stop("nothing was taken. A shorter query must give the approved value and leave out logic that the model has now:\n" + "\n".join(bad))


def take_no_edit(s: State, stage: str, questions: list[str], why: str, aims: list[str] | None = None) -> str:
    """No edit: none can help here (the stage is over), or these questions wait for a person's word (`aims`)."""
    if aims is not None and (not aims or set(aims) - set(questions)):
        raise Stop("needs_person also needs aims: the questions `next` listed that wait for it")
    if s.host.changed([c["diff"] for c in s.in_model()]):
        raise Stop(f"the model in {s.host.settings['repo']} holds an edit. Put the files back, or submit it as an edit")
    title = "no edit" if aims is None else "needs a person's word"
    # Decision first: a candidate with no edit is never open.
    save_decision(s, next_n(s), {"result": "dropped" if aims is None else "waits", "reason": title}, why, "agent")
    save_candidate(s, stage, title, None, questions if aims is None else aims, s.best(), s.best())
    return f"Saved. No more {stage} edits in this run." if aims is None else f"Saved: {len(aims)} question(s) wait for a person."


# ------------------------------------------------------------------ the three commands

DO: dict[str, Callable[..., str]] = {"answer": answer, "judge": judge, "search": search, "together": together, "compare": compare,
                                     "decide": decide, "put_back": put_back, "end": end}


# What `status` says comes next, for each step.
NEXT = {"diagnose": "your findings", "propose": "your edit", "served": "your edit, or the files put back",
        "answer": "agents answer the questions", "judge": "the answers are judged", "search": "the saved searches are sent again on the edit",
        "together": "the kept search edits are answered together", "compare": "the edit is compared with the model before it",
        "decide": "the edit is kept, dropped or left for a person", "put_back": "the files are put back as they were before the edit",
        "end": "the run ends"}


def cmd_next(host: Any, kind: str | None) -> str:
    s = State(host)
    name, args = step(s)
    if name == "pin":
        return pin(s, kind or "improve_quality") + "\nRun `next` again."
    if name in ("diagnose", "propose"):
        return (ask_diagnose if name == "diagnose" else ask_propose)(s, **args)
    if name == "served":
        c = args["candidate"]
        want = f"candidate {c['candidate_n']}" if c else "the best model of this run"
        raise Stop(f"the server does not serve {want}. The files in "
                   f"{host.settings['repo']} were changed since. If that is your next edit, submit it. If not, put them back")
    said = hide(DO[name](s, **args), s.held)
    return said if name == "end" else said + "\nRun `next` again."


def handed_in(file: pathlib.Path) -> Row:
    try:
        given = json.loads(file.read_text())
        assert isinstance(given, dict)
    except (OSError, ValueError, AssertionError) as e:
        raise Stop(f"{file} is not a file holding one JSON object: {e}") from e
    return given


def cmd_submit(host: Any, file: pathlib.Path) -> str:
    given = handed_in(file)
    s = State(host)
    name, args = step(s)
    if name == "served" and not args["candidate"] or name == "put_back" and given.get("edit"):
        # The edit is on disk before it is submitted, so it is served already. One that a stage dropped before looks
        # like files still to be put back, and may be handed in once more in the other stage.
        name, args = step(s, served=s.best())
    takes = {"diagnose": ("findings",), "propose": ("edit", "needs_person", "no_edit")}.get(name, ())
    what = next((k for k in takes if given.get(k)), None)
    if not what:
        raise Stop(f"the loop is not waiting for that. It waits for: {' or '.join(takes) or 'nothing from you'}. Run `next`")
    value = given[what]
    said = (take_findings(s, **args, findings=value) if what == "findings" else take_edit(s, **args, edit=value) if what == "edit" else
            take_no_edit(s, **args, why=str(value)) if what == "no_edit" else
            take_no_edit(s, **args, why=str(value), aims=list(given.get("aims") or [])))
    return hide(said, s.held) + "\nRun `next` again."


def cmd_status(host: Any) -> str:
    s = State(host, as_asked=True)
    if not s.run:
        return summary(s)
    name = step(s)[0]
    now_ = {"the claude CLI": f"{s.run['answerer'].partition(' on ')[0]} on {loop_agents.version()}" != s.run["answerer"],
            "the loop's own files": loop_version() != s.run["loop_version"]}
    drift = f"\nChanged since the run started: {' and '.join(k for k, v in now_.items() if v)}. The run goes on." if any(now_.values()) else ""
    return summary(s) + drift + f"\nNext: {NEXT[name]}."


def about_speed(host: Any, cmd: str, kind: str | None) -> bool:
    """Whether a command is for loop_speed.py, which has its own steps over the same rows: the kind asked for says so,
    or else the newest run does."""
    if kind:
        return kind.endswith("_latency")
    runs = host.rows("run", target=host.settings["target"])
    newest = max(runs, key=lambda r: (r["started_at"], r["run_id"]), default=None)
    return bool(newest) and newest["kind"].endswith("_latency") and (cmd != "next" or newest["status"] != "ended")


def reads_known(host: Any) -> Any:
    """The host, reading only the columns its `schema` has, which holds schema.sql's tables and any of the host's own. Saved rows can come from tables that a later version of these
    scripts added a column to. What is written is still checked in full, by the host."""
    read = host.rows
    host.rows = lambda table, **where: [{k: v for k, v in r.items() if k in host.schema[table]["columns"]} for r in read(table, **where)]
    return host


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("next", "submit", "status"):
        p = sub.add_parser(name)
        p.add_argument("--loop", type=pathlib.Path, required=True, help="the folder that holds loop.toml")
        if name == "next":
            p.add_argument("--kind", help="of a new run: improve_quality (when left out), measure_quality, improve_latency or measure_latency")
        if name == "submit":
            p.add_argument("file", type=pathlib.Path)
    a = ap.parse_args(argv)
    try:
        host = reads_known(importlib.import_module("loop_host_local").open_host(a.loop, schema()))
        with host.one_at_a_time():
            do = importlib.import_module("loop_speed") if about_speed(host, a.cmd, getattr(a, "kind", None)) else sys.modules[__name__]
            print(do.cmd_next(host, a.kind) if a.cmd == "next" else do.cmd_submit(host, a.file) if a.cmd == "submit" else do.cmd_status(host))
        return 0
    except Stop as e:
        print(e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
