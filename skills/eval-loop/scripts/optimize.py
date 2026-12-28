#!/usr/bin/env python3
"""One command for a whole improve-quality run. Stdlib only.

  python3 eval.py optimize --set <set> --budget-usd 80 [--out <dir>] [--target <package>]
                           [--max-candidates 3] [--objective first_search|answer_quality]
                           [--package <history copy>] [--recording]

It runs, in order, every step of workflows/improve-quality.md that a script
can run:

1. `R begin`, which takes the run's lock and seals the held-out goldens;
   then the model reading (read_model.py: one agent call, once for the run,
   on the model it starts from; never again after a kept edit);
2. the baseline check (R measure answers voided answers again itself), the
   repair of every golden the judge doubted, and the judge check;
3. the search check of the base (`R measure --search`: no answer run is
   paid for), then the
   search phase: it goes on while a working question is not found by the
   first search. Each pass hands the conductor the questions that share one
   cause, the cause and the kinds of edit that act on it
   (record.next_search_aim), and its edit is checked by search, with no
   answer run. The
   phase ends when the first search finds every question that has a route,
   when it is stalled (two changes in a row gave no question a better search
   outcome, or every question left has a cause no search change can act on;
   two such changes do not end it while a wrongly answered question has a
   missing field no change aimed at),
   or at the budget. Only then diagnose, and the edits that need an answer
   run, stacked on the ones kept at search, which R measures and `R decide`
   decides, running the reruns it needs and repairing doubted goldens
   itself. That answer check covers the edits kept at search too. The
   conductor agent chooses and writes each edit; one it marks as not
   testable by search is held for the answer phase. A candidate rejected on
   a golden repaired since is reopened and decided again;
4. the answer check of kept edits no answer check covered (the edits kept
   at search, when no answer edit was made), `R end` and `R push`;
   `R definitions` comes before them, once nothing is left to decide: one
   agent call proposes a definition for each term nobody has defined, as
   commits on a branch beside the model's files, for a person to approve;
5. `R publish-recording`, when a history package is named.

It calls the conductor agent only for judgement: which targets and what
edit, and the written explanation the keep rule sometimes asks for. The
agent is $R_AGENT, else `optimize.py agent`
(one Claude Code session per call). Each call's transcript is kept in <out>/agents/, and the golden audit
reads every conductor call's transcript: a read of a held-out golden before a
decision voids the run.

It stops trying candidates when the first of these holds (the loop's stop
rules, boxes/loop_rules.py): `--max-candidates` were tried; every working
question passes (with `--objective first_search`, the default, only once the
search phase has ended too); no open failure cluster is owned by the model or a package
skill; or the conductor says nothing is worth trying. It stops the whole run
early for two reasons: the budget (`--budget-usd`, checked before every
step that spends), or a safety stop: a refusal of R's whose reason code is
in refusals.SAFETY_REFUSALS (a held-out golden read, the golden audit unable
to run, another conductor holding the lock, a lock that cannot be written).
It reads the code, never the refusal's words. Either way the run is ended
and its rows are pushed, so the history shows why it stopped.

A candidate ends kept, dropped or undecided (boxes/decide_rules.py). It is
undecided, never dropped, when the keep rule asks for reruns that R cannot
serve itself (no [optimize] serve, $R_SERVE or [model] repo). A refusal of
R's is no verdict on a candidate: one no step here can clear ends the run. The
two gates that stop an edit before its answer run (propose_rules.
SEARCH_REACH_GATE, UNATTESTED_GATE) say what the edit lacks, so R stores that
edit as dropped, with the refusal as its note.

It holds the run for its whole length: any other command that would change the
run is refused until it ends, `R judge-check` included.

Each candidate runs inside one lifecycle (proposed_edit). The model's files
before the conductor edits are remembered, and when the candidate is left any
way but kept (dropped, undecided, held, never opened, or cut short by the
budget, a refusal, a failed agent or rerun, an error or an interrupt) the
files are put back and the server serves them. An edit kept at search is
served and not confirmed until an answer check covers it, so the whole loop
of candidates runs inside a second lifecycle (unconfirmed_edits), and so does
each answer check of such edits. Left with one of them not confirmed (the
check dropped it or left it undecided, or the budget, a refusal, an error or
an interrupt ended the run before the check decided), the model goes back to
the one before the first of them. So the working tree holds the last kept and
confirmed model whenever this command returns.

Exit 0 when the run reached its end, 1 on a safety breach, 2 when the
budget stopped it, 3 when it could not start, 4 when R refused a step this
command cannot clear, R refused its edits and it leaves no kept edit and no
proposed definition, an error stopped it, the diagnose step failed, the
model's files could not be put back, or a run that otherwise reached its end
could not push its rows or build its recording (its message says which).
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import pathlib
import shlex
import sys
import traceback

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import record  # noqa: E402
import record_schema  # noqa: E402
import refusals  # noqa: E402
import run_state  # noqa: E402
from boxes import decide_rules, loop_rules, propose_rules  # noqa: E402

EXIT_DONE, EXIT_SAFETY, EXIT_BUDGET, EXIT_CANNOT, EXIT_REFUSED = 0, 1, 2, 3, 4


class Stop(Exception):
    def __init__(self, code: int, reason: str, why: str):
        super().__init__(why)
        self.code, self.reason = code, reason


class Refusal(str):
    """A refusal's words, with its reason code (refusals.Refused.reason): what
    this command acts on is the code."""
    reason = ""


def refusal_of(exc: refusals.Refused) -> Refusal:
    got = Refusal(str(exc))
    got.reason = exc.reason
    return got


class Run:
    """The run's R, with its set, out folder and workdir."""

    def __init__(self, a):
        self.a = a
        self.ns = argparse.Namespace(out=a.out, set_dir=a.set_dir, workdir=a.workdir, env_file=a.env_file,
                                     transcript=[])
        self.log: list[str] = []
        self.put_back: list[str] = []  # the unconfirmed edits the model was last said to be put back before

    def R(self, verb: str, *argv: str) -> int:
        """One R verb. A refusal is raised as Stop when it is a safety stop
        (refusals.SAFETY_REFUSALS) or the budget, and raised as it is otherwise.
        Which it is comes from the refusal's reason code, never its words."""
        try:
            return record.r_verb(self.ns, verb, *argv)
        except refusals.Refused as exc:
            if exc.reason in refusals.SAFETY_REFUSALS:
                raise Stop(EXIT_SAFETY, exc.reason, str(exc)) from exc
            if exc.reason == "budget_reached":
                raise Stop(EXIT_BUDGET, "budget_reached", str(exc)) from exc
            raise

    def try_R(self, verb: str, *argv: str) -> Refusal | None:
        """R, with a plain refusal returned as its text and code (None when it ran)."""
        try:
            self.R(verb, *argv)
            return None
        except refusals.Refused as exc:
            return refusal_of(exc)

    def st(self) -> record.State:
        return record.State.load(self.a.out)

    def say(self, line: str) -> None:
        self.log.append(line)
        print(f"# optimize: {line}", file=sys.stderr)

    def afford(self, questions: int, runs: int, what: str) -> None:
        """Stop before a step whose estimate passes the budget left."""
        need = questions * runs * record.answer_cost(self.ns) * 1.3
        left = self.a.budget_usd - record.spent_usd(self.ns, self.st())
        if need > left:
            raise Stop(EXIT_BUDGET, "budget_reached",
                       f"{what} would cost about ${need:.2f}; ${max(left, 0):.2f} of ${self.a.budget_usd:.2f} left")

    def afford_usd(self, usd: float, what: str) -> None:
        """Stop before a step whose estimate in dollars passes the budget left."""
        need = usd * 1.3
        left = self.a.budget_usd - record.spent_usd(self.ns, self.st())
        if need > left:
            raise Stop(EXIT_BUDGET, "budget_reached",
                       f"{what} would cost about ${need:.2f}; ${max(left, 0):.2f} of ${self.a.budget_usd:.2f} left")

    def conductor(self, task: str, request: dict, name: str) -> dict:
        got = record.agent_call(self.ns, self.st(), "conductor", {"task": task, **request}, name)
        return got or {}


def read_the_model(run: Run) -> None:
    """The model reading (read_model.py, DI2), as improve-quality.md step 1
    has the conductor run it: once for a workflow run, on the model the run
    starts from, before the base check. After a kept edit it is not read
    again in this run; the next run reads the kept model as its base. One
    agent call, inside the budget; what it cost is kept in the reading's note
    (<out>/model-reader/<subject>.json), where R's spend line reads it.

    A reading that cannot run is said and the run goes on: its findings are
    leads for the conductor, and no score waits on them."""
    import read_model
    if read_model.read_in(run.a.out, run.st().get("workflow")):
        return  # read already in this workflow run
    run.afford_usd(read_model.READ_USD, "the model reading")
    try:
        fs, refuted, call = read_model.read(run.a.set_dir, run.a.out)
    except (SystemExit, Exception) as exc:  # noqa: BLE001 -- no repo, no server, a failed call: said, not fatal
        why = str(exc).splitlines()[0][:200] if str(exc) else type(exc).__name__
        run.say(f"the model was not read ({why}): the run goes on without the reader's findings")
        return
    run.say(f"model reader: {len(fs)} finding(s) stored, {len(refuted)} claim(s) refuted; {read_model.cost_said(call)}")
    for line in read_model.lines(fs):
        run.say(f"  {line}")
    if call.get("tools_outside"):
        run.say(f"the reader's session held tools that are not its own: {', '.join(call['tools_outside'])}")


def set_size(a) -> int:
    return record.count_lines(a.set_dir / "cases.jsonl")


# R measure exits 3 when the eval stopped for the turn, and 1 when the run
# came back incomplete: either way the side is not measured, and the next R
# measure runs it again. A check tries each side at most this many times.
MEASURE_TRIES = 2


def check(run: Run, *select: str) -> dict:
    """R measure twice and R check: one check. INVALID only for voided
    answers is recovered; another INVALID is measured again once. Only a
    VALID check is returned: an unverified one (its flips could not all be
    classified) stops, since nothing it measured can be decided on."""
    for attempt in (1, 2):
        run.afford(set_size(run.a), 2, "a check")
        measured = tries = 0
        while measured < 2 and tries < 2 * MEASURE_TRIES:
            tries += 1
            rc = run.R("measure", *select)
            if rc == 0:
                measured += 1
            else:
                run.say(f"R measure exited {rc}: that side is measured again")
        run.R("check")
        st = run.st()
        ck = st["checks"][str(st["check_n"])]
        if ck["verdict"] == "INVALID" and set(ck.get("failed") or []) <= set(record.RECOVERABLE_TESTS):
            run.try_R("check", "--recover")
            st = run.st()
            ck = st["checks"][str(st["check_n"])]
        if ck["verdict"] == "VALID":
            return ck
        if ck["verdict"] != "INVALID":
            raise Stop(EXIT_DONE, "check_unverified",
                       f"check {st['check_n']} is {ck['verdict']} ({', '.join(ck.get('failed') or [])}): "
                       f"its flips could not all be classified, so it cannot be decided on")
        run.say(f"check {st['check_n']} INVALID ({', '.join(ck.get('failed') or [])})"
                + ("; measuring it again" if attempt == 1 else ""))
    raise Stop(EXIT_DONE, "check_invalid", "the check was INVALID twice: the harness failed, not the model")


def repair_doubted(run: Run, labels: list[str], why: str) -> None:
    for q in sorted(record.doubted_in(run.ns, labels)):
        got = record.auto_repair(run.ns, run.st(), q, why)
        run.say(f"{q}: {got}")


def judge_check(run: Run) -> list[str]:
    """Run the judge check when the set version and judge have none. Returns the --why
    a candidate needs to go past a gate it still finds."""
    gate = record.judge_check_refusal(run.ns, run.st())
    if gate and gate[0] == "no_judge_check":
        run.afford_usd(record.measure_rules.JUDGE_CHECK_USD, "the judge check")
        run.R("judge-check")
        gate = record.judge_check_refusal(run.ns, run.st())
    if gate:
        run.say(f"judge check gate {gate[0]}: going on with the mixed questions left out of the targets")
        return ["--why", f"optimize goes past {gate[0]}: {gate[1]} R leaves those questions out of the targets"]
    return []


def ask_for_reason(run: Run, *argv: str) -> Refusal | None:
    """R decide: None when it ran, or the keep rule's question when it asks for a written reason. Any other
    refusal is raised."""
    try:
        run.R("decide", *argv)
        return None
    except refusals.Refused as exc:
        if exc.reason != "needs_reason":
            raise
        return refusal_of(exc)


def decide(run: Run, cid: str) -> str:
    """R decide until the candidate is decided: the explanation the keep rule
    asks for comes from the conductor; after each decision the Golden step
    repairs the goldens it held (record.repair_held: Decide only decides), and
    a candidate a repair reopened is decided again. Returns its last status.

    What R stored on the candidate is the decision, never a refusal: a refusal
    other than the keep rule asking for a reason is raised, and ends the run
    with the candidate as it was."""
    for _ in range(6):
        refused = ask_for_reason(run)
        decided = not refused
        st = run.st()
        c = next(x for x in st.cands().values() if x["id"] == cid)
        if not refused and c.get("last") == "open" and record.next_rerun(c):
            # R decide asked for reruns and could not serve each model to run
            # them ([optimize] serve, $R_SERVE or [model] repo): nobody here
            # can, so the candidate is undecided, never dropped for it.
            record.leave_undecided(run.ns, st, c, "reruns_not_served")
            return "undecided"
        if refused:
            got = run.conductor("explain", {"candidate": cid, "message": refused, "show": record.show_report(run.ns, st)},
                                f"{cid}-explain")
            if len(str(got.get("explain") or "").strip()) >= record.decide_rules.EXPLANATION_MIN_CHARS:
                still = ask_for_reason(run, "--explain", str(got["explain"]))
                if still:
                    # The reason did not answer what the trigger asks (a lot of
                    # movement wants each lost question defended): nobody else
                    # is here to write it, so the edit is undecided, never kept.
                    run.say(f"{cid}: the conductor's reason was not enough: {still.splitlines()[0][:200]}")
                    st = run.st()
                    record.leave_undecided(run.ns, st, next(x for x in st.cands().values() if x["id"] == cid),
                                           "needs_reason")
                    return "undecided"
                decided = True
            elif got.get("reject"):
                run.R("reject", "--reason", "trade", "--note", str(got.get("why") or "the conductor judged it a trade"))
            else:
                # No reason and no verdict: a call that failed decides nothing.
                run.say(f"{cid}: the conductor gave no reason and did not reject it")
                st = run.st()
                record.leave_undecided(run.ns, st, next(x for x in st.cands().values() if x["id"] == cid),
                                       "needs_reason")
                return "undecided"
            st = run.st()
            c = next(x for x in st.cands().values() if x["id"] == cid)
        if c.get("last") == "open":
            continue  # more runs: R decide ran them, or the conductor serves them below
        if decided:
            # The Golden step: repair what the decision held, inside the run's limits.
            record.repair_held(run.ns, cid)
            st = run.st()
            c = next(x for x in st.cands().values() if x["id"] == cid)
        changes = record.reopen_changes(run.ns, st, c)
        if c.get("last") in ("dropped", "undecided") and changes:
            run.say(f"{cid}: reopened ({'; '.join(changes)})")
            run.R("candidate", "--reopen", cid, "--why", "; ".join(changes))
            continue
        return c.get("last") or "open"
    return run.st().cands()[cid.rsplit("_c", 1)[1]].get("last") or "open"


def search_base(run: Run) -> bool:
    """The search check of the base (R measure --search; no answer run is paid for): True when
    the loop can check each edit by search first."""
    refused = run.try_R("measure", "--search")
    if refused:
        run.say(f"no search check ({refused.splitlines()[0][:200]}): every edit goes to its answer check")
        return False
    return True


def after_search(run: Run, cid: str) -> None:
    """An edit's search check: no answer run starts for it. A dropped or
    undecided edit is undone when its lifecycle ends (proposed_edit). A
    refused check decided nothing: the refusal ends the run (decide)."""
    run.R("measure", "--search")
    c = next(x for x in run.st().cands().values() if x["id"] == cid)
    waits = any(h["id"] == cid for h in record.held_edits(run.ns, run.st()))
    run.say(f"{cid}: {'held for the answer phase' if waits else (c.get('search') or {}).get('result')} at the search "
            f"check, with no answer run")


def held_request(run: Run, st: record.State, h: dict) -> dict:
    """An edit the search check left for answers to decide, as the conductor reads it beside those it held itself."""
    f = record.held_patch(run.ns, st, h["id"])
    return {"candidate": h["id"], **{k: h[k] for k in ("targets", "title", "what", "kind")},
            "why_no_search": decide_rules.REASON_WORDS["answers_decide"], **({"patch": str(f)} if f else {})}


def diagnose(run: Run) -> None:
    """The one diagnose call of the base's newest valid check, as R show
    prints it (record.diagnose_plan): every working question not right on
    every try, less those an edit kept at search aimed at. Its runs are named
    by path: a bare name is looked up in eval.toml's workdir, which is not
    this run's when --workdir names another."""
    st = run.st()
    n, _ = record.base_check(st)
    plan = record.diagnose_plan(run.ns, st, n)
    if plan["argv"]:
        run.say(f"diagnose check {n}: {len(plan['qids'])} questions, about ${plan['usd']:.2f}")
        rc = run.R("exec", "--", *plan["argv"])
        if rc:
            # R exec stores the issues only on exit 0: a conductor handed the base without them would
            # choose its edit blind.
            raise Stop(EXIT_REFUSED, "diagnose_failed",
                       f"diagnose of check {n} exited {rc}, so no issue was stored for the conductor")


def candidates(run: Run, why_gate: list[str]) -> str:
    """Each candidate, in the run's phases (loop_rules.PHASES, read from the
    record by record.loop_phase): while the search phase is open the
    conductor is asked for edits search can test, each checked by search for
    free, and an edit it marks as not testable by search is held for the
    answer phase. Then diagnose, once for each base, and the edits that need
    an answer run, the held ones offered first, stacked on the edits kept at
    search: one answer check covers them all. A conductor that stops while a
    held edit had no answer run, and aims at a question not right on every
    try, is asked once more. With no answer edit, the edits
    kept at search get that answer check alone. `tried` counts the
    candidates that cost answer runs; the search loop bounds the rest
    (loop_rules.SEARCH), and so does `calls`. Returns what R refused to open,
    when that ended the loop or left it with no edit opened, else ""."""
    origin_tree = record.snapshot_tree(run.ns)
    # From the first edit kept at search until its answer check decides, that edit is served and not
    # confirmed. Every way out of this block (the budget, a refusal, an error, an interrupt, the loop
    # ending) puts the model back before such edits (unconfirmed_edits).
    with unconfirmed_edits(run, None, origin_tree):
        return each_candidate(run, why_gate, origin_tree)


def each_candidate(run: Run, why_gate: list[str], origin_tree: str | None) -> str:
    """The loop of candidates() and the answer check that ends it. Only candidates() calls it: an edit
    kept here and not confirmed is undone by the lifecycle candidates() holds around this call."""
    a = run.a
    tried = calls = 0
    held: list[dict] = []
    pressed = False  # the conductor was asked once more about held edits no answer run measured
    ended = ""  # the conductor's reason to end the search phase with questions the first search did not find
    asked_wrong = False  # the conductor was asked once more about wrong answers no search change aimed at
    searching = False  # the last pass was in the search phase: said once when it ends
    refused = ""  # what R said when it last refused to open an edit
    running = 0  # the edits R refused to open since it last opened one
    not_opened = 0  # every edit R refused to open
    last_refusal = ""  # the first line of the newest refusal, whatever came after it
    left = stuck = ""  # why the loop ended, when no conductor's reason ended the search phase; and refusals that did
    while tried < a.max_candidates and calls < a.max_candidates + 2 * loop_rules.SEARCH["max_candidates"]:
        st = run.st()
        ph = record.loop_phase(run.ns, st)
        phase = ph["phase"]
        if phase == "search" and ended:
            phase = "answer"
        if phase == "search" and record.spent_usd(run.ns, st) >= a.budget_usd:
            # No answer run is paid for a search check, and the conductor's call and the routes written
            # again on an edit are paid for: the search phase ends at the budget like every other step.
            raise Stop(EXIT_BUDGET, "budget_reached",
                       f"the budget is reached, so no more search changes are tried (${a.budget_usd:.2f}); "
                       f"{left_by_cause(ph)}")
        if searching and phase != "search":
            run.say(f"the search phase ended: {ended or ph['why']}; {left_by_cause(ph)}")
        searching = phase == "search"
        if phase == "confirm":
            # Edits reopened to be confirmed again: this run never reopens one, so a person did.
            if not confirm(run, "", origin_tree):
                # Undecided: the same check again would cost the same and say the same.
                run.say("stop: the answer check of the kept edits could not be decided")
                break
            continue
        if phase != "search" and record.undiagnosed_check(run.ns, st):
            diagnose(run)
            st = run.st()
        rep = record.show_report(run.ns, st)
        if loop_rules.right_answers_next(all_right=bool((rep.get("standing") or {}).get("all_right")), phase=phase,
                                         objective=rep["objective"], waiting=ph["waiting"]) != "go_on":
            # The edits kept at search get their answer check after the loop (confirm, below).
            run.say(f"stop: {loop_rules.STOP_WORDS['all_right']}{record.first_search_left(run.ns, st)}")
            left = loop_rules.STOP_WORDS["all_right"]
            break
        # An unstable question is a failure with a finding of its own (record.unstable_findings).
        waits = [] if phase == "search" else [h for h in record.held_edits(run.ns, st) if h["waits"]]
        due = record.held_due(run.ns, st, waits)   # those that aim at a question still not right on every try
        if phase != "search" and not due and rep.get("clusters") and "nothing_left" in loop_rules.stops(
                tried=tried, findings=[{"owner": i.get("owner")} for i in rep["clusters"] if i.get("working")]
                + [{"owner": u["owner"]} for u in rep.get("unstable") or []]):
            run.say(f"stop: {loop_rules.STOP_WORDS['nothing_left']}")
            break
        if phase != "search":
            run.afford(set_size(a), 2, f"candidate {tried + 1}'s check")
        calls += 1
        # One proposed edit, from before the conductor writes it until its candidate is kept or not. Every
        # way out of this block that leaves it not kept puts the model back (proposed_edit).
        with proposed_edit(run, origin_tree) as edit:
            base_tree = edit.base_tree
            # In the search phase the conductor is handed its work by cause: the questions the first search
            # did not find that share the next cause to aim at, the kinds of edit that act on it and what
            # moves it (record.next_search_aim), and every such question with its cause and state.
            work = {"aim": record.next_search_aim(run.ns, st, ph), "not_found_first": rep.get("not_found_first") or [],
                    "untried_wrong": ph["untried_wrong"]} \
                if phase == "search" else {"untried": [h["id"] for h in due]} if pressed else {}
            if refused:
                work["refused"] = refused  # its last edit was not opened: what R said, so the next one answers it
            got = run.conductor("candidate", {"show": rep, "notes": notes(a), "repo": str(record.model_repo(run.ns) or ""),
                                              "phase": phase or "answer", "held": [] if phase == "search" else held + [
                                                  held_request(run, st, h) for h in waits],
                                              **work,
                                              "procedure": "workflows/improve-quality.md, step 2"}, f"c{calls}")
            if got.get("action") != "edit" or not got.get("targets"):
                if phase == "search":
                    said = str(got.get("why") or "the conductor judged the search findings left not worth trying")
                    tries = [q for q in ph["untried_wrong"] if not any(q in (h.get("targets") or []) for h in held)]
                    if tries and not asked_wrong:
                        asked_wrong = True
                        run.say(f"asked once more: {', '.join(tries)} answered wrongly, and no search change has aimed "
                                f"at the field the first search misses (it said: {said})")
                        continue
                    ended = record.with_untried(said, ph)
                    run.say(f"the conductor ends the search phase: {ended}")
                    continue
                run.say(f"the conductor stopped: {got.get('why') or 'no edit to try'}")
                if due and not pressed:
                    pressed = True
                    run.say(f"asked once more: no answer run measured {', '.join(h['id'] for h in due)}, held at the "
                            f"search check, and a question each aims at is not right on every try")
                    continue
                break
            # A define edit is an answer candidate by its kind (propose_rules.ANSWER_KINDS): in the search
            # phase it is held like an edit the conductor marked as one search cannot test.
            by_kind = str(got.get("kind") or "") in propose_rules.ANSWER_KINDS
            if phase == "search" and (got.get("search", True) is False or by_kind):
                got.setdefault("why_no_search", f"a {got.get('kind')} edit is decided by its answer check")
                held.append({**{k: got.get(k) for k in ("targets", "title", "what", "why_no_search")},
                             **{k: got[k] for k in ("kind", "attested_by") if got.get(k)}})
                run.say(f"held for the answer phase, as {'its kind makes it an answer candidate' if by_kind else 'search cannot test it'}: {got.get('title') or 'edit'}")
                continue
            # The conductor states the kind of its edit and, for a define edit, who or what says the business
            # means it (propose_rules.KINDS_OF_EDIT): R refuses the candidate without them.
            argv = ["--targets", ",".join(got["targets"]), "--title", str(got.get("title") or "edit"),
                    "--what", str(got.get("what") or ""), "--edit-kind", str(got.get("kind") or ""),
                    *(["--attested-by", str(got["attested_by"])] if got.get("attested_by") else []),
                    *(["--base-tree", base_tree] if base_tree else [])]
            why = why_gate[1:]
            if phase == "answer" and ph["phase"] == "search":
                # The record still says search: the reason the conductor ended it goes past the gate and is stored.
                argv += ["--skip-search", str(got.get("why_no_search") or "the answer phase")]
                why = [*why, ended]
            # One command takes one --why, and it must hold the reason for each gate it goes past.
            before, refused = refused, run.try_R("candidate", *argv, *(["--why", ". ".join(why)] if why else [])) or ""
            if refused:
                running, not_opened, last_refusal = running + 1, not_opened + 1, refused.splitlines()[0]
                run.say(f"candidate not opened: {last_refusal[:200]}")
                if refused == before or running >= loop_rules.MAX_REFUSED_RUNNING:
                    # The conductor was told each refusal: another call would be paid for and most likely refused too.
                    stuck = left = (f"R refused to open {running} edits running, so no more were asked for. It last "
                                    f"said: {last_refusal}")
                    run.say(f"stop: {stuck}")
                    break
                continue
            running = 0
            cid = edit.cid = run.st().open_candidate()[1]["id"]
            if phase == "search":
                after_search(run, cid)
                continue
            tried += 1
            try:
                check(run)
            except refusals.Refused as exc:
                if exc.reason not in (propose_rules.SEARCH_REACH_GATE, propose_rules.UNATTESTED_GATE):
                    raise
                # R measure stopped before the answer run, with none paid for: the searches already sent do not reach a
                # field the edit added, or the edit says what a term means and no convention does. Nobody here can
                # give a reason to go past it, so the edit is undone and the refusal is its note, which the
                # conductor reads before its next edit.
                tried -= 1
                run.say(f"{cid}: stopped before its answer run, with none paid for: {str(exc).splitlines()[0][:300]}")
                run.R("reject", "--reason", "other", "--note", str(exc)[:500])
                continue
            except Stop as stop:
                if stop.reason not in ("check_invalid", "check_unverified"):
                    raise
                # A measurement that is not valid decides nothing: the candidate is undecided, as the
                # scheduled routine records the same case, never dropped. An error carries no evidence.
                st = run.st()
                record.notes(run.ns, cid, f"Undecided: {stop}")
                record.leave_undecided(run.ns, st, next(x for x in st.cands().values() if x["id"] == cid),
                                       "check_invalid")
                continue
            last = decide(run, cid)
            run.say(f"{cid}: {last}")
            st = run.st()
            c = next(x for x in st.cands().values() if x["id"] == cid)
            # Its answer check lost a question with the edits kept at search beneath it: back to the base.
            edit.to_origin = dropped_together(run, st, c.get("covers") or [])
    else:
        left = f"the run's limit was reached ({tried} candidate(s) with an answer check, {calls} calls to the conductor)"
    st = run.st()
    ph = record.loop_phase(run.ns, st)
    # With no answer edit, the edits kept at search get their answer check alone, however the loop ended. While
    # the record still says search, R asks why the phase ends: the conductor's reason, or the loop's own.
    confirm(run, (ended or record.with_untried(left or "the loop ended", ph)) if ph["phase"] == "search" else "",
            origin_tree)
    if stuck or last_refusal and not st.cands():
        return (stuck or f"R refused to open {not_opened} edit(s). It last said: {last_refusal}") + (
            "" if st.cands() else " This run opened no edit at all" + (
                f": {len(held)} more, held for the answer phase, had no candidate opened for them." if held else "."))
    return ""


def end_refused(run: Run, refused: str) -> None:
    """The end of a run whose edits R refused (`refused`, what candidates returned), once its definitions are
    proposed. A run that leaves a person something to take, a kept edit or a proposed definition, ends well and says
    what was refused. One that leaves nothing is a stop: its caller must not read it as a run that did its work."""
    st = run.st()
    due = record.confirm_due(st)
    kept = [c["id"] for c in st.cands().values() if c.get("last") == "kept" and c["id"] not in due]
    proposed = (st.get("definitions") or {}).get("proposed") or []
    if not kept and not proposed:
        raise Stop(EXIT_REFUSED, "refused", refused)
    run.say(f"{refused} The run still leaves {len(kept)} kept edit(s) and {len(proposed)} proposed definition(s).")


def left_by_cause(ph: dict) -> str:
    """'what is left, by cause: never_asked 3 (q1, q2, q3); server_cut 1 (q4)': the questions the first
    search did not find when the search phase ends, by the causes Diagnose named for them."""
    by: dict[str, list[str]] = {}
    for x in ph.get("not_found") or []:
        for cause in dict.fromkeys(c["cause"] for c in x["causes"]) or ["no cause named"]:
            by.setdefault(cause, []).append(x["qid"])
    if not by:
        return "the first search finds every working question that has a route"
    return "what is left, by cause: " + "; ".join(f"{k} {len(v)} ({', '.join(v)})" for k, v in by.items())


def dropped_together(run: Run, st: record.State, ids: list[str]) -> bool:
    """Whether a check dropped these edits together, and say so: R said how
    to find the edit at fault (confirm them again in parts); this run does
    not, and goes on from the base."""
    dropped = [c["id"] for c in st.cands().values() if c["id"] in ids and c.get("confirm_dropped")]
    if not dropped:
        return False
    together = sorted({dropped[0], *st.cands()[dropped[0].rsplit("_c", 1)[1]]["confirm_dropped"]["with"]},
                      key=lambda x: int(x.rsplit("_c", 1)[1]))
    if len(together) > 1:
        run.say(f"the answer check dropped {', '.join(together)} together and nothing finds the one at fault: they "
                f"are left unconfirmed, and this run goes on from the base. A person can confirm them again one at a "
                f"time or in halves (R candidate --reopen, R's message above).")
    return True


class Edit:
    """One proposed edit: the model's files before the conductor wrote it (the
    last kept tree), its candidate once R opened one, and whether its answer
    check dropped the kept edits beneath it too."""

    def __init__(self, base_tree: str | None):
        self.base_tree, self.cid, self.to_origin = base_tree, None, False


BLOCKED = "{what} was not kept, and the model's files could not be put back to its base; fix that before another candidate"


@contextlib.contextmanager
def undone_unless_kept(run: Run, settle, what):
    """Run a block that measures an edit, and settle the edit when the block is
    left, by any way out: `settle(stopping)` leaves a kept edit alone and puts
    the model back otherwise, and returns False when it could not. This is
    the one place an unkept edit is undone (proposed_edit, unconfirmed_edits):
    no path in the loop restores for itself.

    A restore that fails is the stop the run reports, whatever stopped it
    first: the files are then not the model the record says is kept. An error
    or an interrupt goes on as it is, and the failed restore is said."""
    def settled(stopping: bool) -> bool:
        try:
            return settle(stopping)
        except (Exception, SystemExit) as exc:  # noqa: BLE001 -- the restore itself failed: said, and the run stops
            run.say(f"{what()}: putting the model back failed: {type(exc).__name__}: {exc}")
            return False
    try:
        yield
    except (Stop, SystemExit):  # SystemExit: a refusal of R's
        if not settled(True):
            raise Stop(EXIT_REFUSED, "blocked", BLOCKED.format(what=what())) from None
        raise
    except BaseException:
        settled(True)
        raise
    else:
        if not settled(False):
            raise Stop(EXIT_REFUSED, "blocked", BLOCKED.format(what=what()))


@contextlib.contextmanager
def proposed_edit(run: Run, origin_tree: str | None):
    """The lifecycle of one proposed edit. The last kept tree is remembered
    before the conductor edits. When the block is left, by any way out, an
    edit that is not kept is undone: the model's files are that tree again and
    the model server serves it. A candidate held, never opened, dropped,
    undecided or still open is not kept; so is one cut short by the budget, a
    refusal, a failed agent or rerun, an error or an interrupt. Only a
    candidate R recorded as kept stays, as R recorded it. An open candidate's
    own files are recorded first, so R can serve the edit again."""
    edit = Edit(record.snapshot_tree(run.ns))

    def settle(stopping: bool) -> bool:
        st = run.st()
        c = next((x for x in st.cands().values() if x["id"] == edit.cid), None) if edit.cid else None
        if edit.to_origin:
            return restore_base(run, edit.cid, origin_tree)
        if c is not None and c.get("last") in record_schema.KEPT_STATES:
            return True
        if c is not None and c.get("last") == "open":
            if not c.get("cand_tree"):
                record.record_tree(run.ns, st, c)
            run.say(f"{edit.cid}: left open" + (" as the run stops" if stopping else "") + ", so it is not kept")
        return restore_base(run, edit.cid, edit.base_tree)
    with undone_unless_kept(run, settle, lambda: edit.cid or "the edit"):
        yield edit


@contextlib.contextmanager
def unconfirmed_edits(run: Run, due: list[str] | None, origin_tree: str | None):
    """The lifecycle of edits that are kept in the record and in the model's files, and not yet confirmed:
    the edits kept at search, until an answer check covers them. When the block is left with any of them
    not confirmed (the check dropped them or left them undecided, or the run was cut short before or during
    it), the model goes back to the one before the first of them: an edit no answer check confirmed never
    stays. The newest one's files are recorded first, so R can serve them again.

    `due` names the edits (oldest first) for one answer check of them (confirm). None is for the whole
    loop of candidates: the edits are then whichever are kept and not confirmed when the block is left
    (record.confirm_due), so no way out of the loop passes them by, whatever the loop does in between."""
    def settle(stopping: bool) -> bool:
        st = run.st()
        ids = list(due) if due is not None else record.confirm_due(st)
        if all(cid in (st.get("confirmed") or []) for cid in ids):
            return True
        by_id = {c["id"]: c for c in st.cands().values()}
        first, top = by_id.get(ids[0]) or {}, by_id.get(ids[-1]) or {}
        if top and not top.get("cand_tree"):
            record.record_tree(run.ns, st, top)
        if first and record.serve_command(run.ns):
            first.pop("serving", None)
            ok = record.serve_before(run.ns, st, first)
        else:
            ok = restore_base(run, ids[0], first.get("base_tree") or origin_tree)
        if ok and run.put_back != ids:
            # Said once: the loop's own lifecycle puts the model back again after an answer check's did,
            # since nothing it can read says the model was not served again in between.
            run.say(f"{', '.join(ids)}: not confirmed, so the model is back to the one before them")
            run.put_back = ids
        return ok

    def what() -> str:
        ids = list(due) if due is not None else record.confirm_due(run.st())
        return f"the edits kept at search ({', '.join(ids)})"
    with undone_unless_kept(run, settle, what):
        yield


def restore_base(run: Run, cid: str | None, base_tree: str | None) -> bool:
    """Put the model back as it was before the conductor's edit, which was not
    kept ("Revert on reject"), so the next candidate starts from the base. R
    decide does this itself only when it served the reruns; with none, the
    edited files were left in place. False when it could not: the caller
    stops the run, since the next check would measure the rejected edit as
    the base. Only the two lifecycles call this (proposed_edit,
    unconfirmed_edits). With a serve command the model served is the one the
    candidate's edit was made on (record.serve_before): the edits kept at
    search beneath it stay served."""
    st = run.st()
    c = next((x for x in st.cands().values() if x["id"] == cid), None) if cid else None
    if c is not None and record.serve_command(run.ns):
        ok = record.serve_before(run.ns, st, c)
    elif base_tree:
        if record.snapshot_tree(run.ns) == base_tree:
            return True  # already the base: R decide served it, or the conductor undid its edit
        try:
            # An edit R opened is taken back out and nothing else; one it never opened is all that changed.
            tree, mixed = record.without_edits(run.ns, st, base_tree) if c is not None else (base_tree, [])
            ok = record.write_and_reload(run.ns, st, tree) and not mixed
        except OSError as exc:  # a file the edit made a folder, say: the caller stops the run
            run.say(f"{cid or 'the edit'}: writing the base back failed: {exc}")
            ok = False
    else:
        return True  # nothing recorded to restore from: no [model] repo, no serve command
    if ok:
        run.say(f"{cid or 'the edit'}: not kept, so the model is back to its base")
    return ok


def notes(a) -> list[str]:
    d = a.out / "notes"
    return [f.read_text()[:2000] for f in sorted(d.glob("*.md"))] if d.is_dir() else []


def confirm(run: Run, why: str = "", origin_tree: str | None = None) -> bool:
    """The answer check of kept edits no answer check covered yet: the edits
    kept at search when no answer edit was made, or an edit kept on focus.
    False when it was left undecided: the edits are not confirmed, and the
    model is back to the one before them (unconfirmed_edits)."""
    due = record.confirm_due(run.st())
    if not due:
        return True
    run.say(f"the answer check of the kept edits {', '.join(due)}")
    with unconfirmed_edits(run, due, origin_tree):
        check(run, *(["--why", why] if why else []))
        run.R("decide")
        dropped_together(run, run.st(), due)  # says how to find the edit at fault
    return bool((run.st().get("confirm") or {}).get("decided"))


def definitions(run: Run) -> None:
    """Propose definitions for the terms nobody defined, for a person to approve (R definitions). Everything
    is decided by now, so a refusal, the budget included, or an error is said and leaves the run as it ended.
    Two things still stop it: a safety stop, and a kept model that could not be served again."""
    try:
        refused = run.try_R("definitions")
    except Stop as stop:
        if stop.code != EXIT_BUDGET:
            raise
        refused = str(stop)
    except (Exception, SystemExit) as exc:  # noqa: BLE001 -- no proposal is worth a finished run's exit
        refused = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()
    if run.st().get("owed"):
        raise Stop(EXIT_REFUSED, "blocked", "the model with the kept edits could not be served again after the "
                                              "definitions were checked; serve it before another run")
    if refused:
        run.say(f"no definition proposed: {refused.splitlines()[0][:300]}")


def finish(run: Run, status: str, reason: str) -> tuple[Stop | None, list[str]]:
    """End the step, push the rows, build the recording. Each is tried; a
    refusal or a failed exit is said, never hidden. Returns the safety stop
    R end raised (a held-out golden read), which the run's exit then reports,
    and the verbs (push, publish-recording) that ran and exited nonzero, so
    the run exits nonzero and its caller can retry them."""
    breach, failed = None, []
    if run.st().get("step"):
        try:
            refused = run.try_R("end", *(["--status", status, "--reason", reason] if reason else []))
        except Stop as stop:  # a golden read: R end records it on the step and refuses, as it should
            refused, breach = str(stop), stop
        if refused:
            run.say(f"R end: {refused.splitlines()[0][:200]}")
    for verb, argv in (("push", []), ("publish-recording", (["--package", str(run.a.package)] if run.a.package else [])
                                      + (["--recording"] if run.a.recording else []))):
        if verb == "publish-recording" and not (run.a.package or os.environ.get("OPTIMIZE_PUBLISH")):
            continue
        try:
            rc = run.R(verb, *argv)
        except refusals.Refused as exc:
            # A refusal is a precondition said (no [storage], nothing to build): reported, not a failure to retry.
            run.say(f"R {verb}: {str(exc).splitlines()[0][:200]}")
            continue
        if rc:
            # It ran and failed (a loader that could not write): the caller retries it.
            run.say(f"R {verb}: exit {rc}")
            failed.append(verb)
    return breach, failed


def headline_of(run: Run) -> dict | None:
    """record.headline for the run as it ended; None when it cannot be read (a run that never measured)."""
    try:
        return record.headline(run.ns, run.st())
    except (SystemExit, OSError, ValueError, KeyError):
        return None


def optimize(a) -> int:
    record.use_default_agent(a)
    run = Run(a)
    target = a.target or record.model_setting(a.set_dir, "package")
    if not target:
        print("optimize: no target: --target <package>, or [model] package in eval.toml", file=sys.stderr)
        return EXIT_CANNOT
    try:
        # The budget and who conducts go on the run's own row, so a resume still has them.
        run.R("begin", "--task", "improve-quality", "--target", target, "--new",
              "--budget-usd", str(a.budget_usd), "--conductor", "optimize", "--objective", a.objective,
              *(["--skip-set-audit", a.skip_set_audit] if a.skip_set_audit else []))
    except Stop as stop:
        print(f"optimize: could not start: {stop}", file=sys.stderr)
        return EXIT_SAFETY
    except refusals.Refused as exc:
        print(f"optimize: could not start: {exc}", file=sys.stderr)
        return EXIT_CANNOT
    status, reason, code, refused = "done", "", EXIT_DONE, ""
    try:
        read_the_model(run)
        ck = check(run)
        repair_doubted(run, ck["a"] + ck["b"], "the judge doubted its golden in the baseline check")
        why_gate = judge_check(run)
        search_base(run)
        refused = candidates(run, why_gate)
        definitions(run)
        if refused:
            end_refused(run, refused)
    except Stop as stop:
        code, reason, status = stop.code, stop.reason, "stopped"
        run.say(f"stopped: {stop}")
    except SystemExit as exc:
        # A refusal no step here knows how to clear: said, and the run ends.
        code, reason, status = EXIT_REFUSED, "refused", "stopped"
        run.say(f"stopped on a refusal: {exc}")
    except Exception as exc:  # noqa: BLE001 -- an error nothing here expected: said whole, and the run still ends
        code, reason, status = EXIT_REFUSED, "crashed", "stopped"
        run.say(f"stopped on an error: {type(exc).__name__}: {exc}")
        traceback.print_exc()
    try:
        run.st()
    except refusals.Refused as exc:
        # Damaged since the run began: nothing can be ended or summed up from it. The run's rows are stored.
        print(f"optimize: stopped: {exc}", file=sys.stderr)
        return code if code == EXIT_SAFETY else EXIT_REFUSED
    breach, failed = finish(run, status, reason if status == "stopped" else "")
    if breach is not None:
        code, reason = breach.code, breach.reason
    elif failed and code == EXIT_DONE:
        # The run reached its end, but what it was asked to leave behind is not all there: exit so the
        # caller retries the push or the recording.
        code, reason = EXIT_REFUSED, f"{failed[0].replace('-', '_')}_failed"
    st = run.st()
    summary = {"workflow": st.get("workflow"), "objective": record.objective_of(st), "exit": code,
               "reason": reason or None,
               # What R refused to open, when that ended the candidates or left none: said on a run that ends well too.
               "refused": refused or None,
               "spent_usd": record.spent_usd(run.ns, st),
               "candidates": {c["id"]: c.get("last") for c in st.cands().values()},
               # Kept at search, and no answer check decided them before the run stopped: not in the model.
               "unchecked": record.confirm_due(st),
               "standing": record.standing_now(run.ns, run.st()),
               # The two numbers the run is read by, at its start and at its end: right answers, and the
               # questions the first search found.
               "headline": headline_of(run),
               # Proposed, never part of the numbers above, and in no file of the model (R definitions).
               "definitions": {k: [p["term"] for p in (st.get("definitions") or {}).get(k) or []]
                               for k in ("proposed", "open", "failed")}}
    (a.out / "optimize.json").write_text(json.dumps({**summary, "log": run.log}, indent=1))
    print(json.dumps(summary))
    return code


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["agent"]:
        return agent_main(argv[1:])
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, required=True)
    ap.add_argument("--budget-usd", type=float, required=True, help="what the whole run may spend")
    ap.add_argument("--out", type=pathlib.Path, default=None, help="R's state folder; default <workdir>/opt")
    ap.add_argument("--workdir", type=pathlib.Path, default=None)
    ap.add_argument("--env-file", type=pathlib.Path, default=pathlib.Path("/tmp/eval-env.sh"))
    ap.add_argument("--target", default=None, help="default eval.toml's [model] package")
    ap.add_argument("--max-candidates", type=int, default=loop_rules.MAX_CANDIDATES)
    ap.add_argument("--objective", choices=tuple(loop_rules.RUN_OBJECTIVES), default=loop_rules.DEFAULT_OBJECTIVE,
                    help="what the run works for (R begin's option, passed on)")
    ap.add_argument("--package", type=pathlib.Path, default=None,
                    help="the history package's editable copy: R publish-recording builds the app there")
    ap.add_argument("--recording", action="store_true", help="build the app as a recording")
    ap.add_argument("--skip-set-audit", default="", metavar="WHY",
                    help="run on a set the audit found gaps in, for this reason (R begin's option, passed on)")
    a = ap.parse_args(argv)
    if a.out is None:
        a.out = record.workdir(argparse.Namespace(workdir=a.workdir, set_dir=a.set_dir)) / "opt"
    a.out.mkdir(parents=True, exist_ok=True)
    try:
        # Its whole length, not each R command's alone: another command in between would change the run under it.
        with record.hold_all(a.out, "eval.py optimize"):
            return optimize(a)
    except run_state.Busy as busy:
        why, fix = record.busy_words(busy, "eval.py optimize")
        print(f"optimize: could not start: {why}\nFix: {fix}", file=sys.stderr)
        return EXIT_CANNOT
    except refusals.NoDuckDB as exc:  # its own exit code would be 1, a safety stop's
        print(f"optimize: stopped: {exc}", file=sys.stderr)
        return EXIT_REFUSED


# ---------------------------------------------------------------- the default agent
# `python3 optimize.py agent --role conductor|repair --request R --response P --transcript T`:
# what `eval.py optimize` and `R decide` call for judgement when no other agent
# is set. It starts one agent through agent_harness.spawn_agent, as every other
# role is started: the files agent_harness.ROLE_FILES lists for it, the tools
# AGENT_ROLES gives it, and no MCP server or skill the folder happens to hold.
# It saves the session's stream as the transcript (the golden audit reads a
# conductor's), and writes the last JSON object of its reply to the response,
# with the session's cost as `cost_usd`. `--model` in $OPTIMIZE_CLAUDE_FLAGS
# picks the model; any other flag there is named and not used. The conductor
# never opens a run's files or held-out/: the request already holds `R show`.

import agent_harness  # noqa: E402

# The installed eval-loop files, as the prompts name them (agent_harness.SKILLS_DIR).
SKILL = f"{agent_harness.SKILLS_DIR}/eval-loop"
TRUTH_QUERY = HERE / "truth_query.py"
# The model when $OPTIMIZE_CLAUDE_FLAGS names none: the improver's default.
AGENT_MODEL = "opus"

# Each role's rules are in the file its prompt names (reference/roles.md); the
# prompt gives the case, the reply's shape and the pointer.
RULES = ("The files you may never open are in {skill}/workflows/concepts.md, \"Who reads which golden\": "
         "the golden audit voids the run if you open one. Take what you need from the request below.")

PROMPTS = {
    ("conductor", "candidate"): (
        "You are the unattended conductor of an improve-quality run of the eval loop. Do steps 2.1 and 2.3 of "
        "{skill}/workflows/improve-quality.md, as its paragraph on an unattended conductor says, and edit the "
        "model's files in {repo}. The request below holds `R show`: each check's scores per group, each "
        "working question's verdicts, the failure clusters, and every candidate so far with its notes. "
        "`refused`, when the request holds it, is why R did not open your last edit: answer it, or stop. "
        "{rules} Reply with this JSON object, last, and not eval-improve's report: "
        '{{"action": "edit", "targets": [...], "title": "...", "what": "...", "kind": "<describe|structure|'
        'define|curate|index>", "attested_by": "<a define edit only: a convention id of the set>"}}, or '
        '{{"action": "stop", "why": "..."}} when nothing is worth trying. Every edit states its kind '
        '({skill}/reference/framework.md, "The kinds of edit"); a define edit rests on a convention of the '
        'set, and a script refuses any other source. A term no convention defines is left as it is: the run '
        'proposes a definition for it at the end, for a person to approve. Make an edit of another kind, or stop. The request names the run\'s phase. '
        'In the search phase the goal is that the first search finds every working question. The request\'s '
        '`aim` names the questions to aim at now: they share one cause, and it names that cause, the kinds of '
        'edit that act on it and what moves it; `not_found_first` lists every question the first search did not '
        'find, with its cause, the row of the server\'s trace that shows it, and its state; `untried_wrong` names those '
        'answered wrongly that no search change has aimed at: try each, or say in "why" for each, by id, why not. Make the generic '
        'fix for that cause ({skill}/../eval-improve/SKILL.md, "The fix for each cause of a search miss"), with '
        'those questions as targets. The loop does not invent a business meaning: a fix that needs one nobody '
        'wrote down is a define edit, which needs a convention of the set; with none, leave the question and say why. A '
        'question whose edit was dropped stays open, so try it another way; mark an edit the search check '
        'cannot see with "search": false and "why_no_search": "...", and it is held for the '
        'answer phase; "stop" there ends the search phase, and its "why" is stored as the reason the questions '
        'still not found are left. In the answer phase, the edits that need an answer '
        'run, the request\'s `held` edits among them (`git apply` its `patch` where it names one, or make it again by '
        'hand; one named in `untried` had no answer run and aims at a question still wrong: make it now, or stop and say '
        'in "why" for each why not): in a first round, one edit with the fix for every failing '
        'question you can name a cause for, a target per question. Describe a field you add in the words the '
        'failing answers searched with: before any answer is paid for, a script sends those searches to your '
        'edit, and an edit whose new field they do not return is undone, with the field named in its note.'),
    ("conductor", "explain"): (
        "The keep rule asks for your judgement on candidate {candidate} of an eval-loop run. Decide as "
        "{skill}/reference/keep-rule.md, section \"When it asks for your judgement\", says. The keep rule's "
        "message: {message}. {rules} "
        'Reply with one JSON object, last: {{"explain": "<what changed in behaviour, and why the gains '
        'outweigh the losses>"}}, or {{"reject": true, "why": "..."}}.'),
    ("conductor", "define"): (
        "Every decision of an eval-loop run is made. Its questions use terms nobody has defined, and a person "
        "will read what you propose for each in a pull request. Follow {skill}/../eval-improve/SKILL.md, "
        "\"Propose a definition for a person\", for every term in the request below. The working folder holds "
        "the package's files, to read; you edit nothing. {rules} Reply with one JSON object, last: "
        '{{"terms": [{{"term": "...", "rule": "...", "readings": ["..."], "evidence": [{{"kind": "docs|query|'
        'field|data", "where": "<the file; the query\'s id; source.field; the query you ran>", "says": "<for docs, '
        'the words of the file, copied exactly>"}}], "edit": [{{"file": "...", "old": "<text the file has once>", '
        '"new": "<that text with the definition added>"}}]}}, or {{"term": "...", "readings": ["..."], '
        '"question": "<what to ask a person>"}}]}}.'),
    ("repair", ""): (
        "You are the repair agent of an eval-loop run: follow {skill}/reference/repair-agent.md for question "
        "{qid} of the set {set}; the judge doubted its golden ({why}). R started you. Do not run R repair "
        "yourself. Run each truth query with `python3 {truth_query} '<query>'`. Reply with one "
        'JSON object, last: {{"outcome": "repaired", "golden": {{...}}, "record": {{"truthQuery": "...", '
        '"truthRows": [...], "independent": {{"saw": ["question", "tables"], "query": "...", "rows": [...]}}, '
        '"direct": {{"query": "...", "rows": [...]}}}}, "needs": "<the entity ids the new golden needs, joined by '
        'a comma; none when it needs no field; leave it out only when the needs are still right>", '
        '"reason": "<one paragraph>"}}, or {{"outcome": "hold", '
        '"reason": "..."}}, or {{"outcome": "nothing", "reason": "..."}}.'),
}


def prompt(role: str, req: dict) -> str:
    key = (role, req.get("task") or "") if role == "conductor" else (role, "")
    fields = {"skill": SKILL, "rules": RULES.format(skill=SKILL), "repo": req.get("repo") or "the model repo",
              "truth_query": TRUTH_QUERY, **req}
    if key == ("conductor", "define"):
        # The folders of the set and its runs are not this agent's to know.
        req = {k: v for k, v in req.items() if k not in ("set", "out", "workdir", "files")}
    body = PROMPTS[key].format(**{k: v for k, v in fields.items() if isinstance(v, (str, int, float, pathlib.Path))},
                               **{k: "" for k in ("candidate", "message", "qid", "set", "why") if k not in fields})
    return body + "\n\nThe request:\n" + json.dumps(req, indent=1, default=str)[:60000]


# What each role holds besides its files. The edit conductor edits the model
# repo and checks claims on the model server; the explainer judges from the
# request alone; the repair agent reads the set and the runs, queries the truth
# model through truth_query.py, and starts its own independent deriver
# (reference/repair-agent.md step 4.1), so it alone may hold a sub-agent.
MODEL_TOOLS = tuple(f"mcp__publisher__{t}" for t in
                    ("get_context", "execute_query", "compile_model", "reload_package", "get_status"))
DEFINE_TOOLS = tuple(f"mcp__publisher__{t}" for t in ("get_context", "execute_query", "compile_model"))
AGENT_ROLES = {
    ("conductor", "candidate"): "conductor-edit",
    ("conductor", "explain"): "conductor-explain",
    ("conductor", "define"): "conductor-define",
    ("repair", ""): "repair",
}


def agent_model(flags: str) -> tuple[str, list[str]]:
    """The model `--model` names in $OPTIMIZE_CLAUDE_FLAGS (AGENT_MODEL when
    none), and the flags left over, which spawn_agent does not take."""
    words, model, rest = shlex.split(flags or ""), AGENT_MODEL, []
    i = 0
    while i < len(words):
        if words[i] == "--model" and i + 1 < len(words):
            model, i = words[i + 1], i + 2
        elif words[i].startswith("--model="):
            model, i = words[i].split("=", 1)[1], i + 1
        else:
            rest.append(words[i])
            i += 1
    return model, rest


def agent_spec(role: str, req: dict) -> dict:
    """spawn_agent's arguments for one role, from the request."""
    set_dir = pathlib.Path(req["set"]) if req.get("set") else None
    if role == "conductor-edit":
        import config
        repo = pathlib.Path(req["repo"]) if req.get("repo") else None
        return {"mcp_url": config.load(set_dir).model_mcp_url() if set_dir else None,
                "tools": (*MODEL_TOOLS, "Read", "Edit", "Write", "Grep", "Glob"),
                "blocked": agent_harness.NO_SHELL, "cwd": repo if repo and repo.is_dir() else None}
    if role == "conductor-explain":
        return {"mcp_url": None, "tools": (), "blocked": (*agent_harness.NO_EDITS, *agent_harness.NO_SHELL)}
    if role == "conductor-define":
        import config
        import read_model
        url = config.load(set_dir).model_mcp_url() if set_dir else None
        # It reads the copy it is started in and asks the model server, and holds no tool that changes a
        # thing. Read is left out of `tools`, so a read outside that copy is refused.
        return {"mcp_url": url, "tools": DEFINE_TOOLS, "builtins": read_model.BUILTINS,
                "cwd": pathlib.Path(req["files"]),
                "blocked": (*agent_harness.NO_EDITS, *agent_harness.NO_SHELL,
                            *read_model.mcp_denied(url, DEFINE_TOOLS))}
    dirs = [pathlib.Path(d) for d in (req.get("set"), req.get("workdir")) if d]
    return {"mcp_url": None, "tools": ("Read", "Grep", "Glob", f"Bash(python3 {TRUTH_QUERY}:*)"),
            "blocked": agent_harness.NO_EDITS, "add_dirs": [d for d in dirs if d.is_dir()],
            "subagents": True}


def agent_main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="optimize.py agent", description="the default agent, through spawn_agent")
    ap.add_argument("--role", required=True, choices=("conductor", "repair"))
    ap.add_argument("--request", type=pathlib.Path, required=True)
    ap.add_argument("--response", type=pathlib.Path, required=True)
    ap.add_argument("--transcript", type=pathlib.Path, required=True)
    a = ap.parse_args(argv)
    req = json.loads(a.request.read_text())
    role = AGENT_ROLES[(a.role, req.get("task") or "") if a.role == "conductor" else (a.role, "")]
    model, ignored = agent_model(os.environ.get("OPTIMIZE_CLAUDE_FLAGS", ""))
    if ignored:
        print(f"optimize.py agent: $OPTIMIZE_CLAUDE_FLAGS {' '.join(ignored)} not used: an agent takes its "
              f"tools from optimize.AGENT_ROLES and only --model from the flags", file=sys.stderr)
    r = agent_harness.spawn_agent(prompt(a.role, req), skills=[], files=agent_harness.role_files(role),
                                  skills_root=agent_harness.skills_roots(), model=model,
                                  save_transcript=a.transcript, **agent_spec(role, req))
    got = r.json if isinstance(r.json, dict) else {}
    a.response.write_text(json.dumps({**got, "cost_usd": r.cost_usd,
                                      "cost_estimated_usd": r.cost_estimated_usd}))
    return 0 if got else 1


if __name__ == "__main__":
    sys.exit(main())
