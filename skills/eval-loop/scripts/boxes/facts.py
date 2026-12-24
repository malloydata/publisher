"""The stored facts: every number or state a reader needs that is worked out from other stored rows.

Each fact is a column on the row of the box that owns it (COLUMNS), worked out by one rule of that box
(RULES names the rule and its version, and each row says so in `fact_rules`). `derive` makes all of them
from a record's stored rows and changes nothing; record.py's `fill_facts` writes them. R fills them after
every command that stores a row (record.write_facts), and fill_facts.py fills them for a stored record: a
rule that changed is run again from what is stored, and the row then says the new version.

A fact is keyed on names the run gave (a run's label, a check's number, a candidate's id), never on a
Measurement's id: that id holds the time the run was recorded, so it changes when R records the same
run again. Stdlib only, and no import of record.py: `derive` is handed a reader.

A `case` or a `golden` row holds no fact. The set seals each by its content (`content_sha`), and a run
stores which content it measured: a column filled later would change what was sealed. A golden's status
after its newest review is golden_rules.effective_status, read where it is needed."""
from __future__ import annotations

import json
import re
from typing import Any, Callable, Iterable

from boxes import (compare_rules, decide_rules, loop_rules, measure_rules, pin_rules, propose_rules, score_replay,
                   score_rules, search_loop)

# An option's writer's status codes (candidate.status, outcome_reason, undecided, confirm_run_id), stored with the
# option so a page of one option or one query says the writer's status from the row it reads.
OPTION_WRITER_STATUS = ("candidate_status", "candidate_reason", "candidate_undecided", "candidate_confirm_run_id")

# table -> the columns the facts add: (name, type, the rule that makes it, the rule's version).
COLUMNS: dict[str, list[tuple[str, str, str, int]]] = {
    "measurement": [
        ("made_by", "varchar", "measure_rules.made_by", measure_rules.MADE_BY_VERSION),
        ("voided", "boolean", "measure_rules.voided_measurements", measure_rules.MEASUREMENT_VOID_VERSION),
        ("usable", "boolean", "measure_rules.usable_replay", measure_rules.USABLE_REPLAY_VERSION),
        ("try_key", "varchar", "measure_rules.try_key", measure_rules.TRY_VERSION),
        ("scorecard_id", "varchar", "measure_rules.run_scorecard", measure_rules.RUN_SCORECARD_VERSION),
        ("routes_id", "varchar", "pin_rules.routes_read", pin_rules.ROUTES_OF_VERSION),
        ("in_use", "boolean", "decide_rules.measured_change", decide_rules.MEASURED_CHANGE_VERSION),
        ("change_n", "integer", "decide_rules.measured_change", decide_rules.MEASURED_CHANGE_VERSION),
        ("facts_pending", "boolean", "facts.CROSS_RUN", 1),
        ("search_state", "varchar", "search_loop.check_states", search_loop.CHECK_STATE_VERSION),
        ("search_comparison_id", "varchar", "search_loop.check_states", search_loop.CHECK_STATE_VERSION),
        ("search_decision_id", "varchar", "search_loop.check_states", search_loop.CHECK_STATE_VERSION),
        ("search_answer_checked", "boolean", "search_loop.check_states", search_loop.CHECK_STATE_VERSION),
        *[(f"search_{c}", "boolean", "search_loop.check_places", search_loop.CHECK_PLACE_VERSION)
          for c in ("in_use", "replaced", "compared", "first_compared", "latest_compared", "current")]],
    "scorecard": [
        *[(c, "integer", "score_rules.search_split", score_rules.SEARCH_SPLIT_VERSION)
          for c in ("passed", "scored", "unsure", *score_rules.SEARCH_SPLIT_GROUPS, "not_checkable", "not_scored",
                    "nothing_right", "nothing_wrong", "nothing_neither")],
        *[(c, "double", "score_replay.totals", score_replay.TOTALS_VERSION) for c in ("p50_ms", "p95_ms", "total_ms")],
        ("share_instant", "double", "measure_rules.replay_shares", measure_rules.REPLAY_SHARES_VERSION),
        ("share_slow", "double", "measure_rules.replay_shares", measure_rules.REPLAY_SHARES_VERSION),
        ("working_items", "integer", "search_loop.working_found", search_loop.WORKING_FOUND_VERSION),
        ("working_found", "integer", "search_loop.working_found", search_loop.WORKING_FOUND_VERSION)],
    "verdict": [
        ("outcome_now", "varchar", "score_rules.outcome_now", score_rules.OUTCOME_NOW_VERSION),
        ("overridden_by", "varchar", "score_rules.outcome_now", score_rules.OUTCOME_NOW_VERSION)],
    "check": [
        *[(c, "integer", "compare_rules.check_reading", compare_rules.CHECK_READING_VERSION)
          for c in ("right_every", "right_some", "right_none", "no_reading")],
        ("recent_n", "integer", "score_rules.recently_asked", score_rules.RECENTLY_ASKED_VERSION),
        ("recent_passed", "integer", "score_rules.recently_asked", score_rules.RECENTLY_ASKED_VERSION),
        ("recent_low", "double", "score_rules.recently_asked", score_rules.RECENTLY_ASKED_VERSION),
        ("recent_high", "double", "score_rules.recently_asked", score_rules.RECENTLY_ASKED_VERSION)],
    "candidate": [
        ("status", "varchar", "decide_rules.standing", decide_rules.CANDIDATE_STANDING_VERSION),
        ("kept", "boolean", "decide_rules.standing", decide_rules.CANDIDATE_STANDING_VERSION),
        ("last_event", "varchar", "decide_rules.newest_event", decide_rules.NEWEST_EVENT_VERSION),
        ("last_reason", "varchar", "decide_rules.newest_event", decide_rules.NEWEST_EVENT_VERSION),
        ("tried_at", "timestamp", "decide_rules.kept_changes", decide_rules.KEPT_CHANGES_VERSION),
        ("kept_at", "timestamp", "decide_rules.kept_changes", decide_rules.KEPT_CHANGES_VERSION),
        ("change_n", "integer", "decide_rules.kept_changes", decide_rules.KEPT_CHANGES_VERSION),
        ("effect_kind", "varchar", "decide_rules.quality_effect", decide_rules.EFFECT_VERSION),  # or predicted_effect
        ("effect_before", "double", "decide_rules.quality_effect", decide_rules.EFFECT_VERSION),
        ("effect_before_of", "integer", "decide_rules.quality_effect", decide_rules.EFFECT_VERSION),
        ("effect_after", "double", "decide_rules.quality_effect", decide_rules.EFFECT_VERSION),
        ("effect_after_of", "integer", "decide_rules.quality_effect", decide_rules.EFFECT_VERSION),
        *[(c, "boolean" if c == "screened_on_focus" else "double" if c.endswith("_per_answer") else "integer",
           "decide_rules.tries_side_by_side", decide_rules.SIDE_BY_SIDE_VERSION) for c in decide_rules.SIDE_BY_SIDE],
        ("confirm_run_id", "varchar", "decide_rules.latest_confirm", decide_rules.LATEST_CONFIRM_VERSION),
        ("baseline_run_id", "varchar", "decide_rules.side_baseline", decide_rules.LATEST_CONFIRM_VERSION),
        ("baseline_basis", "varchar", "decide_rules.side_baseline", decide_rules.LATEST_CONFIRM_VERSION),
        *[(c, t, "decide_rules.candidate_life", decide_rules.CANDIDATE_LIFE_VERSION) for c, t in (
            ("outcome_reason", "varchar"), ("predicted_metric", "varchar"), ("predicted_before", "double"),
            ("predicted_after", "double"), ("predicted_basis", "varchar"), ("pr_number", "integer"),
            ("pr_url", "varchar"), ("version", "varchar"), ("last_event_at", "timestamp"))],
        ("kind_n", "integer", "decide_rules.kind_numbers", decide_rules.KIND_NUMBER_VERSION),
        ("undecided", "boolean", "decide_rules.left_undecided", decide_rules.CANDIDATE_LIFE_VERSION)],
    "model_edit": [("undone_by", "varchar", "propose_rules.undone_by", propose_rules.UNDONE_BY_VERSION)],
    "option": [
        ("candidate_id", "varchar", "propose_rules.option_writers", propose_rules.OPTION_WRITER_VERSION),
        ("candidates", "integer", "propose_rules.option_writers", propose_rules.OPTION_WRITER_VERSION),
        ("shown", "boolean", "propose_rules.shown_simulation", propose_rules.OPTION_WRITER_VERSION),
        # The writer's own status codes, as its candidate row stores them: the app says them (candidateWords).
        *[(c, "boolean" if c == "candidate_undecided" else "varchar", "propose_rules.option_writers",
           propose_rules.OPTION_WRITER_VERSION) for c in OPTION_WRITER_STATUS]],
    "step": [("reading", "varchar", "loop_rules.step_readings", loop_rules.STEP_READING_VERSION),
             ("lost_at", "timestamp", "loop_rules.step_deadlines", loop_rules.STEP_DEADLINE_VERSION)],
    "workflow": [
        ("ended_at", "timestamp", "loop_rules.run_ended_at", loop_rules.RUN_ENDED_VERSION),
        ("facts_pending", "boolean", "facts.CROSS_RUN", 1),
        ("last_activity_at", "timestamp", "loop_rules.run_last_activity", loop_rules.RUN_LAST_ACTIVITY_VERSION),
        ("running_until", "timestamp", "loop_rules.step_deadlines", loop_rules.STEP_DEADLINE_VERSION),
        ("stop_reason", "varchar", "loop_rules.run_stop_reason", loop_rules.RUN_STOP_VERSION),
        *[(c, "varchar" if c == "latency_run_id" else "double" if c.endswith("_ms") else "integer",
           "loop_rules.run_numbers", loop_rules.RUN_NUMBERS_VERSION)
          for c in ("quality_right_every", "quality_right_some", "quality_low", "quality_high", "quality_out_of",
                    "baseline_right_every", "baseline_right_some", "baseline_low", "baseline_high", "baseline_out_of",
                    "baseline_valid", "baseline_checks", "checks_valid", "checks_invalid", "checks_unverified",
                    "checks_total", "latency_run_id", "latency_p50_ms", "latency_p95_ms", "latency_total_ms",
                    "steps_stopped", "steps_running", "workflows_done")]],
}
# The facts that span runs: each needs the target's other runs (the kept changes numbered across the target, the
# current and the first and latest compared search check, the recently asked window, the option a change wrote and
# the simulation shown). They are worked out only over the whole record: a hosted run's out folder holds its own
# run, so there they are left as stored and the run's row says so (`facts_pending`), never written wrong. They are
# filled by fill_facts.py over the whole record.
CROSS_RUN: dict[str, tuple[str, ...]] = {
    "candidate": ("change_n", "kept_at", "kind_n"),
    # routes_id spans runs only when it falls back to another run's routes: one the folder's Scorecard read itself is
    # written within the run (OWN_ROUTES).
    "measurement": ("change_n", "routes_id", "search_current", "search_first_compared", "search_latest_compared"),
    "check": ("recent_n", "recent_passed", "recent_low", "recent_high"),
    "option": ("candidate_id", "candidates", "shown", *OPTION_WRITER_STATUS),
}
PENDING = "pending"
# derive's list of the measurements whose routes_id is the Routes value their own Scorecard read, stored in the folder
# read: that fact needs no other run (pin_rules.routes_read), so within_run keeps it. Not a table.
OWN_ROUTES = "_own_routes"

# One row a question of a check: a table of its own, every column a fact.
# Keyed on the check (`check_key`: "<workflow_run_id>|<check_n>") and the question. A full quality measurement
# made outside any check is a check of its own, with one try: its `check_key` is its run's label (`run_id`),
# and check_n is empty.
CHECK_ITEM = ("check_item", ("check_key", "qid"),
              [("check_key", "varchar"), ("workflow_run_id", "varchar"), ("target", "varchar"), ("check_n", "integer"),
               ("qid", "varchar"), ("run_id", "varchar"),
               ("split", "varchar"), ("tries", "integer"), ("right_tries", "integer"), ("reading", "varchar")])
CHECK_ITEM_RULE = ("compare_rules.check_reading", compare_rules.CHECK_READING_VERSION)
# One row a change and a question whose routes were written again for its edit: the Routes value its page reads
# (pin_rules.change_routes). A kind of row in the check_item table, every column a fact. The rule reads only the
# routes the change's own workflow run stored or read, so a folder of that run and the whole record give the same
# answer.
CANDIDATE_ROUTE = ("candidate_route", ("candidate_id", "qid"),
                   [("candidate_id", "varchar"), ("workflow_run_id", "varchar"), ("target", "varchar"),
                    ("qid", "varchar"), ("routes_id", "varchar")])
CANDIDATE_ROUTE_RULE = ("pin_rules.change_routes", pin_rules.CHANGE_ROUTES_VERSION)
# The kinds of row whose every column is a fact, and the rule that makes each.
ITEM_KINDS = {CHECK_ITEM[0]: (CHECK_ITEM, CHECK_ITEM_RULE), CANDIDATE_ROUTE[0]: (CANDIDATE_ROUTE, CANDIDATE_ROUTE_RULE)}
FACT_RULES = "fact_rules"


def rules_of(table: str, whole: bool = True, written: Iterable[str] = ()) -> str:
    """What a row's `fact_rules` says: each rule that made one of its facts, with its version. Without the whole
    record, a rule that made a fact spanning runs (CROSS_RUN) reads `<rule>=pending`: that fact was not written.
    `written`: the row's facts that were written all the same (a routes_id its own Scorecard read, OWN_ROUTES), so
    their rule reads its version."""
    if table in ITEM_KINDS:
        rule, version = ITEM_KINDS[table][1]
        return f"{rule}={version}"
    cross = set(CROSS_RUN.get(table, ())) - set(written) if not whole else set()
    pending = {rule for c, _, rule, _ in COLUMNS[table] if c in cross}
    return ",".join(sorted({f"{rule}={PENDING}" if rule in pending else f"{rule}={v}" for _, _, rule, v in COLUMNS[table]}))


def within_run(got: dict[str, dict[tuple, dict[str, Any]]]) -> dict[str, dict[tuple, dict[str, Any]]]:
    """`derive`'s facts with those that span runs taken out (CROSS_RUN), and each run's row, and each
    measurement that had one of them, marked `facts_pending`: what may be written from a folder that holds only
    some of the target's runs. A reader says a pending fact is not known yet; it never reads the empty column as
    a value."""
    own = got.get(OWN_ROUTES) or {}
    out = {t: {k: {c: v for c, v in cols.items() if c not in CROSS_RUN.get(t, ())} for k, cols in rows.items()}
           for t, rows in got.items() if t != OWN_ROUTES}
    for cols in out.get("workflow", {}).values():
        cols["facts_pending"] = True
    for k, cols in got.get("measurement", {}).items():
        if k in own:
            out["measurement"][k]["routes_id"] = cols.get("routes_id")
        out["measurement"][k]["facts_pending"] = any(
            c in CROSS_RUN["measurement"] and not (c == "routes_id" and k in own) for c in cols)
    return out


def yes(v: Any) -> bool:
    return v in (True, "true", "True", "1", 1)


def num(v: Any) -> float | None:
    return None if v in (None, "") else float(v)


def derive(read: Callable[[str], list[dict[str, Any]]], now: str | None = None) -> dict[str, dict[tuple, dict[str, Any]]]:
    """Every fact of a record, from its stored rows: table -> the row's key -> its fact columns. `read`
    gives a table's stored rows (record_io.read_rows). `now` is the time to read an unfinished step at."""
    out: dict[str, dict[tuple, dict[str, Any]]] = {t: {} for t in (*COLUMNS, *ITEM_KINDS, OWN_ROUTES)}

    def put(table: str, key: tuple, **cols: Any) -> None:
        out[table].setdefault(key, {}).update(cols)
    meas = read("measurement")
    by_run = {m["run_id"]: m for m in meas}
    cards = sorted(read("scorecard"), key=lambda s: (s.get("at") or "", s["scorecard_id"]))
    cards_of: dict[str, list[dict[str, Any]]] = {}
    for s in cards:
        cards_of.setdefault(s["measurement_id"], []).append(s)
    routes = read("routes")
    totals = {s["scorecard_id"]: json.loads(s.get("totals_json") or "{}") for s in cards if s.get("instrument") == "replay"}

    # The run: each step as a reader takes it, and when the run's last step ended.
    steps: dict[str, list[dict[str, Any]]] = {}
    for r in read("step"):
        steps.setdefault(r["workflow_run_id"], []).append(r)
    ended = {wf: loop_rules.run_ended_at(rows) for wf, rows in steps.items()}
    for wf, rows in steps.items():
        lost_at = loop_rules.step_deadlines(rows)
        for seq, reading in loop_rules.step_readings(rows, now).items():
            put("step", (wf, str(seq), "started"), reading=reading, lost_at=lost_at.get(seq))

    # Measure: whose row it is, voided, the Scorecard that counts, and a replay that measured something.
    voided = measure_rules.voided_measurements(read("measurement_void"))
    items: dict[str, list[dict[str, Any]]] = {}
    for it in read("measurement_item"):
        if it.get("median_ms") not in (None, ""):
            items.setdefault(it["run_id"], []).append(it)
    # Each question a Scorecard scored, and each a Routes value was checked for: what it asks, and its golden.
    asks_of = {(x["workload_id"], x["qid"]): pin_rules.asked(json.loads(x["item_json"]))
               for x in read("workload_item") if x.get("item_json")}
    wl_of = {**{c["scorecard_id"]: c.get("workload_id") for c in cards},
             **{r["routes_id"]: r.get("workload_id") for r in routes}}
    by_question: dict[str, dict[str, tuple[str, str]]] = {}
    for vid, x in [*((v["scorecard_id"], v) for v in read("verdict")), *((x["routes_id"], x) for x in read("route"))]:
        by_question.setdefault(vid, {})[x["qid"]] = (asks_of.get((wl_of.get(vid), x["qid"]), ""), x.get("golden_sha") or "")
    made, card_of, usable = {}, {}, {}
    for m in meas:
        r = m["run_id"]
        made[r] = "box" if m.get("made_by") == "box" else measure_rules.made_by(
            r, m.get("measurement_id"), m.get("started_at"), ended.get(m.get("workflow_run_id") or ""))
        card = measure_rules.run_scorecard(r, m.get("measurement_id"), cards_of.get(m.get("measurement_id") or "", []))
        card_of[r] = card["scorecard_id"] if card else None
        p50 = (totals.get(card_of[r] or "") or {}).get("p50_ms")
        usable[r] = measure_rules.usable_replay(m.get("kind"), m.get("status"), p50, r in voided)
        read_routes = pin_rules.routes_read(card.get("routes_id"), card.get("subject_id"), routes,
                                            by_question.get(card["scorecard_id"], {}), by_question) if card else None
        if read_routes and card and read_routes == card.get("routes_id"):
            out[OWN_ROUTES][(r,)] = {}
        put("measurement", (r,), made_by=made[r], voided=r in voided, scorecard_id=card_of[r], facts_pending=False,
            routes_id=read_routes,
            usable=usable[r] if m.get("kind") == "latency" else None,
            try_key=measure_rules.try_key(m.get("workflow_run_id"), m.get("check_n"), m.get("side"), r))
    own = {r for r, m in by_run.items() if made[r] == "run" and r not in voided
           and measure_rules.loop_measurement(m.get("kind"), m.get("instrument"), r, m.get("measurement_id"))}

    # Score: each answer after a person's override, an answer run's counts, a replay's times and shares.
    # A verdict is a run's attempt 0 (each try is a run of its own): an override of another attempt is not its.
    over = {(o["run_id"], o["qid"]): o for o in read("answer_override") if str(o.get("attempt") or "0") in ("0", "0.0")}
    run_of_card = {c: r for r, c in card_of.items() if c}
    answers: dict[str, dict[str, dict[str, Any]]] = {}
    for v in read("verdict"):
        if v.get("instrument") not in ("answer", "", None):
            continue
        r = run_of_card.get(v["scorecard_id"])
        o = over.get((r, v["qid"])) if r else None
        a = score_rules.outcome_now({**v, "counts": None if v.get("counts") in (None, "") else yes(v["counts"])}, o)
        put("verdict", (v["scorecard_id"], v["qid"]), outcome_now=a["outcome"], overridden_by=a["overridden_by"])
        if r:
            # The try's outcome is the person's when their override applies (it states one), else the judges'.
            said = bool(o and o.get("outcome"))
            answers.setdefault(r, {})[v["qid"]] = {
                **a, "retrieval": v.get("retrieval"), "split": v.get("split"),
                "try_outcome": (o.get("try_outcome") or score_rules.person_outcome(o["outcome"])[1]) if said
                else v.get("try_outcome")}
    for r, qs in answers.items():
        n = score_rules.search_split(qs.values())
        put("scorecard", (card_of[r],), **{c: n[c] for c, _, rule, _ in COLUMNS["scorecard"] if rule.endswith("search_split")})
    replay = {}
    for r, m in by_run.items():
        t = totals.get(card_of[r] or "")
        if t is None or made[r] == "box":
            continue
        shares = measure_rules.replay_shares({"median_ms": num(i["median_ms"]), "count": num(i.get("times_run")) or 1}
                                             for i in items.get(r, []))
        replay[r] = {"run_id": r, "started_at": m.get("started_at"), "p50_ms": t.get("p50_ms"), "p95_ms": t.get("p95_ms"),
                     "total_ms": t.get("total_ms"), "usable": usable[r],
                     "from_storage": sum(1 for i in items.get(r, []) if re.search("storage|database|extract", i.get("served_from") or ""))}
        if card_of[r]:
            put("scorecard", (card_of[r],), p50_ms=t.get("p50_ms"), p95_ms=t.get("p95_ms"), total_ms=t.get("total_ms"), **shares)

    # Decide: where each change stands, and the kept ones numbered across each target.
    events: dict[str, list[dict[str, Any]]] = {}
    for e in sorted(read("candidate_event"), key=decide_rules.event_order):
        if e["event"] in decide_rules.SERVE_EVENTS:
            continue
        events.setdefault(e["candidate_id"], []).append(e)
    cands = {c["candidate_id"]: c for c in read("candidate")}
    kept_by_target: dict[str, list[dict[str, Any]]] = {}
    for target in {c.get("target") or "" for c in cands.values()}:
        mine = [e for cid, es in events.items() for e in es if (cands.get(cid) or {}).get("target", "") == target]
        kept_by_target[target] = decide_rules.kept_changes(mine)
    kept = {k["candidate_id"]: k for ks in kept_by_target.values() for k in ks}
    running = {wf: sum(1 for x in loop_rules.step_readings(rows, now).values() if x == "running")
               for wf, rows in steps.items()}
    for cid, c in cands.items():
        es = events.get(cid) or []
        k = kept.get(cid) or {}
        status = decide_rules.standing(e["event"] for e in es) if es else None
        newest = decide_rules.newest_event(es)
        put("candidate", (cid,), status=status, kept=status in decide_rules.KEPT_STATES,
            last_event=newest and newest["event"], last_reason=(newest and newest.get("reason")) or None,
            tried_at=str(es[0]["at"]) if es else None, kept_at=k.get("kept_at"), change_n=k.get("change_n"),
            undecided=decide_rules.left_undecided(status, running.get(c.get("workflow_run_id") or "", 0)),
            **decide_rules.candidate_life(es))
    # Each change's number among its target's changes of its kind: only the changes the history shows (a box's
    # candidate, which names its base Subject, once a run of it is linked).
    linked = {cr["candidate_id"] for cr in read("candidate_run")}
    shown = [c for c in cands.values() if not (c.get("base_subject_id") or "") or c["candidate_id"] in linked]
    for cid, n in decide_rules.kind_numbers(shown).items():
        put("candidate", (cid,), kind_n=n)

    # Whether each measurement measured the model people use (its role, and whether its change was kept): a
    # fact of every row, voided or not. Which kept change's model it was: the loop's own measurements only.
    for r, m in by_run.items():
        put("measurement", (r,), in_use=decide_rules.measures_model_in_use(
            m.get("role"), m.get("candidate_id"), m.get("candidate_id") in kept))
    # Each target's kept changes' models: the loop's own measurements of each kept change, once a target.
    measured_of: dict[str, list[dict[str, Any]]] = {}
    for y in sorted(own):
        x = by_run[y]
        if x.get("role") in ("candidate", "confirm") and x.get("candidate_id"):
            measured_of.setdefault(x["candidate_id"], []).append(x)
    models_of = {target: [{"change_n": k["change_n"], "package": x.get("package") or target,
                           "content_hash": x.get("content_hash"), "model_sha": x.get("model_sha")}
                          for k in ks for x in measured_of.get(k["candidate_id"], [])]
                 for target, ks in kept_by_target.items()}
    for r in own:
        m = by_run[r]
        target = m.get("target") or ""
        ks = kept_by_target.get(target) or []
        models = models_of.get(target) or []
        point = {"in_use": decide_rules.measures_model_in_use(m.get("role"), m.get("candidate_id"), m.get("candidate_id") in kept),
                 # A change's baseline measured the model before the change: it is not a measurement of it.
                 "candidate_id": m.get("candidate_id") if m.get("role") in ("candidate", "confirm") else "",
                 "package": m.get("package") or target,
                 "content_hash": m.get("content_hash"), "model_sha": m.get("model_sha"), "started_at": m.get("started_at")}
        put("measurement", (r,), in_use=point["in_use"], change_n=decide_rules.measured_change(point, ks, models))

    # Compare: each question across the tries of a check, and the check's counts.
    tries_of: dict[tuple[str, str], dict[str, list[str]]] = {}
    alone: dict[tuple[str, str], str] = {}   # a check of one measurement made outside any check -> its run
    for r in own:
        m = by_run[r]
        if m.get("kind") != "quality" or m.get("rerun") not in (None, "") or r not in answers:
            continue
        if m.get("check_n") not in (None, ""):
            tries_of.setdefault((m["workflow_run_id"], str(int(float(m["check_n"])))), {}).setdefault(
                out["measurement"][(r,)]["try_key"], []).append(r)
        elif m.get("selection") in (None, "", "all") and (m.get("status") or "complete") == "complete":
            alone[(m.get("workflow_run_id") or "", f"alone:{r}")] = r
            tries_of[(m.get("workflow_run_id") or "", f"alone:{r}")] = {r: [r]}
    # The questions each check took out of its counts: their golden went to review after the answers.
    aside: dict[str, set[str]] = {}
    for i in read("comparison_item"):
        if i.get("why") == compare_rules.GOLDEN_GONE:
            aside.setdefault(i["comparison_id"], set()).add(i["qid"])
    gone = {(c["workflow_run_id"], str(int(float(c["check_n"])))): aside.get(c.get("comparison_id") or "", set())
            for c in read("check")}
    check_counts: dict[tuple[str, str], dict[str, Any]] = {}
    results: dict[tuple[str, str], dict[str, dict[str, Any]]] = {}
    for (wf, n), tries in tries_of.items():
        merged = [{q: a for r in runs for q, a in answers[r].items()} for _, runs in sorted(tries.items())]
        count = {"right_every": 0, "right_some": 0, "right_none": 0, "no_reading": 0}
        for q in sorted({q for t in merged for q in t}):
            got = compare_rules.check_reading([t[q]["outcome"] if q in t else None for t in merged])
            split = next((t[q].get("split") for t in merged if q in t and t[q].get("split")), None)
            if q in gone.get((wf, n), ()):   # its row stays, with no reading: it is in no count
                put(CHECK_ITEM[0], (f"{wf}|{n}", q), check_key=f"{wf}|{n}", workflow_run_id=wf, check_n=n, qid=q,
                    run_id=None, split=split, target=by_run[next(iter(tries.values()))[0]].get("target"),
                    tries=0, right_tries=0, reading=None)
                continue
            count[{"every": "right_every", "some": "right_some", "no_try": "right_none", "none": "no_reading"}[got["reading"]]] += 1
            lone = alone.get((wf, n))
            put(CHECK_ITEM[0], (lone or f"{wf}|{n}", q), check_key=lone or f"{wf}|{n}", workflow_run_id=wf,
                check_n=None if lone else n, qid=q, run_id=lone, split=split,
                target=by_run[next(iter(tries.values()))[0]].get("target"), **got)
            scored = [t[q]["outcome"] for t in merged if q in t and t[q]["outcome"] in ("pass", "fail")]
            if scored:
                results.setdefault((wf, n), {})[q] = {"split": split or "none", "fails": sum(1 for o in scored if o != "pass")}
        check_counts[(wf, n)] = count
    asks, samples = read("case_ask"), read("log_sample")
    checks: dict[str, list[dict[str, Any]]] = {}
    for c in read("check"):
        wf, n = c["workflow_run_id"], str(int(float(c["check_n"])))
        count = check_counts.get((wf, n)) or {}
        first = by_run.get(min((r for runs in (tries_of.get((wf, n)) or {}).values() for r in runs), default=""), {})
        recent = score_rules.recently_asked(c["at"], [a for a in asks if a.get("target") == c.get("target")],
                                            results.get((wf, n)) or {},
                                            [s for s in samples if s.get("target") == c.get("target")]) if c.get("at") else {}
        put("check", (wf, n), **count, recent_n=recent.get("n"), recent_passed=recent.get("passed"),
            recent_low=recent.get("low"), recent_high=recent.get("high"))
        checks.setdefault(wf, []).append({
            **c, "verdict": loop_rules.check_verdict(c.get("result")), "selection": first.get("selection") or "all",
            "right_every": count.get("right_every"), "right_some": count.get("right_some"),
            "voided": any(r in voided for r in by_run if by_run[r].get("workflow_run_id") == wf
                          and str(by_run[r].get("check_n") or "") not in ("",) and str(int(float(by_run[r]["check_n"]))) == n)})

    # A change's effect: questions right on every try on both sides; for latency, its confirm against its base.
    runs_of: dict[str, dict[str, list[str]]] = {}
    for cr in read("candidate_run"):
        runs_of.setdefault(cr["candidate_id"], {}).setdefault(cr.get("role") or "", []).append(cr["run_id"])
    comparisons = read("comparison")
    for cid, c in cands.items():
        roles = runs_of.get(cid) or {}
        if c.get("kind") == "latency":
            confirm = decide_rules.latest_confirm(replay[r] for r in roles.get("confirm", []) if r in replay and r in own)
            base, basis = decide_rules.side_baseline(comparisons, confirm)
            # The side base when it still counts (a person may void it after the confirm was compared with it),
            # else the change's own baseline that counts (decide_rules.own_baseline).
            counted = {r for r in replay if r in own and replay[r]["usable"]}
            before = base if base in counted else decide_rules.own_baseline(
                replay[r] for r in roles.get("baseline", []) if r in counted)
            put("candidate", (cid,), confirm_run_id=confirm, baseline_run_id=base, baseline_basis=basis,
                effect_kind="measured" if confirm else None,
                effect_before=replay[before]["total_ms"] if confirm and before in replay else None,
                effect_after=replay[confirm]["total_ms"] if confirm else None)
            continue

        def side(role: str) -> list[dict[str, Any]]:
            full = [r for r in sorted(roles.get(role, [])) if r in own and r in answers
                    and by_run[r].get("rerun") in (None, "") and (by_run[r].get("status") or "complete") == "complete"]
            by_try: dict[str, dict[str, Any]] = {}
            for r in full:
                by_try.setdefault(out["measurement"][(r,)]["try_key"], {}).update(
                    {q: (a["try_outcome"], a["outcome"]) for q, a in answers[r].items()})
            return [t for _, t in sorted(by_try.items())]
        # A confirm check of the kept edits answered every question: the effect is it against the base on every
        # question. Else the candidate's own tries, on its focus questions alone when it was screened on them.
        confirm = side("confirm")
        cand = side("candidate")
        focus = any(by_run[r].get("selection") == "focus" for r in roles.get("candidate", []) if r in by_run)
        e = (decide_rules.quality_effect(side("baseline"), confirm) if confirm else
             decide_rules.quality_effect(side("baseline"), cand, sorted({q for t in cand for q in t}) if focus else None))
        if e:
            put("candidate", (cid,), effect_kind=e["kind"], effect_before=e["before"], effect_before_of=e["before_of"],
                effect_after=e["after"], effect_after_of=e["after_of"])
    # Each change's tries side by side: its counted runs (not voided, not a rerun of chosen questions), each with
    # its answers as the Scorecard that counts for it read them, and what each answer took in tokens.
    tokens: dict[str, dict[str, int | None]] = {}
    for it in read("measurement_item"):
        if it.get("input_tokens") not in (None, ""):
            tokens.setdefault(it["run_id"], {})[it["qid"]] = int(float(it["input_tokens"])) + int(float(it.get("output_tokens") or 0))
    for cid in cands:
        runs = []
        for role, rs in (runs_of.get(cid) or {}).items():
            for r in sorted(set(rs)):
                m = by_run.get(r)
                if not m or r in voided or made.get(r) == "box" or m.get("rerun") not in (None, "") \
                        or not measure_rules.loop_measurement(m.get("kind"), m.get("instrument") or ("answer" if m.get("kind") == "quality" else "replay"), r, m.get("measurement_id")):
                    continue
                runs.append({"role": role, "side": m.get("side"), "draft": yes(m.get("draft")), "selection": m.get("selection"),
                             "answers": {q: {"outcome": a["outcome"], "tokens": (tokens.get(r) or {}).get(q)}
                                         for q, a in (answers.get(r) or {}).items()}})
        if runs:
            put("candidate", (cid,), **decide_rules.tries_side_by_side(runs))
    # A change nothing measured yet: its newest prediction.
    for cid in cands:
        p = None if (out["candidate"].get((cid,)) or {}).get("effect_kind") else decide_rules.predicted_effect(events.get(cid) or [])
        if p and p["after"] is not None:
            put("candidate", (cid,), effect_kind=p["kind"], effect_before=p["before"], effect_after=p["after"])

    # The search loop: where each search check of a run stands, and the one the run stands on.
    last_event = {cid: decide_rules.newest_event(es)["event"] for cid, es in events.items() if es}
    search_card = {}
    for s in cards:
        if s.get("instrument") == "search":
            search_card.setdefault(s["measurement_id"], s["scorecard_id"])
    cmp_by_id = {c["comparison_id"]: c for c in comparisons}
    # In the order decided. Two decisions stored in the same second are in the order their candidates' checks were
    # measured: a change is decided after its own check.
    check_order = {search_card.get(m.get("measurement_id") or ""): (m.get("started_at") or "", m["run_id"])
                   for m in meas if m.get("instrument") == "search"}
    decisions = sorted((d for d in read("decision") if d.get("instrument") == "search" and d.get("comparison_id") in cmp_by_id),
                       key=lambda d: (str(d.get("at") or ""),
                                      check_order.get(cmp_by_id[d["comparison_id"]].get("candidate_scorecard_id"), ("", ""))))
    all_checks: list[dict[str, Any]] = []
    for wf in sorted({m.get("workflow_run_id") or "" for m in meas if m.get("instrument") == "search"}):
        mine = sorted((m for m in meas if m.get("instrument") == "search" and m.get("workflow_run_id") == wf
                       and search_card.get(m.get("measurement_id") or "")), key=lambda m: (m.get("started_at") or "", m["run_id"]))
        paid = [by_run[r] for r in own if by_run[r].get("kind") == "quality"]
        asked = [{"scorecard_id": search_card[m["measurement_id"]], "candidate_id": m.get("candidate_id") or "",
                  "made_by": made[m["run_id"]], "last_event": last_event.get(m.get("candidate_id") or ""),
                  "answer_checked": bool(m.get("candidate_id")) and any(
                      p.get("candidate_id") == m["candidate_id"] or f'"{m["candidate_id"]}"' in (p.get("selection_params") or "")
                      for p in paid)} for m in mine]
        states = search_loop.check_states(asked, [
            {"result": d["result"], "base_scorecard_id": cmp_by_id[d["comparison_id"]]["base_scorecard_id"],
             "candidate_scorecard_id": cmp_by_id[d["comparison_id"]]["candidate_scorecard_id"]}
            for d in decisions if cmp_by_id[d["comparison_id"]].get("workflow_run_id") == wf])
        mine_decisions = [d for d in decisions if cmp_by_id[d["comparison_id"]].get("workflow_run_id") == wf]
        own_checks = []
        for m, a in zip(mine, asked):
            card = search_card[m["measurement_id"]]
            st = states.get(card)
            cmp_ = next((c for c in comparisons if c.get("instrument") == "search" and c.get("workflow_run_id") == wf
                         and c.get("candidate_scorecard_id") == card), None)
            dec = next((d for d in reversed(mine_decisions) if cmp_ and d["comparison_id"] == cmp_["comparison_id"]), None)
            put("measurement", (m["run_id"],), search_state=st["state"] if st else None,
                search_comparison_id=cmp_ and cmp_["comparison_id"], search_decision_id=dec and dec["decision_id"],
                search_answer_checked=a["answer_checked"] if st else None)
            if st:
                own_checks.append({"scorecard_id": card, "run_id": m["run_id"], "target": m.get("target"),
                                   "workflow_run_id": wf, "candidate_id": m.get("candidate_id") or "",
                                   "order": f"{m.get('started_at') or ''}|{m['run_id']}",
                                   # None: no rule compared it; "": compared, nothing decided yet
                                   "result": (dec["result"] if dec else "") if cmp_ else None,
                                   "last_event": a["last_event"]})
        all_checks += own_checks
    for c, place in search_loop.check_places(all_checks).items():
        r = next(x["run_id"] for x in all_checks if x["scorecard_id"] == c)
        put("measurement", (r,), **{f"search_{k}": v for k, v in place.items()})
    # Each search Scorecard's working items, and of those the ones the first search found.
    held: dict[str, set[str]] = {}
    for wi in read("workload_item"):
        if wi.get("working") in (False, "false", "False", 0, "0"):
            held.setdefault(wi["workload_id"], set()).add(wi["qid"])
    by_card: dict[str, list[dict[str, Any]]] = {}
    for v in read("verdict"):
        if v.get("instrument") == "search":
            by_card.setdefault(v["scorecard_id"], []).append(v)
    for s in cards:
        if s.get("instrument") == "search":
            n = search_loop.working_found(by_card.get(s["scorecard_id"], []), held.get(s.get("workload_id") or "", set()))
            put("scorecard", (s["scorecard_id"],), working_items=n["items"], working_found=n["found"])

    # The routes each change's page reads for the questions whose routes were written again for its edit.
    for (cid, q), rid in pin_rules.change_routes(cands.values(), meas, routes, read("route"), cards).items():
        put(CANDIDATE_ROUTE[0], (cid, q), candidate_id=cid, qid=q, routes_id=rid,
            workflow_run_id=cands[cid].get("workflow_run_id"), target=cands[cid].get("target"))

    # Propose: the edit that undoes an edit; the candidate a simulated option is shown with.
    edits = read("model_edit")
    undone = propose_rules.undone_by(edits)
    for e in edits:
        # `undoes` names an edit (a planted flaw has an edit and no candidate), so an edit is looked up by its id.
        put("model_edit", (e["edit_id"],), undone_by=undone.get(e["edit_id"]))
    sims: dict[str, dict[str, str]] = {}
    for d in read("domain_result"):
        if d.get("recorded_from") == "forecast":
            sims.setdefault(d.get("target") or "", {})[d["simulation_id"]] = d.get("simulated_at") or ""
    with_kept = [{**c, "kept": cid in kept} for cid, c in cands.items()]
    for o in read("option"):
        target = o.get("target") or ""
        mine = [c for c in with_kept if (c.get("target") or "") == target]
        w = propose_rules.option_writers(mine).get((o["simulation_id"], o["option"]))
        shown = propose_rules.shown_simulation([{"simulation_id": s, "simulated_at": at} for s, at in sims.get(target, {}).items()], mine)
        f = (out["candidate"].get((w["candidate_id"],)) or {}) if w else {}
        put("option", (o["simulation_id"], o["option"]), candidate_id=w and w["candidate_id"],
            candidates=w["candidates"] if w else 0, shown=o["simulation_id"] == shown,
            candidate_status=f.get("status"), candidate_reason=f.get("outcome_reason"),
            candidate_undecided=f.get("undecided") if w else None, candidate_confirm_run_id=f.get("confirm_run_id"))

    # The run's numbers.
    for w in read("workflow"):
        wf = w["workflow_run_id"]
        numbers = loop_rules.run_numbers([c for c in checks.get(wf, []) if not c["voided"]],
                                         [x for r, x in replay.items() if x["usable"] and by_run[r].get("workflow_run_id") == wf
                                          and r in own], steps.get(wf, []), now)
        put("workflow", (wf,), ended_at=ended.get(wf), facts_pending=False,
            last_activity_at=loop_rules.run_last_activity(steps.get(wf, [])),
            running_until=loop_rules.running_until(steps.get(wf, []), now),
            stop_reason=loop_rules.run_stop_reason(steps.get(wf, [])), **numbers)
    return out
