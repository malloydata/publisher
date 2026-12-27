"""Values made from rows in an older shape, for the test fixtures that are written that way.

A fixture of the history tests is written as rows of the older record (an answer's `answer` row, a replay's
`timing` rows, a check with its tries), which is quicker to read than the values the boxes store. These are the
maps from those rows to the values the loop stores today: a replay's Measurement and Scorecard, an answer
run's, a check's, a flip's Finding, a confirm's Comparison and Decision, a decision's. No record is converted
with them: nothing of an older record migrates (record_schema.RECORD_SCHEMA_VERSION); start a new record."""

from __future__ import annotations
import csv
import hashlib
import json
import pathlib
import sys
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import record  # noqa: E402
import record_schema  # noqa: E402
import set_store  # noqa: E402
from boxes import decide_rules, diagnose_rules, measure_search, score_rules, search_loop  # noqa: E402
csv.field_size_limit(sys.maxsize)


# The keep rule's order (reference/keep-rule.md): the first failed rule is the reason.
RULE_ORDER = ("twice", "one_change", "both_splits", "rows_held", "targets_tried", "regressions",
              "score_rises", "no_held_out_question_broke", "no_regression", "targets_fixed")


DECISION_RESULT = {"rejected": "dropped", "inconclusive": "undecided", "more_runs": "undecided"}


EVENT = {"confirmed": ("kept", None), "slower": ("dropped", "slower"),
         "answers_changed": ("dropped", "rows_changed"), "key_read": ("undecided", "golden_read")}


# Reason codes, gates and step reasons that named the golden a golden.
OLD_REASONS = {"key_read": "golden_read", "doubted_key": "doubted_golden", "key_audit_skipped": "golden_audit_skipped",
               "key_audit_failed": "golden_audit_failed", "holdout_held": "no_held_out_question_broke",
               # The search keep rule before version 3 (boxes/decide.py): both said a question was worse off.
               "no_found_item_lost": "no_question_got_worse", "exact_recall_holds": "no_question_got_worse",
               # Until 2026-12-15 the search rule's conditions said a question moved up or down a "ladder".
               "no_question_moved_down": "no_question_got_worse", "a_question_moved_up": "a_question_got_better"}


OLD_GATES = {"leaked_key": "leaked_golden"}


# A search finding's cause before the causes were one list (diagnose_rules.SEARCH_CAUSES). An old check
# held no trace, so "not returned" is what the list calls no_trace.
OLD_SEARCH_CAUSES = {"not returned": "no_trace", "never asked": "never_asked",
                     "only under a sibling source": "sibling_won",
                     "only on a copy that gives another answer": "copy_gives_another_answer"}


# "Near match" is no outcome now (score_rules.TRY_OUTCOMES): close is wrong. An
# old near match becomes wrong with the tag "just outside the tolerance",
# unless its stored reason names another way it was wrong, by these words
# (the first that matches, in this order). Only an old row is read this way:
# a new judge names the tag itself.
NEAR_MATCH_TAG_WORDS = (
    ("another_population", ("population", "filter", "cancelled", "returned", "status", "only rows",
                            "excluded", "included")),
    ("another_definition", ("definition", "defined", "reading", "basis", "gross", "net ", "instead of",
                            "different measure", "another measure")),
    ("statement_left_out", ("did not state", "does not state", "not stated", "unstated", "without stating",
                            "caveat", "disclos", "did not say", "does not say", "label")),
)


def near_match_tag(reason: str | None) -> str:
    """The wrong-answer tag an old near match takes (score_rules.WRONG_TAGS)."""
    low = (reason or "").lower()
    return next((tag for tag, words in NEAR_MATCH_TAG_WORDS if any(w in low for w in words)), "outside_tolerance")


def from_near_match(d: dict) -> dict:
    """An old answer verdict (a detail_json, or a verdict a converter builds)
    whose verdict was near_match, as Score writes one now: no_match, a fail,
    the try outcome wrong and its tag. Any other verdict is returned as it was."""
    if d.get("verdict") != "near_match":
        return d
    tag = near_match_tag(d.get("reason"))
    out = {**d, "verdict": "no_match", "try_outcome": "wrong", "wrong_tag": tag}
    if d.get("status") == "near":
        out["status"] = "fail"
        out["score"] = 0.0
    if d.get("outcome") == "near":
        out["outcome"] = "fail"
    return out


OLD_CODES = {"COVERAGE": "MISSING", "NO-DISAMBIG": "AMBIGUOUS", "CONVENTION": "RULE_UNWRITTEN",
             "PERSIST-NOT-BUILT": "TABLE-NOT-BUILT", "PERSIST-REFUSED": "TABLE-REFUSED",
             "BAD-REFERENCE": "BAD-GOLDEN", "AMBIGUOUS-REFERENCE": "AMBIGUOUS-GOLDEN"}


RENAMED = {"option": {"why_not": "infeasible_because"}, "option_query": {"why_not": "missed_because"},
           "domain_result": {"why_not": "target_missed_because"},
           "workload": {"keys_version": "goldens_version"},
           "workload_item": {"keys_version": "goldens_version", "key_sha": "golden_sha"},
           # A try's search outcome was stored as its "ladder" until 2026-12-15 (OLD_SEARCH_KEYS).
           "scorecard": {"key_id": "golden_id", "keys_version": "goldens_version", "ladder": "search_outcome_score"},
           "verdict": {"key_sha": "golden_sha", "search_ladder": "search_outcome"},
           "search_try": {"ladder": "search_outcome"}}


# The same old name as a key inside a stored JSON column: a Scorecard's and a Comparison's totals held the mean
# score under it, and a verdict's detail held each try's search outcome under it.
OLD_SEARCH_KEYS = {"scorecard": {"totals_json": {"ladder": "search_outcome_score"}},
                   "comparison": {"base_totals_json": {"ladder": "search_outcome_score"},
                                  "candidate_totals_json": {"ladder": "search_outcome_score"}},
                   "verdict": {"detail_json": {"ladder": "search_outcome"}}}


OLD_SEARCH_CONDITIONS = {"no_question_moved_down": "no_question_got_worse", "a_question_moved_up": "a_question_got_better"}


def renamed_keys(x: Any, names: dict[str, str]) -> Any:
    """`x` with every key in `names` renamed, at any depth."""
    if isinstance(x, dict):
        return {names.get(k, k): renamed_keys(v, names) for k, v in x.items()}
    if isinstance(x, list):
        return [renamed_keys(v, names) for v in x]
    return x


def old_search_names_in(text: str | None) -> str | None:
    """A stored rule or its conditions (JSON text) with the search rule's two old condition names renamed."""
    for old, new in OLD_SEARCH_CONDITIONS.items():
        text = text.replace(f'"{old}"', f'"{new}"') if text else text
    return text


# The keep rule's name on a decision row before every decision stored its rule's own name.
OLD_RULE_NAMES = {"dev_pass_rate_rises": "answer_run_keep"}


CONVERTED_DETAIL = ("written before a decision stored its rule and each condition: what the row held then is "
                    "kept, and the rule's conditions are not known")


def one_writer_shape(r: dict, ctx: dict) -> dict:
    """A decision row written before every decision had one writer
    (boxes/store.Store.write_decision), in the shape that writer gives every
    row: `rule` is the rule's own name, `rule_version` its version, `detail`
    the rule's own words, `lost_json` the items the Decision counted lost, and
    every row has a `decision_id`, `rule_json`, `conditions_json` and
    `aims_json`.

    A row the boxes wrote (the search check, the latency confirm, box.py)
    held the rule's words in `explanation`: they move to `detail`, and its
    version and lost items are read from its own `rule_json` and
    `regressions`. A row R decide wrote held none of them. It is made again
    from the keep rule's reading R kept beside the record
    (`<out>/accept/<candidate>_<round>.json`: the Comparison and each rule),
    when that file is here and gives the result and reason the row stored.
    Otherwise it gets an id, so the lineage reaches it, and says in `detail`
    that its conditions are not known. Nothing is guessed."""
    if r.get("detail") or r.get("lost_json"):
        return r
    r["rule"] = OLD_RULE_NAMES.get(r.get("rule") or "", r.get("rule") or "")
    if r.get("rule_json"):
        try:
            rule = json.loads(r["rule_json"])
        except ValueError:
            rule = {}
        r["detail"], r["explanation"] = r.get("explanation") or "", ""
        r["rule_version"] = "" if rule.get("version") is None else rule["version"]
        r["lost_json"] = json.dumps([q for q in str(r.get("regressions") or "").split(",") if q])
        return r
    r["rule"] = r["rule"] or OLD_RULE_NAMES["dev_pass_rate_rises"]
    made = remade_decision(r, ctx)
    if made:
        r.update(made)
        return r
    key = json.dumps([r.get("workflow_run_id"), r.get("candidate_id"), str(r.get("round")), r.get("at")])
    r.update({"decision_id": "dc-" + hashlib.sha256(key.encode()).hexdigest()[:16],
              "rule_json": json.dumps({"name": r["rule"], "instrument": r.get("instrument") or "answer",
                                       "conditions": [], "converted": True}, sort_keys=True),
              "conditions_json": "[]", "aims_json": "[]", "lost_json": "[]", "rule_version": "",
              "detail": CONVERTED_DETAIL})
    return r


def remade_decision(r: dict, ctx: dict) -> dict | None:
    """An old R decide row made again as the Decision it was, from the keep
    rule's reading R kept for it (accept.py's result, with the Comparison it
    read): the columns the one writer adds. None when the reading is not
    here, or the Decision made from it does not give the result and reason
    the row stored (it had an earlier edit's flip, or edits kept at search
    beneath it, which the old row did not record)."""
    folder = ctx.get("accept_dir")
    f = folder / f"{r.get('candidate_id')}_{r.get('round')}.json" if folder else None
    if f is None or not f.is_file():
        return None
    try:
        got = json.loads(f.read_text())
        from boxes import decide, keep_answer, values
        c = values.Comparison(**got["comparison"])
        aims = [*(got.get("targets") or []), *(got.get("setAsideTargets") or []), *(got.get("heldTargets") or []),
                *(got.get("notDevTargets") or [])]
        for final in (False, True):
            rule = decide.answer_rule(final=final, explanation=r.get("explanation") or "",
                                      extra=keep_answer.extra_rules(got))
            rule = {**rule, "version": int(got.get("ruleVersion") or rule["version"])}
            d = decide.decide(c, rule, aims, r.get("candidate_id") or "", at=r.get("at") or "", keep=got)
            # An older kept row stored no reason code: it agrees on its result, and takes the Decision's.
            agrees = (d.result, decide.reason_code(d)) == (r.get("result"), r.get("reason")) or (
                not r.get("reason") and d.result == r.get("result") == "kept")
            if agrees and c.id == (r.get("comparison_id") or c.id):
                return {"reason": decide.reason_code(d),
                        "decision_id": d.id, "comparison_id": c.id, "rule_json": json.dumps(d.rule, sort_keys=True),
                        "conditions_json": json.dumps(d.conditions, sort_keys=True),
                        "aims_json": json.dumps(d.aims, sort_keys=True), "lost_json": json.dumps(d.lost),
                        "rule_version": rule["version"], "detail": d.reason}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return None


def first_rule(codes: str) -> str:
    got = [c for c in str(codes or "").split(",") if c]
    return min(got, key=lambda c: RULE_ORDER.index(c) if c in RULE_ORDER else len(RULE_ORDER)) if got else ""


def code(c: str) -> str:
    return diagnose_rules.stored_code(OLD_CODES.get(c, c))


def convert_case(r: dict) -> dict:
    extra = set_store.loads(r.get("extra_json")) or {}
    for field in ("family",):
        if field in extra and not r.get(field):
            r[field] = extra.pop(field) or ""
    for field in set_store.CASE_LISTS:
        if field in extra and not r.get(field):
            r[field] = set_store.joined(r.get("qid"), field, extra.pop(field))
    r["extra_json"] = set_store.dumps(extra) if extra else ""
    return r


def convert_golden(r: dict) -> dict:
    g = set_store.loads(r.get("golden_json")) or {}
    for field, col in set_store.GOLDEN_COLUMNS.items():
        if field in g and not r.get(col):
            r[col] = g.pop(field) or ""
    r["golden_json"] = set_store.dumps(g) if g else ""
    r["status"] = r.get("status") or "provisional"
    return r


def no_replies(r: dict) -> bool:
    """An answer verdict stored before it kept the judge's replies."""
    return r.get("instrument") == "answer" and "replies" not in json.loads(r.get("detail_json") or "{}")


def with_replies(r: dict, ctx: dict) -> dict:
    if no_replies(r) and ctx.get("replies"):
        d = json.loads(r.get("detail_json") or "{}")
        d["replies"] = ctx["replies"](r.get("measurement_id") or "", r.get("qid") or "")
        r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
    return r


def convert_row(table: str, r: dict, ctx: dict) -> dict:
    if table == "verdict":
        r = with_replies(r, ctx)
    for old, new in RENAMED.get(table, {}).items():
        if old in r:
            r[new] = r.pop(old)
    for column, names in OLD_SEARCH_KEYS.get(table, {}).items():
        if r.get(column) and any(f'"{old}"' in r[column] for old in names):
            try:
                r[column] = json.dumps(renamed_keys(json.loads(r[column]), names), sort_keys=True)
            except ValueError:
                pass   # not JSON: left as it was stored
    if table == "decision":
        for column in ("rule_json", "conditions_json"):
            if r.get(column):
                r[column] = old_search_names_in(r[column])
    if table in ("decision", "candidate_event", "step") and r.get("reason") in OLD_REASONS:
        r["reason"] = OLD_REASONS[r["reason"]]
    # An older run's normal end stored as a stop (record.NORMAL_END_REASONS): R end now stores it done.
    if table == "step" and r.get("event") == "ended" and r.get("status") == "stopped" \
            and r.get("reason") in record.NORMAL_END_REASONS:
        r["status"] = "done"
    if table == "finding" and r.get("instrument") == "search" and r.get("cause") in OLD_SEARCH_CAUSES:
        r["cause"] = OLD_SEARCH_CAUSES[r["cause"]]
    if table == "decision" and r.get("failed_rules"):
        r["failed_rules"] = ",".join(OLD_REASONS.get(c, c) for c in str(r["failed_rules"]).split(","))
    if table == "candidate" and r.get("gates"):
        r["gates"] = ",".join(OLD_GATES.get(g, g) for g in r["gates"].split(","))
    if table == "decision":
        res = r.get("result") or ""
        if res in DECISION_RESULT:
            r["reason"] = ("more_runs" if res == "more_runs"
                           else first_rule(r.get("failed_rules")) or "other" if res == "rejected" else "")
            r["result"] = DECISION_RESULT[res]
        elif res == "kept":
            r.setdefault("reason", "")
        # Before the latency confirm stored its decisions here, every row
        # without an instrument was R decide's, the answer rule's.
        r["instrument"] = r.get("instrument") or "answer"
        # Its questions are a Comparison and its reading of each (decision_values).
        made = ctx.get("decided", {}).get((r.get("candidate_id"), str(r.get("round"))))
        if made and not r.get("questions_json"):
            r["comparison_id"], r["questions_json"] = made
        r = one_writer_shape(r, ctx)
    elif table == "candidate_event":
        ev = r.get("event") or ""
        if ev in EVENT:
            r["event"], why = EVENT[ev]
            r["reason"] = why or ""
        elif ev == "rejected":
            r["event"], r["reason"] = "dropped", first_rule(",".join(
                OLD_REASONS.get(c, c) for c in str(r.get("reason") or "").split(","))) or "other"
        elif ev == "inconclusive":
            r["event"] = "undecided"
            r["reason"] = OLD_REASONS.get(r.get("reason") or "", r.get("reason") or "")
    elif table == "answer_override":
        if r.get("outcome") == "near":
            r["outcome"] = "unsure" if ctx["unsure"].get((r.get("run_id"), r.get("qid"), r.get("attempt"))) else "fail"
        if not r.get("try_outcome") and r.get("outcome") in ("pass", "fail"):
            # An old override said pass or fail, never by which route or how it was wrong.
            r["try_outcome"], r["wrong_tag"] = score_rules.person_outcome(r["outcome"])[1], ""
    elif table == "case":
        r = convert_case(r)
    elif table == "golden":
        r = convert_golden(r)
    elif table == "issue":
        ev = ctx["issues"].get((r.get("run_id"), r.get("issue_id"))) or {}
        r["code"] = code(ev.get("primary_code") or r.get("code") or "")
        r["owner"] = r.get("owner") if r.get("owner") in diagnose_rules.OWNERS else ""
        r["kind"] = diagnose_rules.kind_of({"component": r.get("component")})
        r["subject"] = r.get("subject") or diagnose_rules.subject_of(ev)
        r["status"] = r.get("status") or "open"
        r["issue_key"] = diagnose_rules.finding_key(r.get("target") or "", r["code"], r.get("component"),
                                                    r["subject"])
    elif table == "option_query":
        r["missed_code"] = r.get("missed_code") or record.miss_code(r.get("missed_because")) or ""
    elif table == "decision_question":
        # An old row counted every try that did not pass as failed, and cannot
        # say which of those were neither: read as fails, as the old app did.
        for side in ("base", "candidate"):
            if r.get(f"{side}_fails") in (None, ""):
                r[f"{side}_fails"] = r.get(f"{side}_failed") or ""
    elif table == "comparison_item":
        for side in ("base", "candidate"):
            if r.get(f"{side}_fails") in (None, "") and r.get(f"{side}_tries") not in (None, ""):
                r[f"{side}_fails"] = str(int(r[f"{side}_tries"]) - int(r.get(f"{side}_passes") or 0))
        # A query the comparison left out of its time comparison has no move
        # (decide_rules.has_move); an older confirm stored one.
        if r.get("move") and not decide_rules.has_move(r.get("candidate_status")):
            r["move"] = ""
    elif table == "measurement":
        # The old reader read a measurement with no status as complete.
        r["status"] = r.get("status") or "complete"
        # A measurement box.py made was named by its id; an answer run R
        # recorded is the Measurement its answer rows became (answer_values).
        if r.get("instrument") and not r.get("measurement_id"):
            r["measurement_id"] = r.get("run_id") or ""
        elif r.get("run_id") in ctx.get("answer_runs", {}):
            r["measurement_id"], r["instrument"] = ctx["answer_runs"][r["run_id"]], "answer"
        elif r.get("run_id") in ctx.get("replay_runs", {}):
            r["measurement_id"], r["instrument"] = ctx["replay_runs"][r["run_id"]], "replay"
    elif table == "search_hit":
        if r.get("matched") in (None, ""):
            r["matched"] = "false" if str(r.get("target_index")) == "0" else "true"
    elif table == "scorecard":
        if '"keys_from"' in (r.get("totals_json") or ""):
            r["totals_json"] = r["totals_json"].replace('"keys_from"', '"goldens_from"')
        if r.get("instrument") == "simulation" and not r.get("candidate_id") and r.get("golden_id"):
            r["candidate_id"], r["golden_id"] = r["golden_id"], ""
    elif table == "comparison":
        for side in ("base", "candidate"):
            one = str(r.get(f"{side}_scorecard_id") or "")
            if "," in one and not r.get(f"{side}_scorecard_ids_json"):
                ids = [x for x in one.split(",") if x]
                r[f"{side}_scorecard_ids_json"], r[f"{side}_scorecard_id"] = json.dumps(ids), ids[0]
    elif table == "candidate":
        diff = ctx["diffs"].get(r.get("candidate_id"))
        if not r.get("tables_json") and diff:
            try:
                tables = json.loads(diff)["tables"]
                r["tables_json"] = json.dumps(tables, sort_keys=True)
            except (ValueError, KeyError, TypeError):
                pass
    elif table == "set_meta":
        r["set_json"] = convert_set_json(r.get("set_json"), r.get("target") or "")
    elif table == "verdict":
        fill_verdict(r)
    elif table == "workload_item":
        if r.get("working") in (None, ""):
            item = json.loads(r.get("item_json") or "{}") or {}
            r["split"], r["working"] = item.get("split"), search_loop.is_working(item)
    elif table in ("option", "domain_result"):
        if r.get("simulated_at") in (None, ""):
            r["simulated_at"] = (ctx.get("started", {}).get(r.get("run_id"))
                                 or ctx.get("wf_started", {}).get(r.get("workflow_run_id")) or None)
    elif table == "measurement_item":
        if ctx.get("instruments", {}).get(r.get("run_id")) == measure_search.INSTRUMENT and r.get("searches_sent") in (None, ""):
            r.update(measure_search.item_summary(json.loads(r.get("request_json") or "null"),
                                                 json.loads(r.get("event_json") or "null")))
    return r


def fill_verdict(r: dict) -> None:
    """What a verdict stores now that an older one left to the history model:
    whether search found a search item, and an answer's search group. An old
    answer verdict that was a near match, or whose status was `near`, is
    read again (from_near_match): no near outcome is stored."""
    if r.get("instrument") == measure_search.INSTRUMENT:
        # An old search verdict is read again by the one search measure (fill_search_outcome); until then
        # its `found` is what its status says today.
        r["found"] = r.get("status") in score_rules.SEARCH_FOUND
    if r.get("instrument") == "answer":
        d = json.loads(r.get("detail_json") or "{}") or {}
        if d.get("verdict") == "near_match" or r.get("judge_verdict") == "near_match" or r.get("status") == "near":
            d = from_near_match({**d, "verdict": d.get("verdict") or r.get("judge_verdict"),
                                 "status": r.get("status"), "outcome": d.get("outcome") or r.get("outcome")})
            if r.get("status") == "near" and d.get("verdict") == "needs_human":
                d["status"] = "unsure"
            r["status"], r["score"] = d.pop("status"), d.get("score", r.get("score"))
            d.pop("score", None)
            r.update({"judge_verdict": d.get("verdict"), "outcome": d.get("outcome"),
                      "try_outcome": d.get("try_outcome") or "", "wrong_tag": d.get("wrong_tag") or ""})
            r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)
        if not r.get("try_outcome"):
            # A verdict stored before a try had an outcome: read it from the judge's verdict, with no
            # route (an old row never held what its query read).
            tried = score_rules.try_outcome(d.get("verdict") or r.get("judge_verdict") or None,
                                            counts=str(r.get("counts")).lower() != "false",
                                            tag=r.get("wrong_tag") or d.get("wrong_tag"))
            r["try_outcome"], r["wrong_tag"] = tried[0] or "", tried[1] or r.get("wrong_tag") or ""
        found = d.get("search") if isinstance(d.get("search"), dict) else None
        if found is not None and "group" not in found:
            found["group"] = score_rules.answer_search_group(found.get("retrieval"), d.get("outcome"))
            r["detail_json"] = json.dumps(d, sort_keys=True, ensure_ascii=False)


def convert_set_json(text: str | None, target: str) -> str:
    meta = set_store.loads(text) or {}
    if not isinstance(meta, dict) or not str(meta.get("truthPackage") or "").endswith("-opt"):
        return text or ""
    meta["truthPackage"] = record.HISTORY_PACKAGE
    model = str(meta.get("truthModel") or "")
    if model.startswith("truth/") and model.count("/") == 1 and target:
        meta["truthModel"] = f"truth/{target}/{model[len('truth/'):]}"
    return json.dumps(meta, ensure_ascii=False)


# An answer row's outcome as a verdict's status (score_answer.verdict).
ANSWER_STATUS = {"pass": "pass", "fail": "fail", "unsure": "unsure"}


def _num(v: str | None, kind=float):
    return None if v in (None, "") else kind(float(v)) if kind is int else kind(v)


def _bool(v: str | None) -> bool | None:
    return None if v in (None, "") else str(v).lower() == "true"


def answer_values(run_id: str, answers: list[dict], needs: list[dict], m: dict) -> dict[str, list[dict]]:
    """One run's answer and retrieval_need rows as the values that hold them
    now: a Measurement (each answer's result as its item), a Scorer and a
    Scorecard (a verdict per answer, with what search delivered and each
    need). Read back, they give the answer and retrieval_need rows' facts.
    What an old row never held stays empty: the question, the judge's own
    word on the golden (read back from whether it counts and was doubted), and
    the judge's cost apart from the answerer's (the row held their sum)."""
    from boxes import measure_answer, score_answer, values
    by_q: dict[str, list[dict]] = {}
    for n in needs:
        by_q.setdefault(n.get("qid") or "", []).append(
            {"need": n.get("need"), "kind": n.get("kind"), "found": _bool(n.get("found")),
             "delivery": n.get("delivery") or "", "miss_reason": n.get("miss_reason") or "",
             "unmeasured": bool(_bool(n.get("unmeasured")))})
    items, verdicts = [], []
    for a in answers:
        q = a["qid"]
        items.append({"qid": q, "request": {"question": None, "settings": {}}, "latency_s": _num(a.get("seconds")),
                      "error": None, "event": {
                          "qid": q, "answer_text": a.get("answer_text") or "", "final_query": a.get("final_query") or None,
                          "wall_seconds": _num(a.get("seconds")), "num_turns": _num(a.get("turns"), int),
                          "host_tool_uses": _num(a.get("tool_calls"), int), "cost_usd": _num(a.get("cost_usd")),
                          "input_tokens": _num(a.get("input_tokens"), int),
                          "output_tokens": _num(a.get("output_tokens"), int)}})
        outcome, doubted = a.get("outcome") or "none", bool(_bool(a.get("doubted")))
        # An old `not_counted` outcome is a golden that does not count, when the row does not say.
        said = _bool(a.get("counts"))
        counts = said if said is not None else outcome != "not_counted"
        tag, judged = a.get("wrong_tag"), a.get("verdict") or None
        if outcome == "near":
            # An old near match: wrong, with a tag (near_match_tag), so its try is wrong too.
            outcome, tag = "fail", tag or near_match_tag(a.get("judge_reason"))
            judged = score_rules.FAIL[0] if judged == "near_match" else judged
        status = ANSWER_STATUS.get(outcome, score_answer.UNDECIDED)
        tried = (("wrong", tag) if outcome == "fail" and not judged else
                 score_rules.try_outcome(judged, counts=counts, tag=tag))
        verdicts.append({
            "qid": q, "status": status,
            "score": None if status == score_answer.UNDECIDED else 1.0 if status == "pass" else 0.0,
            "verdict": judged, "reason": a.get("judge_reason") or None,
            "judge_doubt": "verified_wrong" if not counts else "suspect" if doubted else None,
            "doubted": doubted, "must_not_use": [], "split": a.get("split") or None, "tags": [],
            "judge": {"scorer": a.get("scorer") or "", "judge_votes": a.get("judge_votes") or None,
                      "judge_agree": _bool(a.get("judge_agree")),
                      "model_gap": [x for x in (a.get("model_gap") or "").split("; ") if x]},
            "outcome": outcome, "counts": counts, "golden_revision": a.get("golden_revision") or None,
            "no_golden": bool(_bool(a.get("no_golden"))), "try_outcome": tried[0], "wrong_tag": tried[1],
            "search": {"entities_required": a.get("entities_required") or None,
                       "entities_delivered": a.get("entities_delivered") or None,
                       "retrieval": a.get("retrieval") or None, "retrieval_recall": _num(a.get("retrieval_recall")),
                       "retrieval_recall_exact": _num(a.get("retrieval_recall_exact")),
                       "retrieval_needed": _num(a.get("retrieval_needed"), int),
                       "retrieval_found": _num(a.get("retrieval_found"), int),
                       "group": score_rules.answer_search_group(a.get("retrieval") or None, outcome)},
            "need_rows": by_q.get(q, [])})
    ms = values.Measurement(instrument="answer", workload_id="", subject_id="",
                            search_mode=m.get("retrieval_mode") or "", started_at=m.get("started_at") or "",
                            ended_at=m.get("ended_at") or "", finished=(m.get("status") or "complete") == "complete",
                            items=items, settings={"run": run_id, "converted": True})
    by = values.Scorer(instrument="answer", settings={"judgeModel": m.get("judge_model") or None, "converted": True})
    sc = values.Scorecard(instrument="answer", measurement_id=ms.id, golden_id="", workload_id="",
                          workload_version=m.get("set_sha") or "", subject_id="", search_mode=ms.search_mode,
                          statuses=list(score_answer.STATUSES), items=verdicts,
                          totals=score_answer.totals(verdicts, {}), at=m.get("ended_at") or "", scorer_id=by.id)
    base = {"workflow_run_id": m.get("workflow_run_id") or "", "target": m.get("target") or ""}
    j = json.dumps
    return {
        "measurement_item": [{**base, "run_id": run_id, "qid": it["qid"], "seq": n, "latency_s": it["latency_s"],
                              "error": None, "request_json": j(it["request"], sort_keys=True),
                              "event_json": j(it["event"], sort_keys=True, ensure_ascii=False),
                              **measure_answer.item_summary(it["event"])}
                             for n, it in enumerate(items, 1)],
        "scorer": [{**base, "scorer_id": by.id, "instrument": "answer", "judge_model": m.get("judge_model") or "",
                    "settings_json": j(by.settings, sort_keys=True), "at": m.get("ended_at") or ""}],
        "scorecard": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "instrument": "answer",
                       "workload_version": sc.workload_version, "search_mode": sc.search_mode,
                       "statuses_json": j(sc.statuses), "totals_json": j(sc.totals, sort_keys=True),
                       "items": len(verdicts), "at": sc.at, "scorer_id": by.id,
                       **dict(zip(("items_version", "goldens_version"), values.versions(sorted(
                           ({"qid": v["qid"], "item_sha": values.sha(v["qid"]),
                             "golden_sha": values.sha(v["golden_revision"])} for v in verdicts),
                           key=lambda x: x["qid"]))))}],
        "verdict": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "instrument": "answer",
                     "qid": v["qid"], "seq": n, "status": v["status"], "score": v["score"],
                     "flags": "doubted" if v["doubted"] else "",
                     "detail_json": j({k: x for k, x in v.items() if k not in ("qid", "status", "score")},
                                      sort_keys=True, ensure_ascii=False), **score_answer.verdict_columns(v)}
                    for n, v in enumerate(verdicts, 1)],
        "search_need": [{**base, "scorecard_id": sc.id, "measurement_id": ms.id, "qid": v["qid"], **n}
                        for v in verdicts for n in v["need_rows"]],
        "_measurement_id": [{"id": ms.id}]}


def replay_values(run_id: str, timings: list[dict], calls: list[dict], m: dict) -> dict[str, list[dict]]:
    """One replay's timing and timing_call rows as the Measurement that holds
    them now: each query's replay row as its item, its calls in order as the
    row's call log, and the Scorecard of its times. Read back (history_model's
    timing views), they give the old rows' facts. What an old row never held
    stays out: the rows it returned, the rest of the server's path report, and
    the base replay it was compared with. Its Scorecard holds the times alone
    (measure_rules.replay_numbers over its items, every query with a time
    counted as often as it runs) and no verdict: there was nothing to check
    rows against. It is the shape a replay has now, so a reader reads a
    replay's times from its Scorecard and nowhere else."""
    from boxes import values
    by_q: dict[str, list[dict]] = {}
    for c in sorted(calls, key=lambda c: int(c.get("seq") or 0)):
        by_q.setdefault(c.get("query_id") or "", []).append({k: v for k, v in {
            "role": c.get("role") or None, "start": c.get("started_at") or None, "end": c.get("ended_at") or None,
            "ms": _num(c.get("ms")), "round_trip_ms": _num(c.get("round_trip_ms")),
            "correlation_id": c.get("correlation_id") or None, "bytes": _num(c.get("bytes"), int),
            "error": bool(c.get("error")), "error_text": c.get("error") or None,
            "table_id": c.get("table_id") or None, "tier": c.get("tier") or None}.items()})
    items = []
    for t in timings:
        q = t.get("query_id") or ""
        sb = {k: t.get(c) for k, c in (("tableId", "table_id"), ("tier", "served_tier"), ("mode", "served_mode"),
                                       ("measuredOn", "measured_on"), ("dataAsOf", "data_as_of")) if t.get(c)}
        ev = {"qid": q, "query": t.get("query_text") or None, "source": t.get("source_name") or None,
              "count": _num(t.get("times_run")), "median_ms": _num(t.get("median_ms")),
              "max_ms": _num(t.get("max_ms")), "min_ms": _num(t.get("min_ms")),
              "served_from": [x for x in (t.get("served_from") or "").split(",") if x],
              "query_cost_bytes": _num(t.get("bytes"), int), "rows_sha": t.get("rows_sha") or None,
              "error": t.get("error") or None, "served_by": sb, "ran_on": t.get("engine") or None,
              "tags": [x for x in (t.get("tags") or "").split(",") if x],
              "served_by_stable": _bool(t.get("served_by_stable")), "as_of_form": t.get("as_of_form") or None,
              "skipped": json.loads(t["skipped"]) if t.get("skipped") else [],
              "error_reason": t.get("error_reason") or None, "call_log": by_q.get(q, [])}
        if _bool(t.get("stable")) is not None:
            ev["unstable_rows"] = not _bool(t.get("stable"))
        ms = ev["median_ms"]
        items.append({"qid": q, "request": {"qid": q, "query": ev["query"], "count": ev["count"]},
                      "latency_s": None if ms is None else round(ms / 1000, 4), "error": ev["error"], "event": ev})
    ms_ = values.Measurement(instrument="replay", workload_id="", subject_id="", search_mode="",
                             started_at=m.get("started_at") or "", ended_at=m.get("ended_at") or "",
                             finished=(m.get("status") or "complete") == "complete", items=items,
                             settings={"run": run_id, "converted": True})
    first = timings[0] if timings else {}
    base = {"workflow_run_id": m.get("workflow_run_id") or first.get("workflow_run_id") or "",
            "target": m.get("target") or first.get("target") or ""}
    j = json.dumps
    from boxes import measure_replay, measure_rules
    return {
        "measurement_item": [{**base, "run_id": run_id, "qid": it["qid"], "seq": n, "latency_s": it["latency_s"],
                              "error": it["error"], "request_json": j(it["request"], sort_keys=True),
                              "event_json": j(it["event"], sort_keys=True, ensure_ascii=False),
                              **measure_replay.item_summary(it["event"])}
                             for n, it in enumerate(items, 1)],
        "replay_call": [{**base, "run_id": run_id, "qid": it["qid"], **c}
                        for it in items for c in measure_replay.call_rows(it["event"])],
        "scorecard": [{**base, "scorecard_id": f"sc-converted-{ms_.id}", "measurement_id": ms_.id,
                       "instrument": "replay", "items": len(items), "undecided": 0, "scorer_id": "fixture_values",
                       "at": m.get("ended_at") or m.get("started_at") or "",
                       "totals_json": j(measure_rules.replay_numbers(
                           {"median_ms": it["event"]["median_ms"], "times_run": it["event"]["count"]} for it in items),
                           sort_keys=True)}],
        "_measurement_id": [{"id": ms_.id}]}


def decision_values(rows: list[dict]) -> tuple[str, str, dict[str, list[dict]]]:
    """One R decision's decision_question rows as what holds them now: a
    pooled Comparison whose items are the questions' tries on each side, and
    the decision's reading of each question (role, moved, flip) as JSON.
    Returns (the comparison's id, that JSON, the rows to write)."""
    from boxes import compare_rules, values

    def n(x: Any) -> int:
        return int(float(x)) if x not in (None, "") else 0
    items, reading = [], []
    for r in rows:
        r = convert_row("decision_question", dict(r), {})
        bt, ct = n(r.get("base_attempts")), n(r.get("candidate_attempts"))
        bp, cp = bt - n(r.get("base_failed")), ct - n(r.get("candidate_failed"))
        bf, cf = n(r.get("base_fails")), n(r.get("candidate_fails"))
        way = ("set_aside" if r.get("role") == "set_aside" else
               ("same" if not bt and not ct else "undecided") if not bt or not ct else
               compare_rules.moved((bp, bf, bt), (cp, cf, ct)) or "same")
        items.append({"qid": r["qid"], "base_status": None, "candidate_status": None,
                      "base_score": compare_rules.share((bp, bf, bt)),
                      "candidate_score": compare_rules.share((cp, cf, ct)),
                      "moved": way, "split": r.get("split") or None, "tags": [],
                      "base_tries": bt, "base_passes": bp, "base_measured": None, "base_doubted": None,
                      "candidate_tries": ct, "candidate_passes": cp, "candidate_measured": None,
                      "candidate_doubted": None, "base_fails": bf, "candidate_fails": cf})
        reading.append({"qid": r["qid"], "role": r.get("role") or "other", "moved": r.get("moved") or "",
                        "flip": r.get("flip") or "", "flip_title": r.get("flip_title") or None})
    c = values.Comparison(instrument="answer", workload_version="", search_mode="", base_scorecard_id="",
                          candidate_scorecard_id="", base_subject_id="", candidate_subject_id="", items=items,
                          base_totals={"converted": True}, candidate_totals={"converted": True})
    base = {"workflow_run_id": rows[0].get("workflow_run_id") or "", "target": rows[0].get("target") or ""}
    count = {w: sum(1 for i in items if i["moved"] == w) for w in ("gained", "lost", "same", "undecided", "set_aside")}
    j = json.dumps
    return c.id, j(reading), {
        "comparison": [{**base, "comparison_id": c.id, "instrument": "answer", **count,
                        "base_totals_json": j(c.base_totals), "candidate_totals_json": j(c.candidate_totals)}],
        "comparison_item": [{**base, "comparison_id": c.id, "seq": k,
                             **{x: j(v) if isinstance(v, list) else v for x, v in i.items()}}
                            for k, i in enumerate(items, 1)]}


def confirm_base(confirm: dict, runs: list[dict], replays: dict[str, dict]) -> tuple[str, str] | None:
    """The base an old confirm replay was shown against, and its kind
    (record_schema.BASE_KINDS), as the history model chose it before the confirm
    stored its Comparison: the run replayed beside it, else the newest replay
    of its workflow run that no other candidate measured, else the newest
    baseline of its candidate. `replays` maps a replay's run to its
    measurement row."""
    cid, rid = confirm.get("candidate_id"), confirm.get("run_id")
    beside = [r["run_id"] for r in runs if r.get("role") == "beside_confirm" and r.get("candidate_id") == cid
              and r.get("paired_with") == rid and r["run_id"] in replays]
    if beside:
        return max(beside), "beside"
    measured = {r.get("run_id") for r in runs if r.get("role") != "baseline"}
    wf = (replays.get(rid) or {}).get("workflow_run_id") or confirm.get("workflow_run_id")
    same = [r for r, m in replays.items() if m.get("workflow_run_id") == wf and r != rid and r not in measured]
    if same:
        return max(same), "same_run"
    base = [r["run_id"] for r in runs if r.get("role") == "baseline" and r.get("candidate_id") == cid
            and r["run_id"] in replays]
    return (max(base), "baseline") if base else None


def confirm_values(confirm: dict, base: tuple[str, str], events: dict[str, list[dict]], m: dict,
                   outcome: dict | None) -> dict[str, list[dict]]:
    """One old confirm replay's Comparison with its base (confirm_base), and
    the Decision its candidate's recorded `outcome` event (converted) holds,
    as rows. `events` maps a replay's run to its items' replay rows."""
    import dataclasses
    from boxes import chain, decide, decide_rules, values
    band = float(m.get("latency_band") or decide_rules.LATENCY_BAND)
    floor = float(m.get("min_delta_ms") or decide_rules.MIN_DELTA_MS)
    c = chain.rows_comparison(events[base[0]], events[confirm["run_id"]], band, floor)
    c = dataclasses.replace(c, base_scorecard_id="", candidate_scorecard_id="", base_subject_id="",
                            candidate_subject_id="")
    row = {"workflow_run_id": confirm.get("workflow_run_id") or "", "target": confirm.get("target") or ""}
    count = {w: sum(1 for i in c.items if i["moved"] == w) for w in ("gained", "lost", "same", "undecided", "set_aside")}
    j = json.dumps
    out: dict[str, list[dict]] = {
        "comparison": [{**row, "comparison_id": c.id, "instrument": "replay", "workload_version": c.workload_version,
                        **count, "base_totals_json": j(c.base_totals, sort_keys=True),
                        "candidate_totals_json": j(c.candidate_totals, sort_keys=True),
                        "candidate_id": confirm.get("candidate_id") or "", "base_run_id": base[0],
                        "candidate_run_id": confirm["run_id"], "base_kind": base[1]}],
        "comparison_item": [{**row, "comparison_id": c.id, "seq": k,
                             **{x: j(v) if isinstance(v, list) else v for x, v in i.items()}}
                            for k, i in enumerate(c.items, 1)]}
    if outcome and outcome.get("event") in record_schema.OUTCOMES:
        # The outcome is the one recorded then, by the rule of that day: today's rule is not applied to it,
        # and the row does not say it was (no version, no condition, marked converted).
        rule = {"name": decide.replay_rule(band, floor)["name"], "instrument": "replay", "conditions": [],
                "converted": True}
        d = values.Decision(comparison_id=c.id, candidate_id=confirm.get("candidate_id") or "",
                            result=outcome["event"], rule=rule, aims=[], conditions=[],
                            lost=[], reason=f"{outcome['event']}: the outcome recorded before the confirm stored "
                                            f"its decision", at=outcome.get("at") or "")
        out["decision"] = [{**row, "candidate_id": d.candidate_id, "round": 1, "at": d.at, "rule": d.rule["name"],
                            "result": d.result, "reason": outcome.get("reason") or "", "gained": count["gained"],
                            "lost": count["lost"], "net": count["gained"] - count["lost"], "detail": d.reason,
                            "decision_id": d.id, "comparison_id": c.id, "instrument": "replay",
                            "rule_json": j(d.rule, sort_keys=True), "conditions_json": "[]", "aims_json": "[]",
                            "lost_json": "[]"}]
    return out


def old_confirms(runs: list[dict], replays: dict[str, dict], events: dict[str, list[dict]], compared: set,
                 candidate_events: list[dict]) -> list[tuple[dict, dict[str, list[dict]]]]:
    """Each confirm replay (a candidate_run row of role confirm) that has no
    stored Comparison (`compared` names the runs that do) and whose base is
    here, with its rows (confirm_values). `replays` maps a replay's run to its
    measurement row, `events` to its items' replay rows."""
    outcomes = sorted((convert_row("candidate_event", dict(e), {}) for e in candidate_events),
                      key=lambda e: e.get("at") or "")
    out = []
    for r in runs:
        if r.get("role") != "confirm" or r.get("run_id") in compared or r.get("run_id") not in events:
            continue
        base = confirm_base(r, runs, replays)
        if base is None or base[0] not in events:
            continue
        since = (replays.get(r["run_id"]) or {}).get("started_at") or ""
        outcome = next((e for e in outcomes if e.get("candidate_id") == r.get("candidate_id")
                        and (e.get("at") or "") >= since and e.get("event") in record_schema.OUTCOMES), None)
        out.append((r, confirm_values(r, base, events, replays.get(r["run_id"]) or {}, outcome)))
    return out


CHECK_INTS = ("cases", "unscored", "no_golden", "doubted", "compared", "flips", "run_failed_flips",
              "passed_a", "passed_b")


def check_values(check: dict, runs: list[dict], splits: list[dict]) -> dict:
    """One old check row, with its check_run and check_split rows, as the
    stored Check's row. An old check never held the Scorecards it compared, so
    it names no Comparison."""
    from boxes import store, values
    nums = {**{k: int(float(check[k])) for k in CHECK_INTS if check.get(k) not in (None, "")},
            **{k: float(check[k]) for k in ("flip_low", "flip_high") if check.get(k) not in (None, "")}}
    side_runs = {s: [r["run_id"] for r in sorted((x for x in runs if x.get("side") == s),
                                                 key=lambda x: int(float(x.get("position") or 0)))]
                 for s in ("a", "b")}
    sp: dict[str, dict] = {}
    for r in splits:
        sp.setdefault(r["side"], {})[r["split"]] = {
            "passed": _num(r.get("passed"), int), "scored": _num(r.get("scored"), int),
            "low": _num(r.get("low")), "high": _num(r.get("high"))}
    k = values.Check(comparison_id="", result=(check.get("verdict") or "").lower(),
                     reasons=[x for x in (check.get("failed_test") or "").split(",") if x], numbers=nums,
                     splits=sp, runs=side_runs, at=check.get("at") or "")
    return {**{c: check.get(c) or "" for c in ("workflow_run_id", "target", "check_n", "role", "candidate_id")},
            "check_id": k.id, "comparison_id": "", "result": k.result, "reasons": ",".join(k.reasons),
            "at": k.at, **{n: nums.get(n) for n in store.Store.CHECK_NUMBERS},
            "splits_json": json.dumps(k.splits, sort_keys=True), "runs_json": json.dumps(k.runs, sort_keys=True)}


def flip_value(r: dict) -> dict:
    """One old flip row as the flip classifier's Finding about that pair. An
    old row never named the Scorecards of the two tries."""
    from boxes import values
    f = values.Finding(instrument="answer", scorecard_id="", measurement_id="", need="", cause=r.get("cause") or "",
                       code="flip", owner=diagnose_rules.flip_owner(r.get("cause")),
                       items=[{"qid": r["qid"], "split": r.get("split") or None, "verdict_a": r.get("verdict_a") or None,
                               "verdict_b": r.get("verdict_b") or None, "run_a": r["run_a"], "run_b": r["run_b"],
                               "scorecard_a": "", "dimension": r.get("dimension") or "",
                               "check_n": _num(r.get("check_n"), int)}], model={})
    return {"finding_id": f.id, "workflow_run_id": r.get("workflow_run_id") or "", "target": r.get("target") or "",
            "scorecard_id": "", "measurement_id": "", "instrument": "answer", "need": "", "cause": f.cause,
            "code": "flip", "owner": f.owner, "items": 1, "qids": r["qid"],
            "items_json": json.dumps(f.items, sort_keys=True, ensure_ascii=False), "model_json": "{}", "at": ""}

