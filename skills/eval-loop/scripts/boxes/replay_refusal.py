"""Why a confirm replay refused a latency candidate, in words (R measure --confirm). Read from the replay's
run folder and its comparison; it decides nothing."""
from __future__ import annotations

import json
import pathlib
import re

# Publisher's INHERITED_FILTER_UNVERIFIED 403 names one reason class at the end
# of its message (`...; reason: <class>)`, packages/server/src/errors.ts,
# INHERITED_FILTER_WHY). Every class says "could not be verified here", and only
# `unresolved_declaration` is fixed by an import, so the advice goes by class.
INHERITED_FILTER_ADVICE = {
    "redefined_field": "a field the inherited filter reads is defined again between the source that "
                       "declares it and this one (rename:, except: or a new definition), so Publisher "
                       "cannot show the table keeps the filter. An import does not fix it: keep that "
                       "field's definition on the way down, or leave this source's queries off the table.",
    "unrecorded_join": "the inherited filter reads through a join whose inputs are not recorded, so "
                       "Publisher cannot show the table keeps it. An import does not fix it: read the "
                       "server log for the filter and the join.",
    "resolution_bound": "the inherited filter is nested past the depth Publisher's check follows, or its "
                        "proof leads back to itself. An import does not fix it: read the server log for "
                        "the filter and flatten the chain of sources it comes through.",
    "check_failed": "Publisher's check itself failed unexpectedly: neither the edit nor the model is "
                    "shown wrong. Read the server log for the error and report it.",
}


def inherited_filter_reason(error: str | None) -> str | None:
    """The reason class of a 403 INHERITED_FILTER_UNVERIFIED (a filter the
    source inherits could not be verified on it), `unknown` when the error is
    one but names no class (a cut-off message), None when it is not one."""
    e = error or ""
    if "403" not in e or not ("INHERITED_FILTER_UNVERIFIED" in e or "could not be verified here" in e):
        return None
    m = re.search(r"reason: ([a-z_]+)\)", e)
    return m.group(1) if m else "unknown"


def _qids(xs: list[str]) -> str:
    return ", ".join(xs[:8]) + (f" and {len(xs) - 8} more" if len(xs) > 8 else "")


def refusal_message(cid: str, run: pathlib.Path, cmp_: dict) -> str:
    """Why a confirm replay refused the candidate, one line per cause
    (decide.replay_lists sets `blocked` for each): rows that changed (a wrong
    answer), queries that failed (each Publisher refusal named by its class),
    queries the baseline ran and this replay did not run or measure, answers that could not
    be checked, and nothing compared at all. Only rows that changed are a
    wrong answer; the rest leave the answers unchecked."""
    changed = list(cmp_.get("rows_changed") or [])
    broke = list(cmp_.get("broke") or [])
    missing = list(cmp_.get("missing") or [])
    capped = set(cmp_.get("rows_capped") or [])
    unverifiable = list(cmp_.get("rows_unverifiable") or [])
    errors: dict[str, str] = {}
    cut = []
    try:
        for line in (run / "results.jsonl").read_text().splitlines():
            r = json.loads(line)
            if r.get("qid") in missing and r.get("not_measured"):
                cut.append(r["qid"])
            if r.get("qid") in broke:
                errors[r["qid"]] = r.get("error") or ""
    except (OSError, ValueError):
        pass
    by_reason: dict[str, list[str]] = {}
    other = []
    for q in broke:
        reason = inherited_filter_reason(errors.get(q))
        (by_reason.setdefault(reason, []) if reason else other).append(q)
    # The verdict is decision_line's; this says why, without a second one.
    parts = [f"# why: its confirm replay did not show that it returns the baseline's rows."]
    if changed:
        parts.append(f"# {len(changed)} returned other rows ({_qids(changed)}): a wrong answer. Find the "
                     f"table that answered each (its path in results.jsonl) and take that annotation out; a "
                     f"faster wrong answer is never kept.")
    for reason, qs in by_reason.items():
        head = (f"# {len(qs)} failed with 403 INHERITED_FILTER_UNVERIFIED, reason {reason} ({_qids(qs)}): "
                f"Publisher refused the table, which is not shown wrong. ")
        if reason == "unresolved_declaration":
            parts.append(head + "The source inherits a filter (a where:) declared on a source that the "
                         "queried model cannot reach. Follow the source's `extend` chain, and any source "
                         "it is a query of, to the file whose source declares that where:, and add a bare "
                         "import of that file to the model path the workload queries (in a package with an "
                         "access gate a person writes that: suggest it, and take out only a table this edit added). "
                         "Then open a new candidate with the same tables and the same option, build, and confirm again "
                         "(improve-latency.md, step 4).")
        elif reason in INHERITED_FILTER_ADVICE:
            parts.append(head + INHERITED_FILTER_ADVICE[reason])
        else:
            parts.append(head + "Read the reason in each error in results.jsonl, and the server log, "
                         "before deciding what to change.")
    if other:
        parts.append(f"# {len(other)} failed ({_qids(other)}): read each error in results.jsonl before "
                     f"deciding whether the edit or Publisher owns it.")
    if cut:
        parts.append(f"# {len(cut)} were not measured ({_qids(cut)}): each time, the command that ran them was ended "
                     f"before they finished. Nothing shows that they fail with the candidate's tables. Confirm again "
                     f"where a command may run longer.")
        missing = [q for q in missing if q not in cut]
    if missing:
        parts.append(f"# {len(missing)} the baseline ran were not run in the confirm replay ({_qids(missing)}), "
                     f"so their answers were never checked. Confirm again over the same workload as the "
                     f"baseline.")
    if unverifiable:
        cut = [q for q in unverifiable if q in capped]
        hashed = [q for q in unverifiable if q not in capped]
        if cut:
            parts.append(f"# {len(cut)} answers could not be checked because the server's default row limit "
                         f"cut them off ({_qids(cut)}). Give each query a `limit:` above its row count, or "
                         f"raise the servers' row limit, and replay the baseline and the candidate.")
        if hashed:
            parts.append(f"# {len(hashed)} answers could not be checked because the baseline hashed its rows "
                         f"at another precision and kept too few to hash again ({_qids(hashed)}). Replay the "
                         f"baseline, then confirm again.")
    if not cmp_.get("compared"):
        parts.append("# no query ran without error in both the baseline and the confirm replay with the same "
                     "text, so no answer was compared" + (": the failures above are why." if broke else
                     ". Check both replays ran the same workload against a server that answers it."))
    if len(parts) == 1:
        parts.append("# the comparison was blocked for a reason not listed here: read summary.json's compare.")
    return "\n".join(parts)
