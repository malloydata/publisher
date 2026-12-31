"""Finish a Measurement whose items did not all finish. Pure: values in, a value out.

A Measurement's id is made from what came back for each item (values.Value:
its items are content), so adding results changes it. A finished one is
therefore a NEW Measurement that names the unfinished one in `finishes` (a
parent), reuses every item that has a result, and holds a new result for
each item that had none. The unfinished one stays in the record as it was.

`unfinished(m, w)` lists the items to measure again: those with an error or
no stored item. The caller measures only those, with the same instrument,
subject and settings, and `finish(old, part)` merges the two, in the
workload's order.
"""
from __future__ import annotations

import dataclasses
from typing import Any

from boxes import measure_rules, values


class FinishRefused(ValueError):
    pass


def unfinished(m: values.Measurement, w: values.Workload) -> list[dict[str, Any]]:
    """The workload items with no result in `m`: an error, or not measured."""
    done = {i["qid"] for i in m.items if i.get("error") is None or measure_rules.skipped(i)}
    return [it for it in w.items if it["qid"] not in done]


def finish(old: values.Measurement, part: values.Measurement, w: values.Workload) -> values.Measurement:
    """`old` with each unfinished item replaced by `part`'s result for it."""
    if old.finished:
        raise FinishRefused(f"Refused: measurement {old.id} finished every item; there is nothing to finish.")
    # A release one of the two did not say is unknown, not another one (compare_rules, pin_rules.release_said).
    finishes, was, now = old.id, old.settings.get("serverRelease"), part.settings.get("serverRelease")
    if was != now and not (was and now):
        old, part = (dataclasses.replace(m, settings={**m.settings, "serverRelease": was or now}) for m in (old, part))
    for f, words in (("instrument", "instrument"), ("subject_id", "subject"), ("workload_id", "workload"),
                     ("settings", "settings")):
        if getattr(old, f) != getattr(part, f):
            raise FinishRefused(f"Refused: the new items were measured with another {words} "
                                f"({getattr(part, f)!r}, not {getattr(old, f)!r}), so they do not finish "
                                f"measurement {finishes}. Fix: measure them as it was measured.")
    by_old = {i["qid"]: i for i in old.items}
    by_new = {i["qid"]: i for i in part.items}
    items = []
    for it in w.items:
        q = it["qid"]
        kept = by_old.get(q)
        if kept is not None and kept.get("error") is None:
            items.append(kept)
        elif q in by_new:
            items.append(by_new[q])
        elif kept is not None:
            items.append(kept)
    return dataclasses.replace(old, items=items, ended_at=part.ended_at, finishes=finishes,
                               finished=all(i.get("error") is None or measure_rules.skipped(i) for i in items))
