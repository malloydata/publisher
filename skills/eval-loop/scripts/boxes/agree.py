"""Agreement: two Scorecards of the same items in, an Agreement out. Pure. It decides nothing.

For two Scorecards where the scorer or the instrument differs: a new judge
prompt against the old one on one Measurement; the simulation's forecast
against a replay of the built tables; the search check against the answer
run. Each side's verdicts are reduced to `pass`, `fail` or `undecided` by a
reading its instrument declares (instruments.Instrument.readings; the first
is the default):

  search      found        found by the first search on every try passes; a later search, a listing or never fails
  answer      passed       pass passes, unsure or fail fails
  replay      answer_held  same passes; changed, failed or missing fails
              stored       a stored table answered it passes, live fails
  simulation  stored       stored passes, live or fails fails

Anything else, and an item missing from a side, is `undecided` on that
side. The share that agree is over the items decided on both sides.

It refuses two Scorecards of different items: their items versions differ
(or, pinned before items were hashed, their workloads).
"""
from __future__ import annotations

from typing import Any

from boxes import instruments, values

COUNTS = ("both_pass", "both_fail", "only_a", "only_b", "undecided_a", "undecided_b")


class AgreeRefused(ValueError):
    pass


def reading(sc: values.Scorecard, name: str | None) -> tuple[str, Any]:
    readings = instruments.get(sc.instrument).readings
    name = name or next(iter(readings))
    if name not in readings:
        raise AgreeRefused(f"Refused: the {sc.instrument} instrument has no reading {name!r}. "
                           f"Fix: one of {', '.join(readings)}.")
    return name, readings[name]


def agree(a: values.Scorecard, b: values.Scorecard, a_reading: str | None = None,
          b_reading: str | None = None) -> values.Agreement:
    if a.id == b.id:
        raise AgreeRefused(f"Refused: scorecard {a.id} is named on both sides. Fix: name two scorecards.")
    same = (a.items_version == b.items_version) if (a.items_version and b.items_version) \
        else a.workload_id == b.workload_id
    if not same:
        raise AgreeRefused(f"Refused: scorecards {a.id} and {b.id} are of different items (items version "
                           f"{a.items_version or a.workload_id} and {b.items_version or b.workload_id}). "
                           f"Fix: agree two scorecards of one workload.")
    an, af = reading(a, a_reading)
    bn, bf = reading(b, b_reading)
    A, B = {v["qid"]: v for v in a.items}, {v["qid"]: v for v in b.items}
    items = []
    for q in list(A) + [q for q in B if q not in A]:
        x = af(A[q]) if q in A else "undecided"
        y = bf(B[q]) if q in B else "undecided"
        items.append({"qid": q, "a_status": A[q]["status"] if q in A else None,
                      "b_status": B[q]["status"] if q in B else None, "a": x, "b": y})
    n = {k: 0 for k in COUNTS}
    for i in items:
        n["undecided_a"] += i["a"] == "undecided"
        n["undecided_b"] += i["b"] == "undecided"
        if "undecided" in (i["a"], i["b"]):
            continue
        n[{("pass", "pass"): "both_pass", ("fail", "fail"): "both_fail",
           ("pass", "fail"): "only_a", ("fail", "pass"): "only_b"}[(i["a"], i["b"])]] += 1
    decided = n["both_pass"] + n["both_fail"] + n["only_a"] + n["only_b"]
    return values.Agreement(a_scorecard_id=a.id, b_scorecard_id=b.id, a_instrument=a.instrument,
                            b_instrument=b.instrument, a_reading=an, b_reading=bn, items=items, counts=n,
                            agree_share=(n["both_pass"] + n["both_fail"]) / decided if decided else None)


def line(g: values.Agreement) -> str:
    """What `box.py agree` prints."""
    n = g.counts
    decided = n["both_pass"] + n["both_fail"] + n["only_a"] + n["only_b"]
    share = "-" if g.agree_share is None else f"{g.agree_share:.0%}"
    return (f"agreed {g.id}: {g.a_instrument} ({g.a_reading}) and {g.b_instrument} ({g.b_reading}) agree on "
            f"{n['both_pass'] + n['both_fail']} of {decided} items decided on both ({share}); both pass "
            f"{n['both_pass']}, both fail {n['both_fail']}, only A {n['only_a']}, only B {n['only_b']}; "
            f"undecided on A {n['undecided_a']}, on B {n['undecided_b']}")
