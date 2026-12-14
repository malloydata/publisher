"""Diagnose, answer instrument: a Scorecard and its Measurement in, Findings out. Stdlib only.

No model and no call. The answer run's causes are diagnosed by an agent
(eval-diagnose, diagnose.py), which reads the queries that were run first.
What a script can say from the record alone is here:

  stale routes   STALE-ROUTES   dataset   a route stored for the question on this model version
                                          no longer gives the golden's value, or no longer runs
                                          because it names a field the model no longer has (SC3,
                                          score_rules.stale_routes)

A stale route is a finding against the set, never a search miss. A right
answer that took another route is "right, by another route" and makes nothing
stale. The fix is the golden agent's: it writes the routes again and a script
checks them (golden_routes.py rewrite); a value that moved is settled by who
has the authority (golden_routes.py rerun says how). Each Finding stores its
failure group (diagnose_rules.finding_group).
"""
from __future__ import annotations

from typing import Any

from boxes import values
from boxes.diagnose_rules import finding_group

INSTRUMENT = "answer"
# Cause -> (eval-diagnose code, owner).
CAUSES = {"stale routes": ("STALE-ROUTES", "dataset")}
FIX = ("have the golden agent write the routes again, checked by a script: golden_routes.py rewrite --set "
       "<set> --qid <qid>; a value that moved is settled by who has the authority (golden_routes.py rerun)")


def diagnose(sc: values.Scorecard, m: values.Measurement, at: str = "",
             fields: list[dict[str, Any]] | None = None) -> list[values.Finding]:
    """One Finding for the questions whose routes are stale on this model version."""
    stale = [v for v in sc.items if (v.get("search") or {}).get("stale_routes")]
    if not stale:
        return []
    code, owner = CAUSES["stale routes"]
    items = [{"qid": v["qid"], "status": v["status"], "try_outcome": v.get("try_outcome"),
              "why": (v.get("search") or {}).get("stale_why") or "", "fix": FIX} for v in stale]
    return [values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id, need="",
                           cause="stale routes", code=code, owner=owner, items=items, model={}, at=at,
                           failure_group=finding_group(code))]


def lines(f: values.Finding, hidden: frozenset[str] | set[str] = frozenset()) -> list[str]:
    """A Finding in plain words, for box.py and R show. A question in `hidden` (a held-out one, when the
    conductor reads this) is counted, and never named with why its route is stale: that names its route."""
    held = sum(1 for i in f.items if i["qid"] in hidden)
    return [f"{f.id}: {f.cause} ({len(f.items)} question(s); {f.code}, owner {f.owner}, {f.failure_group})",
            *[f"  {i['qid']}: {i.get('why') or 'a stored route is stale'}; fix: {FIX}" for i in f.items
              if i["qid"] not in hidden],
            *([f"  and {held} held-out question(s), not shown"] if held else [])]
