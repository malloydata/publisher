"""Diagnose, answer instrument: a Scorecard and its Measurement in, Findings out. Stdlib only.

No model and no call. The answer run's causes are diagnosed by an agent
(eval-diagnose, diagnose.py), which reads the queries that were run first.
What a script can say from the record alone is here:

  stale routes   STALE-ROUTES   dataset   the answer was right and search returned every
                                          field its final query read, yet the golden's routes
                                          for this model version say search missed (SC3)

A stale route is never a search miss. Whether the routes are stale or the
answer took another route the routes rightly leave out is the golden agent's
call, so the Finding asks it (golden_routes.py ask); the script only flags. Each Finding stores its
failure group (diagnose_rules.finding_group).
"""
from __future__ import annotations

from typing import Any

from boxes import values
from boxes.diagnose_rules import finding_group

INSTRUMENT = "answer"
# Cause -> (eval-diagnose code, owner).
CAUSES = {"stale routes": ("STALE-ROUTES", "dataset")}
FIX = ("ask the golden agent whether the routes are stale or the answer took another route: "
       "golden_routes.py ask --set <set> --qid <qid>")


def diagnose(sc: values.Scorecard, m: values.Measurement, at: str = "",
             fields: list[dict[str, Any]] | None = None) -> list[values.Finding]:
    """One Finding for the questions whose routes are stale on this model version."""
    stale = [v for v in sc.items if (v.get("search") or {}).get("stale_routes")]
    if not stale:
        return []
    code, owner = CAUSES["stale routes"]
    items = [{"qid": v["qid"], "status": v["status"], "try_outcome": v.get("try_outcome"),
              "used": (v.get("search") or {}).get("entities_required"), "fix": FIX} for v in stale]
    return [values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id, need="",
                           cause="stale routes", code=code, owner=owner, items=items, model={}, at=at,
                           failure_group=finding_group(code))]


def lines(f: values.Finding) -> list[str]:
    """A Finding in plain words, for box.py."""
    return [f"{f.id}: {f.cause} ({len(f.items)} item(s); {f.code}, owner {f.owner}, {f.failure_group})",
            *[f"  {i['qid']}: right ({i.get('try_outcome')}), search returned {i.get('used')}; {FIX}"
              for i in f.items]]
