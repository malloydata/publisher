"""Diagnose, answer instrument: a Scorecard and its Measurement in, Findings out. Stdlib only.

No model and no call. The answer run's causes are diagnosed by an agent
(eval-diagnose, diagnose.py), which reads the queries that were run first.
What a script can say from the record alone is here:

  stale routes   STALE-ROUTES   dataset   a route stored for the question on this model version
                                          no longer gives the golden's value, or no longer runs
                                          because it names a field the model no longer has (SC3,
                                          score_rules.stale_routes)

  right with     STALE-ROUTES   dataset   the routes say the model lacks a definition the question
  no route                                rests on, so it has no route, and this try was right
                                          (score_rules.right_with_no_route). Never for a question
                                          whose routes say the data has no such thing.

A stale route is a finding against the set, never a search miss. A right
answer that took another route is "right, by another route" and makes nothing
stale. The fix is the golden agent's: it writes the routes again and a script
checks them (golden_routes.py rewrite); a value that moved is settled by who
has the authority (golden_routes.py rerun says how). Each Finding stores its
failure group (diagnose_rules.finding_group).

"Right with no route" is the same kind of finding: the routes line is what is
wrong. One right try may have built the missing definition by hand. When
every try of the check is right, the model does answer the question, and
"nothing to find" misreports it: the golden agent writes a route from what
the answers read, and a script checks that it gives the golden's value. The
rule is Score's (score_rules.right_with_no_route), the first box that holds
both a question's routes and a try's outcome; this box reads the Routes value
its Scorecard names only to apply it, and makes the Finding.
"""
from __future__ import annotations

from typing import Any

from boxes import values
from boxes.diagnose_rules import finding_group

INSTRUMENT = "answer"
# Cause -> (eval-diagnose code, owner).
CAUSES = {"stale routes": ("STALE-ROUTES", "dataset"),
          "right with no route": ("STALE-ROUTES", "dataset")}
FIX = ("have the golden agent write the routes again, checked by a script: golden_routes.py rewrite --set "
       "<set> --qid <qid>; a value that moved is settled by who has the authority (golden_routes.py rerun)")
# What to do about a question that was right although its routes say the model lacks a definition.
FIX_NO_ROUTE = ("when every try of the check is right, the model does answer it: have the golden agent write a "
                "route from what the answers read, checked by a script (golden_routes.py rewrite --set <set> "
                "--qid <qid>). When only some are right, the answer built the definition by hand: leave the line")


def _read(m: values.Measurement, qid: str) -> str:
    """What a try's final query was, in one line: what a route would be written from. Empty with none."""
    event = next((i.get("event") or {} for i in m.items if i.get("qid") == qid), {})
    return " ".join(str(event.get("final_query") or "").split())[:300]


def held_out(v: dict[str, Any]) -> bool:
    """Is this verdict's question held out (a holdout or test question, ledger.HELD_OUT_SPLITS)?"""
    import ledger
    return v.get("split") in ledger.HELD_OUT_SPLITS


def item(v: dict[str, Any], why: str, fix: str) -> dict[str, Any]:
    """One question of a Finding. A held-out question is in the Finding and flagged (`held_out`), and its
    `why` is empty: why a route is stale names the route, and a right try's query is an answer's query.
    Neither is stored for it, so no reader of the record (the history app, R show, box.py, a query of the
    history model) can show it. The golden agent, which holds every golden, works from the qid."""
    held = held_out(v)
    return {"qid": v["qid"], "status": v["status"], "try_outcome": v.get("try_outcome"),
            "why": "" if held else why, "fix": fix, **({"held_out": True} if held else {})}


def diagnose(sc: values.Scorecard, m: values.Measurement, at: str = "",
             fields: list[dict[str, Any]] | None = None, routes: values.Routes | None = None
             ) -> list[values.Finding]:
    """The Findings a script can make of one scored answer run: one for the
    questions whose routes are stale on this model version, and, with the
    Routes value the Scorecard names (`routes`), one for the questions that
    were right although their routes say the model lacks a definition."""
    from boxes import score_rules
    out = []
    stale = [v for v in sc.items if (v.get("search") or {}).get("stale_routes")]
    if stale:
        code, owner = CAUSES["stale routes"]
        items = [item(v, (v.get("search") or {}).get("stale_why") or "", FIX) for v in stale]
        out.append(values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id, need="",
                                  cause="stale routes", code=code, owner=owner, items=items, model={}, at=at,
                                  failure_group=finding_group(code)))
    by_qid = {it["qid"]: it for it in (routes.items if routes is not None else [])}
    right = [v for v in sc.items if score_rules.right_with_no_route(by_qid.get(v["qid"]), v.get("try_outcome"))]
    if right:
        code, owner = CAUSES["right with no route"]
        items = [item(v, "" if held_out(v) else (
                      "this try was right, and its routes say the model lacks a definition ("
                      + "; ".join(score_rules.lacks(by_qid[v["qid"]])) + ")"
                      + (f". Its query: {_read(m, v['qid'])}" if _read(m, v["qid"]) else "")), FIX_NO_ROUTE)
                 for v in right]
        out.append(values.Finding(instrument=INSTRUMENT, scorecard_id=sc.id, measurement_id=m.id, need="",
                                  cause="right with no route", code=code, owner=owner, items=items, model={},
                                  at=at, failure_group=finding_group(code)))
    return out


def lines(f: values.Finding, hidden: frozenset[str] | set[str] = frozenset()) -> list[str]:
    """A Finding in plain words, for box.py and R show. A question in `hidden` (a held-out one, when the
    conductor reads this) is counted, and never named with why its route is stale: that names its route."""
    hidden = {*hidden, *(i["qid"] for i in f.items if i.get("held_out"))}
    held = sum(1 for i in f.items if i["qid"] in hidden)
    return [f"{f.id}: {f.cause} ({len(f.items)} question(s); {f.code}, owner {f.owner}, {f.failure_group})",
            *[f"  {i['qid']}: {i.get('why') or 'a stored route is stale'}; fix: {i.get('fix') or FIX}"
              for i in f.items if i["qid"] not in hidden],
            *([f"  and {held} held-out question(s), not shown"] if held else [])]
