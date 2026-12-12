#!/usr/bin/env python3
"""Speed findings from a query replay, one issue per source. Stdlib only.

  python3 diagnose.py --run <query-replay> --set <set-dir>   # calls this; no agent runs

A query replay (eval-loop's query_replay.py) has no verdicts to explain, only
timings, and every finding about them is a fact read off the replay. So nothing
here spawns an agent. Each source whose queries need attention gets one `issue`
event, component `performance`, owner `model` (a materialization lives in the
model's annotations) or `publisher`, and an `issue_status` event, `open`, as
a quality finding has. The codes are skill:eval-diagnose's, its speed codes
(diagnose_rules.CODES, kind `performance`):

  TABLE-REFUSED      a query reads a source whose stored table the build plan refuses
  TABLE-NOT-BUILT    a query reads a source with a declared table, and none is built
  SLOW-QUERY         a query's median is over the replay's budget (`budget_ms`), and neither of the above
  LIVE-FALLBACK      `servedFrom: live_fallback`: the stored table failed and the query ran live
  GATE-BLOCKED       the path report passed over a table for a string comparison it cannot prove
                     on the stored table (ROW_LEVEL_GATE, a collation): owned by Publisher, not
                     the model, and no other table on that source serves under that filter
  HOT-SOURCE         the source the replay spent most of its time (at least
                     HOT_SHARE) on, when it has no stored table and none of the
                     above names it. No query is over the budget: it says
                     where the time goes

A finding names the cause. Which table to put forward, if any, is the improve
step's (eval-loop's simulate.py and workflows/improve-latency.md).

The issues are appended to the replay's events.jsonl, replacing any this script
wrote before, so it can be re-run.
"""
from __future__ import annotations

import json
import pathlib
import sys
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import ledger  # noqa: E402
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-loop" / "scripts"))
import rules  # noqa: E402

BY = "perf_findings.py"


def findings(run: pathlib.Path) -> list[dict[str, Any]]:
    meta = json.loads((run / "run.json").read_text())
    mat = meta.get("materialization") or {}
    budget = meta.get("budgetMs")
    # A query with no time is left out, not counted as 0 ms: zero would make
    # its source look cheaper than it is.
    rows = [r for r in ledger.read_jsonl(run / "results.jsonl")
            if not r.get("error") and r.get("median_ms") is not None]
    persisted, refused = set(mat.get("persistSources") or []), set(mat.get("refusedSources") or [])
    bound = mat.get("bound")
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        src = r.get("source") or "(other)"
        # A table the build refused or never ran is a finding whatever the
        # timing: under budget today is not built, and the replay already
        # warned. Every query on the source is in the group, not only slow ones.
        if r.get("slow") or src in refused or (src in persisted and not bound):
            groups.setdefault(src, []).append(r)
    out = []
    for src, rs in sorted(groups.items(), key=lambda kv: -sum(r["median_ms"] for r in kv[1])):
        slow = sum(1 for r in rs if r.get("slow"))
        if src in refused:
            code, why = "TABLE-REFUSED", (f"`{src}` declares a stored table, and the build plan "
                                          "refuses it, so it computes live on every query. The "
                                          "refusal's message says what to change.")
        elif src in persisted and not bound:
            code, why = "TABLE-NOT-BUILT", (f"`{src}` declares a stored table, but none was built "
                                            "when the replay ran, so the replay timed the source live, "
                                            "not its table.")
        else:
            code, why = "SLOW-QUERY", f"queries on `{src}` take over the budget of {budget} ms."
        worst = max(r["median_ms"] for r in rs)
        out.append(ledger.event(
            "issue", issue_id=f"perf-{src}", subject=src, qids=sorted(r["qid"] for r in rs),
            primary_code=code, component="performance", owner="model",
            diagnosis=(f"{len(rs)} quer{'y' if len(rs) == 1 else 'ies'} on `{src}`, "
                       f"{slow} over the budget; {why}"),
            severity="high" if budget and worst > 4 * budget else "medium",
            confidence="high", diagnosedBy=BY,
            evidence={"source": src, "budgetMs": budget,
                      "medianMs": {r["qid"]: r["median_ms"] for r in rs},
                      "packageVersion": (meta.get("packageVersion") or {}).get("id")}))
    fallback: dict[str, list[str]] = {}
    for r in rows:
        if "live_fallback" in (r.get("served_from") or []):
            fallback.setdefault(r.get("source") or "(other)", []).append(r["qid"])
    for src, qids in sorted(fallback.items()):
        out.append(ledger.event(
            "issue", issue_id=f"perf-fallback-{src}", subject=src, qids=sorted(qids),
            primary_code="LIVE-FALLBACK", component="performance", owner="model",
            diagnosis=(f"the stored table for `{src}` failed at query time and the query ran "
                       "live. Read the server log before the model."),
            severity="medium", confidence="high", diagnosedBy=BY,
            evidence={"source": src}))
    for src, b in sorted(rules.string_gate_blocks(rows).items()):
        out.append(ledger.event(
            "issue", issue_id=f"perf-gate-{src}", subject=src, qids=sorted(map(str, b["qids"])),
            primary_code="GATE-BLOCKED", component="performance", owner="publisher",
            diagnosis=(f"{rules.STRING_GATE_SAYS} on `{src}` ({b['reason']}"
                       + (f": {b['detail']}" if b.get("detail") else "") + "). It is not a grain "
                       f"problem; {rules.STRING_GATE_FIX}."),
            severity="medium", confidence="high", diagnosedBy=BY,
            evidence={"source": src, "reason": b["reason"], "detail": b.get("detail")}))
    hot = hot_source(rows, persisted | refused, {(i.get("evidence") or {}).get("source")
                                                 for i in out})
    if hot:
        src, ms, share, qids = hot
        out.append(ledger.event(
            "issue", issue_id=f"perf-hot-{src}", subject=src, qids=qids,
            primary_code="HOT-SOURCE", component="performance", owner="model",
            diagnosis=(f"`{src}` takes {share:.0%} of the replay's time ({ms:g} ms across "
                       f"{len(qids)} quer{'y' if len(qids) == 1 else 'ies'} answered live, each "
                       f"counted as often as it ran), the largest share of any source with no "
                       f"stored table. No query is over the budget. The evidence's skip reasons "
                       f"say why existing tables did not answer."),
            severity="low", confidence="medium", diagnosedBy=BY,
            evidence={"source": src, "weightedMs": ms, "share": round(share, 3),
                      "skipReasons": skip_reasons(rows, set(qids)),
                      "shapes": {r["qid"]: r["shape"] for r in rows
                                 if r["qid"] in qids and r.get("shape")}}))
    return out


# The share of a replay's time one source must take to be named: chosen by
# judgement, not measured (eval-diagnose's SKILL.md says 30%).
HOT_SHARE = 0.3


def skip_reasons(rows: list[dict[str, Any]], qids: set[str]) -> dict[str, int]:
    """How often each path-report skip reason (GRAIN_TOO_COARSE, MISSING_FIELD,
    ...) kept an existing table from answering these queries, by query count."""
    out: dict[str, int] = {}
    for r in rows:
        if r["qid"] in qids:
            for reason in {s.get("reason") for s in r.get("skipped") or [] if s.get("reason")}:
                out[reason] = out.get(reason, 0) + 1
    return dict(sorted(out.items(), key=lambda kv: (-kv[1], kv[0])))


def hot_source(rows: list[dict[str, Any]], persisted: set[str], named: set[Any]
               ) -> tuple[str, float, float, list[str]] | None:
    """The unpersisted source with the largest share of the replay's time still
    answered live, when that share is at least HOT_SHARE and no other finding
    names it. The share is of the whole replay's time.

    Time is each query's median by how often it ran (`count`, 1 unless the
    replay came from a workload file). A query whose source could not be read
    off its text is left out: there is nothing to annotate.
    """
    cost: dict[str, float] = {}
    qids: dict[str, list[str]] = {}
    for r in rows:
        src = r.get("source")
        if r.get("median_ms") is None:
            continue
        ms = r["median_ms"] * (r.get("count") or 1)
        # Time a table already saves cannot be saved again: a query the path
        # report says a table answered does not count toward its source. One
        # with no path report (an older server) counts, as before.
        if (r.get("served_by") or {}).get("kind") not in (None, "live"):
            continue
        if src:
            cost[src] = cost.get(src, 0.0) + ms
            qids.setdefault(src, []).append(r["qid"])
    total = sum(r["median_ms"] * (r.get("count") or 1) for r in rows if r.get("median_ms") is not None)
    # Ruled out before the max, not after: a persisted source that costs more
    # must not hide an unpersisted one that also clears HOT_SHARE.
    cost = {s: c for s, c in cost.items() if s not in persisted and s not in named}
    if not cost or total <= 0:
        return None
    src = max(cost, key=lambda s: (cost[s], s))
    share = cost[src] / total
    if share < HOT_SHARE:
        return None
    return src, round(cost[src], 1), share, sorted(qids[src])


def write(run: pathlib.Path) -> list[dict[str, Any]]:
    issues = findings(run)
    mine = {i["issue_id"] for i in issues}
    old = {e.get("issue_id") for e in ledger.read_jsonl(run / "events.jsonl")
           if e.get("kind") == "issue" and e.get("diagnosedBy") == BY} if (run / "events.jsonl").is_file() else set()
    # Each finding opens with a status, as a quality finding does, so "open"
    # means one thing to every reader (propose_rules.open_findings).
    status = [ledger.event("issue_status", issue_id=i, status="open", at=ledger.now()) for i in sorted(mine)]
    ledger.replace_events(run / "events.jsonl",
                          lambda e: not ((e.get("kind") == "issue" and e.get("diagnosedBy") == BY)
                                         or (e.get("kind") == "issue_status" and e.get("issue_id") in mine | old)),
                          issues + status)
    return issues


def report(run: pathlib.Path, issues: list[dict[str, Any]]) -> None:
    meta = json.loads((run / "run.json").read_text())
    if not meta.get("budgetMs"):
        print("no budget_ms in [performance] or --budget-ms on the replay, so no query is over a budget "
              "and no SLOW-QUERY is reported; the other speed findings (TABLE-REFUSED, TABLE-NOT-BUILT, "
              "LIVE-FALLBACK, GATE-BLOCKED, HOT-SOURCE) still are.")
    for i in issues:
        print(f"  {i['primary_code']:18s} {i['issue_id']:32s} {', '.join(i['qids'])[:60]}")
    print(f"{len(issues)} speed issue(s) written to {run / 'events.jsonl'}")
