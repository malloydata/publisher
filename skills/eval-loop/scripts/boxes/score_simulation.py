"""Score, simulation instrument: the base replay's Measurement and a Candidate in, a Scorecard out. Stdlib only.

The quick latency instrument builds nothing and runs no query, so it has no
Measure of its own: what it reads is the base replay's Measurement (each
query's time, how often it runs, what answered it and its shape). Score asks
simulate.py's own forecast (`simulate.score`) what the Candidate's stored
tables would do to each query, and turns that into verdicts.

A Candidate here is a set of stored tables (today a simulate "option"), in
its `tables` (`candidate_of`), and its `aims` are the queries it is meant to
speed up. The baseline is the same forecast with no table. The Scorecard
names the Candidate in `candidate_id`: it has no Measurement of its own.

STATUS of a query, best first (STATUSES), and its `score`:

  stored     a stored table would answer it (or one answers it today)
  live       none would; `why` is simulate's reason (`why_not`)
  fails      it would fail under the option's extracts
  undecided  the base replay did not time it (it errored, or did not say what answered it)

`score` is minus the predicted time in ms, so higher is better.

Totals: `items`, each status's count, simulate's own option numbers
(`objective_after`, `p50_after_ms`, `p95_after_ms`, `saved_ms_per_day`,
`build_ms_per_day`, `usd_per_day`, `feasible`, `why_not`), and the two the
keep rule reads: `build_within_budget` (a day's builds fit
`max_build_ms_per_day`; None when a build time is unknown and the known ones
fit) and `cost_within_budget` (costmodel.within_budget; None when the option
is unpriced against a budget). Both are True with no limit set.

THE SCORER (`scorer`) records the method (`simulate.score`), whether its
read speeds and build factor were calibrated (`calibrated`, and from where),
and the objective it ran on whole (`objective`: the set's [performance]
constants, with every default said).
"""
from __future__ import annotations

import json
from typing import Any

from boxes import values

import costmodel  # noqa: E402
import ledger  # noqa: E402
import simulate  # noqa: E402

INSTRUMENT = "simulation"
STATUSES = ["stored", "live", "fails"]
UNDECIDED = "undecided"


def candidate_of(option: dict[str, Any], base_subject_id: str, aims: list[str] | None = None) -> values.Candidate:
    """A Candidate from one simulate option (options.json `options[]`): its tables."""
    return values.Candidate(base_subject_id=base_subject_id, diff="", tables=list(option.get("tables") or []),
                            aims=sorted(aims or []), title=str(option.get("option") or "option"))


def tables_of(c: values.Candidate | None) -> list[dict[str, Any]]:
    if c is None:
        return []
    if c.tables:
        return c.tables
    # A candidate stored before Candidate had `tables` kept them as JSON in its diff.
    try:
        return json.loads(c.diff)["tables"]
    except (ValueError, KeyError, TypeError):
        raise ValueError(f"Refused: candidate {c.id} holds no stored tables (its diff is not a simulate option). "
                         f"Fix: record it with `box.py candidate --options <options.json> --option <name>`.") from None


def budget(option: dict[str, Any], tables: list[dict[str, Any]], obj: dict[str, Any]) -> tuple[bool | None, bool | None]:
    """(builds within budget, cost within budget), as simulate.score reads its limits."""
    limit = obj.get("max_build_ms_per_day")
    known = sum(b["ms"] * b["per_day"] for b in option.get("builds") or [] if b.get("ms") is not None)
    build = True if not limit else False if known > limit else None if option.get("build_untimed") else True
    why = costmodel.within_budget(option.get("usd_per_day"), obj, obj.get("baseline_usd")) if tables else None
    cost = True if why is None else None if why.startswith(costmodel.UNPRICED) else False
    return build, cost


METHOD = "simulate.score"


def scorer(obj: dict[str, Any]) -> values.Scorer:
    """The simulation's Scorer: its method, and the constants and calibration it ran on."""
    return values.Scorer(instrument=INSTRUMENT, settings={
        "method": METHOD, "calibrated": bool(obj.get("calibratedFrom")),
        "calibrated_from": obj.get("calibratedFrom"),
        "objective": json.loads(json.dumps(obj, sort_keys=True, default=str))})


def score(base: values.Measurement, workload: values.Workload, obj: dict[str, Any],
          candidate: values.Candidate | None = None, by: values.Scorer | None = None) -> values.Scorecard:
    """The forecast for the candidate's tables (none: the baseline), one
    verdict per query of the base measurement, in its order."""
    if base.instrument != "replay":
        raise ValueError(f"Refused: a simulation reads a replay measurement, got a {base.instrument} one ({base.id}).")
    if base.workload_id != workload.id:
        raise ValueError(f"Refused: the measurement ({base.workload_id}) and the workload ({workload.id}) "
                         f"must be one workload.")
    made_by = by or scorer(obj)
    rows, _, _ = simulate.timed_rows([json.loads(json.dumps(it["event"])) for it in base.items])
    # As simulate.options does: today's cost is what a cost budget is a share of.
    first, _ = simulate.score(rows, [], obj, "baseline")
    obj = {**obj, "baseline_usd": first["usd_per_day"], "baseline_live_bytes": first["live_bytes_per_day"]}
    tables = tables_of(candidate)
    label = candidate.title if candidate else "baseline"
    option, preds = simulate.score(rows, tables, obj, label)
    by = {p["qid"]: p for p in preds}
    verdicts = []
    for it in base.items:
        p = by.get(it["qid"])
        if p is None:
            verdicts.append({"qid": it["qid"], "status": UNDECIDED, "score": None, "predicted_ms": None,
                             "before_ms": None, "answered_by": None, "table": None,
                             "why": "the base replay did not time it, or did not say what answered it"})
            continue
        status = "fails" if p["fails"] else "stored" if p["covered"] else "live"
        verdicts.append({"qid": p["qid"], "status": status, "score": -p["predicted_ms"],
                         "predicted_ms": p["predicted_ms"], "low_ms": p["low_ms"], "high_ms": p["high_ms"],
                         "before_ms": p["before_ms"], "answered_by": p["answered_by"], "table": p["table"],
                         "method": p["method"], "why": p["why_not"] if status != "stored" else p["method"]})
    build_ok, cost_ok = budget(option, tables, obj)
    count = {s: sum(1 for v in verdicts if v["status"] == s) for s in (*STATUSES, UNDECIDED)}
    totals = {"items": len(verdicts), **count,
              **{k: option.get(k) for k in ("objective_after", "p50_after_ms", "p95_after_ms", "saved_ms_per_day",
                                            "build_ms_per_day", "usd_per_day", "feasible", "why_not")},
              "build_within_budget": build_ok, "cost_within_budget": cost_ok,
              "candidate_id": candidate.id if candidate else None}
    return values.Scorecard(
        instrument=INSTRUMENT, measurement_id=base.id, key_id="", candidate_id=candidate.id if candidate else "",
        workload_id=workload.id, workload_version=workload.version, subject_id=base.subject_id,
        search_mode=base.search_mode, statuses=list(STATUSES), items=values.stamp(verdicts, workload), totals=totals,
        at=ledger.now(), scorer_id=made_by.id, items_version=workload.items_version,
        keys_version=workload.keys_version)


# ------------------------------------------------------------ the instrument
def workload_now(a: Any, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    from boxes import pin_replay
    return pin_replay.workload_now(a, st, w)


def objective(a: Any, w: values.Workload) -> dict[str, Any]:
    """The run's [performance] settings: the set's eval.toml, by default the
    one beside the query set (its defaults when there is none)."""
    import pathlib
    import config  # noqa: E402
    return simulate.objective(config.load(getattr(a, "set", None) or pathlib.Path(w.set_dir).parent))


def score_cli(st: Any, m: values.Measurement, w: values.Workload, by: values.Scorer,
              ctx: dict[str, Any]) -> values.Scorecard:
    """The forecast on the constants the Scorer names, so a Scorer with other
    constants makes another Scorecard of the same Measurement."""
    cand = st.candidate(ctx["candidate"]) if ctx.get("candidate") else None
    return score(m, w, by.settings["objective"], cand, by)


def line(sc: values.Scorecard) -> str:
    t = sc.totals
    return (f"scored {sc.id}: simulation of {sc.candidate_id or 'the baseline'}; stored {t['stored']}, "
            f"live {t['live']}, fails {t['fails']}, undecided {t['undecided']} of {t['items']}; "
            f"builds within budget {t['build_within_budget']}, cost within budget {t['cost_within_budget']}")


def keep_rule(a: Any) -> dict[str, Any]:
    from boxes import decide
    return decide.simulation_rule(a.latency_band, a.min_delta_ms)


def _spec():
    from boxes.instruments import Instrument, by_status
    return Instrument(
        name=INSTRUMENT, loop="latency", statuses=tuple(STATUSES), measure=None, live=False,
        workload_now=workload_now, scorer=lambda a, st, m, w: scorer(objective(a, w)),
        context=lambda a: {"candidate": a.candidate},
        context_of=lambda sc, w: {"candidate": sc.candidate_id or None}, score=score_cli, line=line,
        headline=("predicted p95 ms", "p95_after_ms"), keep_rule=keep_rule,
        # Stored: a table would answer it, the reading the replay's `stored` checks.
        readings={"stored": by_status(("stored",), ("live", "fails"))})


SPEC = _spec()
