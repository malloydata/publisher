#!/usr/bin/env python3
"""What a day costs, today and with each option, in words. Stdlib only; read by
simulate.py's report. The numbers are simulate.score's and the rules are
costmodel.py's: this file only says them.

Every cost says its unit of time, whether it was measured or predicted, and
what it leaves out. An unknown is said to be unknown, never 0.
"""
from __future__ import annotations

import json
import math
import pathlib
from typing import Any

import costmodel
import dry_run_bytes

WEEK_HOURS = 168
NOT_PICKED = "not the simulation's pick, whose aim is speed"


def ends(o: dict[str, Any], key: str) -> tuple[float | None, float | None]:
    return o.get(f"{key}_low"), o.get(f"{key}_high")


def in_unit(o: dict[str, Any]) -> tuple[str, Any]:
    """The option's cost without a price: which number it is, and how to say it."""
    if o.get("cost_unit") == "bytes":
        return "warehouse_bytes_per_day", lambda low, high: (
            "unknown bytes" if low is None else f"{costmodel.bytes_text(low, high)} read")
    return "warehouse_ms_per_day", lambda low, high: (
        "unknown database time" if low is None else f"{costmodel.times_text(low, high)} of database time")


def amount(o: dict[str, Any]) -> str:
    """What a day costs with an option: bytes or time, with dollars where they are known."""
    key, said = in_unit(o)
    low, high = ends(o, key)
    usd = ends(o, "usd_per_day")
    dollars = "" if usd[0] is None or (usd[1] == 0 and not o.get("lake")) else f", {costmodel.usd_text(*usd)}"
    return f"{said(low, high)} a day{dollars}"


def against(now: tuple[float | None, float | None], then: tuple[float | None, float | None]) -> str | None:
    """A range beside today's, as a percentage: `12% less to 29% more`."""
    if None in (*now, *then) or not now[0] or not now[1]:
        return None

    def one(x: float) -> str:
        return "about the same" if abs(x) < 0.005 else f"{abs(x):.0%} {'more' if x > 0 else 'less'}"
    a, b = sorted((then[0] / now[0] - 1, then[1] / now[1] - 1))
    low, high = one(a), one(b)
    if low == high:
        return low
    if low.split()[-1] == high.split()[-1] and "same" not in (low + high):
        small, big = sorted((abs(a), abs(b)))
        return f"{small:.0%} to {big:.0%} {low.split()[-1]}"
    return f"{low} to {high}"


def refreshed(o: dict[str, Any], hours: float, obj: dict[str, Any]) -> tuple[float | None, float | None]:
    """The option's day in its own unit when every table refreshes each
    `hours` instead: its queries as they are, its builds as often as that."""
    unit = "bytes" if o.get("cost_unit") == "bytes" else "ms"
    parts, rate = o["cost_parts"], 24 / hours
    def billed(b: dict[str, Any], end: str) -> float | None:
        x = b.get(f"{unit}_{end}", b.get(unit))
        return costmodel.billed_bytes(x, obj, b.get("tables") or 1) if unit == "bytes" else x
    each = [{e: billed(b, e) for e in ("low", "high")} for b in o["builds"]]
    out = []
    for end in ("low", "high"):
        xs = [parts["live"][f"{unit}_{end}"], parts["reads"][f"{unit}_{end}"], *(b[end] for b in each)]
        out.append(None if None in xs else sum(xs[:2]) + sum(xs[2:]) * rate)
    return out[0], out[1]


def every(hours: float) -> str:
    return ("daily" if hours == 24 else "weekly" if hours == WEEK_HOURS else "hourly" if hours == 1 else
            f"every {hours:g} h" if hours < 48 else f"every {hours / 24:.3g} days")


def often(o: dict[str, Any]) -> str:
    """How often an option's tables refresh: one rhythm, or each table's own when they differ."""
    each = {b["table"]: b["per_day"] for b in o["builds"]}
    if len(set(each.values())) < 2:
        return every(24 / o["refreshes_per_day"])
    return ", ".join(f"{t} {every(24 / n)}" for t, n in each.items())


def few(x: float) -> str:
    return f"{x:,.0f}" if x >= 100 else f"{x:.2g}"


def reads_needed(b: dict[str, Any]) -> str:
    low, high = ends(b, "break_even_reads_per_refresh")
    if low is None:
        return "an unknown number of reads"
    if high is None:
        return f"at least {few(low)} read{'' if few(low) == '1' else 's'}"
    if few(low) == few(high):
        return f"{few(low)} read{'' if few(low) == '1' else 's'}"
    return f"{few(low)} to {few(high)} reads"


def break_even_line(b: dict[str, Any]) -> str:
    """Whether one table's reads pay for its builds."""
    name = b["table"]
    if not b["queries"]:
        return f"{name}: it answers no query itself; other tables are built on it"
    if b["pays_for_builds"] == "never":
        return f"{name}: never, on cost alone: a read of it costs no less than the live query"
    if b["break_even_reads_per_refresh_low"] is None:
        return f"{name}: cannot say: what a build, a live run or a read of it costs is unknown"
    need = f"{name}: a build pays for itself after {reads_needed(b)}"
    if b["reads_per_refresh"] is None:
        return f"{need} between refreshes. Cannot say how many there are: the workload's runs do not come from a log"
    line = f"{need}; the log shows {few(b['reads_per_refresh'])} between refreshes"
    if b["pays_for_builds"] == "yes":
        return f"{line}, so it pays"
    if b["pays_for_builds"] == "about even":
        return f"{line}, " + ("about even" if b["break_even_reads_per_refresh_high"] is not None else
                              "and the most it needs is unknown")
    high = b["break_even_reads_per_refresh_high"]
    days = math.ceil((high or b["break_even_reads_per_refresh_low"]) / b["reads_per_day"]) if b["reads_per_day"] else 0
    rhythm = every(24 * days) if days else ""
    slower = ("" if not days else f". Refreshed {rhythm} or less often, it pays" if high is not None else
              f". It needs a refresh {rhythm} or less often to pay, at the least")
    return f"{line}, so it costs more than it saves{slower}"


def build_known(b: dict[str, Any]) -> str:
    """What one build's bytes come from, and what would narrow them."""
    basis, high = str(b["bytes_basis"]), b.get("bytes_high")
    if basis == "unknown":
        return "unknown. Fix: simulate --dry-run-bytes, or [performance] source_bytes"
    if basis.startswith("largest query"):
        return (f"at least the {basis}" + (", at most every table it reads" if high is not None else
                                           ", and the most is unknown") + "; a dry run (--dry-run-bytes) settles it")
    if basis == "summary fact":
        basis = "size as given"
    return "a dry run" if basis == "dry_run" else basis if b.get("bytes_low") == high else f"at most its {basis}"


def difference(now: tuple[float | None, float | None], then: tuple[float | None, float | None], unit: str) -> str:
    """Whether an option costs more or less than today, first in words."""
    if None in now or then[0] is None:
        return ""
    said = costmodel.bytes_text if unit == "bytes" else costmodel.times_text
    if then[0] > now[1]:
        return f". It costs {said(then[0] - now[1], None if then[1] is None else then[1] - now[0])} a day more than it saves"
    if then[1] is not None and then[1] < now[0]:
        return f". It saves {said(now[0] - then[1], now[1] - then[0])} a day"
    return ". It may cost more or less than today: the parts below say why"


def how_known(parts: dict[str, Any], o: dict[str, Any], unit: str, live_from: str) -> list[str]:
    """Each part of the option's day, and what its range comes from."""
    text = costmodel.bytes_text if unit == "bytes" else costmodel.times_text
    out = [f"Still answered live: {text(*ends(parts['live'], unit))}, {live_from}"]
    if o["break_even"]:
        out.append(f"Read from the tables: {text(*ends(parts['reads'], unit))}, predicted"
                   + (": from the smallest read the warehouse bills to the whole table" if unit == "bytes"
                      and ends(parts["reads"], unit)[0] != ends(parts["reads"], unit)[1] else ""))
        basis = "; ".join(f"{b['table']}: {build_known(b)}" for b in o["builds"])
        guessed = [b["table"] for b in o["builds"] if not b.get("ms_given")]
        timed = ("each build's time as given" if not guessed else
                 ("" if len(guessed) == len(o["builds"]) else f"{', '.join(guessed)}: ")
                 + "from the slowest live query each replaces, a guess")
        out.append(f"Building the tables, {often(o)}: {text(*ends(parts['builds'], unit))}, predicted"
                   + (f" ({basis})" if unit == "bytes" else f" ({timed})"))
    return out


def live_from(sim: dict[str, Any], o: dict[str, Any], unit: str) -> str:
    """Where the numbers of an option's live queries come from: the replay, or a dry run of bytes it did not report."""
    how = {p["bytes_basis"] for p in sim["predictions"] if p["option"] == o["option"] and not p["covered"]}
    if unit == "ms" or how <= {"reported"}:
        return "from the replay"
    return ("from dry runs" if how == {dry_run_bytes.DRY_RUN} else "partly from dry runs"
            if how <= {"reported", dry_run_bytes.DRY_RUN} else "some unknown")


def cheapest_line(sim: dict[str, Any], cheap: dict[str, Any]) -> str:
    """The cheapest option, by the one unit every option was ranked in
    (simulate.spend_unit). None is named when an option's cost in it is
    unknown: an unknown is not dearer than a known one."""
    unit = cheap["ranked_by"]
    key = {"usd": "usd_per_day", "bytes": "warehouse_bytes_per_day", "ms": "warehouse_ms_per_day"}[unit]
    ran = [o for o in sim["options"] if o.get("builds") or not o.get("tables")]
    if blank := [o for o in ran if o.get(key) is None]:
        why = next((o["cost_unknown"] for o in blank if o.get("cost_unknown")), None)
        return f"  Cheapest: cannot say: what {', '.join(o['option'] for o in blank[:3])} costs is not known" + (
            f" ({why})" if why else "")
    what = ("the model as it is" if not cheap.get("tables") else
            f"{cheap['option']}: {amount(cheap)}, p95 {costmodel.times_text(cheap['p95_after_ms'], cheap['p95_after_ms'])}")
    # A range that reaches below it: the cheapest is a prediction, not a fact.
    rivals = [o for o in ran if o is not cheap and o.get("feasible") and o.get(f"{key}_low") is not None
              and o[f"{key}_low"] < cheap[key]]
    less = "".join(f". Option {o['option']} may cost less: {amount(o)}" for o in rivals[:2])
    if unit == "usd":
        return f"  Cheapest{', as predicted' if rivals else ''}: {what}; {NOT_PICKED}{less}"
    why = next((o["cost_unknown"] for o in ran if o.get("usd_per_day") is None and o.get("cost_unknown")), "")
    lake = ". The managed lake's own work is not in it" if any(o.get("lake") for o in ran) else ""
    return (f"  Cheapest by {'the bytes the warehouse reads' if unit == 'bytes' else 'the time the database works'}, since not "
            f"every option has a price{f' ({why})' if why else ''}: {what}; {NOT_PICKED}{lake}{less}")


def not_counted(sim: dict[str, Any], base: dict[str, Any]) -> list[str]:
    """What the costs do not count."""
    obj, out = sim["objective"], []
    a_day = base.get("warehouse_bytes_per_day")
    if costmodel.billing(obj) == "bytes" and a_day is not None:
        tib = a_day * 30 / costmodel.TIB
        if not obj.get("free_tib_per_month"):
            out.append(f"what the account scans free each month (BigQuery on demand: 1 TiB; this workload reads "
                       f"{tib:.2g} TiB a month" + (", so the bill may be $0)" if tib < 1 else ")"))
        out.append("discounts")
    if sim.get("replay_bytes"):
        read = sim["replay_bytes"]
        out.append(f"this run's own replays (the one simulated read {costmodel.bytes_text(read, read)})")
    return out


def lines(sim: dict[str, Any]) -> list[str]:
    """The cost block: today, the pick, what each table needs to pay, a slower
    refresh, the cheapest beside the pick, and what is left out."""
    named = {n: o for o in sim["options"] for n in [o["option"], *(o.get("also") or [])]}
    base = named.get("baseline")
    if not base or not base.get("cost_parts"):
        return []
    obj = sim["objective"]
    key, said = in_unit(base)
    unit = "bytes" if key == "warehouse_bytes_per_day" else "ms"
    now, now_usd = ends(base, key), ends(base, "usd_per_day")
    out = ["", f"cost: {base['cost_method']}"]
    runs = sum(p["count"] for p in sim["predictions"] if p["option"] == base["option"])
    measured = {p["bytes_basis"] for p in sim["predictions"] if p["option"] == base["option"]} <= {"reported"}
    out.append(f"  Today, {'measured' if unit == 'ms' or measured else 'partly from dry runs'}: the "
               f"{sum(1 for p in sim['predictions'] if p['option'] == base['option'])} replayed queries, {runs:.3g} runs a "
               f"day: {said(*now)} a day" + dollars(now_usd, obj))
    out += [f"    {x}" for x in sim.get("log_cost") or []]
    aims = ["cheapest", "closest"] if obj.get("objective") == "targets" else ["fastest"]
    pick = next((named[n] for n in aims if n in named and named[n].get("tables")), None)
    # A table a person wrote may have no forecast, and then no pick holds it: what they asked about is shown too.
    asked = named.get("candidate") or (named.get("all") or next((o for o in sim["options"] if o.get("tables")), None)
                                       if sim.get("tier") == "hand" else None)
    for shown in [o for i, o in enumerate((pick, asked)) if o and not (i and o is pick)]:
        out += option_lines(sim, shown, now)
    cheap = named.get("cheapest")
    if pick and cheap and cheap is not pick:
        out.append(cheapest_line(sim, cheap))
    if missing := not_counted(sim, base):
        out.append("  Not in these numbers: " + "; ".join(missing))
    return out


def option_lines(sim: dict[str, Any], pick: dict[str, Any], now: tuple[float | None, float | None]) -> list[str]:
    """One option's day beside today's (`now`): its parts, what its tables
    need to pay, and a weekly refresh."""
    obj, out = sim["objective"], []
    key, said = in_unit(pick)
    unit = "bytes" if key == "warehouse_bytes_per_day" else "ms"
    then = ends(pick, key)
    share = against(now, then)
    out.append(f"  With {pick['option']}, predicted, refreshed {often(pick)}: "
               f"{said(*then)} a day" + (f" ({share})" if share else "")
               + dollars(ends(pick, "usd_per_day"), obj) + difference(now, then, unit))
    out += [f"    {x}" for x in how_known(pick["cost_parts"], pick, unit, live_from(sim, pick, unit))]
    if costmodel.billing(obj) == "uptime" and pick["cost_parts"]["reads"]["ms_high"]:
        out.append("    A table in the same warehouse does not lower the second number by itself: reading it wakes "
                   "the warehouse too")
    if pick.get("lake"):
        out.append("    The managed lake's own work is not in these " + ("bytes" if unit == "bytes" else "times"))
    out.append("  Reads that pay for a build (reported, never a reason to refuse a table):")
    out += [f"    {break_even_line(b)}" for b in pick["break_even"]]
    if (obj.get("max_staleness_hours") or 0) < WEEK_HOURS and None not in then:
        weekly = refreshed(pick, WEEK_HOURS, obj)
        share = against(now, weekly)
        out.append(f"  Refreshed weekly instead: {said(*weekly)} a day" + (f" ({share})" if share else "")
                   + ". How old an answer may be is freshness_hours")
    return out


def dollars(usd: tuple[float | None, float | None], obj: dict[str, Any]) -> str:
    """The dollars of a day beside its bytes or time, and the month's."""
    if usd[0] is None:
        return ""
    b = costmodel.billing(obj)
    if b == "uptime":
        return (f". A query has no cost of its own here: if the warehouse already runs for others, ${usd[0]:.3g} a "
                f"day; if this is all it runs, "
                + (f"up to ${usd[1]:.3g} a day" if usd[1] is not None else "unknown"))
    if b == "fixed" and not usd[1]:
        return ", $0 more: the database costs the same whether it runs or not"
    month = tuple(None if x is None else x * 30 for x in usd)
    price = "list price" if obj.get("price_basis") == "list_price" else "the set's prices"
    return f". At {price}: {costmodel.usd_text(*usd)} a day, {costmodel.usd_text(*month)} a month"


def log_lines(rows: list[dict[str, Any]]) -> list[str]:
    """What the log says beside a replay's own numbers: the share of its runs
    the replayed queries are, what the rest read, and the share its result
    cache answered, which a replay times and prices as if none were."""
    logged = [r["logged"] for r in rows if r.get("logged")]
    log = next((x["log"] for x in logged if x.get("log")), None)
    if not log or not log["runs"]:
        return [] if logged else ["Their runs a day do not come from a log, so this is not what a day really costs"]
    mine = sum(x["runs"] for x in logged)
    out = [f"They are {mine / log['runs']:.0%} of the log's runs"
           + ("" if mine >= log["runs"] else ". The rest is not priced")]
    if log.get("bytes_runs"):
        a_day = log["bytes"] / log["days"]
        part = "" if log["bytes_runs"] == log["runs"] else f" ({log['bytes_runs']} of its {log['runs']} runs say)"
        out.append(f"The whole log read {costmodel.bytes_text(a_day, a_day)} a day{part}")
        cached, of = (sum(x.get(k) or 0 for x in logged) for k in ("cached_runs", "bytes_runs"))
        if cached:
            out.append(f"{cached / of:.0%} of these queries' logged runs read 0 bytes: the warehouse's result cache "
                       f"answered them free. The numbers here count every run as billed unless [performance] "
                       f"cache_hit_rate says otherwise")
    return out


def replay_bytes(rows: list[dict[str, Any]]) -> tuple[int | None, int]:
    """What a replay's own calls read, warm-ups too, and how many queries did not say. None when none said."""
    said = [r["replay_bytes"] for r in rows if r.get("replay_bytes") is not None]
    return (sum(said) if said else None), len(rows) - len(said)


def replays_words(runs: pathlib.Path, workflow: str) -> str:
    """What one workflow run's replays read from the warehouse, all together: a measurement has a cost of its own.
    Empty when the run made none."""
    total, silent, n = None, 0, 0
    for f in sorted(runs.glob(f"l-{workflow}-*/results.jsonl")):
        got, quiet = replay_bytes([json.loads(x) for x in f.read_text().splitlines() if x.strip()])
        total, silent, n = total if got is None else (total or 0) + got, silent + quiet, n + 1
    if not n:
        return ""
    what = f"this run's own {n} replay{'s' if n != 1 else ''} read"
    if total is None:
        return f"{what} an unknown number of bytes: the server did not report them"
    return f"{what} {costmodel.bytes_text(total, total)}" + (
        f", and {silent} timed queries did not say" if silent else "") + ". No option's cost holds it"


# ------------------------------------------------------------------ predicted against measured

PARTS = {"live": "queries still answered live", "reads": "reads of the tables", "builds": "builds"}


def measured_cost(sim: dict[str, Any], opt: dict[str, Any], checked: list[dict[str, Any]],
                  replay: dict[str, dict[str, Any]], built: list[dict[str, Any]]) -> dict[str, Any]:
    """One option's day as it was predicted and as a replay of the built
    tables measured it, for each part and in each unit (`bytes`, `ms`):
    `low`, `high`, `measured`, and `today` for the queries. Both sides count
    the queries `checked` (simulate.check) and no other. A part any of whose
    numbers the replay did not report is None, never a sum of the rest."""
    obj = sim["objective"]
    said = {p["qid"]: p for p in sim["predictions"] if p["option"] == opt["option"]}

    def day(qs: list[tuple[float | None, float]], unit: str) -> float | None:
        if any(x is None for x, _ in qs):
            return None
        return sum((costmodel.billed_bytes(x, obj) if unit == "bytes" else x) * n for x, n in qs)
    out: dict[str, Any] = {"queries": len(checked), "refreshes_per_day": opt.get("refreshes_per_day")}
    # The tables the option builds, against the builds the replay's server reported.
    out["builds_unreported"] = max(0, len(opt.get("builds") or []) - len(built))
    today = {p["qid"]: p for p in sim["predictions"] if p["option"] == "baseline"}
    for unit in ("bytes", "ms"):
        rows: dict[str, dict[str, float | None]] = {}
        for part, covered in (("live", False), ("reads", True)):
            its = []
            for c in checked:
                p = said[c["qid"]]
                # A read the managed lake answers is not the warehouse's.
                if c["predicted_covered"] == covered and p.get("ran_on") != "lake":
                    its.append((p, replay[c["qid"]], c["count"] * (1 - (p.get("cache_hit_rate") or 0))))

            def of(pick: Any) -> float | None:
                return day([(pick(p, m), n) for p, m, n in its], unit)
            if unit == "bytes":
                rows[part] = {"low": of(lambda p, m: p.get("bytes_low", p.get("bytes"))),
                              "high": of(lambda p, m: p.get("bytes_high", p.get("bytes"))),
                              "measured": of(lambda p, m: m.get("query_cost_bytes"))}
            else:
                rows[part] = {"low": of(lambda p, m: p.get("low_ms", p["predicted_ms"])),
                              "high": of(lambda p, m: p.get("high_ms", p["predicted_ms"])),
                              "measured": of(lambda p, m: m.get("median_ms"))}
        builds, key = opt.get("builds") or [], "scannedBytes" if unit == "bytes" else "buildMs"
        rate = opt.get("refreshes_per_day") or 1
        rows["builds"] = {
            **{e: day([(b.get(f"{unit}_{e}", b.get(unit)), b.get("per_day") or rate) for b in builds], unit)
               for e in ("low", "high")},
            "measured": None if out["builds_unreported"] else day([(b.get(key), rate) for b in built], unit)}
        rows["day"] = {k: None if None in (xs := [rows[p][k] for p in PARTS]) else sum(xs)
                       for k in ("low", "high", "measured")}
        base = [today.get(c["qid"]) for c in checked]
        rows["day"]["today"] = None if None in base else day(
            [(p.get("bytes") if unit == "bytes" else p["before_ms"], p["count"] * (1 - (p.get("cache_hit_rate") or 0)))
             for p in base], unit)
        out[unit] = {p: {k: None if x is None else round(x, 1) for k, x in v.items()} for p, v in rows.items()}
    return out


def measured_lines(cost: dict[str, Any] | None) -> list[str]:
    """`measured_cost` in words: each part, predicted then measured, in bytes and in database time."""
    if not cost:
        return []
    out = []
    for unit, text in (("bytes", costmodel.bytes_text), ("ms", costmodel.times_text)):
        rows = cost[unit]
        if all(rows[p]["measured"] is None for p in PARTS):
            out.append(f"a day's {'bytes read' if unit == 'bytes' else 'database time'}: not measured, since the replay "
                       f"did not report it")
            continue
        out.append(f"a day's {'bytes read' if unit == 'bytes' else 'database time'}, over the {cost['queries']} queries "
                   f"checked:")
        for part, name in {**PARTS, "day": "the day"}.items():
            r = rows[part]
            m = r["measured"]
            where = ("" if None in (m, r["low"], r["high"]) else ", inside the forecast" if r["low"] * 0.999 <= m <= r["high"] * 1.001 else
                     ", below the forecast" if m < r["low"] else ", above the forecast")
            line = (f"  {name}: predicted {text(r['low'], r['high'])}, measured "
                    + (text(m, m) + where if m is not None else "not known"
                       + (f" ({cost['builds_unreported']} builds not reported)"
                          if cost["builds_unreported"] and part in ("builds", "day") else "")))
            now = r.get("today")
            out.append(line + (f"; today {text(now, now)}" + (f", so {share}" if m is not None and (
                share := against((now, now), (m, m))) else "") if now is not None else ""))
    return out


# ------------------------------------------------------------------ limits

def overshoot(o: dict[str, Any], obj: dict[str, Any]) -> tuple[int, float] | None:
    """How far an option is from the limits a person set: how many cannot be
    checked, then by how much it is over the rest, summed as shares of each.
    None when something other than a limit rules it out, which no nearer
    number would fix."""
    limits = ("max_usd_per_day", "max_cost_vs_baseline", "max_bytes_per_day", "max_build_ms_per_day", "max_query_ms")
    if any(not any(k in w for k in limits) for w in o.get("blocked") or []):
        return None
    over = sum(c["over_by"] or 0 for c in o.get("limits") or [])
    build = sum(b["ms"] * b["per_day"] for b in o.get("builds") or [] if b["ms"] is not None)
    if obj.get("max_build_ms_per_day"):
        over += max(0.0, build / obj["max_build_ms_per_day"] - 1)
    over += o.get("query_over_by") or 0.0
    return sum(1 for c in o.get("limits") or [] if c["status"] == costmodel.CANNOT_CHECK), round(over, 6)


def closest(options: list[dict[str, Any]], obj: dict[str, Any]) -> dict[str, Any] | None:
    """When no option that builds a table meets every limit: the one nearest
    to them. None when one does, or when no limit is what stops them."""
    built = [o for o in options if o.get("tables")]
    if not built or any(o["feasible"] for o in built):
        return None
    near = [(overshoot(o, obj), o) for o in built]
    ranked = sorted(((far, o["option"], o) for far, o in near if far is not None), key=lambda x: x[:2])
    return ranked[0][2] if ranked else None


def limit_lines(sim: dict[str, Any]) -> list[str]:
    """What the limits a person set did: today against each, and, when no
    option meets them, which limit stopped each and the nearest one."""
    obj = sim["objective"]
    base = next((o for o in sim["options"] if o["option"] == "baseline" or "baseline" in (o.get("also") or [])), None)
    out = [f"limit on the model as it is: {c['why']}" for c in (base or {}).get("limits") or [] if c["why"]]
    near = next((o for o in sim["options"] if o["option"] == sim.get("closest_to_limits")), None)
    if near:
        out += ["no option with a table meets every limit. What stopped each:"]
        stopped: dict[str, list[str]] = {}
        for o in sim["options"]:
            if o.get("tables"):
                stopped.setdefault(o["why_not"], []).append(o["option"])
        out += [f"  {', '.join(names)}: {why}" for why, names in stopped.items()]
        speed = ("its speed is not known: " + "; ".join(near["cannot_tell"]["missing"]) if near.get("cannot_tell") else
                 f"p95 {costmodel.time_text(near['p95_before_ms'])} -> {costmodel.time_text(near['p95_after_ms'])}")
        out.append(f"closest: {near['option']}: {amount(near)}, {speed}. It is not picked. To take it, change the "
                   f"limit, which is its owner's to say")
    return [""] + out if out else []
