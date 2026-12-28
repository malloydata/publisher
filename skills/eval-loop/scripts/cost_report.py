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
import rules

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
    least = costmodel.least_usd(o) if usd[0] is None else 0
    dollars = (f", at least ${least:.3g}" if least else
               "" if usd[0] is None or (usd[1] == 0 and not o.get("lake")) else f", {costmodel.usd_text(*usd)}")
    if low is None and o.get("warehouse_ms_per_day_low") is not None:
        # Its bytes are not known, so its time is what it was compared by.
        return (f"{costmodel.times_text(*ends(o, 'warehouse_ms_per_day'))} of database time a day{dollars}: "
                f"not every query's bytes are known")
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
    if b["pays_for_builds"] is None:
        return f"{line}. Cannot say whether it pays: the most it needs is unknown"
    if b["pays_for_builds"] == "yes":
        return f"{line}, so it pays"
    if b["pays_for_builds"] == "about even":
        return f"{line}, about even"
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
    how = {p["bytes_basis"] for p in sim["predictions"] if p["option"] == o["option"] and not p["covered"]
           and not p.get("fails")}
    if unit == "ms" or how <= {"reported"}:
        return "from the replay"
    return ("from dry runs" if how == {dry_run_bytes.DRY_RUN} else "partly from dry runs"
            if how <= {"reported", dry_run_bytes.DRY_RUN} else "partly unknown")


KEYS = dict(costmodel.COMPARED_IN)
IN_WORDS = {"bytes": "the bytes the warehouse reads", "ms": "the time the database works"}


def cheapest_line(sim: dict[str, Any], cheap: dict[str, Any], picked: bool = False) -> str:
    """The cheapest option in one sentence, and in a second the one thing a
    reader most needs beside it: an option in the table that looks cheaper and
    may not be picked, else a missing price and what stood in for it, else an
    option whose range reaches below it. The table of options has the rest.
    None is named when nothing says what some option costs."""
    every_ = [o for o in sim["options"] if o is not cheap and (o.get("builds") or not o.get("tables"))]
    # Only those a person could take: one a limit rules out is not cheaper for them.
    ran = [o for o in every_ if o.get("feasible")]
    named = "Cheapest within the limits" if len(ran) < len(every_) else "Cheapest"
    units = [(o, costmodel.compared_in(cheap, o)) for o in ran]
    if blank := [o for o, u in units if u is None]:
        why = next((o["cost_unknown"] for o in [*blank, cheap] if o.get("cost_unknown")), None)
        return f"  {named}: cannot say: what {', '.join(o['option'] for o in blank[:3])} costs is not known" + (
            f" ({why})" if why else "")
    what = ("the model as it is" if not cheap.get("tables") else
            ("" if cheap["option"] == "cheapest" else f"{cheap['option']}, ")
            + f"{amount(cheap)}, p95 {costmodel.times_text(cheap['p95_after_ms'], cheap['p95_after_ms'])}")


    def under(o: dict[str, Any], key: str) -> bool:
        # Its least is below the cheapest's own least, in the unit both have.
        least = cheap.get(f"{key}_low")
        least = least if least is not None else cheap.get(key)
        return None not in (o.get(f"{key}_low"), least) and o[f"{key}_low"] < least
    lower = [o for o, u in units if under(o, KEYS[u])]
    never = cheap.get("never_picked") or {}
    barred = next(((o, t) for o in lower for t in map(costmodel.candidate_name, o.get("tables") or []) if t in never), None)
    short = [words for unit, words in IN_WORDS.items() if any(u == unit for _, u in units)]
    if barred:
        o, table = barred
        key = KEYS[costmodel.compared_in(cheap, o)]
        most = o.get(f"{key}_high")
        verb = "is forecast to cost less" if most is not None and cheap.get(key) is not None and most < cheap[key] else "may cost less"
        reason = (f"Option {o['option']} {verb} ({amount(o)}), but the search never picks one of its tables: {table} "
                  f"({never[table]})")
    elif short:
        why = next((o["cost_unknown"] for o in [*(o for o, u in units if u != "usd"), cheap]
                    if o.get("usd_per_day") is None and o.get("cost_unknown")), "")
        reason = (f"An option with no price is compared by {', or else '.join(short)}{f' ({why})' if why else ''}"
                  + ("; the managed lake's own work is not in that" if any(o.get("lake") for o in [*ran, cheap]) else ""))
    elif lower:
        reason = f"Option {lower[0]['option']} may cost less: {amount(lower[0])}"
    else:
        reason = ""
    return (f"  {named}{', as predicted' if lower else ''}: {what}" + ("" if picked else f"; {NOT_PICKED}")
            + (f". {reason}" if reason else ""))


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
    read, silent = sim.get("replay_bytes") or (None, 0)
    if read:
        out.append(f"this run's own replays (the one simulated read "
                   + (f"at least {costmodel.bytes_text(read, read)}: {unsaid(silent)})" if silent else
                      f"{costmodel.bytes_text(read, read)})"))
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
    how = {p["bytes_basis"] for p in sim["predictions"] if p["option"] == base["option"]}
    known = ("measured" if unit == "ms" or how <= {"reported"} else "from dry runs" if how == {dry_run_bytes.DRY_RUN} else
             "partly from dry runs" if dry_run_bytes.DRY_RUN in how else "partly unknown")
    out.append(f"  Today, {known}: the "
               f"{costmodel.counted(sum(1 for p in sim['predictions'] if p['option'] == base['option'])).replace(' ', ' replayed ')}, {runs:.3g} runs a "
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
    if cheap and (obj.get("objective") == "targets" or pick and cheap is not pick):
        out.append(cheapest_line(sim, cheap, cheap is pick or obj.get("objective") == "targets"))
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
        out.append(f"The whole log read {'at least ' if part else ''}{costmodel.bytes_text(a_day, a_day)} a day{part}")
        cached, of = (sum(x.get(k) or 0 for x in logged) for k in ("cached_runs", "bytes_runs"))
        if cached:
            out.append(f"{cached / of:.0%} of these queries' logged runs read 0 bytes: the warehouse's result cache "
                       f"answered them free. The numbers here count every run as billed unless [performance] "
                       f"cache_hit_rate says otherwise")
    return out


def replay_bytes(rows: list[dict[str, Any]]) -> tuple[int | None, int]:
    """What a replay's own calls read, warm-ups too, and how many queries did not say, a failed one
    among them: its calls may have been billed. None when none said."""
    said = [r["replay_bytes"] for r in rows if r.get("replay_bytes") is not None]
    return (sum(said) if said else None), len(rows) - len(said)


def unsaid(n: int) -> str:
    return f"{n} quer{'y' if n == 1 else 'ies'} failed or did not say"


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
    return (f"{what} {'at least ' if silent else ''}{costmodel.bytes_text(total, total)}"
            + (f": {unsaid(silent)}" if silent else "") + ". No option's cost holds it")


# ------------------------------------------------------------------ predicted against measured

PARTS = {"live": "queries still answered live", "reads": "reads of the tables", "builds": "builds"}


def ran_where(m: dict[str, Any]) -> str:
    """The part of the day a replayed query is in, read from what the replay says answered it and never from the
    forecast: `live`, `reads` (a table in the warehouse) or `lake`."""
    by = m.get("served_by") or {}
    if rules.ran_on(by.get("kind"), by.get("tier"), m.get("served_from")) == rules.LAKE:
        return "lake"
    return "live" if rules.kind(m) == rules.LIVE else "reads"


def measured_cost(sim: dict[str, Any], opt: dict[str, Any], checked: list[dict[str, Any]],
                  replay: dict[str, dict[str, Any]],
                  built: list[tuple[dict[str, Any], dict[str, Any] | None]]) -> dict[str, Any]:
    """One option's day as it was predicted and as a replay of the built
    tables measured it, for each part and in each unit (`bytes`, `ms`):
    `low`, `high`, `measured`, and `today` for the queries. Both sides count
    the queries `checked` (simulate.check) and no other, but each puts a query
    in a part by itself: the forecast by where it was to run, the measured
    side by where it ran (ran_where), so one that fell back to live is a live
    query there. `built` is each table beside its measured build
    (simulate.match_builds), at that table's own refreshes a day. A part any
    of whose numbers is not known is None, never a sum of the rest. What the
    managed lake answers is in no part: `lake` counts it."""
    obj = sim["objective"]
    said = {p["qid"]: p for p in sim["predictions"] if p["option"] == opt["option"]}
    base = {p["qid"]: p for p in sim["predictions"] if p["option"] == "baseline"}
    rate = opt.get("refreshes_per_day") or 1

    def total(xs: list[tuple[float | None, int, float]], unit: str) -> float | None:
        """(one run, the tables it reads, how often) summed."""
        if any(x is None for x, _, _ in xs):
            return None
        return sum((costmodel.billed_bytes(x, obj, n) if unit == "bytes" else x) * k for x, n, k in xs)

    def predicted_in(p: dict[str, Any]) -> str | None:
        return "lake" if p.get("ran_on") == "lake" else None if p.get("fails") else "reads" if p["covered"] else "live"
    # A live run is free as often as the result cache answers it; a table's reads have no such cache.
    runs = {c["qid"]: (c["count"], c["count"] * (1 - (said[c["qid"]].get("cache_hit_rate") or 0))) for c in checked}
    ps = [said[c["qid"]] for c in checked]
    ms = [(said[c["qid"]], replay[c["qid"]], ran_where(replay[c["qid"]])) for c in checked]
    out: dict[str, Any] = {
        "queries": len(checked), "builds_unreported": sum(1 for _, m in built if m is None),
        "lake": {"predicted": sum(1 for p in ps if predicted_in(p) == "lake"),
                 "measured": sum(1 for *_, w in ms if w == "lake")},
        # How many queries each side put in each part.
        "counts": {part: {"predicted": sum(1 for p in ps if predicted_in(p) == part),
                          "measured": sum(1 for *_, w in ms if w == part)} for part in ("live", "reads")},
        "today_basis": "measured" if all((base.get(c["qid"]) or {}).get("bytes_basis") in ("reported", "lake") for c in checked)
                       else "estimated"}

    def forecast(p: dict[str, Any], part: str, end: str, unit: str) -> tuple[float | None, int, float]:
        count, billed = runs[p["qid"]]
        if part == "live":
            return ((p.get("bytes") if unit == "bytes" else p.get("uncached_ms", p.get("before_ms"))),
                    p.get("reads_tables") or 1, billed)
        return (p.get(f"bytes_{end}", p.get("bytes")) if unit == "bytes" else p.get(f"{end}_ms", p["predicted_ms"]), 1, count)
    for unit in ("bytes", "ms"):
        rows: dict[str, dict[str, float | None]] = {}
        for part in ("live", "reads"):
            rows[part] = {end: total([forecast(p, part, end, unit) for p in ps if predicted_in(p) == part], unit)
                          for end in ("low", "high")}
            rows[part]["measured"] = total([
                (m.get("query_cost_bytes" if unit == "bytes" else "median_ms"),
                 (p.get("reads_tables") or 1) if part == "live" else 1, runs[p["qid"]][1 if part == "live" else 0])
                for p, m, w in ms if w == part], unit)
        key = "scannedBytes" if unit == "bytes" else "buildMs"
        rows["builds"] = {
            **{e: total([(b.get(f"{unit}_{e}", b.get(unit)), b.get("tables") or 1, b.get("per_day") or rate)
                         for b, _ in built], unit) for e in ("low", "high")},
            "measured": total([((m or {}).get(key), b.get("tables") or 1, b.get("per_day") or rate) for b, m in built], unit)}
        rows["day"] = {k: None if None in (xs := [rows[p][k] for p in PARTS]) else sum(xs)
                       for k in ("low", "high", "measured")}
        rows["day"]["today"] = (None if any(c["qid"] not in base for c in checked) else
                                total([forecast(p, part, "", unit) for c in checked for p in [base[c["qid"]]]
                                       for part in [predicted_in(p)] if part in ("live", "reads")], unit))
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
        out.append(f"a day's {'bytes read' if unit == 'bytes' else 'database time'}, over the {costmodel.counted(cost['queries'])} "
                   f"checked:")
        for part, name in {**PARTS, "day": "the day"}.items():
            r = rows[part]
            m = r["measured"]
            n = (cost["counts"].get(part) or {}) if part != "builds" else {}
            if part in cost["counts"] and not any(n.values()):
                continue        # no query is in this part, by the forecast or in the replay
            where = ("" if None in (m, r["low"], r["high"]) else ", inside the forecast" if r["low"] * 0.999 <= m <= r["high"] * 1.001 else
                     ", below the forecast" if m < r["low"] else ", above the forecast")
            line = (f"  {name}: predicted {text(r['low'], r['high'])}, measured "
                    + (text(m, m) + where if m is not None else "not known"
                       + (f" ({costmodel.counted(builds=cost['builds_unreported'])} not reported)"
                          if cost["builds_unreported"] and part in ("builds", "day") else "")))
            if n and n["predicted"] != n["measured"]:
                line += f" ({costmodel.counted(n['predicted'])} forecast here, {n['measured']} ran here)"
            now = r.get("today")
            guess = " (estimated)" if unit == "bytes" and cost["today_basis"] == "estimated" else ""
            out.append(line + (f"; today {text(now, now)}{guess}" + (f", so {share}" if m is not None and (
                share := against((now, now), (m, m))) else "") if now is not None else ""))
    if any(cost["lake"].values()):
        out.append(f"  not counted: what the managed lake does ({cost['lake']['predicted']} of these queries were forecast "
                   f"there, {cost['lake']['measured']} ran there)")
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
    unknown = sum(1 for c in o.get("limits") or [] if c["status"] == costmodel.CANNOT_CHECK)
    # A build of unknown time leaves the build limit unchecked too, not met.
    unknown += bool(obj.get("max_build_ms_per_day")) and any(b["ms"] is None for b in o.get("builds") or [])
    return unknown, round(over, 6)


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
