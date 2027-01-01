"""The rules about query time and stored tables that timing, simulating and deciding share. Stdlib only, and nothing here
reads a golden or an answer, so the speed part of the evaluation loop loads this file and not the boxes that do."""
from __future__ import annotations

import re
from typing import Any, Iterable

import config

# ------------------------------------------------------------------ whether a query's time moved

# The latency band: a query moved only when its time changed by more than
# this share. The default is config.BUILTIN's.
LATENCY_BAND: float = config.BUILTIN[("performance", "latency_band")]

# The latency floor: and by more than this many ms. Below it a fast query's timed runs differ by noise alone.
MIN_DELTA_MS: float = config.BUILTIN[("performance", "min_delta_ms")]


def speed(before_ms: float, after_ms: float, band: float = LATENCY_BAND,
          min_delta_ms: float = MIN_DELTA_MS, noise_ms: float = 0.0) -> str:
    """`faster`, `slower` or `within`: a query's typical time moved by more
    than `band` of the old time AND more than `min_delta_ms` AND more than
    `noise_ms`, the query's measured noise (query_noise, noise_allowance). An old time of 0 has no share to move by, so the
    floor and the noise decide alone."""
    delta = after_ms - before_ms
    if abs(delta) <= max(min_delta_ms, noise_ms or 0.0) or (
            before_ms and abs(after_ms / before_ms - 1) <= band):
        return "within"
    return "faster" if delta < 0 else "slower"


def spread(times: Iterable[float | None]) -> float | None:
    """The range of a query's times (largest minus smallest), the statistic
    every part of its noise uses; None with fewer than two times. A range,
    not a robust statistic: a replay times each query two or three times and
    a run replays the unchanged model two or three times, and a median
    absolute deviation or a quartile of three values is not more stable than
    their range. The noise is meant as the largest move seen with nothing
    changed, which is what a range is."""
    xs = [float(x) for x in times if x is not None]
    return max(xs) - min(xs) if len(xs) > 1 else None


def noise_allowance(noise_ms: float | None, answered: str | None) -> float:
    """The measured noise a query's move must pass (speed's `noise_ms`): its
    query_noise (compare.noise), for a query answered live. A query a stored table answered, or one the
    server did not say, gets none: that noise was measured on the live path
    and says nothing of the table's, so the guard against a table making an
    answered query slower reads the band and the floor alone."""
    return float(noise_ms or 0.0) if answered == "live" else 0.0


def query_move(before_ms: float, after_ms: float, band: float, min_delta_ms: float,
               noise_ms: float | None, answered: str | None) -> tuple[str, float]:
    """A timed query's move as the keep rule counts it (MOVES), and the noise
    it was held to.

      slower  beyond the band, the floor and, when it was answered live, its
              measured noise (`noise_allowance`: a stored table gets no
              allowance for being slower).
      faster  beyond the band, the floor and its measured noise, whatever
              answered it. A gain is a claim about the change, and a query
              whose time moves that far with nothing changed has not shown
              one.
      within  otherwise.

    The one place a replay's query is called faster or slower: the keep
    rule's lists and the word each item stores both ask this."""
    allow = noise_allowance(noise_ms, answered)
    way = speed(before_ms, after_ms, band, min_delta_ms, allow)
    if way != "faster":
        return way, allow
    full = float(noise_ms or 0.0)
    return speed(before_ms, after_ms, band, min_delta_ms, full), full


# ------------------------------------------------------------------ what answered a query, and whether its rows changed

# A float is rounded to this many significant digits before a replay's rows
# are hashed, so summation-order noise past it does not change the hash.
# Earned: measured on real replays, a difference past 12 digits was always
# summation order.
ROWS_SHA_DIGITS = 12


def answered_from(row: dict[str, Any]) -> str | None:
    """What answered one replay row: "table" when the server says a stored
    table did (its path, or servedFrom storage, extract or database), "live"
    when it says the query ran live, None when it said neither."""
    kind = (row.get("served_by") or {}).get("kind")
    froms = [f for f in row.get("served_from") or [] if f not in (None, "none")]
    if kind not in (None, "live") or any(f in ("storage", "extract", "database") for f in froms):
        return "table"
    return "live" if (kind is not None or froms) else None


# ------------------------------------------------------------------ why a table does not answer a query


# Reasons that say only that a table is not for this query, not why it fell short.
NOT_FOR_THIS_QUERY = ("NOT_LISTED", "OTHER_SOURCE")

# When every table of an option was passed over only for one of those.
NO_TABLE_ON_SOURCE = "NO_TABLE_ON_SOURCE"

NOT_LISTED_BY_ANY = "NOT_LISTED"

NO_TABLE_SERVES = "NO_TABLE_SERVES"
# A stage that reads a view by name (`-> by_species`), not one written in braces.
NAMED_VIEW = re.compile(r"->\s*[A-Za-z_]\w*")


def miss_code(reason: str | None) -> str | None:
    """The code at the front of a reason (`GRAIN_TOO_COARSE: ...`)."""
    if not reason:
        return None
    return reason.split(":", 1)[0].strip()


def table_miss(table: dict[str, Any], row: dict[str, Any], *, stored_kinds: Iterable[str],
               code_only=lambda s: s, unstored_joins: Iterable[str] = (),
               probe_gap: str | None = None, replay_refused: dict[str, Any] | None = None) -> str | None:
    """Why `table` does not answer this query, as `CODE: words`, or None when
    it does. The reasons and their order are TABLE_MISS_ORDER's.

    `stored_kinds` are the table kinds that hold a whole source (a stored copy,
    an extract): they answer any query on their source. The rest are the
    option's: `unstored_joins`, the sources the query reads through a join
    that the option does not store; `probe_gap`, why Publisher's collation
    probe of the query's source failed, when it did; `replay_refused`, a
    replay that ran this query live past a table of this kind
    ({"run", "why"}). `code_only` strips comments from query text."""
    if table.get("answers") is not None:
        # A table that answers named queries (a stored result, or a table a
        # model change adds) answers those, whatever its grain.
        return None if row.get("qid") in table["answers"] else "NOT_LISTED: not among the queries it answers"
    shape = row.get("shape")
    if not shape:
        return "NO_PATH_REPORT: no path report for this query, so its source and shape are unknown"
    if shape.get("sourceName") != table["source"]:
        return f"OTHER_SOURCE: the table is on {table['source']}, the query reads {shape.get('sourceName')}"
    if row.get("qid") in (table.get("served_refusals") or []):
        return "REFUSED: refused on this source under simulated materialization"
    rollup = table["kind"] == "rollup"
    if rollup and row.get("unmergeable"):
        return "NOT_MERGEABLE: " + "; ".join(row["unmergeable"])
    lacking = sorted(set(row.get("needs_grain") or []) - set(table.get("grain") or []))
    if rollup and lacking:
        return f"DISTINCT_NOT_IN_GRAIN: a distinct count needs {', '.join(lacking)} in the grain"
    grouped_filtered = set(shape.get("groupedBy") or []) | set(shape.get("filteredBy") or [])
    if table["kind"] not in tuple(stored_kinds):
        # A joined field returned under its own path must carry the notes live's
        # column does. Publisher gives a rollup's stored path columns those
        # notes before any query compiles, so a `group_by: species.x` written in
        # the query is served bare (verified on 0.23.0). It declines only a view
        # the rollup compiled before then, read by name, that returns an
        # annotated path. Which paths are annotated is not read here.
        text = row.get("query") or ""
        bare = sorted(f for f in shape.get("groupedBy") or [] if "." in f
                      and not re.search(r"\w\s+is\s+" + re.escape(f) + r"\b", text))
        if bare and NAMED_VIEW.search(code_only(text)):
            return (f"JOINED_FIELD: the query reads a named view that returns {', '.join(bare)} under its "
                    f"own path, which the router answers live when that joined field is annotated "
                    f"(`group_by: {bare[0]}` written in the query is served)")
        refused = sorted(grouped_filtered & set((table.get("refused_fields") or {}).get(table["source"], [])))
        if refused:
            return f"REFUSED_FIELD: the router refused {', '.join(refused)} on a built rollup"
        missing = sorted(grouped_filtered - set(table["grain"]))
        if missing:
            return f"GRAIN_TOO_COARSE: the grain lacks {', '.join(missing)}"
        # A joined field a filtered measure reads is listed among the
        # measures, but classify_rows moved it to needs_grain: the grain
        # holds it (checked above), so it is no stored measure.
        absent = sorted(set(shape.get("measures") or []) - set(table["measures"])
                        - set(row.get("needs_grain") or []))
        if absent:
            return f"MISSING_FIELD: the table does not store {', '.join(absent)}"
    apart = sorted(unstored_joins) if table["kind"] == "materialized" else []
    if apart:
        return (f"JOIN_NOT_STORED: the query reads {', '.join(apart)} through a join, and this option "
                f"does not store {'it' if len(apart) == 1 else 'them'}")
    if probe_gap and row.get("compares"):
        return (f"COLLATION_PROBE: Publisher's collation probe of {table['source']} did not judge its "
                f"strings ({probe_gap}), so a query comparing {', '.join(row['compares'][:3])} answers live")
    if replay_refused:
        return (f"COLLATION: replay {replay_refused['run']} ran it live, not from a {table['kind']} "
                f"table: {replay_refused['why']}")
    return None


# ------------------------------------------------------------------ which options help
