"""The rules about query time and stored tables that timing, simulating and deciding share. Stdlib only, and nothing here
reads a golden or an answer, so the speed part of the evaluation loop loads this file and not the boxes that do."""
from __future__ import annotations

import re
from typing import Any, Iterable

import config  # eval-answer/scripts, on the path through boxes/__init__.py

# ------------------------------------------------------------------ whether a query's time moved

# The latency band: a query moved only when its time changed by more than
# this share. The default lives in the set's config (eval.toml [performance]
# latency_band) and is read from there.
LATENCY_BAND: float = config.BUILTIN[("performance", "latency_band")]

# The latency floor: and by more than this many ms ([performance]
# min_delta_ms). Below it a fast query's timed runs differ by noise alone.
MIN_DELTA_MS: float = config.BUILTIN[("performance", "min_delta_ms")]


def band_of(cfg: Any = None) -> float:
    """The latency band a set uses: its eval.toml [performance] latency_band,
    else LATENCY_BAND."""
    value = cfg.get("performance", "latency_band") if cfg is not None else None
    return float(LATENCY_BAND if value is None else value)


def min_delta_of(cfg: Any = None) -> float:
    """The latency floor a set uses: [performance] min_delta_ms, else MIN_DELTA_MS."""
    value = cfg.get("performance", "min_delta_ms") if cfg is not None else None
    return float(MIN_DELTA_MS if value is None else value)

# How a query's typical time moved (speed).
MOVES = ("faster", "slower", "within")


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

# Each reason a table does not answer a query has one code. They are tested
# in this order (TABLE_MISS_ORDER), and the first that applies is the reason:
#   ANSWERS_LISTED    (not a miss) a table that answers named queries answers this one
#   NOT_LISTED        a table that answers named queries does not name this one
#   NO_PATH_REPORT    the query has no path report, so its source and shape are unknown
#   OTHER_SOURCE      the table is on another source. Tested before any reason
#                     about the table's contents, so a query's reason never comes
#                     from a table on another source.
#   REFUSED           the router refused this query on this table in a replay under simulation
#   NOT_MERGEABLE     a measure of the query cannot be added up from a rollup
#   DISTINCT_NOT_IN_GRAIN  a distinct count whose field is not in the rollup's grain
#   JOINED_FIELD      a named view returns a joined field under its own path
#   REFUSED_FIELD     a built rollup of this source refused a field the query uses
#   GRAIN_TOO_COARSE  the rollup's grain lacks a field the query groups or filters by
#   MISSING_FIELD     the rollup does not store a measure the query reads
#   JOIN_NOT_STORED   a stored copy answers, but a source the query joins is not stored too
#   COLLATION_PROBE   Publisher's collation probe of the source failed and the query compares strings
#   COLLATION         a replay ran this query live, passing over a table of this kind
# An option can also make a query fail before any table is tried
# (extracts.fails: EXTRACT_JOIN_LIVE, EXTRACT_MISSING_COLUMN), and an option
# none of whose tables serve says so for every query (NO_TABLE_SERVES).
TABLE_MISS_ORDER = ("NOT_LISTED", "NO_PATH_REPORT", "OTHER_SOURCE", "REFUSED", "NOT_MERGEABLE",
                    "DISTINCT_NOT_IN_GRAIN", "JOINED_FIELD", "REFUSED_FIELD", "GRAIN_TOO_COARSE",
                    "MISSING_FIELD", "JOIN_NOT_STORED", "COLLATION_PROBE", "COLLATION")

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

# How the name of a simulation of tables an agent wrote by hand ends (`simulate --tables`, simulate.sim_label). Its
# options are not the run's to choose from. templates/history-package/latency.malloy reads the same ending (hand_written).
HAND_TABLES = "-hand-tables"


def hand_written(simulation: str | None) -> bool:
    """Whether a simulation scored tables an agent wrote by hand, by its name."""
    return str(simulation or "").endswith(HAND_TABLES)


def option_help(options: Iterable[dict[str, Any]]) -> dict[str, list[str]]:
    """Which of these options help, by name: `faster`, the ones within every limit whose tables are forecast to make a
    query faster by more than the noise band; `unknown`, the ones within every limit whose tables answer a query and
    have no forecast that says so. `options` are simulate.py's or the stored rows. Read before any sentence says that
    no table helps: an option can help and not be the simulation's pick."""
    out: dict[str, list[str]] = {"faster": [], "unknown": []}
    for o in options:
        if not has_tables(o) or str(o.get("feasible")).lower() in ("false", "no") or str(o.get("covered")) in ("0", "0.0"):
            continue
        n = o.get("faster_queries")
        if n in (None, ""):
            out["unknown"].append(str(o["option"]))
        elif float(n) > 0:
            out["faster"].append(str(o["option"]))
    return out


def has_tables(option: dict[str, Any] | None) -> bool:
    """Whether an option builds any table: false for the model as it is, and for a search that picked none."""
    return bool(option) and (option.get("kind") or "none") != "none"


def option_help_words(found: dict[str, list[str]]) -> str:
    """option_help in words, the first few options named. Empty when none helps."""
    def named(xs: list[str]) -> str:
        return ", ".join(xs[:3]) + (f" and {len(xs) - 3} more" if len(xs) > 3 else "")
    return "; ".join(filter(None, (
        found["faster"] and f"forecast to make a query faster within the limits: {named(found['faster'])}",
        found["unknown"] and f"answers a query, how fast is not known: {named(found['unknown'])}")))
