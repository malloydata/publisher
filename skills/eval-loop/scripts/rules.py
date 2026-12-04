"""One definition of each rule the loop's steps would otherwise each restate.

- answered_by_*: what answered a query (live, a table, or unknown).
- percentile / weighted_percentile: one method for every latency summary.

Whether an answer passed is flip_table.outcome; it stays there, because the
run package and the acceptance check already read it from that file.
"""
from __future__ import annotations

from typing import Any

LIVE = "live"


def answered_by_path(path: Any) -> str | None:
    """From a query response's `path` report: `live`, a table kind
    (`rollup`, `materialized`, ...), or None for unknown. The REST response
    always carries a path on a server that reports one, so no path means the
    server is too old to say: unknown, not live."""
    sb = path.get("servedBy") if isinstance(path, dict) else None
    return sb.get("kind") if isinstance(sb, dict) and sb.get("kind") else None


def answered_by_record(record: dict[str, Any]) -> str | None:
    """From an access record. Publisher leaves `path` out when the query ran
    live and no table was considered, and says `pathUnavailable` when it could
    not work the path out. So: a path names its kind; no path and no
    `pathUnavailable` on a query that succeeded is live; anything else
    (pathUnavailable, a failed or refused query) is unknown."""
    if record.get("outcome") not in (None, "ok"):
        return None
    if isinstance(record.get("path"), dict):
        return answered_by_path(record["path"])
    if record.get("pathUnavailable"):
        return None
    return LIVE


def answered_by_hosted(row: dict[str, Any]) -> str | None:
    """From a hosted log row (credible-logs `queries`). Those rows carry the
    served-by kind but no pathUnavailable flag, so an empty kind on a query
    that succeeded is read as live; that can count a query whose path was
    unavailable as live, and is the best the hosted row allows."""
    if row.get("outcome") not in (None, "ok"):
        return None
    return row.get("served_by_kind") or LIVE


def kind(row: dict[str, Any]) -> str | None:
    """What answered a replay row: its `served_by.kind`, None for unknown."""
    sb = row.get("served_by")
    return sb.get("kind") if isinstance(sb, dict) else (sb or None)


def percentile(xs: list[float | None], p: float) -> float | None:
    """The p-th percentile (0..1) by linear interpolation between the two
    nearest values; None values are ignored; None for no values."""
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def weighted_percentile(pairs: list[tuple[float, int]], p: float) -> float | None:
    """The p-th percentile (0..1) of values each counted as often as its
    weight (a query's time and how often it ran): the smallest value whose
    running weight reaches p of the total. None for no weight."""
    xs = sorted(pairs)
    total = sum(c for _, c in xs)
    if not total:
        return None
    seen = 0
    for v, c in xs:
        seen += c
        if seen >= p * total:
            return v
    return xs[-1][0]


# The surface of a workload run that named none (`surface` on a workload line).
UNNAMED_SURFACE = "(not named)"


def by_surface(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]] | None:
    """Per surface a workload names (`surface` on its lines): the queries it
    ran, how many runs, and their time weighted by those runs. None when no
    line named one."""
    if not any(r.get("surfaces") for r in rows):
        return None
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        if r.get("median_ms") is None:
            continue  # not timed: no time to split
        counts = r.get("surfaces") or {UNNAMED_SURFACE: r.get("count") or 1}
        for name, n in counts.items():
            s = out.setdefault(name, {"queries": 0, "runs": 0, "weighted_ms": 0.0})
            s["queries"] += 1
            s["runs"] += n
            s["weighted_ms"] = round(s["weighted_ms"] + r["median_ms"] * n, 1)
    return dict(sorted(out.items(), key=lambda kv: -kv[1]["weighted_ms"]))


# A table the router passed over because a string comparison its source's
# `where:` (or the query's filter) makes cannot be proven to compare the same
# on the stored table as on the warehouse (a collation). Not a grain problem:
# no table on that source serves under that filter, whatever its grain.
# Publisher 0.18.8 says ROW_LEVEL_GATE for it; later releases split the
# query-filter case out as COMPARISON_SEMANTICS.
STRING_GATE_REASONS = ("ROW_LEVEL_GATE", "COMPARISON_SEMANTICS")
STRING_GATE_SAYS = "blocked: a string comparison the stored table can't prove (collation)"
STRING_GATE_FIX = ("the fix is in Publisher, not the model: the router has to be able to prove the stored "
                   "table compares this string as the warehouse does. Until it can, no table on this "
                   "source serves under this filter, so propose no other table for it")


def string_gate_blocks(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Per source, the queries whose path report passed over a table for a
    string comparison it cannot prove (STRING_GATE_REASONS), with the
    router's own words. Read from a replay row's `skipped` (the path
    report's `considered[]`: `outcome`, `reason`, `detail`)."""
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        for k in r.get("skipped") or []:
            if k.get("reason") not in STRING_GATE_REASONS:
                continue
            src = (r.get("shape") or {}).get("sourceName") or r.get("source") or "(other)"
            b = out.setdefault(str(src), {"qids": [], "reason": k["reason"], "detail": k.get("detail")})
            if r.get("qid") not in b["qids"]:
                b["qids"].append(r.get("qid"))
            b["detail"] = b["detail"] or k.get("detail")
    return out
