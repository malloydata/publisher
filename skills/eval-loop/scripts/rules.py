"""One definition of each rule the loop's steps would otherwise each restate.

- answered_by_*: what answered a query (live, a table, or unknown).
- percentile / weighted_percentile: one method for every latency summary.
- table_annotations / check_annotations: the table annotations in model text,
  what each sits on, and which ones an edit may not add.

Whether an answer passed is flip_table.outcome; it stays there, because the
run package and the acceptance check already read it from that file.
"""
from __future__ import annotations

import re
from collections import Counter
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


def kind(row: dict[str, Any]) -> str | None:
    """What answered a replay row: its `served_by.kind`, None for unknown."""
    sb = row.get("served_by")
    return sb.get("kind") if isinstance(sb, dict) else (sb or None)


def answered_by_hosted(row: dict[str, Any]) -> str | None:
    """From a hosted log row (the host's request-log `queries`). Those rows carry the
    served-by kind but no pathUnavailable flag, so an empty kind on a query
    that succeeded is read as live; that can count a query whose path was
    unavailable as live, and is the best the hosted row allows."""
    if row.get("outcome") not in (None, "ok"):
        return None
    return row.get("served_by_kind") or LIVE


# Where a query ran, in the spelling of the history tables' `engine` column.
# `warehouse` is the source's own database: a live query, or a table built
# there (a rollup, a persisted view, a database copy). LAKE is the managed
# DuckLake: an extract, or a `storage=` table on a server older than
# extracts. Rows stored before the rename spell it LEGACY_LAKE: read one
# with engine(), never compare the stored value to LAKE directly.
WAREHOUSE = "warehouse"
LAKE = "lake"
LEGACY_LAKE = "credible"


def engine(value: str | None) -> str | None:
    """A stored `engine` (or `serving`) value in today's spelling: LEGACY_LAKE
    reads as LAKE, anything else as it is."""
    return LAKE if value == LEGACY_LAKE else value
# The tiers a path report or `servedFrom` names for the lake: `extract`
# today, `storage` on an older server.
EXTRACT, RETIRED_EXTRACT = "extract", "storage"
LAKE_TIERS = (EXTRACT, RETIRED_EXTRACT)


def ran_on(served_kind: str | None, tier: str | None = None,
           served_from: list[str] | tuple[str, ...] | str | None = None) -> str | None:
    """Where a query ran: WAREHOUSE or LAKE, read from the tier that answered
    it, never from whether a table did. A rollup or a database copy answers
    in the warehouse. None when what answered is unknown."""
    froms = [served_from] if isinstance(served_from, str) else list(served_from or [])
    if served_kind == "extract" or tier in LAKE_TIERS or any(f in LAKE_TIERS for f in froms):
        return LAKE
    if served_kind is None:
        return None
    return WAREHOUSE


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


# A path report's sentence for a table declined over a string comparison,
# from a server that sends no declineCode (read_admission.ts).
_COMPARES_TEXT = "does not compare as its source does"


def compares_strings_differently(skip: dict[str, Any]) -> bool:
    """Whether a path report's skip (a replay row's `skipped` item) passed a
    table over because it may not compare a string as the warehouse does (a
    collation): the leg's `declineCode` ends in `_comparison`, it carries a
    `comparison`, its reason is COMPARISON_SEMANTICS, or, from a server
    that sends none of those, its sentence says so."""
    return (str(skip.get("declineCode") or "").endswith("_comparison")
            or isinstance(skip.get("comparison"), dict)
            or skip.get("reason") == "COMPARISON_SEMANTICS"
            or _COMPARES_TEXT in str(skip.get("detail") or ""))


def stored_read_evidence(replays: dict[str, list[dict[str, Any]]]) -> dict[str, dict[str, Any]]:
    """What the replays given (name -> rows) show about each query reading a
    stored table, by qid:

    - `refused`: a list of {kind, run, why}, one per table kind a replay
      passed over for a string comparison (compares_strings_differently),
      so the query ran live instead;
    - `served`: a list of {kind, run}, one per replay in which a built
      table answered it, timed on the table (not under simulated
      materialization, where no table exists and its read is never
      checked)."""
    out: dict[str, dict[str, Any]] = {}
    for run, rows in replays.items():
        for r in rows:
            qid = str(r.get("qid"))
            sb = r.get("served_by") or {}
            if (sb.get("kind") not in (LIVE, None) and sb.get("mode") != "simulated"
                    and sb.get("measuredOn") != "live"):
                out.setdefault(qid, {}).setdefault("served", []).append({"kind": sb["kind"], "run": run})
            for k in r.get("skipped") or []:
                if compares_strings_differently(k):
                    why = k.get("detail") or k.get("declineCode") or k.get("reason")
                    got = out.setdefault(qid, {}).setdefault("refused", [])
                    if not any(g["kind"] == k.get("kind") for g in got):
                        got.append({"kind": k.get("kind"), "run": run, "why": why})
    return out


# ------------------------------------------------------- model text

_NOT_CODE = re.compile(r"/\*.*?\*/|//[^\n]*|--[^\n]*|(?:(?<=^)|(?<=\s))#[^\n]*", re.S | re.M)


def code_only(text: str) -> str:
    """Malloy text with its comments (`//`, `--`, `/* */`) and annotations
    (`#(doc) ...`, `# bar_chart`, `##! ...`, each to the end of its line)
    removed, so a reading of the code never takes a word of doc text or a
    comment for a join, a source or a field. Each removed span keeps its
    newlines, so line structure is unchanged."""
    return _NOT_CODE.sub(lambda m: "\n" * m.group(0).count("\n"), text)


# ------------------------------------------------------- table annotations

# The annotations that declare a stored table, by the name each is read as.
TABLE_TAGS = (("#@ persist", re.compile(r"#@\s*persist\b")),
              ("#@ preaggregate", re.compile(r"#@\s*preaggregate\b")),
              ("#(materialize)", re.compile(r"#\(\s*materialize\s*\)")),
              ("#(rollup)", re.compile(r"#\(\s*rollup\s*\)")),
              ("#(extract)", re.compile(r"#\(\s*extract\s*\)")))
_KEYWORDS = "source|view|query|measure|dimension"
_BLOCK = re.compile(rf"^({_KEYWORDS})\s*:\s*$")
_DEF = re.compile(rf"^(?:({_KEYWORDS})\s*:\s*)?(\w+)\s+is\b")
_COMMENT = re.compile(r"(//|--).*")


def table_annotations(text: str) -> list[dict[str, Any]]:
    """Each table annotation in a model's text, and the definition it sits on.

    One entry per annotation: `tag` (the TABLE_TAGS name), `text` (its line),
    `tags` (every `#` line on the same definition, so a setting written on
    another tag line is still seen), `on` (`source`, `view`, `query`,
    `measure`, `dimension`, or None when no definition follows), `name` and
    `line`. Read line by line, not compiled: the dry run is the judge, and
    this is the check that runs without a server.
    """
    out: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    lines: list[str] = []
    block = None

    def settle(on: str | None, name: str | None) -> None:
        for a in pending:
            out.append({**a, "on": on, "name": name, "tags": "\n".join(lines)})
        pending.clear()
        lines.clear()

    for i, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if line.startswith("#"):
            lines.append(line)
            tag = next((n for n, rx in TABLE_TAGS if rx.match(line)), None)
            if tag:
                pending.append({"tag": tag, "text": line, "line": i})
            continue
        line = _COMMENT.sub("", line).strip()
        if not line:
            continue
        m = _BLOCK.match(line)
        if m:
            block = m.group(1)
            continue
        m = _DEF.match(line)
        if m:
            block = m.group(1) or block
            settle(block, m.group(2))
            continue
        settle(None, None)
    settle(None, None)
    return out


def annotation_refusal(a: dict[str, Any]) -> str | None:
    """Why an edit may not add this table annotation, or None. Refused in
    every `[performance] serving` mode: `#@ persist` on a source,
    `#@ preaggregate`, and `storage=` on any table annotation (retired:
    Publisher rewrites it into an extract, and a host refuses a version that
    adds it)."""
    on = f"{a['on']} `{a['name']}`" if a.get("name") else "a definition"
    if re.search(r"\bstorage\s*=", a.get("tags") or a["text"]):
        return (f"`storage=` on {on}: it is retired, so a host refuses a version that adds it. "
                f"Fix: drop `storage=` to build the table in the source's own warehouse, or write "
                f"`#(extract) into=\"<managed connection>.<name>\"` on a source written as a query "
                f"(the malloy-materialization skill's reference/extract.md).")
    if a["tag"] == "#@ persist" and a.get("on") == "source":
        return (f"`#@ persist` on {on}: it belongs on a view or a named query. "
                f"Fix: `#(materialize)` on the source.")
    if a["tag"] == "#@ preaggregate":
        return (f"`#@ preaggregate` on {on}: it is the old name, read as `#(rollup)` with a "
                f"warning. Fix: `#(rollup) grain=[...]`.")
    return None


def check_annotations(before: str, after: str) -> dict[str, list[Any]]:
    """The table annotations `after` adds to `before`, and the problems.

    `added`: each annotation in `after` that `before` does not hold, matched
    by its line (spaces aside) and the definition it sits on, so an edit to
    an annotation's own line, such as a `storage=` added to it, counts as
    added. `refused`: why an added one may
    not be added. `legacy`: the same problems on annotations `before` already
    held, to report and never to refuse.
    """
    def key(a: dict[str, Any]) -> tuple[Any, ...]:
        return (" ".join(a["text"].split()), a.get("on"), a.get("name"))
    old = Counter(key(a) for a in table_annotations(before))
    added, kept = [], []
    for a in table_annotations(after):
        if old[key(a)] > 0:
            old[key(a)] -= 1
            kept.append(a)
        else:
            added.append(a)
    return {"added": added,
            "refused": [w for w in map(annotation_refusal, added) if w],
            "legacy": [w for w in map(annotation_refusal, kept) if w]}
