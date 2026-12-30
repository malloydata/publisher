"""One definition of each rule the loop's steps would otherwise each restate.

- kind: what answered a query (live, a table, or unknown).
- percentile / weighted_percentile: one method for every latency summary
  (weighted_percentile lives in boxes/measure_rules.py).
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


def kind(row: dict[str, Any]) -> str | None:
    """What answered a replay row: its `served_by.kind`, None for unknown."""
    sb = row.get("served_by")
    return sb.get("kind") if isinstance(sb, dict) else (sb or None)


# Where a query ran, in the spelling of the history tables' `engine` column.
# `warehouse` is the source's own database: a live query, or a table built
# there (a rollup, a persisted view, a database copy). LAKE is the managed
# DuckLake: an extract, or a `storage=` table on a server older than
# extracts.
WAREHOUSE = "warehouse"
LAKE = "lake"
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


# Measure's typical-time rule (boxes/measure_rules.py); the name stays here.
from boxes.measure_rules import weighted_percentile  # noqa: E402,F401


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
# The reason is COMPARISON_SEMANTICS for the query's filter, and
# ROW_LEVEL_GATE for the source's `where:` (and for both in 0.18.8), which
# also covers skips that compare no string: is_string_gate tells them apart.
STRING_GATE_SAYS = "blocked: a string comparison the stored table can't prove (collation)"
STRING_GATE_FIX = ("the fix is in Publisher, not the model: the router has to be able to prove the stored "
                   "table compares this string as the warehouse does. Until it can, no table on this "
                   "source serves under this filter, so propose no other table for it")


def is_string_gate(skip: dict[str, Any]) -> bool:
    """Whether a skip is a string comparison the table cannot prove. A
    ROW_LEVEL_GATE counts only when it says so: a gate the table cannot keep,
    or a column it holds inexactly, is no collation."""
    return skip.get("reason") == "COMPARISON_SEMANTICS" or (
        skip.get("reason") == "ROW_LEVEL_GATE"
        and (compares_strings_differently(skip) or "collation" in str(skip.get("detail") or "")))


def string_gate_blocks(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Per source, the queries whose path report passed over a table for a
    string comparison it cannot prove (is_string_gate), with the
    router's own words. Read from a replay row's `skipped` (the path
    report's `considered[]`: `outcome`, `reason`, `detail`)."""
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        for k in r.get("skipped") or []:
            if not is_string_gate(k):
                continue
            src = (r.get("shape") or {}).get("sourceName") or r.get("source") or "(other)"
            b = out.setdefault(str(src), {"qids": [], "reason": k["reason"], "detail": k.get("detail")})
            if r.get("qid") not in b["qids"]:
                b["qids"].append(r.get("qid"))
            b["detail"] = b["detail"] or k.get("detail")
    return out


# A path report's sentence for a table declined over a string comparison,
# from a server that sends neither the reason nor the leg's code
# (read_admission.ts).
_COMPARES_TEXT = "does not compare as its source does"


def compares_strings_differently(skip: dict[str, Any]) -> bool:
    """Whether a path report's skip (a replay row's `skipped` item) passed a
    table over because it may not compare a string as the warehouse does (a
    collation): its reason is COMPARISON_SEMANTICS, it carries a
    `comparison`, its `declineCode` (a server before 0.32) ends in
    `_comparison`, or, from a server that sends none of those, its
    sentence says so."""
    return (skip.get("reason") == "COMPARISON_SEMANTICS"
            or isinstance(skip.get("comparison"), dict)
            or str(skip.get("declineCode") or "").endswith("_comparison")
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

# A quoted string or name first, so a `//`, `--` or `#` inside one (a file's address, SQL) is part of the code.
_NOT_CODE = re.compile(r'''(?P<code>""".*?"""|"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`[^`\n]*`)'''
                       r"|/\*.*?\*/|//[^\n]*|--[^\n]*|(?:(?<=^)|(?<=\s))#[^\n]*", re.S | re.M)


def code_only(text: str) -> str:
    """Malloy text with its comments (`//`, `--`, `/* */`) and annotations
    (`#(doc) ...`, `# bar_chart`, `##! ...`, each to the end of its line, and a block, `#|(doc)` to `|#`)
    removed, so a reading of the code never takes a word of doc text or a
    comment for a join, a source or a field. Each removed span keeps its
    newlines, so line structure is unchanged."""
    return _BLOCK_OR_NOT_CODE.sub(lambda m: m["code"] or "\n" * m.group(0).count("\n"), text)


# A block annotation (`#|(doc) ... |#`) is kept whole, whatever it says.
_BLOCK_OR_NOT_CODE = re.compile(r"(?P<block>(?:(?<=^)|(?<=\s))#+\|.*?(?:\|#+|\Z))|" + _NOT_CODE.pattern, re.S | re.M)
# The annotations that say who reads what: a changed one is no table annotation.
_ACCESS_TAG = re.compile(r"#+\|?\s*[(\[{<]\s*(?:access_filter|authorize|filter|secure|carries|classification)\b", re.I)


def code_words(text: str) -> list[str]:
    """Malloy text as its words, in order, with no comment and no annotation but a block one or one that says who
    reads what. Only the space between words is dropped: a quoted text is one word, as written, and so is a kept
    annotation."""
    text, words, at = text.replace("\r\n", "\n").replace("\r", "\n"), [], 0
    for m in _BLOCK_OR_NOT_CODE.finditer(text):
        words += text[at:m.start()].split()
        said, at = m.group(0), m.end()
        if m["code"] or m["block"] or _ACCESS_TAG.match(said):
            words.append(said.rstrip())
    return words + text[at:].split()


def bare_imports(words: list[str]) -> tuple[list[str], set[str]]:
    """`words` (code_words) without each `import "file"`, and the files those named. An import that picks or renames
    sources (`import { b is a } from "file"`) stays in the words."""
    rest, files, i = [], set(), 0
    while i < len(words):
        if words[i] == "import" and words[i + 1:] and words[i + 1][0] in "\"'":
            files.add(words[i + 1].strip("\"'"))
            i += 2
        else:
            rest.append(words[i])
            i += 1
    return rest, files


def code_changed(before: dict[str, str], after: dict[str, str]) -> list[str]:
    """The files whose code differs between two sets of model files (file -> text), over every file of either. An
    added `import "file"` is no change; one taken out is."""
    out = []
    for f in sorted({*before, *after}):
        (was, had), (now, has) = (bare_imports(code_words(x.get(f, ""))) for x in (before, after))
        if was != now or had - has:
            out.append(f)
    return out


def code_in_edit(row: dict[str, Any] | None) -> list[str] | None:
    """The model files a stored edit (a model_edit row) changes more than annotations of; None when its diff is not
    there whole or shows no model file. Read a line at a time, with nothing around it: a changed line that is not by
    itself blank, a comment, an annotation or an added bare import is code, and so is a file renamed or copied."""
    diff = str((row or {}).get("diff") or "")
    if not diff or str(len(diff.encode("utf-8", "surrogateescape"))) != str((row or {}).get("diff_bytes")):
        return None
    out, file, seen, hunk = set(), "", False, False
    for line in diff.split("\n"):
        if line.startswith("diff --git "):
            file, hunk = re.split(r'[ "]b/', line)[-1].rstrip('"'), False
        elif line.startswith("@@"):
            hunk = True
        elif file.endswith(".malloy") and not hunk and line.startswith(("rename ", "copy ", "Binary files ")):
            seen = True
            out.add(file)
        elif file.endswith(".malloy") and hunk and line[:1] in ("+", "-"):
            seen, body = True, line[1:]
            words, files = bare_imports(code_words(body))
            if words or files and line[0] == "-" or re.search(r'/\*|\*/|"""|\|#', body):
                out.add(file)
    return sorted(out) if seen else None


# ------------------------------------------------------- annotation routes

_CLOSE = {"(": ")", "<": ">", "[": "]", "{": "}"}
_BRACKETS = set("()<>[]{}")


def route_of(text: str) -> tuple[str | None, str]:
    """The route a note is on and its payload, read as Malloy reads its
    prefix (`parsePrefix`): the prefix runs from the `#` to the first
    whitespace; after `#` or `##` and an optional block `|`, nothing is the
    MOTLY route `""`, a bracketed name (`(x)`, `[x]`, `{x}`, `<x>`) is route
    `x`, and punctuation alone (`@`, `!`, `"`) is that sigil route. Anything
    else (`#(x)y`, `#@persist`, `#word`) is malformed: route None.
    `scripts/annotation-routes.spec.ts` holds this to Malloy's own `routeOf`."""
    text = text.lstrip()
    m = re.search(r"[ \t\r\n]", text)
    prefix = text if m is None else text[:m.start()]
    payload = "" if m is None else text[m.start() + 1:]
    sigil = re.match(r"#{1,2}\|?", prefix)
    if not sigil:
        return None, payload
    routing = prefix[sigil.end():]
    if routing == "":
        return "", payload
    if routing[0] in _CLOSE:
        close = routing.find(_CLOSE[routing[0]], 1)
        if close in (-1, 1) or close != len(routing) - 1:
            return None, payload
        return routing[1:close], payload
    if all(not (c.isalnum() or c == "_") and c not in _BRACKETS for c in routing):
        return routing, payload
    return None, payload


def _blank_strings(payload: str) -> str:
    """`payload` with each quoted string emptied, so a word inside one is no key."""
    return re.sub(r'"(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'', '""', payload)


def _directives(payload: str, word: str) -> list[str]:
    """Each `word` or `-word` a `#@` payload writes as a key, in order."""
    return [sign for sign, _ in re.findall(rf"(?:^|[\s{{,])(-?)({word})\b(?!\s*[=.])",
                                           _blank_strings(payload))]


def _directive(payload: str, word: str) -> bool:
    """Whether a `#@` payload sets `word` as a key, after any `-word` that deletes it."""
    found = _directives(payload, word)
    return bool(found) and found[-1] == ""


def _deletes(payload: str, word: str) -> bool:
    """Whether a `#@` payload ends by deleting `word` (`-persist`)."""
    found = _directives(payload, word)
    return bool(found) and found[-1] == "-"


def _writes_retired_preaggregate(payload: str) -> bool:
    """Whether a `#@` payload writes `preaggregate` as a key, at any depth and
    in any form (`preaggregate`, `x.preaggregate=`, `-preaggregate`,
    `- preaggregate`): Publisher fails every one at load as the retired
    rollup spelling (retired_preaggregate.ts), so none clears a line above
    it. A value (`name=preaggregate`, a list item) is no key."""
    text = _blank_strings(payload)
    for m in re.finditer(r"(?<!\w)preaggregate(?!\w)", text, re.I):
        before = text[:m.start()]
        if before.count("[") > before.count("]"):
            continue
        if before.rstrip().endswith("="):
            continue
        return True
    return False


def model_notes(text: str) -> list[dict[str, Any]]:
    """Each annotation in Malloy text with its route and payload, and each line
    of code between them: `{"line", "note": True, "route", "payload", "text"}`
    or `{"line", "note": False, "text"}`. A block note (`#| … |#`) is one note;
    a `/* … */` comment is skipped."""
    out: list[dict[str, Any]] = []
    lines = text.splitlines()
    i = 0
    in_comment = False
    while i < len(lines):
        raw = lines[i].strip()
        if in_comment:
            if "*/" in raw:
                in_comment = False
                rest = raw[raw.index("*/") + 2:].strip()
                if rest:
                    out.append({"line": i + 1, "note": False, "text": rest})
            i += 1
            continue
        if raw.startswith("/*") and "*/" not in raw:
            in_comment = True
            i += 1
            continue
        if raw.startswith("#"):
            start = i
            body = raw
            if re.match(r"#{1,2}\|", raw):
                # Malloy's lexer: the closer sits at the opener's column, may
                # carry text after it, and `|##` never closes a `#|` block.
                column = len(lines[i]) - len(lines[i].lstrip(" \t"))
                closer = "|##" if raw.startswith("##|") else "|#"

                def closes(line: str) -> bool:
                    rest = line[column:]
                    return (line[:column].strip(" \t") == "" and rest.startswith(closer)
                            and not (closer == "|#" and rest[2:3] == "#"))
                while i + 1 < len(lines) and not closes(lines[i]):
                    i += 1
                    if not closes(lines[i]):
                        body += "\n" + lines[i].strip()
            route, payload = route_of(body)
            out.append({"line": start + 1, "note": True, "route": route,
                        "payload": payload, "text": raw})
            i += 1
            continue
        out.append({"line": i + 1, "note": False, "text": raw})
        i += 1
    return out


# ------------------------------------------------------- table annotations

# The routes whose notes are prose for a person, never a setting.
PROSE_ROUTES = ("doc", '"', "markdown")


def table_tag(route: str | None, payload: str) -> str | None:
    """The TABLE_TAGS name a note on `route` declares, or None."""
    if route == "@":
        if _writes_retired_preaggregate(payload):
            return "#@ preaggregate"
        if _directive(payload, "persist"):
            return "#@ persist"
        return None
    return f"#({route})" if route in ("materialize", "rollup", "preaggregate", "extract") else None


_KEYWORDS = "source|view|query|measure|dimension"
_BLOCK = re.compile(rf"^({_KEYWORDS})\s*:\s*$")
_DEF = re.compile(rf"^(?:({_KEYWORDS})\s*:\s*)?`?(\w+)`?\s+is\b")
_COMMENT = re.compile(r"(//|--).*")


def table_annotations(text: str) -> list[dict[str, Any]]:
    """Each table annotation in a model's text, and the definition it sits on.

    One entry per annotation: `tag` (the TABLE_TAGS name), `text` (its first
    line), `payload` (all of it after the prefix), `tags` (the payloads of
    every note on the same definition that is not prose, so a setting written
    on another tag line is still seen), `on` (`source`, `view`, `query`,
    `measure`, `dimension`, or None when no definition follows), `name` and
    `line`. Each note is routed as Malloy routes it (route_of): a block or
    bracket spelling counts, a malformed prefix or a `#(doc)` that names a
    table route does not. Read line by line, not compiled: the dry run is the
    judge, and this is the check that runs without a server.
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

    for item in model_notes(text):
        if item["note"]:
            if item["route"] is not None and item["route"] not in PROSE_ROUTES:
                lines.append(item["payload"])
            # A later `#@ -persist` deletes the directive across the route.
            if item["route"] == "@" and _deletes(item["payload"], "persist"):
                pending[:] = [a for a in pending if a["tag"] != "#@ persist"]
            tag = table_tag(item["route"], item["payload"])
            if tag:
                pending.append({"tag": tag, "text": item["text"], "payload": item["payload"],
                                "line": item["line"]})
            continue
        line = _COMMENT.sub("", item["text"]).strip()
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
    every `[performance] serving` mode: `#@ persist` anywhere (retired:
    `#(materialize)` in its place), `#@ preaggregate`, and `storage=` on any table annotation (retired:
    Publisher rewrites it into an extract, and a host refuses a version that
    adds it)."""
    on = f"{a['on']} `{a['name']}`" if a.get("name") else "a definition"
    if re.search(r"(?:^|[\s{,])storage\s*=", _blank_strings(a.get("tags") or a["payload"])):
        return (f"`storage=` on {on}: it is retired, so a host refuses a version that adds it. "
                f"Fix: drop `storage=` to build the table in the source's own warehouse, or write "
                f"`#(extract) into=\"<managed connection>.<name>\"` on a source written as a query "
                f"(the malloy-materialization skill's reference/serving.md).")
    if a["tag"] == "#@ persist":
        return (f"`#@ persist` on {on}: it is retired, and fails the load (`persist-retired`). "
                f"Fix: `#(materialize)` in its place.")
    if a["tag"] in ("#@ preaggregate", "#(preaggregate)"):
        return (f"`{a['tag']}` on {on}: it is retired, and fails the load. "
                f"Fix: `#(rollup) grain=[...]`.")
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
        # The whole payload, so a key added on a block note's body line counts.
        return (" ".join(a["text"].split()), " ".join(a["payload"].split()),
                a.get("on"), a.get("name"))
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
