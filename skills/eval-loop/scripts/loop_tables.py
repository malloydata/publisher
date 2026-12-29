"""Ask a server which tables a model would build. Nothing is built, and the model's own folder is not touched.

A table that is only an idea has to be written into a model before a server can judge it. That is done in a temporary
copy, which is read once and deleted. The agent still writes the picked table into the model itself (loop_speed.py).
"""
from __future__ import annotations

import pathlib
import re
import shutil
import tempfile
from typing import Any

import rules
import simulate
from loop import Row, Rows, Stop

NO_PLACE = "its extracts were not checked, because the draft's server has no managed database to keep them in"
KEY = re.compile(r'on measure "([^"]+)" of source "([^"]+)" is not built.*? whose key `([^`]+)` is not in the grain')
JOINED = re.compile(r'\bAS\s+[`"]?(\w+)[`"]?\s+ON\s+([^\n]+)', re.I)       # each join of a build's SQL: its alias, and its condition
NEVER = re.compile(r'on measure "([^"]+)" of source "([^"]+)": [^\n]*\[rollup-not-mergeable\]')


def in_place(text: str) -> str:
    """The text with each comment and annotation as spaces, so a place in it is the same place in the text."""
    return rules._NOT_CODE.sub(lambda m: m["code"] or re.sub(r"[^\n]", " ", m.group(0)), text)


def note_at(text: str, table: Row, measure: str = "") -> int | None:
    """Where in one file the table's annotation goes: before the measure, the source, the view or the query. None when
    this file does not declare it. A measure a source has from the source it extends is declared on that one only."""
    code, name = in_place(text), table["name"] if table["kind"] == "answer" else table["source"]
    if table["kind"] == "materialized" or table.get("form") == "query":
        hit = re.search(rf"\b{'source' if table['kind'] == 'materialized' else 'query'}:\s*{re.escape(name)}\s+is\b", code)
        return hit.start() if hit else None
    heads = [*simulate.SOURCE_HEAD.finditer(code)]
    for head, after in zip(heads, [h.start() for h in heads[1:]] + [len(code)]):
        if head.group(1) != table["source"]:
            continue
        if table["kind"] == "answer":
            hit = re.compile(rf"\bview:\s*{re.escape(name)}\s+is\b").search(code, head.end(), after)
            return hit.start() if hit else None
        for block in simulate.MEASURE_BLOCK.finditer(code, head.end(), after):
            hit = re.compile(rf"(?:^|[,:\s])({re.escape(measure)})\s+is\b").search(code, block.start(1) - 1, block.end(1))
            if hit:
                return hit.start(1)
    return None


def write_in(repo: pathlib.Path, table: Row) -> bool:
    """Write one table into this copy of a model. False when a part of it has no line of its own to go before."""
    note = "#(rollup) grain=[" + ", ".join(f'"{g}"' for g in table["grain"]) + "]" if table["kind"] == "rollup" else "#(materialize)"
    for measure in table["measures"] if table["kind"] == "rollup" else [""]:
        for f in simulate.config.malloy_files(repo):
            text = f.read_text()
            at = note_at(text, table, measure)
            if at is not None:
                f.write_text(f"{text[:at]}\n{note}\n{text[at:]}")
                break
        else:
            return False
    return True


def plan(at: Row, repo: pathlib.Path, tables: Rows = ()) -> tuple[Rows, list[str], str]:
    """The tables a publish of this folder would build, with `tables` written in, from a dry run on the draft's own
    server; what the server warned of; and what could not be checked, or "". A table with no line to go before is left
    out. A server with no managed database refuses a whole package that keeps an extract in one, whatever else it says:
    the copy is then asked about without its #(extract) notes."""
    with tempfile.TemporaryDirectory(prefix="loop-tables-") as tmp:
        copy = pathlib.Path(tmp) / repo.name
        shutil.copytree(repo, copy, ignore=shutil.ignore_patterns(".git"))
        for t in tables:
            write_in(copy, t)
        said = ""
        while True:
            try:
                got = simulate.dry_run_publish(at["publisher"], at["environment"], f"{at['package']}-draft", copy)
                built, errors, _ = simulate.planned_tables(got, copy)
            except (OSError, ValueError) as e:
                raise Stop(f"the server at {at['publisher']} could not say what it would build: {e}") from e
            codes = {x for t in built for x in t.get("load_codes") or []}
            if said or not codes or not codes <= set(simulate.DESTINATION_CODES):
                break
            said = NO_PLACE
            for f in simulate.config.malloy_files(copy):
                f.write_text(re.sub(r"(?m)^(\s*)#\(extract\)", r"\1// (extract)", f.read_text()))
    sql = {x.get("name"): x.get("sql") for x in ((got.get("buildPlan") or {}).get("sources") or {}).values()}
    built = [{**t, "sql": sql.get(t.get("name"))} for t in built]
    built += [{"source": "(package)", "kind": "refused", "verdict": "refused", "verdict_message": x} for x in errors]
    return built, [str(w.get("message")) for w in got.get("warnings") or []], said


def is_table(built: Row, want: Row) -> bool:
    """Whether a table the server would build is the wanted one: its source, kind, grain and measures."""
    return (built.get("verdict") not in ("refused", "load_fails") and (built["kind"], built["source"]) == (want["kind"], want["source"])
            and set(built.get("grain") or []) == set(want.get("grain") or [])
            and set(want.get("measures") or []) <= set(built.get("measures") or [])
            and (want["kind"] != "answer" or want["name"] in (built.get("view"), built.get("name"))))


def refused_measures(at: Row, repo: pathlib.Path, tables: Rows) -> dict[tuple[str, str], set[str] | None]:
    """The measures of these rollups the server will not store at their grain, by source and name: the fields the grain
    needs before it will, or None for one it never stores."""
    out: dict[tuple[str, str], set[str] | None] = {}
    rollups = [t for t in tables if t["kind"] == "rollup"]
    for said in plan(at, repo, rollups)[1] if rollups else []:
        for measure, source, key in KEY.findall(said):
            out.setdefault((source, measure), set())
            if out[source, measure] is not None:
                out[source, measure].add(key)
        out.update({(source, measure): None for measure, source in NEVER.findall(said)})
    return out


def answers(table: Row, shape: Row, unique: Any = lambda join, on: False) -> str:
    """Whether a rollup that holds a query's fields and measures answers it: "yes", "no", or "may", which only the built
    table can tell. A rollup whose grain reads a join answers a query that reads nothing through that join only when the
    build found that the join's key never repeats, and it checks no join that is reached through another one
    (docs/preaggregation.md, "A grain read through a join_one"). `sql` is what the server would build the table with, and
    `unique` says whether the key of one of its joins is known not to repeat."""
    uses = [*(shape.get("groupedBy") or []), *(shape.get("filteredBy") or []), *(shape.get("measures") or [])]
    if not set(table["grain"]) - set(uses):
        return "yes"
    if not table.get("sql"):
        return "may"
    joins = {m[1]: m[2] for m in JOINED.finditer(table["sql"])}
    if not joins:
        return "yes"

    def through(name: str) -> set[str] | None:
        """The joins one field or measure reads, or None when the SQL has no column for it."""
        made = re.findall(rf'(?im)^\s*(.*?)\s+as\s+[`"]?{re.escape(name.replace(".", "__"))}(?:__\w+)?[`"]?,?\s*$', table["sql"])
        return {j for j in joins for x in made if re.search(rf"\b{j}\b", x)} if made else None

    grain, read = [through(g) for g in table["grain"]], [through(u) for u in uses]
    if None in grain or None in read:
        return "may"
    read, said = set().union(*read), "yes"
    for j in set().union(*grain) - read:
        past = {j}
        while True:
            more = past | {k for k in joins for x in past if re.search(rf"\b{k}\b", joins[x])}
            if more == past:
                break
            past = more
        if past != {j} and not past & read:
            return "no"
        if past != {j} or not unique(j, joins[j]):
            said = "may"
    return said


def would_build(at: Row, repo: pathlib.Path, tables: Rows) -> tuple[Rows, str]:
    """For each table, the table the server would build for it, or None; and what could not be checked. The rollups are asked
    about together, and any other table alone, since it changes what is built over it."""
    rollups = [t for t in tables if t["kind"] == "rollup"]
    together, _, said = plan(at, repo, rollups) if rollups else ([], [], "")
    if any(t["source"] == "(package)" for t in together):       # one of them fails the whole package
        together = [b for t in rollups for b in plan(at, repo, [t])[0]]
    return [next((b for b in (together if t["kind"] == "rollup" else plan(at, repo, [t])[0]) if is_table(b, t)), None) for t in tables], said
