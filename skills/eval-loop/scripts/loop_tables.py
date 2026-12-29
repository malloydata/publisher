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
    this file does not declare it. A measure a source has from the source it extends is not declared there (write_in)."""
    code, name = in_place(text), table["view"] if table["kind"] == "answer" else table["source"]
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


def source_block(text: str, source: str) -> tuple[int, str | None] | None:
    """Just inside the brace of this file's `source: NAME is ... extend {`, and the source it extends, or None for a
    table or a query. None when the file does not declare it so."""
    code = in_place(text)
    heads = [*simulate.SOURCE_HEAD.finditer(code)]
    for head, after in zip(heads, [h.start() for h in heads[1:]] + [len(code)]):
        if head.group(1) == source:
            hit = re.compile(r"([^{}]*?)\bextend\s*\{").match(code, head.end(), after)
            return (hit.end(), head.group(2) if not hit.group(1).strip() and not head.group(3) else None) if hit else None
    return None


def write_in(repo: pathlib.Path, table: Row) -> bool:
    """Write one table into this copy of a model. False when a part of it has no line of its own to go before. A rollup
    answers only the source it is written on. So a measure the source has from the one it extends is taken out there and
    declared again, the same, with the rollup. `move` is a filter the source gets from its views (view_filters)."""
    files = simulate.config.malloy_files(repo)

    def at_first(find: Any, new: Any) -> bool:
        for f in files:
            text = f.read_text()
            hit = find(text)
            if hit is not None:
                at = hit[0] if isinstance(hit, tuple) else hit
                f.write_text(f"{text[:at]}\n{new(hit)}\n{text[at:]}")
                return True
        return False
    if table["kind"] != "rollup":
        return at_first(lambda text: note_at(text, table), lambda _: "#(materialize)")
    note = "#(rollup) grain=[" + ", ".join(f'"{g}"' for g in table["grain"]) + "]"
    if table.get("move") and not at_first(lambda text: source_block(text, table["source"]), lambda _: f"where: {table['move']['where']}"):
        return False
    theirs = [m for m in table["measures"] if not at_first(lambda text: note_at(text, table, m), lambda _: note)]
    known = simulate.source_measure_defs(repo).get(table["source"], {})
    if not set(theirs) <= set(known):
        return False
    again = "\n".join(f"{note}\nmeasure: {m} is {known[m]}" for m in theirs)

    def extends(text: str) -> tuple[int, str | None] | None:
        hit = source_block(text, table["source"])
        return hit if hit and hit[1] else None
    return not theirs or at_first(extends, lambda _: f"except: {', '.join(theirs)}\n}} extend {{\n{again}")


def view_filters(repo: pathlib.Path) -> dict[str, set[str] | None]:
    """The views whose own text reads a given, by `source.view`. No rollup answers a call of one: the server does not
    compile it against the table. For each, its filters that read one, such as `state ~ $STATE`, or None when it reads a
    given in any other way. A filter of the source is another matter: the server applies it when it reads the table."""
    bodies: dict[str, dict[str, str]] = {}
    for f in simulate.config.malloy_files(repo):
        raw = f.read_text()
        text = simulate.plain_names(rules.code_only(raw))
        for m in simulate.NAMED_DEF.finditer(text):
            source = simulate.source_at(raw, text.count("\n", 0, m.start()) + 1) if m[1] == "view" else None
            if source:
                bodies.setdefault(source, {})[m[2]] = text[m.end():simulate.statement_end(text, m.end())]
    parent, out = simulate.model_extends(repo), {}
    for source in {*bodies, *parent}:
        views: dict[str, str] = {}
        up, seen = source, set()
        while up and up not in seen:        # its own views, and those of the sources it extends
            views, up, seen = {**bodies.get(up, {}), **views}, parent.get(up), seen | {up}

        def read(name: str, past: frozenset[str]) -> set[str] | None:
            body, found = views[name], set()
            for terms in re.findall(r"\bwhere:\s*([^\n{}]*)", body):
                for term in [x.strip() for x in terms.split(",")]:
                    if re.fullmatch(r"\w+\s*[~=]\s*\$\w+", term):
                        found.add(term)
                        body = body.replace(term, "", 1)
            if simulate.READS_GIVEN.search(body):
                return None
            for other in set(re.findall(r"\w+", body)) & set(views) - past - {name}:
                more = read(other, past | {name})
                if more is None:
                    return None
                found |= more
            return found
        for name in views:
            got = read(name, frozenset())
            if got is None or got:
                out[f"{source}.{name}"] = got
    return out


def called(query: str) -> str | None:
    """The view a query calls by name, as `source.view`."""
    hit = re.match(r"\s*run\s*:\s*(\w+)\s*->\s*(\w+)\b", simulate.plain_names(rules.code_only(query)))
    return f"{hit[1]}.{hit[2]}" if hit else None


def with_filter(table: Row, queries: dict[str, str], filters: dict[str, set[str] | None], own: set[str]) -> tuple[Row, dict[str, str]]:
    """A rollup in the form that answers these queries (id -> text), and those that no form answers, with the reason. When
    each view that filters by a given has the same filter, on fields of the grain, that filter can move from the views to
    the source. `own` names the views that are written on their source, and not on one it extends."""
    stuck = {q: called(text) for q, text in queries.items() if called(text) in filters}
    if not stuck:
        return table, {}
    views = sorted(set(stuck.values()))
    terms = {frozenset(filters[v] or ()) for v in views}
    where = sorted(next(iter(terms)))
    if len(terms) == 1 and where and set(views) <= own and {re.match(r"\w+", w)[0] for w in where} <= set(table["grain"]):
        return {**table, "move": {"where": ", ".join(where), "views": [v.split(".")[1] for v in views]}}, {}
    return table, {q: f"a rollup does not answer the view {v}, because the view itself reads a given" for q, v in stuck.items()}


def changes_with(repo: pathlib.Path, table: Row) -> list[str]:
    """What has to change in the model beside the table's own line, in plain words."""
    if table["kind"] != "rollup":
        return []
    source, out = table["source"], []
    texts = {f.relative_to(repo).as_posix(): f.read_text() for f in simulate.config.malloy_files(repo)}
    where = next(((name, hit[1]) for name, text in texts.items() for hit in [source_block(text, source)] if hit), ("the model", None))
    theirs = [m for m in table["measures"] if all(note_at(text, table, m) is None for text in texts.values())]
    if theirs:
        out.append(f"{source} has {', '.join(theirs)} from {where[1]}, and a rollup answers only the source it is written on. So in {where[0]}, take "
                   f"{'them' if len(theirs) > 1 else 'it'} out of {source} with `except:`, open a second `extend` block, and declare "
                   f"{'them' if len(theirs) > 1 else 'it'} there again, the same, with the rollup")
    if table.get("move"):
        out.append(f"{', '.join(table['move']['views'])} on {source} {'filter' if len(table['move']['views']) > 1 else 'filters'} by `{table['move']['where']}` in the view, and a rollup does not answer such a "
                   f"view. So in {where[0]}, move that filter from there to {source} itself, as `where: {table['move']['where']}`. From then on it "
                   f"applies to every query on {source}")
    return out


def plan(at: Row, repo: pathlib.Path, tables: Rows = ()) -> tuple[Rows, list[str], str]:
    """The tables a publish of this folder would build, with `tables` written in, from a dry run on the draft's own
    server; what the server warned of; and what could not be checked, or "". A table that cannot be written into the copy
    is left out, and named in a row of kind `unwritten`. A server with no managed database refuses a whole package that keeps an extract in one, whatever else it says:
    the copy is then asked about without its #(extract) notes."""
    with tempfile.TemporaryDirectory(prefix="loop-tables-") as tmp:
        copy = pathlib.Path(tmp) / repo.name
        shutil.copytree(repo, copy, ignore=shutil.ignore_patterns(".git"))
        unwritten = [t for t in tables if not write_in(copy, t)]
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
    built += [{"source": t["source"], "kind": "unwritten", "verdict": "refused", "name": t.get("name")} for t in unwritten]
    return built, [str(w.get("message")) for w in got.get("warnings") or []], said


def is_table(built: Row, want: Row) -> bool:
    """Whether a table the server would build is the wanted one: its source, kind, grain and measures."""
    if want["kind"] == "answer" and want.get("form") == "query":       # a named query belongs to no source
        return built.get("verdict") not in ("refused", "load_fails") and (built.get("form"), built.get("view")) == ("query", want["view"])
    return (built.get("verdict") not in ("refused", "load_fails") and (built["kind"], built["source"]) == (want["kind"], want["source"])
            and set(built.get("grain") or []) == set(want.get("grain") or [])
            and set(want.get("measures") or []) <= set(built.get("measures") or [])
            and (want["kind"] != "answer" or want["view"] == built.get("view")))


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


def would_build(at: Row, repo: pathlib.Path, tables: Rows) -> tuple[Rows, str, dict[int, str]]:
    """For each table, the table the server would build for it, or None; what could not be checked; and by its place, why a
    table is None. The rollups are asked about together, and any other table alone, since it changes what is built over it."""
    rollups = [t for t in tables if t["kind"] == "rollup"]
    together, _, said = plan(at, repo, rollups) if rollups else ([], [], "")
    if any(t["source"] == "(package)" for t in together):       # one of them fails the whole package
        together = [b for t in rollups for b in plan(at, repo, [t])[0]]
    out, why = [], {}
    for n, t in enumerate(tables):
        got, warned = (together, None) if t["kind"] == "rollup" else plan(at, repo, [t])[:2]
        out.append(next((b for b in got if is_table(b, t)), None))
        if out[-1] is None:
            got, warned = plan(at, repo, [t])[:2] if warned is None else (got, warned)
            if any(b["kind"] == "unwritten" for b in got):
                why[n] = "not checked, because this script could not write it into a copy of the model"
            else:
                why[n] = "; ".join([str(b.get("verdict_message")) for b in got if b["source"] in ("(package)", t["source"]) and b.get("verdict") in
                                    ("refused", "load_fails")] or [w for w in warned if f'"{t["source"]}"' in w]) or "the server gave no reason"
    return out, said, why
