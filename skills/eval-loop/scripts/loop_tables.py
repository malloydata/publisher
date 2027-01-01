"""Ask a server which tables a model would build. Nothing is built, and the model's own folder is not touched.

A table that is only an idea has to be written into a model before a server can judge it. That is done in a temporary
copy, which is read once and deleted. The agent still writes the picked table into the model itself (loop_speed.py).
"""
from __future__ import annotations

import difflib
import hashlib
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

TABLE_LINE = re.compile(r"#\((?:materialize|rollup|extract)\)")
ROLLUP = re.compile(r"#\(rollup\)\s+grain\s*=\s*\[([^\]]*)\](?:\s+name=\"([^\"]*)\")?")
DATASET = re.compile(r"[\w-]+(\.[\w-]+)?")
CONNECTION = re.compile(r"[A-Za-z_]\w*")      # the managed connection an extract is kept in
FRESH = re.compile(r"[1-9]\d*[smhdw]")        # how old a copy there may get, as `freshness.window` takes it
# What a server says of a table whose warehouse needs a dataset, when its line names none, or one it cannot use.
NO_DATASET = re.compile(r"places its table in|needs_qualified_name|where a table needs a dataset|dataset-qualified name")
ACCESS = r"(?:(?:public|internal|private)\s+)?"


def in_place(text: str) -> str:
    """The text with each comment and annotation as spaces, so a place in it is the same place in the text."""
    return rules._BLOCK_OR_NOT_CODE.sub(lambda m: m["code"] or re.sub(r"[^\n]", " ", m.group(0)), text)


def measure_blocks(code: str, at: int, end: int) -> list[tuple[int, int]]:
    """Where each `measure:` declares its measures: from the colon to the next property, or to the end of the block it is
    in. A property inside a measure's own braces, such as its `where:`, is part of the measure. `code` is from in_place."""
    code = re.sub(r"""'(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*\"""", lambda q: " " * len(q[0]), code)      # a brace or a colon in quotes ends nothing
    out = []
    for m in re.compile(r"\bmeasure:").finditer(code, at, end):
        depth, stop = 0, end
        for t in re.compile(r"[{}()]|\b\w+:(?!:)").finditer(code, m.end(), end):
            depth += {"{": 1, "(": 1, "}": -1, ")": -1}.get(t[0], 0)
            if depth < 0 or not depth and t[0].endswith(":"):
                stop = t.start()
                break
        out.append((m.end(), stop))
    return out


def note_at(text: str, table: Row, measure: str = "") -> int | None:
    """Where in one file the table's annotation goes: before the measure, the source, the view or the query. None when
    this file does not declare it. A measure a source has from the source it extends is not declared there."""
    form = table.get("form") if table["kind"] in ("answer", "extract") else None      # an extract is on a view, a query or a source
    code, name = in_place(text), table["view"] if form in ("view", "query") else table["source"]
    if table["kind"] == "materialized" or form in ("query", "source"):
        hit = re.search(rf"\b{'query' if form == 'query' else 'source'}:\s*{re.escape(name)}\s+is\b", code)
        return hit.start() if hit else None
    heads = [*simulate.SOURCE_HEAD.finditer(code)]
    for head, after in zip(heads, [h.start() for h in heads[1:]] + [len(code)]):
        if head.group(1) != table["source"]:
            continue
        if form == "view":
            hit = re.compile(rf"\bview:\s*{re.escape(name)}\s+is\b").search(code, head.end(), after)
            return hit.start() if hit else None
        for start, stop in measure_blocks(code, head.end(), after):
            hit = re.compile(rf"(?<![\w`.])(`?{re.escape(measure)}`?)\s+is\b").search(code, start, stop)
            if hit:
                return hit.start(1)
    return None


def stored_as(dataset: str, environment: str, package: str, table: Row) -> str:
    """The `name=` of a table kept in this dataset, or the `into=` of an extract kept in this managed connection: readable, and
    made unique by a hash, since either may be shared by packages
    and environments. A rollup's name may hold no `__`, and no name may end as the server's own do."""
    what = [table["source"], "by", *table["grain"]] if table["kind"] == "rollup" else [table["source"]] if table["kind"] == "materialized" or table["form"] == "source" \
        else [table["source"], table["view"]] if table["form"] == "view" else [table["view"]]
    own = hashlib.sha256("\0".join([environment, package, table["kind"], *what]).encode()).hexdigest()[:6]
    said = re.sub(r"[\W_]+", "_", "_".join([package, *what]), flags=re.A).strip("_").lower()[:48].rstrip("_")
    return f"{dataset}.{'t_' if not said[:1].isalpha() else ''}{said}_{own}"


def line_of(table: Row) -> str:
    """The one line that asks for this table. An extract's says where it is kept and how old it may get, and nothing else."""
    if table["kind"] == "extract":
        return f'#(extract) into="{table["stored_as"]}" freshness.window="{table["fresh_for"]}"'
    name = f' name="{table["stored_as"]}"' if table.get("stored_as") else ""
    return ("#(rollup) grain=[" + ", ".join(f'"{g}"' for g in table["grain"]) + "]" if table["kind"] == "rollup" else "#(materialize)") + name


def parts(table: Row) -> list[str]:
    """What gets a line of its own: each measure of a rollup, or the one source, view or query, as ""."""
    return table["measures"] if table["kind"] == "rollup" else [""]


def write_in(repo: pathlib.Path, table: Row) -> bool:
    """Write one table into this copy of a model. False when a part of it has no line of its own to go before."""
    for measure in parts(table):
        for f in simulate.config.malloy_files(repo):
            text = f.read_text()
            at = note_at(text, table, measure)
            if at is not None:
                f.write_text(f"{text[:at]}\n{line_of(table)}\n{text[at:]}")
                break
        else:
            return False
    return True


def words(text: str) -> list[tuple[str, int]]:
    """The text as its words and signs, each with its place. A quoted text, a comment and an annotation are one word each,
    as written. So two texts with the same words differ in the space between them only."""
    out, at = [], 0
    for m in [*rules._BLOCK_OR_NOT_CODE.finditer(text), None]:
        end = m.start() if m else len(text)
        out += [(w.group(0), at + w.start()) for w in re.finditer(r"\w+|[^\w\s]", text[at:end])]
        if m:
            out.append((m.group(0).rstrip(), end))
            at = m.end()
    return out


def goes_to(text: str, start: int, end: int, table: Row) -> set[str]:
    """The parts of the table that a line at this place asks for. Nothing when it is not before one of them, or would ask for
    more than the table."""
    code = in_place(text)
    for part in parts(table):
        at = note_at(text, table, part)
        if at is None:
            continue
        if table["kind"] == "rollup":
            if end <= at and not code[end:at].strip():
                return {part}
            if end <= at and re.fullmatch(rf"\s*{ACCESS}measure:\s*", code[end:at]):
                [(first, stop), *_] = measure_blocks(code, end, len(code))
                # Before a block of several the server refuses it: each measure needs its own line.
                return {part} if len(re.findall(r"\w+`?\s+is\s+(?!(?:not\s+)?null\b)", code[first:stop])) == 1 else set()
        else:
            name = code.index(":", at) + 1
            if name <= start and not code[name:start].strip():      # after `view:`, before the name
                return {part}
            if end <= at and re.fullmatch(rf"\s*{ACCESS}", code[end:at]):
                body = simulate.statement_end(code, re.compile(r"\bis\b").search(code, name).end())
                return set() if re.match(r"\s*,?\s*`?\w+`?\s+is\b", code[body:]) else {part}      # one `view:` may declare several
    return set()


def beside_table(before: dict[str, str], after: dict[str, str], tables: Rows) -> list[str]:
    """What differs between two texts of a model's files apart from the lines of these tables, each with its file and line.
    Nothing when the second is the first with exactly those lines added, each once."""
    out, left = [], [set(parts(t)) for t in tables]

    def said(t: Row) -> str:
        return ", ".join(parts(t)) if t["kind"] == "rollup" else t.get("view") or t["source"]
    for path in sorted({*before, *after}):
        if path not in before or path not in after:
            out.append(f"{path}: the file is {'new' if path in after else 'gone'}")
            continue
        was, now = (x[path].replace("\r\n", "\n") for x in (before, after))
        old, notes, n = [w for w, _ in words(was)], [], 0
        for word, at in words(now):
            if n < len(old) and old[n] == word:
                n += 1
            elif TABLE_LINE.match(word):
                notes.append((word, at))
            else:
                n = -1
                break
        if n != len(old):
            a, b = ([x.strip() for x in t.split("\n")] for t in (was, now))
            for op, i, j, k, m in difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
                if op != "equal":
                    out += [f"{path}: taken out or changed: {x}" for x in a[i:j] if x]
                    out += [f"{path}, line {y}: added: {x}" for y, x in enumerate(b[k:m], k + 1) if x and not TABLE_LINE.match(x)]
            continue
        for word, at in notes:
            here, grain = f"{path}, line {now.count(chr(10), 0, at) + 1}: {word}", ROLLUP.fullmatch(word)

            def same(t: Row) -> bool:       # a rollup's grain may be written in another order
                return word == line_of(t) or bool(grain and t["kind"] == "rollup" and grain[2] == t.get("stored_as")
                                                  and sorted(g.strip().strip("\"'") for g in grain[1].split(",") if g.strip()) == sorted(t["grain"]))
            theirs = [n for n, t in enumerate(tables) if same(t)]
            got = next(((n, g) for n in theirs if (g := goes_to(now, at, at + len(word), tables[n])) and g <= left[n]), None)
            if not theirs:
                out.append(f"{here}: " + (f"the picked table's line is {line_of(tables[0])}" if len(tables) == 1 else "no picked table has this line"))
            elif not got:
                out.append(f"{here}: this line belongs directly before {' or '.join(said(tables[n]) for n in theirs)}, once")
            else:
                left[got[0]] -= got[1]
    return out or [f"no {line_of(t)} before {x or t.get('view') or t['source']}" for t, rest in zip(tables, left) for x in sorted(rest)]


def given_views(repo: pathlib.Path) -> dict[str, set[str]]:
    """The views whose own text reads a given, or that name such a view, by `source.view`, with the givens. No rollup answers a call
    of one, and its result is never stored. A filter of the source is another matter: the server applies it when it reads the table."""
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
        for name in views:
            past, todo = set(), {name}
            while todo:
                past |= todo
                todo = {w for v in todo for w in re.findall(r"\w+", views[v]) if w in views} - past
            if found := {g for v in past for g in re.findall(r"\$\w+", views[v])}:
                out[f"{source}.{name}"] = found
    return out


def calls(query: str, table: Row) -> bool:
    """Whether a query calls this table's view or named query by name, at its head."""
    if table.get("form") == "view":
        return called(query) == f"{table['source']}.{table['view']}"
    return table.get("form") == "query" and bool(re.match(rf"\s*run\s*:\s*{re.escape(table['view'])}\b", simulate.plain_names(rules.code_only(query))))


def called(query: str) -> str | None:
    """The view a query calls by name, as `source.view`."""
    hit = re.match(r"\s*run\s*:\s*(\w+)\s*->\s*(\w+)\b", simulate.plain_names(rules.code_only(query)))
    return f"{hit[1]}.{hit[2]}" if hit else None


def not_declared(repo: pathlib.Path, table: Row) -> dict[str, bool]:
    """The measures of a rollup that are not found on its source. True for one found on a source it extends, and False for one
    found nowhere, which may be written in a way this script does not read. A rollup answers only the source it is written
    on, so neither can be written without a change to the model, or without knowing the place."""
    texts, parent = [f.read_text() for f in simulate.config.malloy_files(repo)], simulate.model_extends(repo)

    def on(source: str, m: str) -> bool:
        return any(note_at(text, {**table, "source": source}, m) is not None for text in texts)
    above, up = [], parent.get(table["source"])
    while up and up not in above:
        above, up = [*above, up], parent.get(up)
    return {m: any(on(x, m) for x in above) for m in table["measures"] if not on(table["source"], m)}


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
    """Whether a table the server would build is the wanted one: its source, kind, grain and measures. For an extract:
    what its line is on, and where it is kept."""
    if want["kind"] == "extract":
        on = ("source", "view") if want["form"] == "view" else ("view",) if want["form"] == "query" else ("source",)
        return ((built.get("kind"), built.get("verdict"), built.get("form"), built.get("target")) == ("extract", "planned", want["form"], want["stored_as"])
                and all(built.get(k) == want[k] for k in on))
    if want["kind"] == "answer" and want.get("form") == "query":       # a named query belongs to no source
        return built.get("verdict") not in ("refused", "load_fails") and (built.get("form"), built.get("view")) == ("query", want["view"])
    return (built.get("verdict") not in ("refused", "load_fails") and (built["kind"], built["source"]) == (want["kind"], want["source"])
            and set(built.get("grain") or []) == set(want.get("grain") or [])
            and set(want.get("measures") or []) <= set(built.get("measures") or [])
            and (want["kind"] != "answer" or want["view"] == built.get("view")))


def is_about(name: str, table: Row) -> bool:
    """Whether a refusal under this name may be this table's: the whole package, its source, or the server's own name for a
    stored view, a stored query or a rollup. A rollup's name holds its grain, in order and cut at 40 characters, then a
    digest of where it is stored."""
    source, view = table["source"], table.get("view")
    if name in ("(package)", source) or table["kind"] == "extract" and name in (view, f"{source}.{view}"):
        return True
    if table["kind"] == "rollup":
        grain = re.sub(r"[^A-Za-z0-9_]", "_", "_".join(sorted(table.get("grain") or [])))[:40]
        return bool(re.fullmatch(re.escape(f"{source}__rollup__{grain}__") + "[0-9a-f]{8}", name))
    return name == {"view": f"{source}__{view}__view", "query": f"{view}__query"}.get(table.get("form"))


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
    table is None. The rollups are asked about together, and one that is missing then again alone. Any other table is asked
    about alone, since it changes what is built over it. An extract that this server has no managed database for is given back as
    it is, with NO_PLACE as what could not be checked."""
    rollups = [t for t in tables if t["kind"] == "rollup"]
    together, warned_together, said = plan(at, repo, rollups) if rollups else ([], [], "")
    if any(t["source"] == "(package)" for t in together):       # one of them fails the whole package
        together = [b for t in rollups for b in plan(at, repo, [t])[0]]
    out, why = [], {}
    for n, t in enumerate(tables):
        found = next((b for b in together if is_table(b, t)), None) if t["kind"] == "rollup" else None
        if found is None:       # asked about alone: beside others the server may refuse what it builds by itself
            got, warned, unchecked = plan(at, repo, [t])
            found = next((b for b in got if is_table(b, t)), None)
            no = any(is_about(b["source"], t) and b.get("verdict") in ("refused", "load_fails") for b in got)
            if found is None and not no and t["kind"] == "extract" and unchecked == NO_PLACE:     # this server keeps no extract, so it cannot say. The table stays, unchecked
                out.append(t)
                said = said or unchecked
                continue
        else:
            warned = warned_together
        # The plan keeps a table whose dataset is missing, or is in another place, and only warns. Its build would fail.
        lost = [w for w in warned if "places its table in" in w and t.get("stored_as") and f'"{t["stored_as"].rpartition(".")[0]}"' in w]
        if found and lost:
            out.append(None)
            why[n] = lost[0]
            continue
        out.append(found)
        if found is None and any(b["kind"] == "unwritten" for b in got):
            why[n] = "not checked, because this script could not write it into a copy of the model"
        elif found is None:
            why[n] = "; ".join([str(b.get("verdict_message")) for b in got if is_about(b["source"], t) and b.get("verdict") in ("refused", "load_fails")]
                               or [w for w in warned if any(is_about(x, t) for x in re.findall(r'"([^"]+)"', w))]) or "the server gave no reason"
    return out, said, why
