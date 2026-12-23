#!/usr/bin/env python3
"""Scaffold a truth package from the model under test. Stdlib only.

  python3 init_truth_package.py --package <path/to/model/package> \\
      --out <outside the model package>/<set>-truth --name <set>-truth \\
      [--publisher-config <path>]

--out must not be inside --package. Publisher serves every .malloy under a
package directory, so a truth package in there is served by the MODEL server
to the answerer, whether or not a truth server is ever started.

WHY

The doctrine mandates raw-table goldens: every golden is computed in a
semantics-free package over the same raw tables, never through the model under
test, so a model bug cannot certify its own golden. `set.json` has had a
`truthPackage` field for that since the schema was written -- and nothing built
one. One set's author wrote `truth.malloy`, a `publisher.json`, a second
server config and an MCP client by hand before authoring case one: an hour of
plumbing for a structure that is entirely derivable from the package.

WHAT IT PRODUCES

  truth.malloy       one `source: t_<stem> is <connection>.table('<ref>')` per
                     distinct table the model reads, and NOTHING else -- no
                     measures, no joins, no filters, no renames. The author
                     adds scope filters and raw-column dimensions by hand, as
                     the header comment says to; the script will not guess
                     semantics, because guessed semantics are exactly what a
                     truth package exists to exclude.
                     A golden that composes two tables (the top N by one
                     measure, then another measure over those rows) is written
                     as a raw per-key rollup declared in truth.malloy --
                     `source: t_x_by_key is t_x -> { group_by: key; aggregate:
                     ... }` -- joined from an `extend` in the canonical query.
                     A raw aggregate by key is not semantics, and the
                     Publisher refuses a join declared inline in a query.
  data/ (a copy)     a relative file ref resolves against the SERVED copy of
                     this package, so the model's data directory is copied in
                     (each file hard-linked where the disk allows) and the ref
                     keeps its relative form. Never a symlink: Publisher's
                     DuckDB sandbox refuses a file reached through a symlink
                     that leads outside the package. A ref outside the
                     package becomes an absolute path.
  publisher.json     the truth package, named, with the standard description.
  publisher.config.json  (--publisher-config) a Publisher server config
                     serving ONLY the truth package, for the second server the
                     answerer has no route to. Proxy connections are copied
                     from the model package's own config when it has one, so
                     the truth server reaches the same warehouse.
  README.md          what is here, what the author still has to do, and the
                     two rules: never serve this on the answerer's Publisher;
                     never import the model under test.

It refuses to write into a directory that already has a truth.malloy, because
the hand-added scope filters are the valuable part and a rerun must not erase
them.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import os
import pathlib
import shutil
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import config  # noqa: E402

TABLE_REF = re.compile(r"""(?P<conn>[A-Za-z_][\w]*)\.table\(\s*['"](?P<ref>[^'"]+)['"]\s*\)""")
# A `<connection>.sql(...)` source: its SQL in triple, double or single quotes.
SQL_REF = re.compile(r"""(?P<conn>[A-Za-z_]\w*)\.sql\(\s*(?:\"\"\"(?P<tq>.*?)\"\"\"|"(?P<dq>(?:[^"\\]|\\.)*)"|'(?P<sq>(?:[^'\\]|\\.)*)')\s*\)""",
                     re.S)
# SQL that only reads one table whole: safe to carry into the truth model as
# it is, since it adds no filter, join or expression (no semantics). A
# wildcard table (`dataset.events_2*`), which table() refuses, reads this way.
SELECT_STAR = re.compile(r"^\s*select\s+\*\s+from\s+(?P<ref>[`\w.*\-\"]+)\s*;?\s*$", re.I)
# The JSON parses detected, by dialect (reference/setting-up-a-set.md lists
# them for a reader). A function is found anywhere, called raw with `!` in
# Malloy (`json_value!(col, '$.a')`) or by name in SQL; an operator only
# inside a sql() source's SQL, since `->` is Malloy's own pipeline arrow.
JSON_FUNCTIONS = {
    "bigquery": ("json_value", "json_query", "json_extract", "json_extract_scalar", "json_extract_array",
                 "json_extract_string_array", "json_value_array", "json_query_array", "parse_json",
                 "to_json_string"),
    "postgres": ("jsonb_extract_path_text", "jsonb_extract_path", "json_extract_path_text",
                 "json_extract_path", "jsonb_path_query", "jsonb_path_query_first", "jsonb_array_elements",
                 "jsonb_array_elements_text", "json_array_elements", "json_array_elements_text",
                 "jsonb_to_record", "jsonb_each", "jsonb_each_text"),
    "snowflake": ("parse_json", "try_parse_json", "get_path", "json_extract_path_text", "flatten"),
    "duckdb": ("json_extract", "json_extract_string", "json_extract_path", "json_extract_path_text",
               "json_value", "json_keys", "json_transform"),
}
JSON_CALL = re.compile(
    r"""\b(?P<fn>""" + "|".join(sorted({f for fs in JSON_FUNCTIONS.values() for f in fs}, key=len, reverse=True))
    + r""")(?:!\w*)?\s*\(\s*(?:input\s*=>\s*)?(?P<col>[A-Za-z_][\w.]*)(?:\s*,\s*['"](?P<path>[^'"]*)['"])?""",
    re.I)
JSON_OPERATOR = re.compile(r"""(?P<col>[A-Za-z_][\w.]*)\s*(?P<op>#>>|#>|->>|->)\s*['"](?P<path>[^'"]*)['"]""")
# Snowflake's path syntax, `payload:geo.country`: a single colon, never `::`.
SNOWFLAKE_PATH = re.compile(r"""(?<![:\w])(?P<col>[A-Za-z_][\w.]*?):(?![:\s])(?P<path>[A-Za-z_"][\w."\[\]]*)""")


def json_columns(text: str, dialects: dict[str, str] | None = None) -> list[tuple[str, str, str | None]]:
    """(function or operator, column, JSON path or None) for every JSON parse
    in a model's text, comments stripped, in order, each once. Inside each
    sql() source's SQL the operators count too, and Snowflake's `col:path`
    when `dialects` (connection name -> type) says that connection is
    Snowflake."""
    text = re.sub(r"//[^\n]*", "", text)
    seen: list[tuple[str, str, str | None]] = []

    def add(item: tuple[str, str, str | None]) -> None:
        if item not in seen:
            seen.append(item)
    for m in JSON_CALL.finditer(text):
        add((m.group("fn").lower(), m.group("col"), m.group("path")))
    for m in SQL_REF.finditer(text):
        body = m.group("tq") if m.group("tq") is not None else (m.group("dq") or m.group("sq") or "")
        for o in JSON_OPERATOR.finditer(body):
            add((o.group("op"), o.group("col"), o.group("path")))
        if (dialects or {}).get(m.group("conn")) == "snowflake":
            plain = re.sub(r"'[^']*'", "''", body)  # never a colon inside a string literal
            for o in SNOWFLAKE_PATH.finditer(plain):
                add((":", o.group("col"), o.group("path")))
    return seen


def connection_dialects(package: pathlib.Path) -> dict[str, str]:
    """Connection name -> type (bigquery, postgres, snowflake, duckdb, ...)
    from the publisher.config.json beside the package or above it; empty when
    there is none to read. Only Snowflake's path syntax needs it."""
    out: dict[str, str] = {}
    for cfg in (package / "publisher.config.json", package.parent / "publisher.config.json"):
        try:
            data = json.loads(cfg.read_text())
        except (OSError, ValueError):
            continue
        conns = list(data.get("connections") or [])
        for env in data.get("environments") or []:
            conns += list(env.get("connections") or [])
        for c in conns:
            if isinstance(c, dict) and c.get("name") and c.get("type"):
                out.setdefault(str(c["name"]), str(c["type"]).lower())
    return out


# The tables a SQL statement reads, after FROM or JOIN; a subquery is not one.
SQL_FROM = re.compile(r"""\b(?:from|join)\s+(?!\()(?P<ref>[`"\w][`"\w.*\-]*)(?![`"\w.*\-])(?!\s*\()""", re.I)


def one_table(body: str) -> str | None:
    """The one table a SQL statement reads, quoted as the SQL quotes it, or
    None when it reads none or several (a join, a second FROM, a subquery
    over another table). A function after FROM (`unnest(params)`) is not a
    table."""
    tables = {m.group("ref") for m in SQL_FROM.finditer(re.sub(r"'[^']*'", "''", body))}
    if re.search(r"\bjoin\b", body, re.I) or len({t.strip('`"') for t in tables}) != 1:
        return None
    return tables.pop()


def sql_refs(package: pathlib.Path) -> tuple[list[tuple[str, str, pathlib.Path]], list[tuple[str, str, str]],
                                             list[tuple[str, str, str]]]:
    """The sql() sources a truth model can carry (connection, the SQL, its
    file), those it cannot (connection, the file and a short excerpt, why),
    and, for a source not carried that reads exactly one table, that raw
    table (connection, the table, the file and excerpt of the source behind
    it), which the truth model can read whole."""
    carry: list[tuple[str, str, pathlib.Path]] = []
    skipped: list[tuple[str, str, str]] = []
    behind: list[tuple[str, str, str]] = []
    for f in config.malloy_files(package):
        text = re.sub(r"//[^\n]*", "", f.read_text())
        for m in SQL_REF.finditer(text):
            body = m.group("tq") if m.group("tq") is not None else (m.group("dq") or m.group("sq") or "")
            rel = f.relative_to(package).as_posix()
            if SELECT_STAR.match(body):
                if (m.group("conn"), body.strip()) not in [(c, b) for c, b, _ in carry]:
                    carry.append((m.group("conn"), body.strip(), f))
                continue
            excerpt = " ".join(body.split())[:80]
            skipped.append((m.group("conn"), f"{rel}: {excerpt}",
                            "a sql() source that does more than read one table whole (a filter, a "
                            "join or an expression is semantics a truth model must not copy)"))
            table = one_table(body)
            if table and (m.group("conn"), table) not in [(c, t) for c, t, _ in behind]:
                behind.append((m.group("conn"), table, f"{rel}: {excerpt}"))
    return carry, skipped, behind


def table_refs(package: pathlib.Path) -> list[tuple[str, str, pathlib.Path]]:
    """(connection, table ref, the file it is in) for every distinct table read."""
    seen: dict[tuple[str, str], pathlib.Path] = {}
    for f in config.malloy_files(package):
        text = f.read_text()
        # Strip comments so a commented-out table does not become a source.
        text = re.sub(r"//[^\n]*", "", text)
        for m in TABLE_REF.finditer(text):
            seen.setdefault((m.group("conn"), m.group("ref")), f)
    return [(conn, ref, f) for (conn, ref), f in seen.items()]


def copy_data_dir(src: pathlib.Path, dst: pathlib.Path) -> None:
    """Copy a model's data directory into the truth package, hard-linking each
    file where the disk allows and copying it where it does not.

    Not a symlink: Publisher confines a package's DuckDB to its own directory
    (`allowed_directories`), and DuckDB refuses a file reached through a
    symlinked directory whose target is outside it, so every truth source
    failed to load with "file system operations are disabled by
    configuration". A hard link is the file itself, so the check passes and
    no data is duplicated."""
    def link_or_copy(s: str, d: str) -> None:
        # The file a symlink names, not the symlink: os.link does not follow
        # one on every platform, and a symlink out of the package is refused.
        real = os.path.realpath(s)
        try:
            os.link(real, d)
        except OSError:
            shutil.copy2(real, d)
    shutil.copytree(src, dst, copy_function=link_or_copy, symlinks=False)


def place_ref(package: pathlib.Path, src: pathlib.Path,
              ref: str) -> tuple[str, str | None]:
    """The ref the truth package should use, and the directory to link for it.

    A relative file ref resolves against the SERVED copy of the truth package
    (Publisher serves a copy under publisher_data/), not against where the
    model's file sits, so copied verbatim it finds nothing, and `../` out of
    the package finds nothing either. A ref under a data directory of the
    model package keeps its relative form and that directory is copied in
    (`copy_data_dir`). Anything else becomes
    an absolute path. A directory holding .malloy files is never linked: the
    truth server would load those models too.
    """
    if "://" in ref or pathlib.Path(ref).is_absolute():
        return ref, None
    if "/" not in ref and not DATA_EXT.search(ref):
        return ref, None  # a warehouse table name, not a file
    # Beside the model file first (what this has always done). If nothing is
    # there, the ref was written from the package root, as a model in a
    # subfolder such as `_shared/` does: resolving it against that folder again
    # doubles the folder name and finds nothing.
    # Lexical, not resolve(): a data file that is itself a symlink (to a
    # download kept elsewhere) is still the package's file by the path the
    # model names, and resolving it made the ref an absolute path outside the
    # package, which the served truth package's DuckDB sandbox refuses.
    # copy_data_dir hard-links the file the symlink names.
    # A `..` after a symlinked directory is where the OS goes, not where
    # folding the text goes: data/link/../u.csv opens the file beside the
    # link's target. Such a ref resolves its directories (never the file).
    # The folded spelling is kept when it names that same file (a `..` inside
    # a data directory that is itself a symlink), so the ref stays relative.
    up = ".." in pathlib.PurePosixPath(ref).parts

    def fold(q: pathlib.Path) -> pathlib.Path:
        lex = lexical(q)
        if not up:
            return lex
        real = q.parent.resolve() / q.name
        if lex.exists() and real.exists() and os.path.samefile(lex, real):
            return lex
        return real

    target = fold(src.parent / ref)
    from_root = fold(package / ref)
    if not target.exists() and from_root.exists():
        target = from_root
    for root in (lexical(package), package.resolve()):
        try:
            rel = target.relative_to(root)
            break
        except ValueError:
            continue
    else:
        return unservable(target), None
    top = root / rel.parts[0]
    if len(rel.parts) == 1 or not top.is_dir() or next(top.rglob("*.malloy"), None):
        return unservable(target), None
    return rel.as_posix(), rel.parts[0]


def lexical(path: pathlib.Path) -> pathlib.Path:
    """An absolute path with `..` and `.` folded, symlinks NOT followed."""
    return pathlib.Path(os.path.normpath(os.path.abspath(path)))


def unservable(target: pathlib.Path) -> str:
    """An absolute ref, said aloud: Publisher 0.23 and later confine a
    package's DuckDB to the package's own directory, so the truth server
    refuses a file named by an absolute path outside it."""
    print(f"warning: {target} is not under a data directory of the model package, so "
          f"the truth model names it by absolute path, and a Publisher that sandboxes "
          f"package DuckDB (0.23 and later) refuses it. Fix: move the file into a data "
          f"directory of the package (one holding no .malloy file), or hard-link it into "
          f"the truth package and edit the ref to be relative.", file=sys.stderr)
    return str(target)


# Data-file extensions a table ref may carry. Stripped before anything else
# looks at the ref, because the order is the whole bug: a file path's last
# DOT-segment IS its extension, so splitting first left `parquet` as the table
# name and a package of parquet files scaffolded as t_parquet, t_parquet_2,
# t_parquet_3 -- names no golden author can write a query against.
DATA_EXT = re.compile(r"\.(parquet|csv|tsv|json|jsonl|ndjson|orc|avro)$", re.I)


def stem(ref: str) -> str:
    """t_<table>, lowercased, with v_/fact_/dim_/tbl_ noise trimmed.

    Two ref shapes reach this. A PATH (`data/users.parquet`) names a file, so
    the table is the basename without its extension. A WAREHOUSE ref
    (`analytics.public.orders`) has no slash, and there the last dot-segment is
    the table. Deciding which on the presence of a slash keeps both correct.
    """
    raw = ref.strip("/")
    cut = DATA_EXT.sub("", raw)
    had_ext = cut != raw
    if "/" in cut:
        last = cut.rsplit("/", 1)[-1]
        # Only guess at a further extension when the known list did not match,
        # so `data/a.b.parquet` keeps the `.b` that is part of the name.
        if not had_ext:
            last = re.sub(r"\.[A-Za-z0-9_]{1,10}$", "", last)
    else:
        last = cut if had_ext else cut.split(".")[-1]
    last = re.sub(r"^(v_|vw_|fact_|dim_|tbl_)+", "", last, flags=re.I)
    return "t_" + re.sub(r"\W+", "_", last).strip("_").lower()


def skipped_notes(skipped: list[tuple[str, str, str]],
                  parsed: list[tuple[str, str, str, str | None]]) -> str:
    """The README's account of what the truth model does not cover yet."""
    out = ""
    if skipped:
        out += ("\n## Sources not carried over\n\nQuestions over these cannot be derived here until "
                "you add a raw source for each by hand:\n\n"
                + "".join(f"- `{conn}`, {where}: {why}.\n" for conn, where, why in skipped))
    if parsed:
        out += ("\n## JSON columns to add\n\nThe model parses these JSON (or JSON-in-STRING) "
                "columns. The truth server refuses JSON functions in an ad-hoc query, so a golden that "
                "needs one fails until the truth model has a dimension for that path. Add them "
                "before deriving keys:\n\n"
                + "".join(f"- `{col}` with `{fn}`" + (f" at `{path}`" if path else "") + f" ({where})\n"
                          for where, fn, col, path in parsed))
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--package", required=True, type=pathlib.Path,
                    help="the model package under test (holds publisher.json)")
    ap.add_argument("--out", required=True, type=pathlib.Path,
                    help="where to write the truth package: outside --package, "
                         "or the model server serves it to the answerer")
    ap.add_argument("--name", required=True, help="truth package name, e.g. ir-truth")
    ap.add_argument("--publisher-config", type=pathlib.Path, default=None,
                    help="also write a Publisher server config serving only the "
                         "truth package, to this path")
    ap.add_argument("--environment", default="truth",
                    help="environment name in the generated server config")
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, default=None,
                    help="the eval set this truth package is for: the closing line then gives "
                         "[truth] package_dir as a path from it")
    a = ap.parse_args(argv)

    if not (a.package / "publisher.json").exists():
        raise SystemExit(f"{a.package} has no publisher.json; point --package at the "
                         f"model package root")
    if config.within(a.out, a.package):
        raise SystemExit(
            f"--out {a.out} is inside the model package {a.package}. Publisher "
            f"serves every .malloy under a package directory, so the model "
            f"server would serve the truth package to the answerer. Fix: write "
            f"it outside {a.package.resolve()}, e.g. beside it, and set "
            f"[truth] package_dir in the set's eval.toml")
    if (a.out / "truth.malloy").exists():
        raise SystemExit(f"{a.out / 'truth.malloy'} exists. The hand-added scope filters "
                         f"are the valuable part; delete it yourself if you mean to "
                         f"start over")

    found = table_refs(a.package)
    carried, skipped, behind = sql_refs(a.package)
    # A table a reshaping sql() source reads is still a raw table: read it
    # whole, unless the truth model already has it.
    have = ({(c, r) for c, r, _ in found}
            | {(c, SELECT_STAR.match(b).group("ref").strip('`"')) for c, b, _ in carried})
    behind = [(c, t, where) for c, t, where in behind if (c, t.strip('`"')) not in have]
    dialects = connection_dialects(a.package)
    parsed = [(f.relative_to(a.package).as_posix(), fn, col, path)
              for f in config.malloy_files(a.package) for fn, col, path in json_columns(f.read_text(), dialects)]
    links: set[str] = set()
    refs: list[tuple[str, str]] = []
    for conn, ref, src in found:
        served, link = place_ref(a.package, src, ref)
        if link:
            links.add(link)
        if (conn, served) not in refs:
            refs.append((conn, served))
    if not refs and not carried and not behind:
        raise SystemExit(f"no <connection>.table('...') references found under {a.package}"
                         + (f"; {len(skipped)} sql() source(s) were not carried (they do more than "
                            f"read one table)" if skipped else ""))
    names: dict[str, int] = {}
    lines = [
        f"// Truth sources for the {a.name} eval set. GENERATED by init_truth_package.py",
        f"// from {a.package.name}/ -- then edited by hand, which is the point.",
        "//",
        "// These mirror the RAW tables the model reads and nothing else: no",
        "// measures, no joins, no lenses, no renames, no guards. A golden must not",
        "// be able to inherit the bug it is meant to catch.",
        "//",
        "// TO DO BY HAND, per source:",
        "//   - the package's documented scope filters (a report type, an audience",
        "//     level, a task name) -- as raw column predicates, quoting the model's",
        "//     own doc for where each comes from",
        "//   - raw-column dimensions for anything nested (a VARIANT column, a JSON",
        "//     path) that a golden query will need to group by",
        "//   - a raw per-key rollup (`source: t_x_by_key is t_x -> { group_by: key;",
        "//     aggregate: ... }`) wherever a golden composes two tables, joined from an",
        "//     `extend` in the canonical query: the server refuses an inline join",
        "// Keep column names in the warehouse's own case so a golden query reads as",
        "// a warehouse query, not as a model query.",
        "",
    ]
    for conn, ref in refs:
        n = stem(ref)
        if n in names:
            names[n] += 1
            n = f"{n}_{names[n]}"
        else:
            names[n] = 1
        lines.append(f"source: {n} is {conn}.table('{ref}')")
    for conn, body, _ in carried:
        ref = SELECT_STAR.match(body).group("ref").strip('`"')
        n = stem(ref.replace("*", ""))
        if n in names:
            names[n] += 1
            n = f"{n}_{names[n]}"
        else:
            names[n] = 1
        # Read whole, as the model's own sql() source does: a wildcard table
        # cannot be a table() ref.
        lines.append(f'source: {n} is {conn}.sql("""{body}""")')
    for conn, table, where in behind:
        n = stem(table.strip('`"').replace("*", ""))
        if n in names:
            names[n] += 1
            n = f"{n}_{names[n]}"
        else:
            names[n] = 1
        lines.append(f"// raw table behind a not-carried source ({where})")
        lines.append(f'source: {n} is {conn}.sql("""select * from {table}""")')
    if skipped or parsed:
        lines.append("")
    if skipped:
        lines.append("// NOT CARRIED (see README.md): add a raw source for each by hand, or")
        lines.append("// questions over it cannot be derived here.")
        lines += [f"//   {conn}: {where}" for conn, where, _ in skipped]
    if parsed:
        lines.append("// JSON COLUMNS the model parses: the truth server refuses json_value! and the")
        lines.append("// like in an ad-hoc query, so add a dimension per path a golden needs, e.g.")
        lines += [f"//   dimension: {col.split('.')[-1]}_{re.sub(r'[^A-Za-z0-9]+', '_', path or 'value').strip('_').lower()}"
                  f" is {fn}!({col}{', ' + repr(path) if path else ''})" for _, fn, col, path in parsed]
    a.out.mkdir(parents=True, exist_ok=True)
    (a.out / "truth.malloy").write_text("\n".join(lines) + "\n")
    for name in sorted(links):
        if not (a.out / name).exists():
            copy_data_dir(a.package.resolve() / name, a.out / name)

    # No "explores" and no index.malloy: the package has one model file, so
    # there is nothing to curate, and goldens address truth.malloy directly
    # (set.json truthModel defaults to it). When history_model.py builds the
    # history package here, it writes an index.malloy and keeps truth.malloy
    # queryable by its path (keep_hidden_queryable).
    (a.out / "publisher.json").write_text(json.dumps({
        "name": a.name, "version": "0.0.1",
        "description": (f"Truth package for the {a.name} eval set: the raw tables the "
                        f"model reads, with the package's scope filters applied by hand "
                        f"and NO semantic modelling. Goldens are computed here so a "
                        f"model bug cannot certify its own golden. Never served on the "
                        f"answerer's Publisher."),
    }, indent=2) + "\n")

    (a.out / "README.md").write_text(f"""# {a.name}

Truth package for the eval set beside it. `truth.malloy` was scaffolded from
`{a.package.name}/` -- one source per raw table the model reads -- and must now be
finished by hand: add the package's scope filters as raw predicates and any
raw-column dimensions the goldens will group by. Add nothing else.

Two rules:

1. **Never serve this on the answerer's Publisher.** It is served by a second
   server the answerer has no route to. Serving both from one config puts gold
   within the answerer's reach.
2. **Never import the model under test.** A truth query that reuses a model
   measure lets a bug in the model certify its own golden.

Every golden's `canonicalQuery` runs here. `verify_goldens.py --set <set>`
re-derives them before each run.
""" + skipped_notes(skipped, parsed))

    if a.publisher_config:
        cfg: dict = {"frozenConfig": False,
                     "environments": [{"name": a.environment,
                                       "packages": [{"name": a.name,
                                                     "location": str(a.out.resolve())}]}]}
        model_cfg = a.package / "publisher.config.json"
        if not model_cfg.exists():
            model_cfg = a.package.parent / "publisher.config.json"
        if model_cfg.exists():
            try:
                src = json.loads(model_cfg.read_text())
                if src.get("connections"):
                    cfg["connections"] = src["connections"]
            except json.JSONDecodeError:
                pass
        a.publisher_config.parent.mkdir(parents=True, exist_ok=True)
        a.publisher_config.write_text(json.dumps(cfg, indent=2) + "\n")

    print(f"{a.out}/truth.malloy  ({len(refs) + len(carried) + len(behind)} raw table sources)")
    for conn, ref in refs:
        print(f"  {conn}.table('{ref}')")
    for conn, body, _ in carried:
        print(f"  {conn}.sql(\"\"\"{body}\"\"\")  (read whole, as the model reads it)")
    for conn, table, where in behind:
        print(f"  {conn}.sql(\"\"\"select * from {table}\"\"\")  (the raw table behind a not-carried "
              f"source: {where})")
    for conn, where, why in skipped:
        print(f"  ! not carried: {conn} {where}\n      why: {why}. Questions over it cannot be "
              f"derived here until you add a raw source for it by hand.")
    for where, fn, col, path in parsed:
        print(f"  ! {where} parses JSON column `{col}` with {fn}{' at ' + path if path else ''}: the truth "
              f"server refuses JSON functions in an ad-hoc query, so add a JSON-path dimension for it "
              f"to the truth model before deriving keys (truth.malloy's notes have one per parse)")
    print(f"{a.out}/publisher.json  {a.out}/README.md")
    if a.publisher_config:
        print(f"{a.publisher_config}  (serve with: eval-loop/scripts/serve.py "
              f"--server-root <root> --port 4881 --mcp-port 4882 --allow-proxy)")
    for name in sorted(links):
        print(f"  {a.out / name}  copied from {(a.package / name).resolve()} (a "
              f"relative ref resolves against the served copy, so the data "
              f"has to be inside the package; files are hard-linked where the "
              f"disk allows. Copy it again when the model's data changes)")
    print(f"\nNext: add scope filters and raw dimensions by hand (see the header), "
          f"then set `\"truthPackage\": \"{a.name}\"` in set.json and {truth_dir_line(a.out, a.set_dir)}")
    return 0


def truth_dir_line(out: pathlib.Path, set_dir: pathlib.Path | None) -> str:
    """What to write in the set's eval.toml for `out`. A path in eval.toml
    resolves from the folder eval.toml is in, so it is written relative to
    the set: an absolute one names one person's machine and breaks for
    everyone who clones the set."""
    if set_dir is None:
        return ("`[truth] package_dir` in the set's eval.toml, as the path to "
                f"{out} from the set's folder (a path there resolves from the folder eval.toml is in).")
    rel = pathlib.Path(os.path.relpath(out.resolve(), pathlib.Path(set_dir).resolve())).as_posix()
    if rel == "truth-package":
        return "nothing in eval.toml: `truth-package` beside the set is the default `[truth] package_dir`."
    return f"`[truth] package_dir = \"{rel}\"` in the set's eval.toml."


if __name__ == "__main__":
    sys.exit(main())
