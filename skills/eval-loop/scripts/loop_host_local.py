#!/usr/bin/env python3
"""Where the evaluation loop's rows and model are when both are on this machine. loop.py is the loop; a host file
answers its questions about one place and decides nothing. Stdlib only, and the DuckDB CLI.

  python3 loop_host_local.py import-set --loop DIR --set SET --approved-by WHO           # a person's command
  python3 loop_host_local.py golden-is-right --loop DIR --question ID --approved-by WHO    # a person's too, in a terminal

loop.py uses `open_host` and the class below: `schema`, `settings`, `rows`, `load`, `load_all`, `served`, `wait_served`, `changed`,
`put_back`, `left`, `save_s`, `problems`, `search`, `fields`, `query`, `model_files`, `search_mode`, `server_version`, `one_at_a_time`.
Another host is another file with the same names.

DIR/loop.toml:

  target      = "storefront"               # the package the questions are about
  environment = "examples"                 # as the server names it
  package     = "storefront"
  model_path  = "storefront.malloy"        # the file a query is sent to
  repo        = "/path/to/storefront"      # the package's folder, in a git checkout, served in watch mode
  publisher   = "http://localhost:4000"
  mcp_url     = "http://localhost:4040/mcp"
  rows        = "rows"                     # where the rows are kept: rows.duckdb, and one parquet file a table
  answerer    = "sonnet"
  judge       = "sonnet"
  parallel    = 4                          # answering agents at a time
  usd_per_tib = 6.25                       # or usd_per_compute_hour: what the warehouse bills. Neither for a local file. BigQuery's list price when not set.
                                           # The prices of a store, for a run about speed, are in loop_speed.py

A run about speed also reads a [speed] part, for where its queries go and which they are: loop_speed.py says what it holds.

The rows folder holds goldens, held-out ones too. The conducting agent has no business there: keep it out of
the folder that agent works in, and out of the tools it is allowed.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import io
import json
import math
import pathlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
from typing import Any

from loop_golden import Fields, audit_all, gives, own_logic, refused, told, undecided
from loop_core import SCHEMA, Stop, current_goldens, golden_content, names_of, schema, stored_id
from publisher_client import CannotAsk, Package, mcp_call

SAVING = "saving-"      # how the folder of one save starts, among the rows
NEEDED = ("target", "environment", "package", "model_path", "repo", "publisher", "mcp_url", "answerer", "judge")
SERVED_WITHIN_S = 90
SEARCHED_WITHIN_S = 300   # the server builds its search index after a load


def open_host(folder: pathlib.Path, schema: dict[str, dict[str, Any]]) -> Host:
    try:
        settings = tomllib.loads((folder / "loop.toml").read_text())
    except OSError as e:
        raise Stop(f"{folder / 'loop.toml'} cannot be read: {e}. loop_host_local.py says what it holds") from e
    lacks = [k for k in NEEDED if not settings.get(k)]
    if lacks:
        raise Stop(f"{folder / 'loop.toml'} does not name {', '.join(lacks)}")
    return Host(folder.resolve(), settings, schema)


class Host:
    save_s = 0.0      # about how long `load_all` takes, until one has been timed

    def left(self) -> float:
        """Seconds until this command is stopped from outside. Here nothing stops it."""
        return math.inf

    def __init__(self, folder: pathlib.Path, settings: dict[str, Any], schema: dict[str, dict[str, Any]]):
        self.folder, self.settings, self.schema = folder, settings, schema
        self.repo = (folder / settings["repo"]).resolve()
        self.where = (folder / settings.get("rows", "rows")).resolve()
        self.where.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = self.where / "rows.duckdb"
        self.package = Package(settings["publisher"], settings["environment"], settings["package"])
        self.check_tables()

    # ---------------------------------------------------------------- rows
    def sql(self, text: str, read_only: bool = False) -> str:
        try:
            p = subprocess.run(["duckdb", *(["-readonly"] if read_only else []), "-json", str(self.db)], input=text,
                               capture_output=True, text=True)
        except FileNotFoundError:
            raise Stop("the `duckdb` command is not installed here, and the loop keeps its rows with it. Install the DuckDB CLI "
                       "(https://duckdb.org/install), then run this again") from None
        if p.returncode or "Error:" in p.stderr:
            raise Stop(f"the rows in {self.db} could not be read or written: {p.stderr.strip()[-800:]}")
        return p.stdout

    def check_tables(self) -> None:
        """Make the tables from schema.sql the first time; after that, refuse a store made from another one."""
        if not self.db.exists():
            if any(self.where.glob("*.parquet")):       # copied without it: new, empty tables would be written over them
                raise Stop(f"{self.db} is missing, and the folder holds parquet files, so nothing was written. Copy rows.duckdb "
                           f"from where those files came from, or name an empty folder as `rows` in loop.toml")
            # A page for every table, the empty ones too: the results package reads all of them.
            self.sql(SCHEMA.read_text() + "".join(f"\ncopy {t} to '{self.where}/{t}.parquet' (format parquet);" for t in self.schema))
        # One row a column, not a list a table: the CLI writes a list as text before 1.5.
        out = self.sql("select table_name t, column_name c from duckdb_columns() where not internal order by table_name, column_index;", True).strip()
        have: dict[str, list[str]] = {}
        for r in json.loads(out) if out not in ("", "[{]") else []:
            have.setdefault(r["t"], []).append(r["c"])
        want = {t: list(x["columns"]) for t, x in self.schema.items()}
        if have != want:
            wrong = sorted(t for t in {*have, *want} if have.get(t) != want.get(t))
            lacks = [f"{t}.{c}" for t in wrong for c in want.get(t, []) if c not in have.get(t, [])]
            raise Stop(f"the tables {', '.join(wrong)} in {self.db} are not as schema.sql has them"
                            f"{', and lack ' if lacks else ''}{', '.join(lacks)}. Rows are not converted: start with a new rows folder")

    def rows(self, table: str, **where: Any) -> list[dict[str, Any]]:
        cond = " and ".join(f"{k} = {_literal(v)}" for k, v in where.items()) or "true"
        out = self.sql(f"select * from {table} where {cond} order by {', '.join(self.schema[table]['key'])};", True).strip()
        got = [] if out in ("", "[{]") else json.loads(out)   # the CLI prints `[{]` for no rows, and "true" for true
        yes_no = [c for c, t in self.schema[table]["columns"].items() if t == "boolean"]
        return [{**r, **{c: {"true": True, "false": False}.get(r[c], r[c]) for c in yes_no}} for r in got]

    def load(self, table: str, rows: list[dict[str, Any]], by_a_person: bool = False) -> None:
        self.load_all({table: rows}, by_a_person)

    def load_all(self, tables: dict[str, list[dict[str, Any]]], by_a_person: bool = False) -> None:
        """Save rows under their keys, a row with the same key replaced: all rows of all the tables, or none."""
        tables = {t: rows for t, rows in tables.items() if rows}
        if "golden" in tables and not by_a_person:
            raise Stop("a run does not write goldens. A person imports them with import-set")
        for table, rows in tables.items():
            unknown = {k for r in rows for k in r} - set(self.schema[table]["columns"])
            if unknown:
                raise Stop(f"{table} has no column {', '.join(sorted(unknown))}")
        tmp, put, pages = pathlib.Path(tempfile.mkdtemp(prefix=SAVING, dir=self.where)), [], []
        for table, rows in tables.items():
            columns, key = self.schema[table]["columns"], self.schema[table]["key"]
            batch = tmp / f"{table}.jsonl"
            batch.write_text("".join(json.dumps(r) + "\n" for r in rows))
            types = ", ".join(f"{c}: '{t}'" for c, t in columns.items())
            put.append(f"create temp table new_{table} as select * from read_json('{batch}', format='newline_delimited', "
                       f"columns={{{types}}}, maximum_object_size=1073741824);\n"
                       f"delete from {table} using new_{table} n where {' and '.join(f'{table}.{k} = n.{k}' for k in key)};\n"
                       f"insert into {table} select * from new_{table};\n")
            pages.append(f"copy {table} to '{tmp}/{table}.parquet' (format parquet);\n")
        if put:
            self.sql(f".bail on\nbegin;\n{''.join(put)}commit;\n{''.join(pages)}")
        for table in tables:   # what the results page reads
            (tmp / f"{table}.parquet").replace(self.where / f"{table}.parquet")
        shutil.rmtree(tmp)      # not when it was cut short: `rewrite_pages` looks for it

    def rewrite_pages(self) -> None:
        """A save that was cut short leaves its folder, and may leave the results page's files behind the rows. Bring the files up to date."""
        left = [p for p in self.where.glob(f"{SAVING}*") if p.is_dir()]
        if left:
            new = left[0]
            self.sql("".join(f"copy {t} to '{new}/{t}.parquet' (format parquet);\n" for t in self.schema))
            for t in self.schema:
                (new / f"{t}.parquet").replace(self.where / f"{t}.parquet")
            for p in left:
                shutil.rmtree(p)

    @contextlib.contextmanager
    def one_at_a_time(self):
        with (self.where / "lock").open("w") as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise Stop("another `loop.py` is at work on this loop. Wait for it to end") from e
            self.rewrite_pages()
            yield

    # ---------------------------------------------------------------- the served model
    def _ask(self, what: str, *args: Any) -> Any:
        """Ask the server, or stop with what it said."""
        try:
            return getattr(self.package, what)(*args)
        except CannotAsk as e:
            raise Stop(f"the model server could not be asked, and nothing was decided: {e}") from e

    def served(self) -> str:
        sha = self._ask("model_version")
        if not sha:
            raise Stop(f"{self.package.base} does not serve {self.package.package}. See loadErrors in its /api/v0/status")
        return sha

    def wait_served(self, not_this: str) -> str:
        """Have the server read the files again: the model version it serves, once that is not the one named."""
        end = time.monotonic() + SERVED_WITHIN_S
        self._ask("reload")
        while (sha := self.served()) == not_this:
            if time.monotonic() > end:
                raise Stop(f"the server still serves the model as it was {SERVED_WITHIN_S} s after the files changed. Start "
                           f"it in watch mode for {self.package.environment}, on {self.repo}")
            time.sleep(0.3)
        return sha

    def server_version(self) -> str | None:
        return self._ask("server").get("version")

    def problems(self) -> list[str]:
        return self._ask("problems", self.settings["model_path"])

    def fields(self) -> Fields:
        return Fields(self._ask("entities"))

    def query(self, text: str, givens: dict[str, Any] | None = None) -> tuple[list[dict[str, Any]], dict[str, Any], str | None]:
        return self._ask("query", self.settings["model_path"], text, givens)

    def model_files(self) -> dict[str, str]:
        return self._ask("model_files")

    def search(self, args: dict[str, Any], mode: str | None = None) -> Any:
        """One get_context call's answer, once the server's search index is built, and None when it refuses the call.
        With `mode`, it is waited for until it ranks that way: embeddings come some time after the words do."""
        end = time.monotonic() + SEARCHED_WITHIN_S
        while True:
            try:
                got = mcp_call(self.settings["mcp_url"], "get_context", args)
            except CannotAsk as e:
                if e.status is None and e.payload is None:
                    self.served()   # stops here when the server is down: a refusal is its own answer
                return None
            if got.get("retrieval") in (None, mode) or got["retrieval"] != "indexing" and not mode:
                return got
            if time.monotonic() > end:
                raise Stop(f"a search is still ranked by {got['retrieval']!r} after {SEARCHED_WITHIN_S} s, not {mode or 'an index'}. "
                           f"Nothing was measured. See the server's log")
            time.sleep(2)

    def search_mode(self, want: str | None = None) -> str:
        """How the server ranks a search now: it says `retrieval` when it has an embedding provider. `want` is waited for."""
        got = self.search({"scopes": [{"environment": self.package.environment, "package": self.package.package}],
                           "search_targets": [{"target_type": "measure", "search_text": "total"}]}, want)
        if got is None:
            raise Stop(f"a search failed on {self.settings['mcp_url']}")
        return got.get("retrieval") or "lexical"

    # ---------------------------------------------------------------- the files
    def _git(self, *words: str, given: bytes | None = None, cwd: pathlib.Path | None = None) -> bytes:
        p = subprocess.run(["git", *words], cwd=cwd or self.repo, input=given, capture_output=True)
        if p.returncode:
            raise Stop(f"git {words[0]} failed in {cwd or self.repo}: {p.stderr.decode(errors='replace').strip()[-600:]}")
        return p.stdout

    def changed(self, kept: list[str]) -> list[tuple[str, str | None, str | None]]:
        """(path, text before, text now) of each file that differs from the last commit with the `kept` diffs on it."""
        with tempfile.TemporaryDirectory() as tmp:
            before = pathlib.Path(tmp).resolve()
            with tarfile.open(fileobj=io.BytesIO(self._git("archive", "HEAD"))) as tar:
                tar.extractall(before, **({"filter": "data"} if hasattr(tarfile, "data_filter") else {}))      # Python 3.11.0 to 3.11.3 has no filter
            for diff in kept:
                self._git("apply", "--whitespace=nowarn", "-", given=diff.encode(), cwd=before)
            was = {str(p.relative_to(before)): p for p in before.rglob("*") if p.is_file()}
            names = self._git("ls-files", "-co", "--exclude-standard", "-z").decode().split("\0")
            now = {n: self.repo / n for n in names if n and (self.repo / n).is_file()}
            out = []
            for name in sorted({*was, *now}):
                a, b = (x[name].read_bytes() if name in x else None for x in (was, now))
                if a != b:
                    try:
                        out.append((name, None if a is None else a.decode(), None if b is None else b.decode()))
                    except UnicodeDecodeError as e:
                        raise Stop(f"{name} is not a text file. An edit changes the model's text files only") from e
            return out

    def how_to_take(self, run_id: str, numbers: list[int]) -> str:
        """What a person does to use an edit that waits for them. The kept edits are committed first, so that undoing this one leaves them."""
        out = [f"To use an edit that waits, a person does this in {self.repo}:",
               "  1. Commit the edits the run kept, if it kept any:",
               '     git add -A . && git commit -m "Edits the run kept"',
               "  2. Put the edit in, and commit it on its own" + (". One at a time, with step 3 between:" if len(numbers) > 1 else ":")]
        for n in numbers:
            out += [f"""     duckdb -readonly -noheader -list '{self.db}' "select diff from candidate where run_id = '{run_id}' and candidate_n = {n}" | git apply --index --directory="$(git rev-parse --show-prefix)" - && git commit -m "Candidate {n}\""""]
        return "\n".join([*out, "  3. Measure: `next --kind measure_quality`. If the answers are not better, undo that one commit: git revert --no-edit HEAD",
                          "When git says that the edit does not apply, a later kept edit changed the same lines: make the change by hand, from the text on the "
                          "results page, and commit it on its own. To leave an edit out, do nothing: it is in no file."])

    def put_back(self, diff: str) -> None:
        # From a folder inside a checkout `git apply` reads paths from the top, and skips the rest without a word.
        inside = self._git("rev-parse", "--show-prefix").decode().strip()
        self._git("apply", "-R", "--whitespace=nowarn", *([f"--directory={inside}"] if inside else []), "-", given=diff.encode())


def _literal(v: Any) -> str:
    return "'" + v.replace("'", "''") + "'" if isinstance(v, str) else str(v)


# -------------------------------------------------------------------- a person's command: the set

def import_set(host: Host, set_dir: pathlib.Path, approved_by: str) -> str:
    """Questions and goldens from a set folder's cases.jsonl. A golden that changed is a new version, and the one before it is
    marked replaced. A package has one set: a question of it that the file no longer holds is retired, so no run asks it, and its answers
    stay. A verified golden is approved by the person it names, or else the one named here. The query of each new golden is run."""
    target, about = host.settings["target"], set_dir / "set.json"
    try:
        package = json.loads(about.read_text()).get("targetPackage") if about.is_file() else None
    except ValueError as e:
        raise Stop(f"nothing was saved. {about} is not JSON: {e}") from e
    if package and package not in (target, host.settings["package"]):       # it would retire every question of this one
        raise Stop(f"nothing was saved. This set is about the package {package} (`targetPackage` in its set.json), and this loop is about {target}. "
                   f"Import it with the loop folder of {package}, or name the set of {target}. If {package} is this package under another name, "
                   f"correct `targetPackage` first")
    old: dict[str, list[dict[str, Any]]] = {}
    for g in host.rows("golden"):
        old.setdefault(g["question_id"], []).append(g)
    was = {q["question_id"]: q["givens"] for q in host.rows("question", target=target)}
    questions, goldens, cases = [], [], [json.loads(x) for x in (set_dir / "cases.jsonl").read_text().splitlines() if x.strip()]
    if before := sum("canonicalQuery" in (c.get("golden") or {}) for c in cases):
        raise Stop(f"nothing was saved. {before} golden(s) still have `canonicalQuery`. A golden now holds `value`, `query` (one query on the model) and "
                   f"`rubric`, with `mustState` in it: see the eval-loop skill, reference/import.md")
    for c in cases:
        q, g = stored_id(target, c["qid"]), c.get("golden") or {}
        givens = json.dumps(c["givens"], sort_keys=True) if c.get("givens") else None
        questions.append({"question_id": q, "target": target, "question_text": c["question"], "givens": givens,
                          "split": "working" if (c.get("split") or "dev") == "dev" else "holdout", "status": "active",
                          "source": "log" if c.get("timesAsked") else "import", "times_asked": c.get("timesAsked")})
        new = {"golden_value": None if g.get("value") is None else json.dumps(g["value"]), "golden_query": g.get("query"),
               "scoring_notes": json.dumps(g.get("rubric") or {}, sort_keys=True), "logic": json.dumps(g["logic"]) if g.get("logic") else None,
               "own_logic": own_logic(g.get("query")), "status": "approved" if g.get("status") == "verified" else "proposed"}
        now_ = current_goldens(old.get(q, [])).get(q)
        # For another caller it is another question, so its golden is a new version, and its query is run again.
        if now_ and golden_content(now_) == golden_content(new) and now_["status"] == new["status"] and was.get(q) == givens:
            goldens += [{**now_, **new}] if now_["logic"] != new["logic"] else []
            continue
        if now_:
            goldens.append({**now_, "status": "replaced"})
        ok = new["status"] == "approved"
        at = None if now_ else g.get("approvedAt")      # a golden that is changed answers a doubt from before now
        goldens.append({"question_id": q, "version": max((x["version"] for x in old.get(q, [])), default=0) + 1, **new,
                        "approved_by": (g.get("approvedBy") or approved_by) if ok else None,
                        "approved_at": (at or time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())) if ok else None})
    held = [q["question_id"] for q in questions if q["split"] != "working"]
    written = {g["question_id"]: g for g in goldens if g["status"] != "replaced"}
    never = [q for q, g in written.items() if g["golden_query"] and refused(g["golden_query"])]
    if never:
        raise Stop(f"nothing was saved. A golden's query uses only what the model has: no join, no extend, no source of its own and no raw table. "
                   f"These do: {names_of(never, held)}")
    ids = {q["question_id"] for q in questions}
    gone = [{**q, "status": "retired"} for q in host.rows("question", target=target) if q["status"] == "active" and q["question_id"] not in ids]
    caller = {q["question_id"]: json.loads(q["givens"] or "null") for q in questions}
    checks = audit_all(host, {q: (g["golden_query"], g["golden_value"], caller[q]) for q, g in written.items() if g["golden_query"]})
    for q, c in checks.items():
        written[q]["query_gives"] = gives(c)
    host.load("question", [*questions, *gone])
    host.load("golden", goldens, by_a_person=True)
    current_goldens([g for g in host.rows("golden") if g["question_id"] in ids])
    said = [f"{len(questions)} questions, {len(written)} new or changed goldens.", *told({q: g.get("query_gives") for q, g in written.items()}, held)]
    if gone:
        named = names_of((q["question_id"] for q in gone), (q["question_id"] for q in gone if q["split"] != "working"))
        said += [f"{len(gone)} question(s) of this package are not in this file. They are retired, and no run asks them: {named}. Importing the earlier file brings them back."]
    unsaid = {q: parts for q, g in written.items() if g["golden_query"] and (parts := undecided(g["golden_query"], json.loads(g["logic"] or "[]")))}
    if unsaid:
        said += [f"Nobody has said in `logic` whether this belongs in the model or in the query: {names_of(unsaid, held)}."]
        said += [f"  {q}: {'; '.join(parts)}" for q, parts in unsaid.items() if q not in held]
    return "\n".join(said)


def ask_a_person(shown: str) -> bool:
    print(shown)
    return input("\nType right if the golden is right, or press Enter to leave it: ").strip().lower() == "right"


def only_a_person() -> None:
    """An agent's commands have no terminal. Asked before anything is read: what follows may name held-out questions."""
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        raise Stop("only a person can say that a golden is right, at a terminal. An agent must not run this: tell the person")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("cmd", choices=["import-set", "golden-is-right"])
    ap.add_argument("--loop", type=pathlib.Path, required=True)
    ap.add_argument("--set", type=pathlib.Path, help="import-set: the folder of the set")
    ap.add_argument("--question", help="golden-is-right: the question whose golden the judge doubts")
    ap.add_argument("--approved-by", required=True, help="who approved the goldens, as the results page says it")
    a = ap.parse_args(argv)
    if not (a.set if a.cmd == "import-set" else a.question):
        ap.error(f"{a.cmd} needs {'--set' if a.cmd == 'import-set' else '--question'}")
    try:
        if a.cmd == "golden-is-right":
            only_a_person()
        host = open_host(a.loop, schema())
        with host.one_at_a_time():
            if a.cmd == "import-set":
                print(import_set(host, a.set, a.approved_by))
            else:
                import loop     # what a doubt is, and what waits on it, is the loop's to say
                print(loop.golden_is_right(host, a.question, a.approved_by, ask_a_person))
        return 0
    except Stop as e:
        print(e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
