#!/usr/bin/env python3
"""Where the small loop's rows and model are when both are on this machine. loop.py is the loop; a host file
answers its questions about one place and decides nothing. Stdlib only, and the DuckDB CLI.

  python3 loop_host_local.py import-set --loop DIR --set SET --approved-by WHO    # a person's command

loop.py uses `open_host` and the class below: `settings`, `rows`, `load`, `served`, `wait_served`, `changed`,
`put_back`, `problems`, `search`, `joins`, `answer_flags`, `search_mode`, `server_version`, `one_at_a_time`.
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
  usd_per_tib = 6.25                       # or usd_per_compute_hour: what the warehouse bills. Neither for a local file

The rows folder holds goldens, held-out ones too. The conducting agent has no business there: keep it out of
the folder that agent works in, and out of the tools it is allowed.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import io
import json
import pathlib
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
from typing import Any

import loop
import check_findable
import edit_checks
import publisher_rest
from boxes import golden_rules, score_rules

NEEDED = ("target", "environment", "package", "model_path", "repo", "publisher", "mcp_url", "answerer", "judge")
SERVED_WITHIN_S = 90


def open_host(folder: pathlib.Path, schema: dict[str, dict[str, Any]]) -> Host:
    try:
        settings = tomllib.loads((folder / "loop.toml").read_text())
    except OSError as e:
        raise loop.Stop(f"{folder / 'loop.toml'} cannot be read: {e}. loop_host_local.py says what it holds") from e
    lacks = [k for k in NEEDED if not settings.get(k)]
    if lacks:
        raise loop.Stop(f"{folder / 'loop.toml'} does not name {', '.join(lacks)}")
    return Host(folder.resolve(), settings, schema)


class Host:
    def __init__(self, folder: pathlib.Path, settings: dict[str, Any], schema: dict[str, dict[str, Any]]):
        self.settings, self.schema = settings, schema
        self.repo = (folder / settings["repo"]).resolve()
        self.where = (folder / settings.get("rows", "rows")).resolve()
        self.where.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = self.where / "rows.duckdb"
        self.check_tables()

    # ---------------------------------------------------------------- rows
    def sql(self, text: str, read_only: bool = False) -> str:
        p = subprocess.run(["duckdb", *(["-readonly"] if read_only else []), "-json", str(self.db)], input=text,
                           capture_output=True, text=True)
        if p.returncode or "Error:" in p.stderr:
            raise loop.Stop(f"the rows in {self.db} could not be read or written: {p.stderr.strip()[-800:]}")
        return p.stdout

    def check_tables(self) -> None:
        """Make the tables from schema.sql the first time; after that, refuse a store made from another one."""
        if not self.db.exists():
            self.sql((loop.HERE / "schema.sql").read_text())
        got = json.loads(self.sql("select table_name t, list(column_name order by column_index) c from duckdb_columns() "
                                  "where not internal group by 1 union all select '', [];", True))
        have, want = {r["t"]: r["c"] for r in got if r["t"]}, {t: list(x["columns"]) for t, x in self.schema.items()}
        if have != want:
            wrong = sorted(t for t in {*have, *want} if have.get(t) != want.get(t))
            raise loop.Stop(f"the tables {', '.join(wrong)} in {self.db} are not as schema.sql has them. Rows are not converted: "
                            f"start with a new rows folder")

    def rows(self, table: str, **where: Any) -> list[dict[str, Any]]:
        cond = " and ".join(f"{k} = {_literal(v)}" for k, v in where.items()) or "true"
        out = self.sql(f"select * from {table} where {cond} order by {', '.join(self.schema[table]['key'])};", True).strip()
        got = [] if out in ("", "[{]") else json.loads(out)   # the CLI prints `[{]` for no rows, and "true" for true
        yes_no = [c for c, t in self.schema[table]["columns"].items() if t == "boolean"]
        return [{**r, **{c: {"true": True, "false": False}.get(r[c], r[c]) for c in yes_no}} for r in got]

    def load(self, table: str, rows: list[dict[str, Any]]) -> None:
        """Save rows under their keys, a row with the same key replaced, all of them or none."""
        if not rows:
            return
        columns, key = self.schema[table]["columns"], self.schema[table]["key"]
        unknown = {k for r in rows for k in r} - set(columns)
        if unknown:
            raise loop.Stop(f"{table} has no column {', '.join(sorted(unknown))}")
        with tempfile.TemporaryDirectory(dir=self.where) as tmp:
            batch = pathlib.Path(tmp) / "batch.jsonl"
            batch.write_text("".join(json.dumps(r) + "\n" for r in rows))
            types = ", ".join(f"{c}: '{t}'" for c, t in columns.items())
            page = self.where / f"{table}.parquet"
            self.sql(f".bail on\nbegin;\ncreate temp table batch as select * from read_json('{batch}', format='newline_delimited', "
                     f"columns={{{types}}}, maximum_object_size=1073741824);\n"
                     f"delete from {table} using batch where {' and '.join(f'{table}.{k} = batch.{k}' for k in key)};\n"
                     f"insert into {table} select * from batch;\ncommit;\n"
                     f"copy {table} to '{tmp}/page.parquet' (format parquet);\n")
            (pathlib.Path(tmp) / "page.parquet").replace(page)   # what the results page reads

    @contextlib.contextmanager
    def one_at_a_time(self):
        with (self.where / "lock").open("w") as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise loop.Stop("another `loop.py` is at work on this loop. Wait for it to end") from e
            yield

    # ---------------------------------------------------------------- the served model
    @property
    def _at(self) -> tuple[str, str, str]:
        return self.settings["publisher"], self.settings["environment"], self.settings["package"]

    def served(self) -> str:
        sha = publisher_rest.package_identity(*self._at).get("sourceContentSha")
        if not sha:
            raise loop.Stop(f"{self._at[0]} does not serve {self._at[1]}/{self._at[2]}. Start the model server, or see its loadErrors")
        return sha

    def wait_served(self, not_this: str) -> str:
        """Have the server read the files again: the model version it serves, once that is not the one named."""
        end = time.monotonic() + SERVED_WITHIN_S
        publisher_rest.get_json(self._at[0], f"api/v0/environments/{self._at[1]}/packages/{self._at[2]}?reload=true")
        while (sha := self.served()) == not_this:
            if time.monotonic() > end:
                raise loop.Stop(f"the server still serves the model as it was {SERVED_WITHIN_S} s after the files changed. Start "
                                f"it in watch mode for {self._at[1]}, on {self.repo}")
            time.sleep(0.3)
        return sha

    def server_version(self) -> str | None:
        return publisher_rest.get_json(self._at[0], "api/v0/status").get("version")

    def problems(self) -> list[str]:
        try:
            return edit_checks.package_problems(*self._at, self.settings["model_path"])
        except edit_checks.CannotAsk as e:
            raise loop.Stop(f"the server could not check the model: {e}") from e

    def joins(self) -> dict[str, dict[str, str]] | None:
        return score_rules.joins_of(check_findable.field_facts(*self._at, self.settings["model_path"]))

    def search(self, args: dict[str, Any]) -> Any:
        return loop.run_baseline.mcp_call(self.settings["mcp_url"], "get_context", args)

    def search_mode(self) -> str:
        """How the server ranks a search now: it says `retrieval` when it has an embedding provider."""
        args = {"scopes": [{"environment": self._at[1], "package": self._at[2]}],
                "search_targets": [{"target_type": "measure", "search_text": "total"}]}
        payload, error, _ = loop.measure_search.wait_ready(args, self.search, self.settings["target"], print)
        if error:
            raise loop.Stop(f"a search failed on {self.settings['mcp_url']}: {error}")
        return payload.get("retrieval") or "lexical"

    def answer_flags(self) -> list[str]:
        """How run_baseline.py reaches this place."""
        publisher, environment, package = self._at
        return ["--publisher", publisher, "--environment", environment, "--package", package, "--mcp-url", self.settings["mcp_url"],
                "--model-path", self.settings["model_path"], "--parallel", str(self.settings.get("parallel", 4))]

    # ---------------------------------------------------------------- the files
    def _git(self, *words: str, given: bytes | None = None, cwd: pathlib.Path | None = None) -> bytes:
        p = subprocess.run(["git", *words], cwd=cwd or self.repo, input=given, capture_output=True)
        if p.returncode:
            raise loop.Stop(f"git {words[0]} failed in {cwd or self.repo}: {p.stderr.decode(errors='replace').strip()[-600:]}")
        return p.stdout

    def changed(self, kept: list[str]) -> list[tuple[str, str | None, str | None]]:
        """(path, text before, text now) of each file that differs from the last commit with the `kept` diffs on it."""
        with tempfile.TemporaryDirectory() as tmp:
            before = pathlib.Path(tmp).resolve()
            with tarfile.open(fileobj=io.BytesIO(self._git("archive", "HEAD"))) as tar:
                tar.extractall(before, filter="data")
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
                        raise loop.Stop(f"{name} is not a text file. An edit changes the model's text files only") from e
            return out

    def put_back(self, diff: str) -> None:
        # From a folder inside a checkout `git apply` reads paths from the top, and skips the rest without a word.
        inside = self._git("rev-parse", "--show-prefix").decode().strip()
        self._git("apply", "-R", "--whitespace=nowarn", *([f"--directory={inside}"] if inside else []), "-", given=diff.encode())


def _literal(v: Any) -> str:
    return "'" + v.replace("'", "''") + "'" if isinstance(v, str) else str(v)


# -------------------------------------------------------------------- a person's command: the set

def import_set(host: Host, set_dir: pathlib.Path, approved_by: str) -> str:
    """Questions and goldens from a set folder (cases.jsonl, routes.jsonl). A golden that changed is a new version,
    and the one before it is marked replaced. A verified golden is approved by the person named."""
    read = lambda name: [json.loads(x) for x in (set_dir / name).read_text().splitlines() if x.strip()] if (set_dir / name).exists() else []  # noqa: E731
    routes = {r["qid"]: r for r in read("routes.jsonl")}
    old = {}
    for g in host.rows("golden"):
        old.setdefault(g["question_id"], []).append(g)
    questions, goldens = [], []
    for c in read("cases.jsonl"):
        q, g = c["qid"], c.get("golden") or {}
        questions.append({"question_id": q, "target": host.settings["target"], "question_text": c["question"],
                          "split": "working" if (c.get("split") or "dev") == "dev" else "holdout", "status": "active",
                          "source": "log" if c.get("timesAsked") else "import", "times_asked": c.get("timesAsked")})
        # A question the model can answer yet names no field for has routes only for other models: no needs.
        ways = [r["needs"] for _, r in score_rules.usable_routes(routes.get(q))]
        new = {"golden_value": json.dumps(g.get("value")), "golden_query": g.get("canonicalQuery"),
               "scoring_notes": json.dumps({k: g[k] for k in ("kind", "rubric", "mustState", "definitions") if g.get(k)}, sort_keys=True),
               "needs": " | ".join(dict.fromkeys(", ".join(loop.short(n) for n in w) for w in ways)) or None,
               "status": "approved" if golden_rules.scorable(g.get("status")) else "proposed"}
        now_ = loop.current_goldens(old.get(q, [])).get(q)
        if now_ and all(now_[k] == v for k, v in new.items()):
            continue
        if now_:
            goldens.append({**now_, "status": "replaced"})
        ok = new["status"] == "approved"
        goldens.append({"question_id": q, "version": max((x["version"] for x in old.get(q, [])), default=0) + 1, **new,
                        "approved_by": approved_by if ok else None, "approved_at": loop.now() if ok else None})
    host.load("question", questions)
    host.load("golden", goldens)
    loop.current_goldens(host.rows("golden"))
    return f"{len(questions)} questions, {sum(g['status'] != 'replaced' for g in goldens)} new or changed goldens."


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("cmd", choices=["import-set"])
    ap.add_argument("--loop", type=pathlib.Path, required=True)
    ap.add_argument("--set", type=pathlib.Path, required=True)
    ap.add_argument("--approved-by", required=True, help="who approved the goldens, as the results page says it")
    a = ap.parse_args(argv)
    try:
        host = open_host(a.loop, loop.schema())
        with host.one_at_a_time():
            print(import_set(host, a.set, a.approved_by))
        return 0
    except loop.Stop as e:
        print(e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
