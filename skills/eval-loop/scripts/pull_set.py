#!/usr/bin/env python3
"""Build a run's set directory from the stored eval set. Stdlib only.

  # through the history package's model on a Publisher (a host's, with
  # EVAL_PUBLISHER_TOKEN set, or a local one):
  python3 pull_set.py --target feederwatch --out /tmp/set \
    --publisher <url> --environment <env>
  # offline, from stored rows (a local store's Parquet files, record.py's CSVs, or a migration):
  python3 pull_set.py --target feederwatch --out /tmp/set --csv <dir>
  # a workflow run's stored answers (its Scorecards), for `R begin --resume ... --rows`:
  python3 pull_set.py --target feederwatch --publisher <url> --environment <env> \
    --answers <W> --rows-out /tmp/rows

The questions and goldens live in storage (record.py's `case`, `golden`,
`review` and `set_meta` tables; eval.toml's [storage] says where), and Malloy
is the only way in: this reads them through the history package's model
(`optimization` by default, one per environment; `history.malloy`), over REST,
with `Authorization: Bearer $EVAL_PUBLISHER_TOKEN` when it is set. It reads
each table's own source, rows as stored (`stored_case`, `stored_golden`,
`stored_review`, `stored_set_meta`: record.stored_source), and makes the set
from them with the same code the offline `--csv` path uses
(set_store.write_set). It never reads a derived source of the model: the
model's `questions` is the set the latest run MEASURED (the members of the
newest set version), and a pull is the set the NEXT run starts from, the
newest stored rows. The two differ after a repair, or a question stored
since, until the next measurement. Every query is filtered to the target: the model holds every
target's rows. The history package is never served to an answerer; only
modelers can read it.

Then it adds this run's own rows (`--local`, default /tmp/opt when it is
there): until storage can append, the history package's published model names only the
tables it knew when it was last merged, so a question this run just stored
is in the local CSVs and not yet in the model. Local rows are read last and
win a tie.

It writes the set in the shape every eval script reads: `cases.jsonl`,
`gold/<qid>.json`, `set.json` and, when the set has none, `slices.json` (set_store.write_set: the
highest revision per qid, the first split, only `selected` cases, a golden that
needs review not scored). `eval.toml` in `--out` is kept. It prints counts
only; no golden value is printed.
"""
from __future__ import annotations

import argparse
import csv
import json
import pathlib
import re
import sys
from typing import Any, Callable

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import set_store  # noqa: E402
import record  # noqa: E402
from record import HISTORY_PACKAGE, PREFIX, columns, slug  # noqa: E402

# Each stored table the set is made from, with its own source in the history model (rows as stored) and the
# column a page of rows is ordered and cut by.
SOURCES = {t: (record.stored_source(t), by) for t, by in (("case", "qid"), ("golden", "qid"), ("review", "key"),
                                                          ("set_meta", "key"))}
PAGE = 500  # under the server's default row limit (1000)
SAFE = re.compile(r"^[A-Za-z0-9_.:|-]{1,200}$")


def literal(v: str) -> str:
    if not SAFE.match(v):
        raise SystemExit(f"Invalid name {v!r}: expected letters, digits and _ . : | -.")
    return f"'{v}'"


# A source where several rows share the paging column (a question's
# revisions share its qid) is also ordered by this one.
THEN = {"case": "revision", "golden": "revision"}


def paged(run: Callable[[str], list[dict]], source: str, where: str, by: str,
          then: str | None = None) -> list[dict]:
    """Every row of one source, PAGE rows a query, ordered by `by` (then
    `then`) and cut at `by`. Each page starts AT the last page's last value
    of `by`, not after it, so rows sharing that value across the page edge
    (the revisions of one question) are all read; a row read twice is kept
    once. A full page of one value cannot advance, so it is refused."""
    out: list[dict] = []
    seen: set[str] = set()
    last = None
    order = by + (f", {then}" if then else "")
    while True:
        cond = where + (f" and {by} >= {literal(last)}" if last is not None else "")
        rows = run(f"run: {source} -> {{ select: *; where: {cond}; order_by: {order}; limit: {PAGE} }}")
        new = 0
        for r in rows:
            k = json.dumps(r, sort_keys=True, default=str)
            if k not in seen:
                seen.add(k)
                out.append(r)
                new += 1
        if len(rows) < PAGE:
            return out
        if not new:
            raise SystemExit(f"Cannot page {source}: more than {PAGE} rows share {by} = {last!r}. "
                             f"Fix: read it with --csv from the stored rows instead")
        last = str(rows[-1][by])


def from_model(run: Callable[[str], list[dict]], target: str) -> dict[str, list[dict]]:
    where = f"target = {literal(target)}"
    return {t: paged(run, src, where, by, THEN.get(t)) for t, (src, by) in SOURCES.items()}


def rest_runner(url: str, environment: str, package: str, model: str,
                version: str | None = None) -> Callable[[str], list[dict]]:
    import urllib.error
    import publisher_rest

    def run(malloy: str) -> list[dict]:
        try:
            return publisher_rest.query(url, environment, package, model, malloy, version=version)
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:300]
            which = f"version {version}" if version else "its latest version"
            source = malloy.split("->", 1)[0].replace("run:", "").strip()
            raise SystemExit(
                f"Cannot read {source} from {package}/{model} ({which}): HTTP {exc.code} {body}\n"
                f"Fix: when that version's model has no {source} source, name the version that has "
                f"one, once, as `version = \"<v>\"` under [truth] in the set's eval.toml (or "
                f"--version). A version whose search index failed to build is served but never made "
                f"latest, so the newest model can sit behind an older one.") from None
    return run


def from_csv(dirs: list[pathlib.Path], tables=SOURCES) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {t: [] for t in tables}
    for d in dirs:
        for t in tables:
            if t in record.ROW_KINDS:
                # A kind of a shared table (record.ROW_KINDS): that table's rows of the kind, as the kind holds them.
                # A kind may share its table's name (`finding`), so the table is read as stored, never as a kind.
                out[t] += [record.as_kind(t, r) for r in stored_table_rows(d, record.MERGED_INTO[t])
                           if r.get(record.FROM_TABLE) == t]
                continue
            out[t] += stored_table_rows(d, t)
    return out


def stored_table_rows(d: pathlib.Path, t: str) -> list[dict]:
    """A stored table's rows in one folder as stored: a local store's table, one Parquet file, then record.py's
    CSV batches."""
    rows: list[dict] = []
    if (d / f"{t}.parquet").is_file():
        rows += record.parquet_rows(d / f"{t}.parquet")
    for f in sorted(d.glob(f"{PREFIX}{t}__*.csv")):
        with f.open(newline="") as fh:
            rows += list(csv.DictReader(fh))
    return rows


def merge(*parts: dict[str, list[dict]]) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {t: [] for t in SOURCES}
    for p in parts:
        for t, rows in p.items():
            out.setdefault(t, []).extend(rows)
    return out


def cell(v: Any) -> Any:
    return "true" if v is True else "false" if v is False else v


def write_answers(run: Callable[[str], list[dict]], target: str, workflow: str, rows_out: pathlib.Path) -> int:
    """A workflow run's stored answers, as record.py's CSVs: its answer runs'
    measurement rows, the Scorecards it made of them and their verdicts,
    which is what record.stored_answers reads. Returns the verdicts read."""
    where = f"target = {literal(target)} and workflow_run_id = {literal(workflow)}"
    # Each table's own source, rows as stored (record.stored_source), never a derived one.
    got = {"measurement": paged(run, record.stored_source("measurement"), where + " and instrument = 'answer'", "run_id"),
           "scorecard": paged(run, record.stored_source("scorecard"), where + " and instrument = 'answer'", "scorecard_id"),
           "verdict": paged(run, record.stored_source("verdict"), where + " and instrument = 'answer'", "key")}
    rows_out.mkdir(parents=True, exist_ok=True)
    for table, rows in got.items():
        if not rows:
            continue
        with (rows_out / f"{PREFIX}{table}__{slug(workflow)}.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=columns(table), extrasaction="ignore")
            w.writeheader()
            for r in rows:
                w.writerow({k: cell(v) for k, v in r.items()})
    return len(got["verdict"])


def eval_toml_version(set_dir: pathlib.Path) -> str | None:
    """[truth] version from the set's eval.toml: the one place the pinned
    history package version is written, so the set, the truth model and the
    stored answers are all read from the same version."""
    try:
        import config
        v = config.load(set_dir).get("truth", "version")
    except Exception:  # noqa: BLE001 -- no eval.toml, or one without [truth]
        return None
    return str(v) if v else None


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", required=True)
    ap.add_argument("--out", type=pathlib.Path, default=pathlib.Path("/tmp/set"))
    ap.add_argument("--publisher", default=None,
                    help="the Publisher serving the history package (a host's address, or a local one)")
    ap.add_argument("--environment", default=None, help="the environment the history package is in")
    ap.add_argument("--package", default=None, help=f"the history package; default {HISTORY_PACKAGE}")
    ap.add_argument("--model", default="history.malloy")
    # A version whose search index failed to build is served but never made
    # latest, so the newest history model can sit behind an older latest. Name it.
    ap.add_argument("--version", default=None,
                    help="the history package version to read (default: [truth] version in "
                         "<out>/eval.toml, else its latest)")
    ap.add_argument("--csv", type=pathlib.Path, action="append", default=[],
                    help="offline: a folder of record.py's CSVs, or a local store (repeatable)")
    ap.add_argument("--local", type=pathlib.Path, default=pathlib.Path("/tmp/opt"),
                    help="this run's CSVs, read last; skipped when the folder is not there")
    ap.add_argument("--answers", default=None, metavar="WORKFLOW",
                    help="instead of the set: this workflow run's stored answer rows")
    ap.add_argument("--rows-out", type=pathlib.Path, default=pathlib.Path("/tmp/rows"))
    a = ap.parse_args(argv)
    if bool(a.publisher) == bool(a.csv):
        ap.error("name one place to read from: --publisher URL --environment E, or --csv DIR")
    if a.publisher and not a.environment:
        ap.error("--publisher needs --environment")
    version = a.version or eval_toml_version(a.out)
    run = rest_runner(a.publisher, a.environment, a.package or HISTORY_PACKAGE, a.model,
                      version) if a.publisher else None
    if a.answers:
        if not run:
            ap.error("--answers reads through the history package's model: pass --publisher URL")
        n = write_answers(run, a.target, a.answers, a.rows_out)
        print(json.dumps({"answers": n, "rows_out": str(a.rows_out), "version": version or "latest"}))
        return 0
    stored = from_model(run, a.target) if run else from_csv(a.csv)
    local = from_csv([a.local]) if a.local and a.local.is_dir() else {}
    counts = set_store.write_set(a.target, merge(stored, local), a.out)
    counts["local_rows"] = sum(len(v) for v in local.values())
    if a.publisher:
        counts["version"] = version or "latest"
    print(json.dumps({"set": str(a.out), **counts}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
