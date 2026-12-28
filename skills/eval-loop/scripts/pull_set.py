#!/usr/bin/env python3
"""Build a run's set directory from the stored eval set. Stdlib only.

  # through the history package's model on a Publisher (a host's, with
  # EVAL_PUBLISHER_TOKEN set, or a local one):
  python3 pull_set.py --target feederwatch --out /tmp/set \
    --publisher <url> --environment <env>
  # the approved set, a folder in a repository: its goldens are scored, and what runs stored since waits:
  python3 pull_set.py --target feederwatch --out /tmp/set --base <the approved set> \
    --publisher <url> --environment <env>
  # the same set with the waiting changes in it, to open a pull request with:
  python3 pull_set.py ... --base <the approved set> --out <the approved set> --take-waiting
  # offline, from stored rows (a local store's Parquet files, record.py's CSVs, or a migration):
  python3 pull_set.py --target feederwatch --out /tmp/set --csv <dir>
  # every stored row of a workflow run (R begin --resume runs this):
  python3 pull_set.py --target feederwatch --publisher <url> --environment <env> \
    --answers <W> --rows-out /tmp/rows

The questions and goldens live in storage (record.py's `case`, `golden`,
`review` and `set_meta` tables; eval.toml's [storage] says where), and Malloy
is the only way in: this reads them through the history package's model
(`optimization` by default, one per environment; `index.malloy`), over REST,
with `Authorization: Bearer $EVAL_PUBLISHER_TOKEN` when it is set. It reads
each table's own source, rows as stored (`stored_case`, `stored_golden`,
`stored_review`, `stored_set_meta`: record_schema.stored_source), and makes the set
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

`--base` names the approved set: a folder in a repository, where a change to a golden is a pull request a
person merges. Its questions and goldens are the ones scored, with its set.json, slices.json, routes and the rows
files its goldens name (`path`; a held-out question's go to the sealed folder, and one in neither folder is
counted in `rows_files_missing`). What a run stored since is a proposal (`proposals`): named in `waiting` (its id,
what changed, which run; never a value), kept in `<out>/waiting.json` for R's report, and not scored.
`--take-waiting` puts the newest proposal of each question in the set instead, for that pull request; an older one
of the same question goes on waiting until a person rejects it. `edited_in_base` names a question or golden
storage has never held, `split_not_moved` a split the folder may not move, `not_in_base` a stored question the
folder does not hold and no run proposes. The history package version its eval.toml pins ([truth] version) is read
when `--out` pins none; `version_from` in the output says which one was used.

A run that goes on (`--workflow <W>` on a new machine, or with `--base` the one open in `--local`) keeps the questions and
goldens of the set it measured last, read from its `set_member` rows by hash, and its own repairs. What the
approved set changed since is named and not used. A run that measured nothing starts from the approved set.

Without `--base` storage is the only home of the set: the newest stored rows are scored, and nobody approved them
in a pull request.

The stored routes come too (`routes.jsonl`, a held-out question's in the sealed
folder), when they were checked against the golden the set now holds: for each
model version the ones checked last, whether `--out`, `--base` or storage holds
them. Two that differ and were checked at the same time stop the pull. So a run does not pay the golden agent for them again: on a
newer model version, the next baseline runs them there first, for free.

It writes the set in the shape every eval script reads: `cases.jsonl`,
`gold/<qid>.json`, `set.json` and, when the set has none, `slices.json` (set_store.write_set: the
highest revision per qid, the first split, only `selected` cases, a golden that
needs review not scored). `eval.toml` in `--out` is kept. It prints counts
only; no golden value is printed.
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import datetime
import json
import pathlib
import re
import shutil
import sys
from typing import Any, Callable, Iterable

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import golden_rows  # noqa: E402
import ledger  # noqa: E402
import set_store  # noqa: E402
import record_io  # noqa: E402
import record_schema  # noqa: E402
import run_state  # noqa: E402
from boxes.collect_rules import from_logs, may_move  # noqa: E402
from check_contamination import HISTORY_PACKAGE  # noqa: E402
from record_io import slug  # noqa: E402
from record_schema import HISTORY_INDEX, PREFIX, columns  # noqa: E402

# Each stored table the set is made from, with its own source in the history model (rows as stored) and the
# column a page of rows is ordered and cut by.
SOURCES = {t: (record_schema.stored_source(t), by) for t, by in (("case", "qid"), ("golden", "qid"), ("review", "key"),
                                                          ("set_meta", "key"))}
# The stored routes, read the same way: each Routes value and its rows.
ROUTE_SOURCES = {"routes": (record_schema.stored_source("routes"), "key"), "route": (record_schema.stored_source("route"), "key")}
PAGE = 500  # under the server's default row limit (1000)
IDS = 100  # ids named in one query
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
    out = {}
    for t, (src, by) in {**SOURCES, **ROUTE_SOURCES}.items():
        # Only the columns the record defines: a stored table can keep one an older version wrote, and two rows
        # of the same content would then read as different (set_store.same_row).
        keep = {*columns(t), "key"}
        out[t] = [{k: v for k, v in r.items() if k in keep} for r in paged(run, src, where, by, THEN.get(t))]
    return out


def on_base(base: pathlib.Path, target: str, stored: dict[str, list[dict]]
            ) -> tuple[dict[str, list[dict]], list[str], list[str]]:
    """The approved set, a folder, as rows: (one case and one golden a question, the questions edited in the
    folder, those whose split the folder may not move). A row storage holds has its number and stamp. One it has
    never held is an edit made in the folder, so it is numbered above every stored one. A pulled folder holds a
    reviewed golden's status (`verified`) where storage keeps `needs_review`, so a row whose stamp names a stored
    row is also compared with what that row reads back as (set_store.reads_back)."""
    rows, edited, not_moved = set_store.rows_from_set(base, target, "", ""), set(), []
    mine = of_target(stored, target)
    splits = set_store.first_split(mine["case"])
    stamps = {c["qid"]: {"case": c.get("caseSha"), "golden": c.get("goldenSha")} for c in set_store.read_cases(base)}
    for t in ("case", "golden"):
        have: dict[str, list[dict]] = {}
        for s in sorted(mine[t], key=set_store.revision, reverse=True):
            have.setdefault(str(s.get("qid")), []).append(s)
        for i, r in enumerate(rows[t]):
            q, held, stamp = r["qid"], have.get(r["qid"], []), stamps[r["qid"]][t]
            split = splits.get((target, q))
            if t == "case" and split and r.get("split") and not may_move(split, r["split"]):
                not_moved.append(q)
                r = {**r, "split": split}
            was = next((s for s in held if set_store.same_row(r, s) or stamp and stamp == s.get("content_sha")
                        and any(set_store.same_row(r, x) for x in set_store.reads_back(t, s, mine["review"], split))),
                       None)
            if was:
                r = {**r, **{k: was[k] for k in ("revision", "content_sha") if was.get(k)}}
            elif held:
                edited.add(q)
                r = {**r, "revision": max(set_store.revision(r), 1 + set_store.revision(held[0]))}
            rows[t][i] = r
    return rows, sorted(edited), not_moved


def of_target(rows: dict[str, list[dict]], target: str) -> dict[str, list[dict]]:
    return {t: [r for r in rows.get(t) or [] if str(r.get("target") or "") == target]
            for t in ("case", "golden", "review")}


def identity(row: dict) -> str:
    """What tells one proposal from another, on the golden and the case a repair changed alike, whatever is written on
    its row since: the question, the run and the reason (the note R leaves; the value too when the note names no run),
    or its content where it has no note. A route's disagreement is told by its content: it keeps the note of the golden
    it is about."""
    note = set_store.repair_note(row) if row.get("needs_review_because") != "disagreed" else {}
    return record_io.content_sha({"q": row["qid"], **(
        {"run": note.get("workflowRun") or {"value": row.get("value_json") or ""}, "why": note.get("reason")} if note else
        {"sha": row.get("content_sha") or record_io.content_sha(row)})})


def turned_down(mine: dict[str, list[dict]]) -> set[str]:
    """The proposals a person rejected: a review names the golden, and what the repair changed on the case goes too."""
    return {identity(g) for g in mine["golden"] if set_store.effective_status(g, mine["review"]) == "invalid"}


def proposals(target: str, stored: dict[str, list[dict]], approved: dict[str, list[dict]],
              settled: Iterable[str]) -> list[dict]:
    """What waits for a person, the newest last: one {"qid", "changed", "run", "rows": {table: row}, "ids"} for each
    run and question. That is: a repair (known by its note, so a copy of an older approved golden is none), a route's
    disagreement with the newest golden, a question a person retired, one the folder lacks that is from the logs or that a
    person selected again after its retire (any other was deleted there), and a person's review of the golden the folder holds. Not one the folder holds, one
    `settled` names (it was taken in before), or one a person rejected. Each row is as --take-waiting puts it in the
    set: a golden with the status its reviews give it, a case with the folder's split and tags. `changed` names
    fields, never a value."""
    mine = of_target(stored, target)
    base = {t: {r["qid"]: r for r in approved[t]} for t in ("case", "golden")}
    old = {q: set_store.to_case(c, base["golden"].get(q), [], None) for q, c in base["case"].items()}
    done = {*settled, *turned_down(mine), *(identity(r) for t in base for r in base[t].values())}
    newest = {t: {k[1]: r for k, r in set_store.latest(mine[t]).items()} for t in base}
    out: dict[tuple[str, str], dict] = {}

    def add(q: str, run: str | None, t: str, row: dict, *ids: str) -> None:
        p = out.setdefault((q, run or ""), {"qid": q, "run": run or "", "rows": {}, "ids": []})
        p["rows"][t], p["ids"] = row, [*p["ids"], *ids]

    status = lambda g: {**g, "status": set_store.effective_status(g, mine["review"])}  # noqa: E731
    for t in base:
        for r in sorted((r for r in mine[t] if r["qid"] in old), key=set_store.revision):
            q, note = r["qid"], set_store.repair_note(r)
            if identity(r) in done:
                continue
            run = note.get("workflowRun") or r.get("workflow_run_id")
            if t == "golden" and (r is newest[t][q] if r.get("needs_review_because") == "disagreed" else note):
                add(q, run, t, status(r), identity(r))
            elif t == "case" and (note or r.get("state") == "retired" and not selected_again(r, mine["case"])):
                add(q, run, t, {**r, **{k: base[t][q].get(k) for k in ("split", "tags")}}, identity(r))
    for q, c in newest["case"].items():
        had = sorted((g for g in mine["golden"] if g["qid"] == q), key=set_store.revision)
        good = [g for g in had if identity(g) not in done]
        again = any(r["qid"] == q and r.get("state") == "retired" and selected_again(r, mine["case"]) for r in mine["case"])
        if q not in old and (again or from_logs(set_store.to_case(c, None, [], None))) and identity(c) not in done \
                and (c.get("state") or "selected") == "selected" and (good or not had):
            add(q, c.get("workflow_run_id"), "case", c, identity(c))
            if good:
                add(q, c.get("workflow_run_id"), "golden", status(good[-1]))
    for q, g in base["golden"].items():
        # A review names the content it saw, at whichever revision storage has it.
        seen = [{**r, "revision": set_store.revision(g)} for r in mine["review"]
                if r["qid"] == q and g.get("content_sha") and r.get("golden_sha") == g["content_sha"]]
        was = next((s for s in mine["golden"] if s["qid"] == q and s.get("content_sha") == g.get("content_sha")), g)
        now = set_store.effective_status({**was, "revision": g["revision"]}, seen)
        if seen and now != g.get("status"):
            by = max(seen, key=lambda r: str(r.get("at") or ""))
            if (q, by["workflow_run_id"] or "") not in out:
                add(q, by["workflow_run_id"], "golden", {**g, "status": now})
    for p in out.values():
        q, rows = p["qid"], p["rows"]
        p["changed"] = ["a question the set lacks"]
        if q in old:
            now = set_store.to_case(rows.get("case") or base["case"][q], rows.get("golden") or base["golden"].get(q),
                                    [], None)
            a, b = now.get("golden") or {}, old[q].get("golden") or {}
            skip = {"golden", "repair", "caseRevision", "goldenRevision", "caseSha", "goldenSha", "questionSha"}
            p["changed"] = [k for k in sorted({*now, *old[q]} - skip) if now.get(k) != old[q].get(k)] + [
                f"golden {k}" for k in sorted({*a, *b} - {"repair"}) if a.get(k) != b.get(k)] or ["golden derivation"]
    # By when each was stored: a case and a golden are numbered apart.
    return sorted(out.values(), key=lambda p: (p["qid"], max(moment(r.get("at")) for r in p["rows"].values()),
                                               max(map(set_store.revision, p["rows"].values()))))


def selected_again(retired: dict, cases: list[dict]) -> bool:
    """Whether a person selected a retired question again: a later row of the same question, but for its state and
    what the folder decides (its split and tags). One a run measured since as the folder reworded it is not that."""
    other = {k: retired.get(k) for k in ("state", "split", "tags")}
    return any(c["qid"] == retired["qid"] and set_store.revision(c) > set_store.revision(retired)
               and set_store.same_row({**c, **other}, retired) for c in cases)


def taken_in(approved: dict[str, list[dict]], waits: list[dict]) -> dict[str, list[dict]]:
    """The approved rows with each proposal's in place of its question's. Every other approved row stays as it is."""
    new = {(t, p["qid"]): r for p in waits for t, r in p["rows"].items()}
    return {**approved, "review": [], **{
        t: [r for r in approved[t] if (t, r["qid"]) not in new] + [r for (u, _), r in new.items() if u == t]
        for t in ("case", "golden")}}


def measured_sets(run: Callable | None, target: str, workflow: str, dirs: list[pathlib.Path]) -> list[tuple[str, list[dict]]]:
    """The sets a workflow run measured, the newest first: (when it first did, its `set_member` rows). The run's measurements
    name each set by its hash: a member row carries the id of whichever run stored that set last."""
    got = from_csv(dirs, ("measurement", "set_member"))
    ms = [r for r in got["measurement"] if r.get("target") == target and r.get("workflow_run_id") == workflow]
    if run:
        ms += paged(run, record_schema.stored_source("measurement"),
                    f"target = {literal(target)} and workflow_run_id = {literal(workflow)}", "key")
    when: dict[str, list[str]] = {}
    for r in ms:
        if r.get("set_sha"):
            when.setdefault(r["set_sha"], []).append(moment(r.get("started_at")))
    out = []
    for sha, at in sorted(when.items(), key=lambda x: max(x[1]), reverse=True):
        rows = [r for r in got["set_member"] if r.get("target") == target and r.get("set_sha") == sha]
        if run:
            rows += paged(run, record_schema.stored_source("set_member"),
                          f"target = {literal(target)} and set_sha = {literal(sha)}", "qid")
        if rows:
            out.append((min(at), list({r["qid"]: r for r in rows}.values())))
    return out


def no_such_run(run: Callable | None, target: str, workflow: str, dirs: list[pathlib.Path]) -> bool:
    """Whether the record holds no workflow run of that id on `target`."""
    return not any(r.get("workflow_run_id") == workflow and r.get("target") == target for r in from_csv(dirs, ("workflow",))["workflow"]) \
        and not (run and paged(run, record_schema.stored_source("workflow"),
                               f"target = {literal(target)} and workflow_run_id = {literal(workflow)}", "key"))


def run_rows(target: str, stored: dict[str, list[dict]], sets: list[tuple[str, list[dict]]],
             workflow: str) -> tuple[dict[str, list[dict]], list[str]]:
    """The set a run goes on with: (rows, the questions whose repair by this run a person rejected). Each question
    of the set it measured last, with the case and the golden that set names by hash, and the run's own repairs
    since. A repair a person rejected gives way to the golden the run had before it. A review made since the run
    first measured says nothing else here: its set was pulled before that."""
    mine = of_target(stored, target)
    by = {(t, r["qid"], r.get("content_sha")): r for t in ("case", "golden") for r in mine[t]}
    own = lambda r: set_store.repair_note(r).get("workflowRun") == workflow  # noqa: E731
    no = turned_down(mine)
    refused = lambda r: own(r) and identity(r) in no  # noqa: E731
    repairs = {t: {r["qid"]: r for r in sorted(mine[t], key=set_store.revision) if own(r) and not refused(r)}
               for t in ("case", "golden")}
    out: dict[str, list[dict]] = {"case": [], "golden": [], "review": [
        r for r in mine["review"] if moment(r.get("at")) <= min(at for at, _ in sets)]}
    missing = []
    for m in sets[0][1]:
        for t in ("case", "golden"):
            named = [x[f"{t}_sha"] for _, ms in sets for x in ms if x["qid"] == m["qid"] and x.get(f"{t}_sha")]
            r = repairs[t].get(m["qid"]) or next((r for sha in named if (r := by.get((t, m["qid"], sha)))
                                                  and not refused(r)), None)
            if r:
                out[t].append({**r, "split": m["split"]} if t == "case" and not own(r) else r)
            elif m.get(f"{t}_sha") and (t, m["qid"], m[f"{t}_sha"]) not in by:
                missing.append(f"{t} {m['qid']}")
    if missing:
        raise SystemExit(f"Workflow run {workflow} measured {len(missing)} row(s) storage does not hold: "
                         f"{', '.join(missing)}. Fix: load the rows the run's first machine wrote (R flush there), "
                         f"then pull again; where they are gone, begin a new run.")
    return out, sorted({r["qid"] for r in mine["golden"] if refused(r)})


def since_begun(kept: dict[str, list[dict]], approved: dict[str, list[dict]], workflow: str) -> list[dict]:
    """What the approved set says now that a run going on does not use: [{"qid", "changed"}]."""
    a, b = ({(t, r["qid"]): r for t in ("case", "golden") for r in rows[t]} for rows in (kept, approved))
    same = lambda x, y: x and y and (  # noqa: E731
        x["content_sha"] == y["content_sha"] if x.get("content_sha") and y.get("content_sha") else set_store.same_row(x, y))
    out: dict[str, str] = {}
    for (t, q) in sorted({*a, *b}):
        x, y = a.get((t, q)), b.get((t, q))
        if same(x, y) or x and set_store.repair_note(x).get("workflowRun") == workflow:
            continue
        out.setdefault(q, "removed" if ("case", q) not in b else "added" if ("case", q) not in a else f"{t} changed")
    return [{"qid": q, "changed": w} for q, w in sorted(out.items())]


def moment(text: Any) -> str:
    """A time as one spelling, so two can be compared: rows hold it with a space or a "T", with or without the zone."""
    try:
        t = datetime.datetime.fromisoformat(str(text or "").replace("Z", "+00:00"))
    except ValueError:
        return str(text or "")
    return (t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)).astimezone(datetime.timezone.utc).isoformat()


def carry_rows_files(base: pathlib.Path | None, set_dir: pathlib.Path) -> dict[str, Any]:
    """Bring the rows file each golden names by `path` (golden_rows.py) from the `base` folder: a held-out
    question's into the sealed folder, never the working one, and a working question's never from the sealed
    one. Storage holds the path and not the file, so a golden whose file is in neither folder is counted: nothing
    can score its question until the file is put there.
    Refuses when the two folders hold different rows for one golden: nothing says which is right."""
    copied, missing = 0, []
    for c in set_store.read_cases(set_dir):
        g = c.get("golden") if isinstance(c.get("golden"), dict) else {}
        rel = g.get("path")
        if not isinstance(rel, str) or not rel or g.get("value") is not None:
            continue
        held = ledger.is_held_out(c)
        name = "a held-out question" if held else str(c["qid"])
        root = set_dir / ledger.SEALED if held else set_dir
        dst = root / rel
        if not dst.resolve().is_relative_to(root.resolve()):
            raise SystemExit(f"The rows file of {name} is outside the set folder. Fix: keep it under the set and give "
                             f"its path relative to it.")
        inside = lambda f: f.is_file() and f.resolve().is_relative_to(base.resolve())  # noqa: E731
        src = next((f for f in (base / rel, *([base / ledger.SEALED / rel] if held else [])) if inside(f)),
                   None) if base else None
        if base and not src and not held and not dst.is_file() and inside(base / ledger.SEALED / rel):
            raise SystemExit(f"The rows file of {name} is only in {base / ledger.SEALED}, which holds the held-out "
                             f"questions' goldens, and {name} is a working question. Fix: if these rows are its own, "
                             f"copy the file to {base / rel}; else write its rows there. Then pull again.")
        if src and dst.is_file() and src.read_bytes() != dst.read_bytes():
            raise SystemExit(f"The rows file of {name} differs between {base} and {set_dir}, and nothing says which "
                             f"is right. Fix: delete the wrong one, then pull again.")
        if src and not dst.is_file():
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
            copied += 1
        if not dst.is_file():
            missing.append(None if held else name)
    out: dict[str, Any] = {"rows_files": copied} if copied else {}
    if missing:
        out["rows_files_missing"] = {"questions": [q for q in missing if q], "held_out": missing.count(None)}
    return out


def write_routes(target: str, rows: dict[str, list[dict]], set_dir: pathlib.Path,
                 base: pathlib.Path | None = None) -> int:
    """The set's routes files: for each question and model version the routes checked last, whether this folder,
    the `base` folder or storage holds them. A line is left out when its golden's fixed part has changed since. A
    held-out question's go to the sealed file. Refuses when two that differ were checked at the same time. Returns
    how many questions have one."""
    import golden_routes
    from boxes import golden_rules, store
    cases = golden_routes.cases_by_qid(set_dir)
    sha = {}
    for q, c in cases.items():
        with contextlib.suppress(golden_rows.GoldenRowsError):   # counted by carry_rows_files; no line is of it
            sha[q] = golden_routes.golden_sha(set_dir, c)
    # Per question and model version: (when it was checked, when it was stored, where it is from, its line).
    found: dict[tuple, list[tuple[str, str, str, dict]]] = {}
    for where, d in ((str(set_dir), set_dir), (str(base), base)):
        for line in golden_routes.read_routes(d) if d else []:
            if sha.get(line["qid"]) and line.get("goldenSha") == sha[line["qid"]]:
                found.setdefault((line["qid"], line.get("model")), []).append(
                    (moment(line.get("checkedAt")), "", where, line))
    # The same row can come from storage and from --local. A CSV holds its numbers as text.
    by_id: dict[str, dict[tuple, dict]] = {}
    number = lambda v: None if v in (None, "") else int(v)  # noqa: E731
    for r in rows.get("route") or []:
        seq = number(r.get("seq")) or 0
        by_id.setdefault(str(r["routes_id"]), {})[(str(r["qid"]), seq)] = {
            **r, "seq": seq, "reading": number(r.get("reading"))}
    for h in rows.get("routes") or []:
        if str(h.get("target") or "") != target:
            continue
        for it in store.route_items(list(by_id.get(str(h["routes_id"]), {}).values())):
            q, stored_at = it["qid"], str(h.get("at") or "")
            if sha.get(q) and it["golden_sha"] == sha[q]:
                # Routes stored before the record kept when they were checked have only when they were stored.
                checked = it.get("checked_at") or stored_at
                found.setdefault((q, h["content_hash"]), []).append((moment(checked), moment(stored_at), "storage", {
                    "qid": q, "model": h["content_hash"], "goldenSha": it["golden_sha"],
                    "checkedAt": checked, "by": f"the stored record, run {h.get('workflow_run_id') or '?'}",
                    "routes": it["routes"], "missing": it["missing"], "state": it["state"]}))
    # What a set line and a stored one both hold, read the same way.
    said = lambda x: json.dumps(store.route_items(store.route_rows([{  # noqa: E731
        "qid": x["qid"], "routes": x.get("routes"), "missing": x.get("missing"), "state": x.get("state")}], {})),
        sort_keys=True)
    newest: list[tuple[str, str, dict]] = []
    unsettled: list[tuple[str, str]] = []
    for (q, model), lines in found.items():
        last = max(x[0] for x in lines)
        # Of the stored ones checked at that time, the one stored last.
        tied = [x for x in lines if x[0] == last and x[2] != "storage"]
        tied += sorted((x for x in lines if x[0] == last and x[2] == "storage"), key=lambda x: x[1])[-1:]
        if len({said(x[3]) for x in tied}) > 1:
            unsettled.append((q, " and ".join(x[2] for x in tied)))
        # What a line says beside its routes has no stored column, so a stored one keeps what a folder's says. A
        # folder's own line has its own, or none: an older line's are of other routes.
        beside = {k: x[3][k] for x in sorted(lines, key=lambda x: x[0]) for k in (
            golden_rules.DATA_HOLDS, golden_rules.DERIVATION, golden_rules.STILL_UNDEFINED)
            if k in x[3]} if tied[0][2] == "storage" else {}
        if all(x[2] == "storage" for x in lines) and tied[0][3]["missing"]:
            beside[golden_rules.STILL_UNDEFINED] = "the stored record says so"
        newest.append((last, q, {**beside, **tied[0][3]}))
    if unsettled:
        held = [w for q, w in unsettled if ledger.is_held_out(cases[q])]
        told = [f"{q} ({w})" for q, w in unsettled if not ledger.is_held_out(cases[q])]
        told += [f"{len(held)} held-out question(s) ({'; '.join(sorted(set(held)))})"] if held else []
        raise SystemExit(f"Different routes for the same question and model were checked at the same time, so nothing "
                         f"says which is newer: {', '.join(told)}. The set is written and its routes are not. Fix: "
                         f"delete the question's line from the wrong folder's routes.jsonl, then pull again.")
    # The oldest first: the last line of a question is the newest (golden_routes.latest_routes).
    for _, q, line in sorted(newest, key=lambda x: x[:2]):
        golden_routes.write_line(set_dir, cases[q], line)
    return len({q for _, q, _ in newest})


def rest_runner(url: str, environment: str, package: str, model: str,
                version: str | None = None) -> Callable[[str], list[dict]]:
    import http.client
    import urllib.error
    import publisher_rest

    def run(malloy: str) -> list[dict]:
        try:
            return publisher_rest.query(url, environment, package, model, malloy, version=version)
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:300]
            which = f"version {version}" if version else "its latest version"
            source = malloy.split("->", 1)[0].replace("run:", "").strip()
            if exc.code == 404 and model in body:
                raise SystemExit(
                    f"Cannot read the set: {package} ({which}) has no {model}, so it is not a history package this "
                    f"version of the eval skills built.\nFix: build it again with history_model.py and publish it "
                    f"under a new version, then pull again.") from None
            raise SystemExit(
                f"Cannot read {source} from {package}/{model} ({which}): HTTP {exc.code} {body}\n"
                f"Fix: when that version's model has no {source} source, name the version that has "
                f"one, once, as `version = \"<v>\"` under [truth] in the set's eval.toml (or "
                f"--version). A version whose search index failed to build is served but never made "
                f"latest, so the newest model can sit behind an older one.") from None
        except urllib.error.URLError as exc:
            raise SystemExit(f"Cannot reach {url}: {exc.reason}\nFix: start that server, or name the one that serves "
                             f"{package}.") from None
        except (OSError, http.client.HTTPException) as exc:
            raise SystemExit(f"{url} dropped the connection before it had answered: {exc or type(exc).__name__}\n"
                             f"Fix: run the same command again. Nothing was written.") from None
    return run


def from_csv(dirs: list[pathlib.Path], tables=SOURCES) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {t: [] for t in tables}
    for d in dirs:
        for t in tables:
            if t in record_schema.ROW_KINDS:
                # A kind of a shared table (record_schema.ROW_KINDS): that table's rows of the kind, as the kind holds them.
                # A kind may share its table's name (`finding`), so the table is read as stored, never as a kind.
                out[t] += [record_schema.as_kind(t, r) for r in stored_table_rows(d, record_schema.MERGED_INTO[t])
                           if r.get(record_schema.FROM_TABLE) == t]
                continue
            out[t] += stored_table_rows(d, t)
    return out


def stored_table_rows(d: pathlib.Path, t: str) -> list[dict]:
    """A stored table's rows in one folder as stored: a local store's table, one Parquet file, then record.py's
    CSV batches."""
    rows: list[dict] = []
    if (d / f"{t}.parquet").is_file():
        rows += [dict(r) for r in record_io.file_rows(d / f"{t}.parquet", t)]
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


def write_answers(run: Callable[[str], list[dict]], target: str, workflow: str, rows_out: pathlib.Path,
                  set_dir: pathlib.Path) -> int:
    """Every stored row a resume of a workflow run and its decisions read
    (record_schema.RESUME_TABLES), as record.py's CSVs. It is all R needs of
    a run on a machine that does not hold its folders: the rows that carry its
    run id, and the rows its own name by id, which another run may have
    written again since (record_schema.RESUME_NAMED). Of a golden only its
    question, revision and status (record_schema.resume_source), and an
    edit's diff that states a golden of the set in `set_dir` is written empty.
    Returns the answer runs' verdicts read."""
    from boxes import propose_rules
    own = f"target = {literal(target)} and workflow_run_id = {literal(workflow)}"
    got: dict[str, list[dict]] = {}
    for t in record_schema.RESUME_TABLES:
        # An id is a hash of what it names, or this run's label: its row is this run's whatever target or run it carries.
        named = sorted(record_schema.resume_names(t, got)) if t in record_schema.RESUME_NAMED else []
        rows: dict[tuple, dict] = {}
        for i in range(0, max(1, len(named)), IDS):
            some: dict[str, list[str]] = {}
            for col, x in named[i:i + IDS]:
                some.setdefault(col, []).append(literal(x))
            where = " or ".join([f"({own})"] * (i == 0) + [f"({col} = {' | '.join(xs)})" for col, xs in some.items()])
            if t in record_schema.RESUME_KIND_OF:
                where = f"from_table = {literal(record_schema.RESUME_KIND_OF[t])} and ({where})"
            # Each table's own source, rows as stored, never a derived one.
            for r in paged(run, record_schema.resume_source(t), f"({where})",
                           *(("qid", "revision") if t == "golden" else ("key",))):
                rows[(r["qid"], r["revision"]) if t == "golden" else r["key"]] = r
        got[t] = list(rows.values())
        for r in got[t] if (diff := record_schema.RESUME_DIFFS.get(t)) else []:
            if r.get(diff) and propose_rules.leaks(r[diff], set_dir):
                r[diff] = ""
                print(f"# {t} {r['key']}: its diff states a golden, so it is not written here", file=sys.stderr)
    rows_out.mkdir(parents=True, exist_ok=True)
    for table, rows in got.items():
        path = rows_out / f"{PREFIX}{table}__{slug(workflow)}.csv"
        if not rows:
            path.unlink(missing_ok=True)  # an earlier fetch's
            continue
        # Written beside it, then renamed: a fetch stopped part way leaves no file that reads as the whole table.
        part = path.with_name(f".{path.name}.part")
        with part.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=record_schema.table_columns(table), extrasaction="ignore")
            w.writeheader()
            times = {c for c, kind, _ in record_schema.SCHEMA[table][1] if kind == "timestamp"}
            for r in rows:
                w.writerow({k: moment(v) if v and k in times else cell(v) for k, v in r.items()})
        part.replace(path)
    return sum(1 for r in got["verdict"] if r.get("instrument") == "answer")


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
    ap.add_argument("--model", default=HISTORY_INDEX)
    # A version whose search index failed to build is served but never made
    # latest, so the newest history model can sit behind an older latest. Name it.
    ap.add_argument("--version", default=None,
                    help="the history package version to read (default: [truth] version in "
                         "<out>/eval.toml, then in <base>/eval.toml, else its latest)")
    ap.add_argument("--base", type=pathlib.Path, default=None,
                    help="the approved set, a folder in a repository: its goldens are the ones scored")
    ap.add_argument("--take-waiting", action="store_true",
                    help="with --base: put what runs stored since in the set, for a pull request that approves it")
    ap.add_argument("--workflow", default="", metavar="W",
                    help="the workflow run this set is for, when it goes on (R begin --resume W): the set it "
                         "measured last, with its own repairs, whatever changed since")
    ap.add_argument("--csv", type=pathlib.Path, action="append", default=[],
                    help="offline: a folder of record.py's CSVs, or a local store (repeatable)")
    ap.add_argument("--local", type=pathlib.Path, default=pathlib.Path("/tmp/opt"),
                    help="this run's CSVs, read last; skipped when the folder is not there")
    ap.add_argument("--answers", default=None, metavar="WORKFLOW",
                    help="instead of the set: every stored row R begin --resume and its decisions read "
                         "of this workflow run")
    ap.add_argument("--rows-out", type=pathlib.Path, default=pathlib.Path("/tmp/rows"))
    a = ap.parse_args(argv)
    if bool(a.publisher) == bool(a.csv):
        ap.error("name one place to read from: --publisher URL --environment E, or --csv DIR")
    if a.take_waiting and not a.base:
        ap.error("--take-waiting needs --base: without it the newest stored rows are the set")
    if a.take_waiting and a.workflow:
        ap.error("--take-waiting is for a pull request, and --workflow for a run that goes on: name one")
    if a.base and a.out.resolve() == a.base.resolve() and not a.take_waiting:
        ap.error("--out is the approved set (--base): a pull writes a copy, unless --take-waiting puts the proposals in it")
    if a.publisher and not a.environment:
        ap.error("--publisher needs --environment")
    # A new --out has no eval.toml of its own: the base folder's pins the version then.
    version, pinned_by = next(((v, by) for v, by in (
        (a.version, "--version"), (eval_toml_version(a.out), f"{a.out}/eval.toml"),
        (eval_toml_version(a.base) if a.base else None, f"{a.base}/eval.toml")) if v), (None, "its latest"))
    run = rest_runner(a.publisher, a.environment, a.package or HISTORY_PACKAGE, a.model,
                      version) if a.publisher else None
    if a.answers:
        if not run:
            ap.error("--answers reads through the history package's model: pass --publisher URL")
        n = write_answers(run, a.target, a.answers, a.rows_out, a.out)
        print(json.dumps({"answers": n, "rows_out": str(a.rows_out), "version": version or "latest",
                          "version_from": pinned_by}))
        return 0
    every = {**SOURCES, **ROUTE_SOURCES}
    stored = from_model(run, a.target) if run else from_csv(a.csv, every)
    local = from_csv([a.local], every) if a.local and a.local.is_dir() else {}
    rows, note = merge(stored, local), {}
    asked: list[dict] = []
    said: dict[str, Any] = {}
    here = run_state.read(a.local) if a.local and a.base else {}
    # The run a set is for: the one named, or, over an approved set, the one open in --local.
    on = a.workflow or (here.get("workflow") if here.get("step") else "") or ""
    kept = None
    dirs = [*a.csv, *([a.local] if local else [])]
    sets = measured_sets(run, a.target, on, dirs) if on and not a.take_waiting else []
    if a.workflow and not sets and no_such_run(run, a.target, a.workflow, dirs):
        raise SystemExit(f"Invalid --workflow {a.workflow}: the record holds no such workflow run on {a.target}.\n"
                         f"Fix: check the id (R ends every reply with it) and --target, or leave --workflow out.")
    if sets:
        kept, rejected = run_rows(a.target, rows, sets, on)
        note = {"workflow": on, "rejected": rejected}
    scored = kept
    if a.base:
        settled = set_store.pull_note(a.base).get("settled") or []
        approved, edited, not_moved = on_base(a.base, a.target, rows)
        waits = proposals(a.target, rows, approved, settled)
        shown = [{k: p[k] for k in ("qid", "changed", "run")} for p in waits]
        held = {r["qid"] for r in approved["case"]}
        if a.take_waiting:
            taken = list({p["qid"]: p for p in waits}.values())
            said = {t: [x for x, p in zip(shown, waits) if (p in taken) == (t == "taken")] for t in ("taken", "waiting")}
            scored = taken_in(approved, taken)
            note = {"settled": sorted({*settled, *(i for p in taken for i in p["ids"])})}
            if a.out.resolve() != a.base.resolve():
                note = {"base": str(a.base.resolve()), "taken": said["taken"], **note}
        else:
            # The run's own repairs are scored in it, and R says they are proposals; its new questions are not scored.
            waiting = [x for x in shown if not on or x["run"] != on or x["qid"] not in held]
            said = {"waiting": waiting}
            scored = kept or {**approved, "review": []}
            note = {**note, "base": str(a.base.resolve()), "waiting": waiting,
                    "since": since_begun(kept, approved, on) if kept else []}
        scored["set_meta"] = approved["set_meta"] or rows["set_meta"]
        said["edited_in_base"], said["split_not_moved"] = edited, not_moved
        said["not_in_base"] = sorted({r["qid"] for r in rows["case"]} - held - {p["qid"] for p in waits})
        # Before write_set, which makes slices.json only for a set that has none.
        if (a.base / "slices.json").is_file() and not (a.out / "slices.json").exists():
            a.out.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(a.base / "slices.json", a.out / "slices.json")
    if scored:
        # Every stored question the set does not hold goes with those a run does not measure, without its golden:
        # sampling the logs then does not add it again.
        asked = [c for k, c in set_store.latest(of_target(rows, a.target)["case"]).items()
                 if k[1] not in {r["qid"] for r in scored["case"]}]
        rows = {**rows, **scored}
    counts = set_store.write_set(a.target, rows, a.out)
    with (a.out / set_store.NOT_SELECTED).open("a") as f:
        f.writelines(json.dumps(set_store.to_case(c, None, [], None), ensure_ascii=False) + "\n" for c in asked)
    (a.out / set_store.WAITING).unlink(missing_ok=True)
    if note:
        (a.out / set_store.WAITING).write_text(json.dumps(note, indent=1) + "\n")
    counts.update(said)
    for line in set_store.note_lines(a.out):
        print(f"# {line}", file=sys.stderr)
    if not a.base:
        print("# no --base: storage is the only home of this set, so the newest stored goldens are scored and "
              "nobody approved them in a pull request", file=sys.stderr)
    counts.update(carry_rows_files(a.base, a.out))
    if counts.get("rows_files_missing"):
        print("# storage holds no rows file, so a golden that names one has none here until it is put at its `path` "
              "(--base <a folder that has it> brings it)", file=sys.stderr)
    counts["routes"] = write_routes(a.target, rows, a.out, a.base)
    counts["local_rows"] = sum(len(v) for v in local.values())
    if a.publisher:
        counts["version"], counts["version_from"] = version or "latest", pinned_by
    print(json.dumps({"set": str(a.out), **counts}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
