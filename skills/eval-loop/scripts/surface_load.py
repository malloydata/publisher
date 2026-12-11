#!/usr/bin/env python3
"""Open one surface's queries at once, as a dashboard does, from N users. Stdlib only.

  python3 surface_load.py --set <set-dir> --queries <workload.jsonl> --surface dashboard
                          [--users 1,4,8] [--rounds 3] [--label <name>]

WHY IT EXISTS. query_replay.py times each query alone, one after another. That
cannot see two things a person opening a dashboard does:

  - One package's DuckDB queries serialize on one session. A 10-tile dashboard
    fired at once takes about the SUM of its tiles, not the slowest one, so
    each tile alone looks fast while the page is slow.
  - Publisher answers at most PUBLISHER_QUERY_MAX_CONCURRENT queries at a time
    (32 by default) and refuses the rest with 503: there is no queue. A few
    users opening one dashboard together can cross it.

So each simulated user fires every query of the surface (workload rows whose
`surface` is `--surface`) at once, the way a dashboard opens, and all users
start together. Each round is one such opening; `--rounds` repeats it. For each
level of `--users` it records:

  dashboard_ms   time from a user's open to its last tile, p50 and max
  tile_ms        each answered tile's round trip, p50 and p95
  over_1s        the share of answered tiles over one second
  refused_at_cap tiles refused with 503 at the concurrency cap (its message
                 names PUBLISHER_QUERY_MAX_CONCURRENT)
  errors         other failed tiles, by HTTP status and the server's reason
                 (`other`: no response). A 503 for another reason, such as
                 QUERY_RESOURCES_EXHAUSTED (out of memory), is an error here

A failed tile still ends its dashboard: dashboard time counts it; tile times
and over_1s count answered tiles only.

THE QUERIES ARE SENT AS WRITTEN, not cold: no filter is added to dodge a
warehouse result cache (query_replay.py --cold does that), because a
dashboard's tiles are the same text every time it opens. On a warehouse with a
result cache (BigQuery) the repeats are the cache's times. Before the first
round each query is sent once, alone and untimed, since the first call after a
load compiles the model (`--no-warmup` skips it).

Like query_replay.py it reads GET /api/v0/status first and refuses a package
served stale (its last reload failed, so it answers from an older model)
unless --allow-stale.

The server, environment and package come from [model] in the set's eval.toml.
The result goes to <workdir>/surface-load/<label>/result.json, and a short
table is printed.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import math
import pathlib
import statistics
import sys
import threading
import time
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
sys.path.insert(0, str(HERE))

import config  # noqa: E402
import ledger  # noqa: E402
import publisher_rest  # noqa: E402
import query_replay as qr  # noqa: E402
import rules  # noqa: E402
import run_baseline as rb  # noqa: E402



def at_cap(status: int | None, error: str | None) -> bool:
    """A 503 from Publisher's concurrency cap (query_concurrency.ts: `reason`
    ADMISSION_REFUSED, its message naming PUBLISHER_QUERY_MAX_CONCURRENT).
    Other 503s are not the cap: a database out of memory
    (QUERY_RESOURCES_EXHAUSTED), a busy or replaced DuckDB instance, an
    unreadable catalog. Those are counted as errors, by reason."""
    e = error or ""
    return status == 503 and ("PUBLISHER_QUERY_MAX_CONCURRENT" in e or "concurrent query cap" in e)


def percentile(xs: list[float], p: float) -> float | None:
    """The p-th percentile, nearest rank; None for no values."""
    if not xs:
        return None
    s = sorted(xs)
    return round(s[max(0, math.ceil(p / 100 * len(s)) - 1)], 1)


def fire(a: argparse.Namespace, q: dict[str, Any]) -> dict[str, Any]:
    """One tile: its round trip as this caller waited it, and how it ended."""
    t0 = time.perf_counter()
    r = publisher_rest.timed_query(a.publisher, a.environment, a.package, q["modelPath"], q["query"],
                                   timeout=a.timeout, givens=q.get("givens"), version=a.target_version)
    ms = (time.perf_counter() - t0) * 1000
    return {"qid": q["qid"], "ms": round(ms, 1), "end": time.perf_counter(),
            "ok": not r.get("error"), "status": r.get("httpStatus"), "reason": r.get("errorReason"),
            "at_cap": at_cap(r.get("httpStatus"), r.get("error")),
            "error": (r.get("error") or "")[:200] or None}


def open_surface(a: argparse.Namespace, tiles: list[dict[str, Any]], start: threading.Barrier,
                 out: list[dict[str, Any]]) -> None:
    """One user opening the surface: every tile at once, done when the last one ends."""
    got: list[dict[str, Any]] = []
    threads = [threading.Thread(target=lambda q=q: got.append(fire(a, q))) for q in tiles]
    start.wait()
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    out.append({"dashboard_ms": round((max(g["end"] for g in got) - t0) * 1000, 1),
                "tiles": [{k: v for k, v in g.items() if k != "end"} for g in got]})


def run_level(a: argparse.Namespace, tiles: list[dict[str, Any]], users: int) -> dict[str, Any]:
    """`--rounds` openings by `users` users at once, summarized."""
    opens: list[dict[str, Any]] = []
    for _ in range(a.rounds):
        start = threading.Barrier(users)
        threads = [threading.Thread(target=open_surface, args=(a, tiles, start, opens))
                   for _ in range(users)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    return summarize_level(users, opens)


def summarize_level(users: int, opens: list[dict[str, Any]]) -> dict[str, Any]:
    tiles = [t for o in opens for t in o["tiles"]]
    ok = [t["ms"] for t in tiles if t["ok"]]
    dash = [o["dashboard_ms"] for o in opens]
    errors: dict[str, int] = {}
    first: dict[str, str] = {}
    for t in tiles:
        if not t["ok"] and not t["at_cap"]:
            # By status, and by the server's reason when it names one: two
            # 503s can be different failures.
            k = str(t["status"] or "other") + (f" {t['reason']}" if t.get("reason") else "")
            errors[k] = errors.get(k, 0) + 1
            if t["error"]:
                first.setdefault(k, t["error"])
    return {"users": users, "opens": len(opens), "tiles": len(tiles), "answered": len(ok),
            "dashboard_p50_ms": round(statistics.median(dash), 1) if dash else None,
            "dashboard_max_ms": max(dash) if dash else None,
            "tile_p50_ms": percentile(ok, 50), "tile_p95_ms": percentile(ok, 95),
            "over_1s": round(sum(1 for x in ok if x > 1000) / len(ok), 3) if ok else None,
            "refused_at_cap": sum(1 for t in tiles if t["at_cap"]),
            "errors": errors, "first_error": first,
            "by_tile": by_tile(tiles)}


def by_tile(tiles: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Each query's answered times at this level, so the slow tile is named."""
    out: dict[str, list[float]] = {}
    failed: dict[str, int] = {}
    for t in tiles:
        if t["ok"]:
            out.setdefault(t["qid"], []).append(t["ms"])
        else:
            failed[t["qid"]] = failed.get(t["qid"], 0) + 1
    return {q: {"p50_ms": percentile(out.get(q, []), 50), "max_ms": max(out[q]) if out.get(q) else None,
                "failed": failed.get(q, 0)}
            for q in sorted(set(out) | set(failed))}


def fmt_table(levels: list[dict[str, Any]], surface: str, n_tiles: int) -> list[str]:
    def ms(v: Any) -> str:
        return "-" if v is None else f"{v:,.0f}"
    lines = [f"\nsurface {surface}: {n_tiles} tiles opened at once per user",
             f"{'users':>5} {'opens':>5} {'dash p50':>9} {'dash max':>9} {'tile p50':>9} "
             f"{'tile p95':>9} {'>1s':>5} {'503':>5}  errors"]
    for v in levels:
        over = "-" if v["over_1s"] is None else f"{v['over_1s']:.0%}"
        errs = ", ".join(f"{k}: {n}" for k, n in sorted(v["errors"].items())) or "-"
        lines.append(f"{v['users']:>5} {v['opens']:>5} {ms(v['dashboard_p50_ms']):>9} "
                     f"{ms(v['dashboard_max_ms']):>9} {ms(v['tile_p50_ms']):>9} {ms(v['tile_p95_ms']):>9} "
                     f"{over:>5} {v['refused_at_cap']:>5}  {errs}")
    lines.append("times in ms; dash = open to last tile; tile times and >1s over answered tiles; "
                 "503 = refused at the server's concurrency cap")
    return lines


def surface_tiles(path: pathlib.Path, rows: list[dict[str, Any]], surface: str,
                  model: str | None) -> list[dict[str, Any]]:
    """The surface's tiles: one per workload line whose `surface` is this one.
    qr.workload merges two lines of the same query into one row (their
    counts add), but two identical tiles on a page are two requests, so a
    row is repeated once per line of it on this surface. A line with no
    surface, of a query another line names one for, is on qr.workload's
    "(not named)" surface. `rows` is qr.workload's reading of `path`, which
    has checked every line."""
    by_qid = {q["qid"]: q for q in rows}
    tiles = []
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        q = by_qid[qr.line_qid(r, model)]
        on = (r.get("surface") or "").strip() or (rules.UNNAMED_SURFACE if q.get("surfaces") else "")
        if on and on == surface:
            tiles.append(q)
    return tiles


def parse_users(text: str) -> list[int]:
    try:
        users = [int(x) for x in text.split(",") if x.strip()]
    except ValueError:
        users = []
    if not users or any(u < 1 for u in users):
        raise SystemExit(f"Invalid --users {text!r}: expected positive whole numbers, comma-separated. "
                         f"Fix: --users 1,4,8")
    return users


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path,
                    help="the set directory; [model] in its eval.toml names the server, environment "
                         "and package")
    ap.add_argument("--queries", required=True, type=pathlib.Path,
                    help="a workload file (query_replay.py's format): one JSON object per line with "
                         "`query`, and `surface`, `modelPath`, `givens`, `qid`")
    ap.add_argument("--surface", required=True,
                    help="the surface to open: every workload row whose `surface` is this is one tile")
    ap.add_argument("--users", default="1,4,8",
                    help="users opening the surface at the same moment, one level each, comma-separated. "
                         "Default 1,4,8")
    ap.add_argument("--rounds", type=int, default=3,
                    help="openings per level; each user opens the surface once a round. Default 3")
    ap.add_argument("--label", default=None,
                    help="the result's name under <workdir>/surface-load. Default: <set>-load-<nn>")
    ap.add_argument("--model-path", default=None,
                    help="for a row with no modelPath; default set.json's targetModelPath")
    ap.add_argument("--target-version", default=None,
                    help="a published version to pin on every request; default: latest")
    ap.add_argument("--timeout", type=int, default=300, help="seconds per query call. Default 300")
    ap.add_argument("--no-warmup", action="store_true",
                    help="skip sending each query once, alone and untimed, before the first round")
    ap.add_argument("--allow-stale", action="store_true",
                    help="load the package even when GET /api/v0/status says it is served stale")
    a = ap.parse_args(argv)
    users = parse_users(a.users)
    if a.rounds < 1:
        raise SystemExit("Invalid --rounds: expected 1 or more. Fix: --rounds 3")
    try:
        cfg = config.load(a.set_dir)
        a.environment = cfg.need(None, "model", "environment")
        a.package = cfg.need(None, "model", "package")
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return 3
    a.publisher = cfg.model_publisher()
    if not a.queries.is_file():
        raise SystemExit(f"no workload file at {a.queries}")
    model = a.model_path or cfg.set_meta.get("targetModelPath")
    rows = qr.workload(a.queries, model)
    tiles = surface_tiles(a.queries, rows, a.surface, model)
    if not tiles:
        named = sorted({s for q in rows for s in q.get("surfaces") or {}})
        raise SystemExit(f"Invalid --surface {a.surface!r}: no row of {a.queries} has that surface. "
                         f"Fix: one of {', '.join(named) or '(none: add `surface` to the rows)'}")
    nomodel = [q["qid"] for q in tiles if not q.get("modelPath")]
    if nomodel:
        raise SystemExit(f"no model path for {', '.join(nomodel)}. Fix: --model-path <file>.malloy")

    served = qr.model_status(a.publisher, a.environment, a.package)
    if served.get("stale"):
        if not a.allow_stale:
            raise SystemExit(qr.stale_refusal(a.publisher, a.environment, a.package, served)
                             .replace("Pass --allow-stale to time it", "Pass --allow-stale to load it"))
        served["allowed"] = True
        print(f"! {a.package} is served stale (--allow-stale): these times are the old model's.", flush=True)

    root = cfg.workdir() / "surface-load"
    label = a.label or rb.next_run_label(root / "_", cfg.set_name, "load")
    out = root / label
    if (out / "result.json").exists():
        raise SystemExit(f"{out} already holds a result. Fix: pass a new --label.")

    warm = []
    if not a.no_warmup:
        for q in {q["qid"]: q for q in tiles}.values():
            w = fire(a, q)
            if not w["ok"]:
                warm.append({"qid": q["qid"], "status": w["status"], "error": w["error"]})
        if warm:
            print(f"! {len(warm)} of {len(tiles)} tiles failed their warm-up, alone: "
                  f"{warm[0]['qid']}: {warm[0]['error']}", flush=True)

    started = ledger.now()
    levels = []
    for u in users:
        print(f"[{label}] {u} user(s) x {a.rounds} round(s) ...", flush=True)
        levels.append(run_level(a, tiles, u))
    result = {
        "label": label, "phase": "surface-load", "started": started, "finished": ledger.now(),
        "surface": a.surface, "tiles": [q["qid"] for q in tiles], "users": users, "rounds": a.rounds,
        "sentAsWritten": True, "warmup": not a.no_warmup, "warmupFailed": warm,
        "publisher": ledger.public_url(a.publisher), "environment": a.environment, "package": a.package,
        "targetVersion": a.target_version, "publisherVersion": publisher_rest.server_version(a.publisher),
        "modelStatus": served, "workload": str(a.queries), "levels": levels,
    }
    out.mkdir(parents=True, exist_ok=True)
    (out / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    print("\n".join(fmt_table(levels, a.surface, len(tiles))))
    print(f"\nresult: {out / 'result.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
