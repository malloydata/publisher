#!/usr/bin/env python3
"""Turn an eval set of the old shape into the go-forward shape. Stdlib only.

  python3 convert_set.py --set <set-dir>            # say what it would change
  python3 convert_set.py --set <set-dir> --write    # change it

The go-forward shape (eval-answer reference/ledger-schema.md, `golden`): each
golden states who has the authority over its answer, the definitions it rests
on with where each comes from, and a rubric in parts; set.json's
`conventions` are objects with an id, a meaning and who or which document
attested them, and when. This is the one reader of the old shape; a run's
record of an older shape is never converted (start a new record).

It changes only what it can change without a judgement:

- a prose rubric becomes the rubric's `notes`, and the golden's own value its
  first reading;
- a convention written as a string becomes an object with an `id` and its
  `means`; its source is left out;
- the conventions' question lists are written from the goldens;
- a routes line (`routes.jsonl`) that holds a route beside a `missing` entry
  keeps no route: with a definition missing from the model there is none, so
  its queries become the value's `derivation` (golden_rules.DERIVATION),
  which nothing reads as a route. `golden_routes.py check` runs them again.
- a route's `copies` become routes of their own, and every route says where
  it came from (golden_rules.ROUTE_ORIGINS): an old route was the golden
  agent's. `golden_routes.py verify` runs every route again, for free.

Everything that needs a judgement it marks instead of guessing: a golden
with no authority or no definitions gets `toSupply`, and so does a rubric whose
readings, traps and tolerance nobody has stated; a convention with no source
is listed. It never writes an authority, a definition, a reading's words or a
route: the golden agent (eval-import reference/deriving-a-golden.md) or a
person does, and import_cases.py reports each golden still marked. Questions
and values are never touched.

Exit codes: 0 nothing left to supply; 1 something is marked for a person or
the golden agent; 2 usage, or the set cannot be read.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "eval-loop" / "scripts"))
sys.path.insert(0, str(HERE.parents[1] / "eval-answer" / "scripts"))

import ledger  # noqa: E402
from boxes import golden_rules  # noqa: E402

FIRST_TERM = re.compile(r"[\"“']([^\"”']{1,40})[\"”']")


def convention_id(text: str, taken: set[str]) -> str:
    """An id for a string convention: its first quoted term, slugged, else
    `convention-<n>`. Never one already taken."""
    m = FIRST_TERM.search(text)
    base = re.sub(r"[^a-z0-9]+", "-", (m.group(1) if m else "").lower()).strip("-") or "convention"
    cid, n = base, 2
    while cid in taken:
        cid, n = f"{base}-{n}", n + 1
    return cid


def convert_conventions(conv: Any) -> tuple[list[dict[str, Any]], list[str]]:
    """(the conventions as objects, what each still lacks)."""
    out: list[dict[str, Any]] = []
    marks: list[str] = []
    taken: set[str] = set()
    for c in conv if isinstance(conv, list) else ([conv] if isinstance(conv, str) else []):
        if isinstance(c, str):
            cid = convention_id(c, taken)
            m = FIRST_TERM.search(c)
            c = {"id": cid, "term": m.group(1) if m else cid, "means": c.strip()}
        if not isinstance(c, dict):
            continue
        taken.add(str(c.get("id")))
        src = c.get("source") if isinstance(c.get("source"), dict) else {}
        if not (src.get("by") or src.get("document")) or not src.get("when"):
            marks.append(f"convention {c.get('id')!r}: who or which document attested it, and when "
                         f"(source.by or source.document, and source.when)")
        out.append(c)
    return out, marks


def convert_golden(g: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """(the golden in the new shape, the parts marked to supply)."""
    g = dict(g)
    supply = list(g.get("toSupply") or [])
    r = g.get("rubric")
    if isinstance(r, str) or (r is None and "value" in g):
        parts: dict[str, Any] = {}
        if isinstance(r, str) and r.strip():
            parts["notes"] = r.strip()
        if "value" in g:
            parts["readings"] = [{"reading": "the golden's value", "value": g["value"]}]
        g["rubric"] = parts
        if "rubric" not in supply:
            supply.append("rubric")
    if g.get("authority") is None and "authority" not in supply:
        supply.append("authority")
    if g.get("definitions") is None and "definitions" not in supply:
        supply.append("definitions")
    if supply:
        g["toSupply"] = [k for k in golden_rules.TO_SUPPLY if k in supply]
    else:
        g.pop("toSupply", None)
    return g, g.get("toSupply") or []


# What a derivation keeps of the route it was: no source, fields or needs.
DERIVATION_KEYS = ("query", "reading", "why", "state", "note", "rows")


def copy_route(route: dict[str, Any], copy: dict[str, Any]) -> dict[str, Any]:
    """An old route's copy as a route of its own (golden_rules, "a route on a copy of its source"): the
    same fields on the copy, with what the route's query gave there."""
    return {"query": copy.get("query") or "", "reading": route.get("reading") or 0, "why": "",
            "source": copy.get("source") or "", "view": route.get("view") or "",
            "joins": list(route.get("joins") or []), "fields": list(route.get("fields") or []),
            "needs": [":".join([n.split(":")[0], copy.get("source") or "", *n.split(":")[2:]])
                      for n in route.get("needs") or []],
            "state": copy.get("state") or "unchecked", "note": copy.get("note") or "", "origin": "copy",
            "from": route.get("source") or "", "model_path": copy.get("model_path") or "",
            "built": copy.get("built") or "extend"}


def convert_routes_line(line: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """(the routes line in the new shape, whether it changed). Two old shapes.
    One kept a hand-built route beside a `missing` entry; a question the
    model lacks a definition for has no route, so those routes become its
    derivation and the line reads nothing to find. The other kept each
    route's copies under the route (`copies`) and said of no route where it
    came from: a copy is a route of its own now, after the routes the golden
    agent wrote, and every route names its origin (golden_rules.ROUTE_ORIGINS).
    An old route was the golden agent's."""
    routes = [r for r in line.get("routes") or [] if isinstance(r, dict)]
    if line.get("missing") and routes:
        derived = [{k: r[k] for k in DERIVATION_KEYS if k in r} for r in routes]
        return {**line, "routes": [], "state": "nothing_to_find",
                golden_rules.DERIVATION: [*(line.get(golden_rules.DERIVATION) or []), *derived]}, True
    if not any("copies" in r or not r.get("origin") for r in routes):
        return line, False
    own = [{**{k: v for k, v in r.items() if k != "copies"}, "origin": golden_rules.origin_of(r)} for r in routes]
    keys = {golden_rules.route_key(r) for r in own}
    made = []
    for r in routes:
        for c in r.get("copies") or []:
            new = copy_route(r, c)
            if golden_rules.route_key(new) not in keys:
                keys.add(golden_rules.route_key(new))
                made.append(new)
    return {**line, "routes": [*own, *made]}, True


def convert_routes(set_dir: pathlib.Path, write: bool) -> list[str]:
    """The questions whose routes lines were of the old shape, in both routes
    files (the held-out one beside the sealed goldens); written with `write`."""
    changed: list[str] = []
    for f in (set_dir / "routes.jsonl", set_dir / ledger.SEALED / "routes.jsonl"):
        if not f.is_file():
            continue
        lines = [convert_routes_line(x) if isinstance(x, dict) else (x, False) for x in ledger.read_jsonl(f)]
        changed += [str(x.get("qid")) for x, was in lines if was]
        if write and any(was for _, was in lines):
            f.write_text("".join(json.dumps(x, ensure_ascii=False, sort_keys=True) + "\n" for x, _ in lines))
    return changed


def restamp(set_dir: pathlib.Path, cases: list[dict[str, Any]]) -> None:
    """A case pulled from storage names its stored golden row's hash
    (`goldenSha`); a converted golden is new content, so its stamp names the
    row it makes now (eval-loop set_store.golden_row)."""
    import record  # noqa: E402
    import set_store  # noqa: E402
    for c in cases:
        if c.get("goldenSha") and isinstance(c.get("golden"), dict):
            rec = ledger.gold_record(set_dir, c["qid"])
            row = set_store.golden_row(c, json.loads(rec.read_text()) if rec.is_file() else None, "t", "", "")
            if row:
                c["goldenSha"] = record.content_sha(row)


def convert(set_dir: pathlib.Path, write: bool = False) -> dict[str, Any]:
    meta_path = set_dir / "set.json"
    if not (set_dir / "cases.jsonl").is_file() or not meta_path.is_file():
        raise SystemExit(f"Refused: {set_dir} holds no cases.jsonl and set.json.")
    meta = json.loads(meta_path.read_text())
    cases = ledger.read_cases(set_dir)
    marked: dict[str, list[str]] = {}
    for c in cases:
        if isinstance(c.get("golden"), dict):
            c["golden"], supply = convert_golden(c["golden"])
            if supply:
                marked[c["qid"]] = supply
    conventions, conv_marks = convert_conventions(meta.get("conventions"))
    used = golden_rules.convention_questions(cases)
    for c in conventions:
        c["questions"] = used.get(str(c.get("id")), [])
    if conventions or "conventions" in meta:
        meta["conventions"] = conventions
    restamp(set_dir, cases)
    routes = convert_routes(set_dir, write)
    if write:
        lines = "".join(json.dumps(c, ensure_ascii=False) + "\n" for c in cases)
        (set_dir / "cases.jsonl").write_text(lines)
        ledger.seal_set(set_dir)
        meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n")
    return {"marked": marked, "conventions": conv_marks, "routes": routes,
            "policy": None if meta.get("unclearPolicy") else golden_rules.DEFAULT_POLICY_NOTE}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--write", action="store_true", help="change the set (default: only say what is left)")
    a = ap.parse_args(argv)
    res = convert(a.set_dir, a.write)
    by_part: dict[str, list[str]] = {}
    for qid, parts in res["marked"].items():
        for p in parts:
            by_part.setdefault(p, []).append(qid)
    for p, qids in by_part.items():
        print(f"to supply, {golden_rules.TO_SUPPLY[p]}: {len(qids)} golden(s): {', '.join(qids)}")
    for m in res["conventions"]:
        print(f"to supply, {m}")
    if res["policy"]:
        print(res["policy"])
    if res["routes"]:
        print(f"routes: {len(res['routes'])} line(s) were of an old shape (a route beside a missing "
              f"definition, which keeps no route and its queries as the value's derivation; or a route's "
              f"copies, which are routes of their own now): {', '.join(sorted(set(res['routes'])))}")
    print("routes: none are written here. Fix: golden_routes.py ask (or request, then check) on the served "
          "model")
    if not a.write:
        print("(nothing written: pass --write)")
    return 1 if res["marked"] or res["conventions"] else 0


if __name__ == "__main__":
    sys.exit(main())
