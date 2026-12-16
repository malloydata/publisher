#!/usr/bin/env python3
"""Which topics the set's questions cover, per split. Stdlib only.

  python3 topic_map.py --set <set> [--json]

A topic is a question's tag (`tags` in the case). For each tag it counts the
dev, holdout and test questions that carry it, and it lists each holdout and
test question with its text and tags, marking the ones that share no tag
with a dev question: a topic the working set does not cover, so no edit is
chosen from it.

It reads the set's working copy only, never a golden: a holdout or test golden is
sealed in `<set>/held-out/` (`../workflows/concepts.md`, "Who reads which
golden"), and this prints questions, tags and counts, so the conductor may run
it and read it.

Exit 0, or 2 when the set has no cases.jsonl.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import ledger  # noqa: E402

SPLITS = ("dev", "holdout", "test")
UNTAGGED = "(no tag)"


def topic_map(set_dir: pathlib.Path) -> dict:
    """{topics: {tag: {split: n}}, held_out: [{qid, split, question, tags,
    covered}]}, from the working copy."""
    topics: dict[str, dict[str, int]] = {}
    held: list[dict] = []
    cases = ledger.read_jsonl(set_dir / "cases.jsonl")
    dev_tags = {t for c in cases if not ledger.is_held_out(c) for t in (c.get("tags") or [UNTAGGED])}
    for c in cases:
        split = str(c.get("split") or "dev")
        tags = list(c.get("tags") or [UNTAGGED])
        for t in tags:
            row = topics.setdefault(t, {s: 0 for s in SPLITS})
            row[split] = row.get(split, 0) + 1
        if ledger.is_held_out(c):
            held.append({"qid": c.get("qid"), "split": split, "question": c.get("question") or "",
                         "tags": tags, "covered": any(t in dev_tags for t in tags if t != UNTAGGED)})
    return {"topics": dict(sorted(topics.items())), "held_out": held}


def render(m: dict) -> str:
    out = ["topic: dev / holdout / test"]
    for t, n in m["topics"].items():
        out.append(f"  {t}: {n.get('dev', 0)} / {n.get('holdout', 0)} / {n.get('test', 0)}")
    out.append("held-out questions (no dev question shares a tag: NOT COVERED):")
    for h in m["held_out"]:
        mark = "" if h["covered"] else "  NOT COVERED"
        out.append(f"  {h['qid']} [{h['split']}] {', '.join(h['tags'])}{mark}: {h['question']}")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, required=True)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if not (a.set_dir / "cases.jsonl").is_file():
        print(f"topic map: no cases.jsonl in {a.set_dir}. Fix: pull the set first (pull_set.py).", file=sys.stderr)
        return 2
    m = topic_map(a.set_dir)
    print(json.dumps(m, indent=1, ensure_ascii=False) if a.json else render(m))
    return 0


if __name__ == "__main__":
    sys.exit(main())
