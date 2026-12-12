#!/usr/bin/env python3
"""Pick the questions worth measuring from a window of logged questions.
Stdlib only.

  python3 sample_logs.py --rows <workdir>/logs/questions.json --set <set> \\
    --target feederwatch --since 2026-11-24 --until 2026-12-01 [--n 20] [--out <workdir>/logs]

`--out` defaults to the set's workdir `logs/`. It writes `candidates.jsonl`
(the pick), `covered.jsonl`, `set_aside.jsonl` (each text left out, and why)
and `summary.json`.

  python3 sample_logs.py add-back --question "<text>" [--out <dir> | --set <set>]

puts one set-aside text into the pick, as `set_aside.jsonl` holds it.

`--rows` is the result of the logs query in the `sample-logs` task: one row
per distinct question text in the window, with `question`, `asks`, `users`,
`own_asks`, `identity_asks`, `first_seen`, `last_seen`.

- `own_asks` counts the asks the eval harness made itself: asks by the
  identity this run acts as, made since this workflow run started. That is
  this run's own traffic (the conductor's searches, and any agent it ran
  through the host), which must not measure itself.
- `identity_asks` counts every ask by that identity in the window. The person
  running the optimize run may also be a real user of the target, and test
  traffic and the run share one login, so these are kept by default. Pass
  `--exclude-identity` to leave them all out instead.

Rows with no `own_asks` are refused unless `--allow-no-identity` says the
query could not name one. The query has already merged rows that differ
only in case and spacing, and counted each person-hour once, so one question
that made five searches in a minute is one ask.

What this script does with them, in order:

0. **Drops the run's own asks.** `own_asks` (or `identity_asks`, with
   `--exclude-identity`) is taken off each row's asks, and the identity off
   its users when that took every ask the identity made. A row left with no
   asks was asked only by the harness: it is counted as `own` and left out.
1. **Sorts out what is not a data question.** A search with no question text
   (many clients send only search terms) is `no_text`: counted, so the share
   the logs cannot show is known, and left out. Text that is a label
   ("demo-007 legacy-replay: ...") is `label`. A request to do
   something ("build a dashboard", "let's migrate this") is `instruction`;
   a verb that reads data ("find the top 5 species") still asks a question.
   Questions about what data exists ("what data do I have?") are
   `discovery`. Questions that only make
   sense after an earlier message ("and for 2024?", "same but by month") are
   `follow_up`: the logs hold no earlier message for most clients, so they
   cannot be asked alone. Both are counted and left out.
2. **Groups near-duplicates** (collect_rules.near_duplicate, the rule the
   set audit's duplicates check uses too). Two texts are one question when, after
   dropping punctuation, plural endings and words like "what" and "the",
   they are the same with spaces removed ("northwind" = "north wind"), or share at
   least 80% of their words. A paraphrase with different words ("how are
   northwind sales doing for the summer") is not caught: the set will hold both,
   which costs a case, not a wrong number.
   Never when they name different numbers or years: "top 5 in 2023" and
   "top 5 in 2024" stay apart. A group's weight is the sum of its asks.
3. **Leaves out what the set already holds,** matched the same way, and
   reports how much of the window's asks the set already covers. Each group
   the set already holds is written to `covered.jsonl` with the qid it
   matched, so the asks of a question already in the set are stored too
   (`case_ask`): "asked in this window" is then true of every stored
   question people asked, not only of new ones.
4. **Samples N groups.** Groups rank by how many people asked, then by asks.
   Test and eval traffic is not marked in the logs; it shows up as one person
   or script asking the same thing many times, and ranking by people keeps it
   from filling the sample. Groups two or more people asked come first, until
   they cover half of the asks or take half of N; then the rest at random,
   seeded by the target and the window, so the same window draws the same
   sample.

It writes `candidates.jsonl` (the questions to turn into cases, most-asked
first), `covered.jsonl` (the groups the set already holds, by qid) and
`summary.json`, and prints the summary.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import random
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from logs_rows import rows_of  # noqa: E402
# What counts as a question, which wordings are one question, and the sample
# size are Collect's rules (boxes/collect_rules.py).
from boxes.collect_rules import SAMPLE_SIZE, kind_of, near_duplicate  # noqa: E402,F401


def group(rows: list[dict]) -> list[dict]:
    """Near-duplicate groups, most-asked first. Greedy against each group's
    most-asked text, which the rows' order (most asks first) makes first."""
    groups: list[dict] = []
    for r in sorted(rows, key=lambda r: (-int(r.get("users") or 0), -int(r.get("asks") or 0), r["question"])):
        for g in groups:
            if near_duplicate(g["question"], r["question"]):
                g["asks"] += int(r.get("asks") or 0)
                g["users"] = max(g["users"], int(r.get("users") or 0))
                g["wordings"].append(r["question"])
                g["first_seen"] = min(g["first_seen"], r.get("first_seen") or g["first_seen"])
                g["last_seen"] = max(g["last_seen"], r.get("last_seen") or g["last_seen"])
                break
        else:
            groups.append({"question": r["question"], "asks": int(r.get("asks") or 0),
                           "users": int(r.get("users") or 0), "wordings": [r["question"]],
                           "first_seen": r.get("first_seen") or "", "last_seen": r.get("last_seen") or ""})
    return sorted(groups, key=lambda g: (-g["users"], -g["asks"], g["question"]))


def sample(groups: list[dict], n: int, seed: str) -> list[dict]:
    """Groups two or more people asked come first, until they cover half of
    the asks or fill half of n; the rest are drawn at random, seeded."""
    total = sum(g["asks"] for g in groups) or 1
    head, covered = [], 0
    for g in groups:
        if len(head) >= n // 2 or covered >= total / 2 or g["users"] < 2:
            break
        head.append({**g, "why": "most_people"})
        covered += g["asks"]
    rest = groups[len(head):]
    rng = random.Random(seed)
    tail = rng.sample(rest, min(len(rest), n - len(head)))
    return head + sorted(({**g, "why": "random"} for g in tail), key=lambda g: (-g["users"], -g["asks"]))


def drop_own(r: dict, exclude_identity: bool = False) -> dict:
    """The row with this run's own asks taken off (step 0): the harness's own
    (`own_asks`), or every ask of the identity with `exclude_identity`."""
    own = int(r.get("identity_asks" if exclude_identity else "own_asks") or 0)
    if own <= 0:
        return r
    ident = r.get("identity_asks")
    # The identity stops counting as one of the people only when every ask it
    # made is gone: a person who also asked outside this run still asked.
    whole = ident in (None, "") or own >= int(ident or 0)
    return {**r, "asks": max(int(r.get("asks") or 0) - own, 0),
            "users": max(int(r.get("users") or 0) - (1 if whole else 0), 0), "own": own}


def matched(g: dict, set_questions: list[tuple[str, str]]) -> str | None:
    """The qid of the first stored question this group asks, or None."""
    return next((qid for qid, q in set_questions if near_duplicate(g["question"], q)), None)


def run(rows: list[dict], set_questions: list[tuple[str, str]], n: int, seed: str,
        exclude_identity: bool = False) -> tuple[list[dict], dict]:
    """(picked, summary). `set_questions` is (qid, question text) for every
    stored question. Each covered group in the summary's `covered` list
    names the qid it matched."""
    by_kind: dict[str, dict[str, int]] = {}
    keep, aside = [], []
    for r in (drop_own(r, exclude_identity) for r in rows):
        if r.get("own") and not int(r.get("asks") or 0):
            s = by_kind.setdefault("own", {"texts": 0, "asks": 0})
            s["texts"] += 1
            s["asks"] += r["own"]
            aside.append({"question": r["question"], "asks": r["own"], "users": 0, "why": "own"})
            continue
        k = kind_of(r["question"])
        s = by_kind.setdefault(k, {"texts": 0, "asks": 0})
        s["texts"] += 1
        s["asks"] += int(r.get("asks") or 0)
        if k == "question":
            keep.append(r)
        else:
            aside.append({"question": r["question"], "asks": int(r.get("asks") or 0),
                          "users": int(r.get("users") or 0), "why": k})
    groups = group(keep)
    new, covered = [], []
    for g in groups:
        qid = matched(g, set_questions)
        (covered if qid else new).append({**g, "qid": qid} if qid else g)
    picked = sample(new, n, seed)
    chosen = {g["question"] for g in picked}
    aside += [{"question": g["question"], "asks": g["asks"], "users": g["users"],
               "wordings": g["wordings"][:5], "why": "not_sampled"} for g in new if g["question"] not in chosen]
    asks = sum(g["asks"] for g in groups)
    summary = {
        "texts_read": len(rows), "by_kind": by_kind, "question_groups": len(groups),
        "asks": asks,
        "asks_covered_by_set": sum(g["asks"] for g in covered),
        "share_covered_by_set": round(sum(g["asks"] for g in covered) / asks, 3) if asks else None,
        "new_groups": len(new), "sampled": len(picked),
        "sampled_asks": sum(g["asks"] for g in picked),
        "covered": covered, "set_aside": aside,
    }
    return picked, summary


def logs_dir(out: pathlib.Path | None, set_dir: pathlib.Path | None) -> pathlib.Path | None:
    """`--out`, else the set's workdir `logs/`; None when neither is given."""
    if out is not None or not set_dir:
        return out
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-answer" / "scripts"))
    import config
    return pathlib.Path(config.load(set_dir).workdir()) / "logs"


def add_back(argv: list[str]) -> int:
    """`sample_logs.py add-back --question "<text>"`: put one text the rules
    set aside (set_aside.jsonl) into the pick (candidates.jsonl), with why it
    was set aside."""
    ap = argparse.ArgumentParser(prog="sample_logs.py add-back")
    ap.add_argument("--question", required=True, help="the text exactly as set_aside.jsonl holds it")
    ap.add_argument("--out", type=pathlib.Path, default=None)
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path)
    a = ap.parse_args(argv)
    out = logs_dir(a.out, a.set_dir)
    if out is None:
        print("Refused: no --out and no --set to take a workdir from.\n"
              "Fix: pass the --out or --set the sample was written with.", file=sys.stderr)
        return 1
    aside = {x["question"]: x for x in rows_of_file(out / "set_aside.jsonl")}
    picked = {x["question"] for x in rows_of_file(out / "candidates.jsonl")}
    if a.question in picked:
        print(f"Refused: {a.question!r} is already a candidate in {out / 'candidates.jsonl'}.", file=sys.stderr)
        return 1
    if a.question not in aside:
        print(f"Refused: {a.question!r} is not in {out / 'set_aside.jsonl'}.\n"
              f"Fix: copy the text exactly from that file (grep -a it there).", file=sys.stderr)
        return 1
    g = aside[a.question]
    with (out / "candidates.jsonl").open("a") as f:
        f.write(json.dumps({"question": g["question"], "asks": g["asks"], "users": g["users"],
                            "wordings": g.get("wordings") or [g["question"]],
                            "sampled_because": "added_back", "set_aside_because": g["why"]}) + "\n")
    print(f"added back {a.question!r} (it was set aside as {g['why']})")
    return 0


def rows_of_file(f: pathlib.Path) -> list[dict]:
    return [json.loads(l) for l in f.read_text().splitlines() if l.strip()] if f.is_file() else []


def main(argv: list[str]) -> int:
    if argv[:1] == ["add-back"]:
        return add_back(argv[1:])
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", required=True, type=pathlib.Path)
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path)
    ap.add_argument("--target", required=True)
    ap.add_argument("--since", required=True)
    ap.add_argument("--until", required=True)
    ap.add_argument("--n", type=int, default=SAMPLE_SIZE)
    ap.add_argument("--out", type=pathlib.Path, default=None,
                    help="where the pick is written; default <workdir>/logs of the set's eval.toml")
    ap.add_argument("--allow-no-identity", action="store_true",
                    help="accept rows with no own_asks: the run's own asks are then not dropped")
    ap.add_argument("--exclude-identity", action="store_true",
                    help="leave out every ask of the run's identity in the window (identity_asks), "
                         "not only the harness's own (own_asks)")
    a = ap.parse_args(argv)
    # Never a shared temp folder: the pick holds what people asked, and
    # another set's pick there would be read as this one's.
    a.out = logs_dir(a.out, a.set_dir)
    if a.out is None:
        print("Refused: no --out and no --set to take a workdir from.\n"
              "Fix: pass --set <set-dir>, which writes to <workdir>/logs, or --out <dir>.", file=sys.stderr)
        return 1
    rows = [{**r, "question": (r.get("question") or "").strip()} for r in rows_of(json.loads(a.rows.read_text()))]
    if a.exclude_identity and rows and not any("identity_asks" in r for r in rows):
        print("Refused: --exclude-identity needs identity_asks in the rows.\n"
              "Fix: add identity_asks to the logs query (your host's setup has it).", file=sys.stderr)
        return 1
    if rows and not a.allow_no_identity and not any("own_asks" in r for r in rows):
        print("Refused: the rows have no own_asks, so this run's own asks cannot be left out.\n"
              "Fix: add own_asks to the logs query (your host's setup has it), or pass "
              "--allow-no-identity when no identity can be named.", file=sys.stderr)
        return 1
    # The set's questions, and the ones it holds and does not measure
    # (set_store.NOT_SELECTED: a retired question is not sampled again). Only
    # the question text is read; never a golden.
    set_q = []
    for name in ("cases.jsonl", "not_selected.jsonl"):
        f = a.set_dir / name if a.set_dir else None
        if f and f.is_file():
            set_q += [(c.get("qid"), c.get("question", "")) for c in
                      (json.loads(l) for l in f.read_text().splitlines() if l.strip()) if c.get("qid")]
    seed = hashlib.sha256(f"{a.target}|{a.since}|{a.until}".encode()).hexdigest()
    picked, summary = run(rows, set_q, a.n, seed, a.exclude_identity)
    covered = summary.pop("covered")
    aside = summary.pop("set_aside")
    summary.update(target=a.target, window_start=a.since, window_end=a.until, covered_groups=len(covered))
    a.out.mkdir(parents=True, exist_ok=True)
    with (a.out / "candidates.jsonl").open("w") as f:
        for g in picked:
            f.write(json.dumps({"question": g["question"], "asks": g["asks"], "users": g["users"],
                                "wordings": g["wordings"][:5], "first_seen": g["first_seen"],
                                "last_seen": g["last_seen"], "sampled_because": g["why"]}) + "\n")
    with (a.out / "covered.jsonl").open("w") as f:
        for g in covered:
            f.write(json.dumps({"qid": g["qid"], "asks": g["asks"], "users": g["users"],
                                "first_seen": g["first_seen"], "last_seen": g["last_seen"]}) + "\n")
    # What the rules left out, and why, so a person can add one back
    # (`sample_logs.py add-back`). It holds what people asked, as the pick does.
    with (a.out / "set_aside.jsonl").open("w") as f:
        for x in aside:
            f.write(json.dumps(x) + "\n")
    (a.out / "summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
