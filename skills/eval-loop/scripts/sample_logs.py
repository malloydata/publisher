#!/usr/bin/env python3
"""Pick the questions worth measuring from a window of logged questions.
Stdlib only.

  python3 sample_logs.py --rows <workdir>/logs/questions.json --set <set> \\
    --target feederwatch --since 2026-11-24 --until 2026-12-01 [--n 20] [--out <workdir>/logs]

`--out` defaults to the set's workdir `logs/`.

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
   something ("build a dashboard", "let's migrate this") is `instruction`.
   Questions about what data exists ("what data do I have?") are
   `discovery`. Questions that only make
   sense after an earlier message ("and for 2024?", "same but by month") are
   `follow_up`: the logs hold no earlier message for most clients, so they
   cannot be asked alone. Both are counted and left out.
2. **Groups near-duplicates.** Two texts are one question when, after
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
import re
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

# Text that is a label, not a question: "demo-007 legacy-replay: ...".
# Test traffic is not marked in the logs, so this catches only what labels
# itself; ranking by people (sample) keeps the rest from dominating.
LABEL = re.compile(r"^[a-z]+-\d+\b[^?]*:", re.I)
# Asks the agent to do something rather than asks the data a question.
INSTRUCTION = re.compile(
    r"^(create|build|make|lets|let's|expand|convert|migrate|turn|run|query|use|check|verify|"
    r"investigate|explore|find|can you|could you|please|add|fix|update|write|test)\b", re.I)
# Asks what exists, not what the data says.
DISCOVERY = re.compile(
    r"^(what|whats|what's|where|which)\b(?!.*\d)[^?]{0,40}\b(packages?|data|datasets?|sources?|models?|this|here)\b"
    r"|^what can (i|we)\b|\bdo (any|i|we)\b.*\b(have|access)\b|^(hi|hey|hello|help)\b", re.I)
FOLLOW_UP = re.compile(
    r"^(and|also|now|then|what about|how about|same|ok|okay|but)\b|^(it|that|those|these|this|them)\b"
    r"|\b(the same|as before|previous|above|that one|instead)\b", re.I)
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from logs_rows import rows_of  # noqa: E402

VALUES = re.compile(r"\d[\d,.\-/]*")
WORD = re.compile(r"[a-z0-9]+")
# Dropped before comparing wordings: they change how a question is phrased,
# not what it asks.
STOP = frozenset("a an the of in on at for by to and or what which who whose how many much is are was were "
                 "do does did each every per with from me show tell give list there our we my i".split())


def words(q: str) -> list[str]:
    out = []
    for w in WORD.findall(q.lower()):
        if w in STOP:
            continue
        if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        out.append(w)
    return out


def values(q: str) -> frozenset[str]:
    return frozenset(v.strip(".,-/") for v in VALUES.findall(q))


def same_question(a: str, b: str) -> bool:
    if values(a) != values(b):
        return False
    wa, wb = words(a), words(b)
    if "".join(wa) == "".join(wb):
        return True
    sa, sb = set(wa), set(wb)
    return bool(sa and sb) and len(sa & sb) / len(sa | sb) >= 0.8


def kind_of(q: str) -> str:
    q = q.strip()
    if not q:
        return "no_text"
    if LABEL.search(q):
        return "label"
    if INSTRUCTION.search(q):
        return "instruction"
    if DISCOVERY.search(q):
        return "discovery"
    if FOLLOW_UP.search(q):
        return "follow_up"
    if len(words(q)) < 2:
        return "too_short"
    return "question"


def group(rows: list[dict]) -> list[dict]:
    """Near-duplicate groups, most-asked first. Greedy against each group's
    most-asked text, which the rows' order (most asks first) makes first."""
    groups: list[dict] = []
    for r in sorted(rows, key=lambda r: (-int(r.get("users") or 0), -int(r.get("asks") or 0), r["question"])):
        for g in groups:
            if same_question(g["question"], r["question"]):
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
    return next((qid for qid, q in set_questions if same_question(g["question"], q)), None)


def run(rows: list[dict], set_questions: list[tuple[str, str]], n: int, seed: str,
        exclude_identity: bool = False) -> tuple[list[dict], dict]:
    """(picked, summary). `set_questions` is (qid, question text) for every
    stored question. Each covered group in the summary's `covered` list
    names the qid it matched."""
    by_kind: dict[str, dict[str, int]] = {}
    keep = []
    for r in (drop_own(r, exclude_identity) for r in rows):
        if r.get("own") and not int(r.get("asks") or 0):
            s = by_kind.setdefault("own", {"texts": 0, "asks": 0})
            s["texts"] += 1
            s["asks"] += r["own"]
            continue
        k = kind_of(r["question"])
        s = by_kind.setdefault(k, {"texts": 0, "asks": 0})
        s["texts"] += 1
        s["asks"] += int(r.get("asks") or 0)
        if k == "question":
            keep.append(r)
    groups = group(keep)
    new, covered = [], []
    for g in groups:
        qid = matched(g, set_questions)
        (covered if qid else new).append({**g, "qid": qid} if qid else g)
    picked = sample(new, n, seed)
    asks = sum(g["asks"] for g in groups)
    summary = {
        "texts_read": len(rows), "by_kind": by_kind, "question_groups": len(groups),
        "asks": asks,
        "asks_covered_by_set": sum(g["asks"] for g in covered),
        "share_covered_by_set": round(sum(g["asks"] for g in covered) / asks, 3) if asks else None,
        "new_groups": len(new), "sampled": len(picked),
        "sampled_asks": sum(g["asks"] for g in picked),
        "covered": covered,
    }
    return picked, summary


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", required=True, type=pathlib.Path)
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path)
    ap.add_argument("--target", required=True)
    ap.add_argument("--since", required=True)
    ap.add_argument("--until", required=True)
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--out", type=pathlib.Path, default=None,
                    help="where the pick is written; default <workdir>/logs of the set's eval.toml")
    ap.add_argument("--allow-no-identity", action="store_true",
                    help="accept rows with no own_asks: the run's own asks are then not dropped")
    ap.add_argument("--exclude-identity", action="store_true",
                    help="leave out every ask of the run's identity in the window (identity_asks), "
                         "not only the harness's own (own_asks)")
    a = ap.parse_args(argv)
    if a.out is None:
        # Never a shared temp folder: the pick holds what people asked, and
        # another set's pick there would be read as this one's.
        if not a.set_dir:
            print("Refused: no --out and no --set to take a workdir from.\n"
                  "Fix: pass --set <set-dir>, which writes to <workdir>/logs, or --out <dir>.", file=sys.stderr)
            return 1
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-answer" / "scripts"))
        import config
        a.out = pathlib.Path(config.load(a.set_dir).workdir()) / "logs"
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
    (a.out / "summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
