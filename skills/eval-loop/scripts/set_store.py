#!/usr/bin/env python3
"""An eval set as stored rows, and back. Stdlib only.

A target's questions and goldens are data in storage (eval.toml's
[storage]), in the tables `record.py`'s SCHEMA declares: `case`, `golden`,
`review`, `case_ask` and `set_meta`. The scripts that run an eval read a set
directory (`cases.jsonl`, `gold/<qid>.json`, `set.json`, `slices.json`). This
module turns one into the other, so the scripts stay as they are:

  rows_from_set(set_dir, target, ...)   a set directory -> rows to store
  latest(rows)                          the highest revision per key
  write_set(rows, set_dir)              stored rows -> a set directory
  dangling_hashes(rows)                 the hashes no stored case or golden row has

Rules, each defined here once:

- A row is never changed. A change is a new row with a higher `revision`;
  readers take the highest revision per key, then the row written later
  (`at`). A `case` or `golden` row carries `content_sha` (record.py), so a
  review settles the content it saw (`golden_sha`), not only a number.
- A case's split is chosen once, and may move only one way: from holdout or
  test to working (`dev`), as a later revision (collect_rules.settled_split).
  A later revision that moves it any other way keeps the split it had.
- Only cases whose state is `selected` are measured. A `retired` case is
  kept and not measured. `record.py review` is the only writer of a change
  of state, as a new case revision.
- A golden carries one of golden_rules.STATUSES, the one list the files, the
  importer and storage share (GOLDEN_STATUSES is that list). A run scores it
  by its effective status (`effective_status`) when golden_rules.scorable says
  so: `verified` or `repaired`. `needs_review` with an `accept` review of
  that same revision reads as `verified`; a `reject` reads as `invalid`, and
  the stored row keeps `needs_review`. A `needs_review` key records why in
  `needsReviewBecause` (golden_rules.NEEDS_REVIEW_BECAUSE). `repaired` is a golden
  an agent fixed during a run (`record.py repair`): it is scored at once, and
  a review settles it the same way. `record.py review` is the only writer of
  a review.

- The goldens of the holdout and test questions are not in the working copy.
  `write_set` moves them to `<set>/held-out/` (ledger.seal_set), and
  `rows_from_set` reads them back from there (ledger.read_cases).

`pull_set.py` reads the rows through the history package's Malloy model and calls
`write_set`; `record.py` calls `rows_from_set` to store new cases. A row
`rows_from_set` builds carries the set file's revision; `record.py` numbers
it from storage (`record.new_revisions`, `record.next_revision`) before it
writes it, because a set file can be behind what is stored.
"""
from __future__ import annotations

import hashlib
import json
import pathlib
import sys
from typing import Any, Iterable

# ledger.py owns where a set's keys are (the working copy, and the sealed
# held-out folder).
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import ledger  # noqa: E402

# The case fields that have a column of their own. Every other field of a case
# is kept whole in `extra_json`, so a set goes in and comes out the same.
CASE_COLUMNS = {"qid": "qid", "question": "question", "questionSha": "question_sha",
                "split": "split", "state": "state", "source": "source", "family": "family"}
# The case's lists with a column each, comma-joined: its patterns and tags.
CASE_LISTS = {"patterns": "patterns", "tags": "tags"}
# The golden's fields with a column of their own besides its value and queries:
# why it needs a review (golden_rules.NEEDS_REVIEW_BECAUSE) and how it was verified.
GOLDEN_COLUMNS = {"needsReviewBecause": "needs_review_because", "verifiedBy": "verified_by",
                  "authority": "authority"}
# Never stored on the case: the golden has its own table, and the revisions
# are columns.
CASE_SKIP = {"golden", "goldenRevision", "caseRevision", "goldenSha", "caseSha"}
# The derivation record's fields that have a column of their own, or are the
# golden's own queries. The rest (truthRows, verifyRows, confirmation) is `record_json`.
RECORD_SKIP = {"qid", "truthQuery", "verifyQuery", "agreement", "derivedAt", "truthPackage"}
CASE_STATES = ("selected", "retired")
# The golden statuses and the split rule are Golden's and Collect's
# (eval-loop's boxes/golden_rules.py and boxes/collect_rules.py).
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from boxes import golden_rules  # noqa: E402
from boxes.collect_rules import latest, revision, settled_split  # noqa: E402
from boxes.golden_rules import REVIEWABLE, REVIEWED_STATUS, effective_status  # noqa: E402

GOLDEN_STATUSES = golden_rules.STATUSES
# The stored statuses a person's review settles (REVIEWABLE) and what a review makes of one
# (REVIEWED_STATUS) are golden_rules', with effective_status, the rule that reads them.
REVIEW_DECISIONS = ("accept", "reject")
# The cases a run does not measure, without their goldens: `<set>/NOT_SELECTED`.
NOT_SELECTED = "not_selected.jsonl"
# What a pull says of the set it wrote (pull_set.py), when there is something to say: the approved set it was pulled
# over (`base`), what waits for a person, the run it is for and what changed since that run measured, or what
# --take-waiting put in it. In the approved set itself, only the proposals settled there (`settled`, by hash).
WAITING = "waiting.json"


def pull_note(set_dir: pathlib.Path) -> dict:
    f = pathlib.Path(set_dir) / WAITING
    return json.loads(f.read_text()) if f.is_file() else {}


def note_lines(set_dir: pathlib.Path) -> list[str]:
    """The note in words, by question id and never by value."""
    n, out = pull_note(set_dir), []
    if n.get("waiting"):
        out.append(f"{len(n['waiting'])} proposal(s) wait for a person and are not scored: "
                   + "; ".join(f"{w['qid']} ({', '.join(w['changed'])}; run {w['run'] or 'unknown'})" for w in n["waiting"])
                   + f". {TAKE_IN}")
    if n.get("since"):
        out.append("this run keeps the questions and goldens it measured. Not used, because the approved set changed "
                   "since: " + ", ".join(f"{x['qid']} ({x['changed']})" for x in n["since"]))
    if n.get("rejected"):
        out.append(f"a person rejected this run's repair of {', '.join(n['rejected'])}, so the golden before it is used")
    if n.get("taken"):
        out.append(f"this copy holds {len(n['taken'])} proposal(s) nobody approved yet "
                   f"({', '.join(x['qid'] for x in n['taken'])}), so no run measures it")
    return out


TAKE_IN = ("To take them in: on a laptop, pull with --take-waiting and both --base and --out on the approved set in its "
           "repository, read the diff, and open a pull request. To turn one down: R review --reject or --retire on a "
           "copy pulled with --take-waiting")


def repair_note(row: dict) -> dict:
    """The note R repair leaves on the case or golden row it stores: why, and which run (`workflowRun`). It is part
    of the content, so it stays when another run stores the row again under its own id."""
    note = (loads(row.get("golden_json") or row.get("extra_json")) or {}).get("repair")
    return note if isinstance(note, dict) else {}


def dumps(v: Any) -> str:
    return "" if v is None else json.dumps(v, ensure_ascii=False, sort_keys=True)


def loads(v: Any) -> Any:
    if v in (None, ""):
        return None
    return json.loads(v) if isinstance(v, str) else v


def truthy(v: Any) -> bool | None:
    if v in (None, ""):
        return None
    if isinstance(v, bool):
        return v
    return str(v).lower() == "true"


def read_jsonl(path: pathlib.Path) -> list[dict]:
    if not path.is_file():
        return []
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()]


def read_cases(set_dir: pathlib.Path) -> list[dict]:
    """The set's cases with every golden in place, the sealed held-out goldens
    included (ledger.read_cases)."""
    return ledger.read_cases(set_dir)


# ---------------------------------------------------------------- set -> rows

def joined(qid: str, field: str, values: Any) -> str:
    """A case's list as its column holds it, comma-joined; refused when a value holds a comma."""
    values = list(values or [])
    bad = [str(v) for v in values if "," in str(v)]
    if bad:
        raise ValueError(f"Invalid {field} on '{qid}': expected values with no comma, got {bad[0]!r}. "
                         f"Fix: write it without a comma.")
    return ",".join(str(v) for v in values)


def case_row(c: dict, target: str, wf: str, at: str, state: str | None = None) -> dict:
    row = {col: c.get(field) for field, col in CASE_COLUMNS.items()}
    row.update({col: joined(c.get("qid"), field, c.get(field)) for field, col in CASE_LISTS.items()})
    row["state"] = state or c.get("state") or "selected"
    extra = {k: v for k, v in c.items() if k not in CASE_COLUMNS and k not in CASE_LISTS and k not in CASE_SKIP}
    return {**row, "target": target, "workflow_run_id": wf, "at": at,
            "revision": int(c.get("caseRevision") or 1), "extra_json": dumps(extra) if extra else ""}


def golden_row(c: dict, record: dict | None, target: str, wf: str, at: str,
               status: str | None = None, because: str | None = None) -> dict | None:
    """The golden's row. `status` overrides the one it carries; `because`,
    with `needs_review`, is why (golden_rules.NEEDS_REVIEW_BECAUSE), kept in
    its own column so a reader does not have to work it out."""
    g = c.get("golden")
    if not isinstance(g, dict):
        return None
    ver = dict(g.get("verification") or {})
    verify_query = ver.pop("verifyQuery", None)
    rest = {k: v for k, v in g.items()
            if k not in ("kind", "status", "value", "canonicalQuery", "verification", *GOLDEN_COLUMNS)}
    if ver:
        rest["verification"] = ver
    if because and (status or g.get("status")) == "needs_review":
        if because not in golden_rules.NEEDS_REVIEW_BECAUSE:
            raise ValueError(f"Invalid needsReviewBecause on '{c.get('qid')}': expected one of "
                             f"{', '.join(golden_rules.NEEDS_REVIEW_BECAUSE)}, got {because!r}.")
    because = because if because and (status or g.get("status")) == "needs_review" else g.get("needsReviewBecause")
    rec = record or {}
    agreement = rec.get("agreement") or {}
    rows = {k: v for k, v in rec.items() if k not in RECORD_SKIP}
    # A record of another query, or of one nobody wrote down, says so: read back, it is no evidence of this golden.
    rows.update({k: rec.get(k) for k, now in (("truthQuery", g.get("canonicalQuery")), ("verifyQuery", verify_query))
                 if rows and (rec.get(k) or "") != (now or "")})
    st = status or g.get("status") or "provisional"
    if st not in GOLDEN_STATUSES:
        raise ValueError(f"Invalid golden status on '{c.get('qid')}': expected one of "
                         f"{', '.join(GOLDEN_STATUSES)}, got {st!r}. Fix: map it before storing.")
    return {"target": target, "qid": c["qid"], "revision": int(c.get("goldenRevision") or 1),
            "workflow_run_id": wf, "at": at, "kind": g.get("kind") or "", "status": st,
            "value_json": dumps(g["value"]) if "value" in g else "",
            "canonical_query": g.get("canonicalQuery") or "", "verify_query": verify_query or "",
            "agree": agreement.get("agree") if agreement else None,
            "agreement_note": agreement.get("note") or "", "derived_at": rec.get("derivedAt") or "",
            # A golden derived from live data is true as of the moment it was derived.
            "data_as_of": rec.get("dataAsOf") or rec.get("derivedAt") or "", "truth_package": rec.get("truthPackage") or "",
            "needs_review_because": because or "", "verified_by": g.get("verifiedBy") or "",
            "authority": g.get("authority") or "",
            "golden_json": dumps(rest) if rest else "", "record_json": dumps(rows) if record else ""}


def rows_from_set(set_dir: pathlib.Path, target: str, wf: str, at: str,
                  only: Iterable[str] | None = None, statuses: dict[str, str] | None = None,
                  meta: bool = True, because: dict[str, str] | None = None) -> dict[str, list[dict]]:
    """Rows for every case in the set (or `only` these qids). `statuses` maps
    a qid to the golden status to store, over the one the case carries;
    `because` a qid stored `needs_review` to why."""
    keep = set(only) if only is not None else None
    out: dict[str, list[dict]] = {"case": [], "golden": [], "set_meta": []}
    for c in read_cases(set_dir):
        if keep is not None and c.get("qid") not in keep:
            continue
        out["case"].append(case_row(c, target, wf, at))
        rec = ledger.read_gold_record(set_dir, c["qid"])
        g = golden_row(c, rec, target, wf, at, (statuses or {}).get(c["qid"]), (because or {}).get(c["qid"]))
        if g:
            out["golden"].append(g)
    sj = set_dir / "set.json"
    if meta and sj.is_file():
        out["set_meta"].append({"target": target, "revision": 1, "workflow_run_id": wf, "at": at,
                                "set_json": dumps(json.loads(sj.read_text()))})
    return out


# What makes two stored rows of a case or a golden the same row; the rest
# (when and by which run it was written, its revision, its key) does not.
ROW_IDENTITY_SKIP = ("at", "workflow_run_id", "revision", "key", "batch", "content_sha")


def same_row(x: dict, y: dict) -> bool:
    """Two rows of a case or a golden hold the same content (ROW_IDENTITY_SKIP aside)."""
    norm = lambda r: {k: ("true" if v is True else "false" if v is False else "" if v is None else str(v))  # noqa: E731
                      for k, v in r.items() if k not in ROW_IDENTITY_SKIP}
    nx, ny = norm(x), norm(y)
    return all(nx.get(k, "") == ny.get(k, "") for k in set(nx) | set(ny))


def set_behind(set_dir: pathlib.Path, target: str, stored: dict[str, list[dict]]) -> list[dict]:
    """The questions whose case or golden in the set directory is older than
    the newest one stored, so a run on it would score against a golden a person
    or a repair has since replaced.

    `stored` maps `case` and `golden` to their stored rows (dicts, as any
    reader gives them). For each question the newest stored row (`latest`) is
    compared with the set file's: the same content (the file's caseSha or
    goldenSha naming it, or the same row) is current. The file is behind
    when it holds content storage has at an older revision, or a lower
    revision than the newest. Content storage has never seen, at a revision
    not below the newest, is a local change not yet stored: not behind. A
    question stored as selected that the set does not hold at all is behind
    too (`missing`).

    Returns [{"qid", "table", "why", "file_revision", "stored_revision"}],
    sorted by qid then table; `why` is `older` or `missing`."""
    cases = read_cases(set_dir)
    held = read_jsonl(set_dir / NOT_SELECTED)
    mine = {t: [r for r in stored.get(t) or [] if str(r.get("target") or "") == target] for t in ("case", "golden")}
    newest = {t: latest(rs) for t, rs in mine.items()}
    file_rows: dict[str, dict[str, dict]] = {"case": {}, "golden": {}}
    for c in cases + held:
        file_rows["case"].setdefault(c["qid"], case_row(c, target, "", ""))
    for c in cases:
        st = (c.get("golden") or {}).get("status") if isinstance(c.get("golden"), dict) else None
        rec = ledger.read_gold_record(set_dir, c["qid"])
        # A pulled set carries a reviewed golden's effective status (`invalid`),
        # which is never stored: that row is compared by its goldenSha stamp.
        # No status at all is golden_row's own default, as storage wrote it.
        g = golden_row(c, rec, target, "", "", st if st in GOLDEN_STATUSES or not st else "needs_review")
        if g:
            file_rows["golden"][c["qid"]] = g
    stamps = {"case": {c["qid"]: c.get("caseSha") for c in cases + held},
              "golden": {c["qid"]: c.get("goldenSha") for c in cases}}
    out = []
    for t in ("case", "golden"):
        for (_, qid), new in newest[t].items():
            row = file_rows[t].get(qid)
            if row is None:
                if t == "case" and (new.get("state") or "selected") == "selected":
                    out.append({"qid": qid, "table": t, "why": "missing", "file_revision": None,
                                "stored_revision": revision(new)})
                continue
            stamp = stamps[t].get(qid)
            if (stamp and stamp == new.get("content_sha")) or same_row(row, new):
                continue
            older = [s for s in mine[t] if str(s.get("qid") or "") == qid
                     and ((stamp and s.get("content_sha") == stamp) or same_row(row, s))]
            if older or revision(row) < revision(new):
                out.append({"qid": qid, "table": t, "why": "older", "file_revision": revision(row),
                            "stored_revision": revision(new)})
    return sorted(out, key=lambda m: (m["qid"], m["table"]))


# ---------------------------------------------------------------- rows -> set

def first_split(rows: Iterable[dict]) -> dict[tuple, str]:
    """Each case's split: its lowest revision's, then each later revision's
    move collect_rules.may_move allows (only from holdout or test to
    working). Any other move is ignored."""
    by: dict[tuple, list[dict]] = {}
    for r in rows:
        k = (str(r.get("target") or ""), str(r.get("qid") or ""))
        if r.get("split"):
            by.setdefault(k, []).append(r)
    return {k: settled_split(r["split"] for r in sorted(rs, key=lambda r: (revision(r), str(r.get("at") or ""))))
            for k, rs in by.items()}


def to_case(c: dict, g: dict | None, reviews: list[dict], split: str | None) -> dict:
    case: dict[str, Any] = {"qid": c["qid"], "question": c.get("question") or ""}
    if c.get("question_sha"):
        case["questionSha"] = c["question_sha"]
    case["split"] = split or c.get("split") or ""
    for field in ("state", "source", "family"):
        if c.get(field):
            case[field] = c[field]
    for field, col in CASE_LISTS.items():
        if c.get(col):
            case[field] = str(c[col]).split(",")
    case.update(loads(c.get("extra_json")) or {})
    case["caseRevision"] = revision(c)
    if c.get("content_sha"):
        case["caseSha"] = c["content_sha"]
    if g:
        golden = {"kind": g.get("kind") or None, "status": effective_status(g, reviews)}
        golden.update(loads(g.get("golden_json")) or {})
        golden.update({field: g[col] for field, col in GOLDEN_COLUMNS.items() if g.get(col)})
        if g.get("value_json") not in (None, ""):
            golden["value"] = loads(g["value_json"])
        if g.get("canonical_query"):
            golden["canonicalQuery"] = g["canonical_query"]
        if g.get("verify_query"):
            golden["verification"] = {**(golden.get("verification") or {}), "verifyQuery": g["verify_query"]}
        case["golden"] = {k: v for k, v in golden.items() if v is not None}
        case["goldenRevision"] = revision(g)
        if g.get("content_sha"):
            case["goldenSha"] = g["content_sha"]
    return case


def reads_back(table: str, row: dict, reviews: list[dict], split: str | None) -> list[dict]:
    """A stored case or golden row as it is once a pull has written it to a set directory and it is read from
    there: the row a set folder nobody edited gives. A golden has one for its stored status and one for what
    each review made of it, since the folder may have been written before or after a review."""
    target = str(row.get("target") or "")
    if table == "case":
        return [case_row(to_case(row, None, [], split), target, "", "")]
    out = [golden_row(to_case({"qid": row["qid"]}, row, rs, None), record_of(row), target, "", "")
           for rs in ([], *([r] for r in reviews if r.get("qid") == row["qid"]))]
    return [r for r in out if r]


def record_of(g: dict) -> dict | None:
    if g.get("record_json") in (None, ""):
        return None
    rec = {"qid": g["qid"]}
    if g.get("canonical_query"):
        rec["truthQuery"] = g["canonical_query"]
    if g.get("verify_query"):
        rec["verifyQuery"] = g["verify_query"]
    rec.update(loads(g["record_json"]) or {})
    rec = {k: v for k, v in rec.items() if v is not None}
    agree = truthy(g.get("agree"))
    if agree is not None or g.get("agreement_note"):
        rec["agreement"] = {"agree": agree, "note": g.get("agreement_note") or ""}
    if g.get("derived_at"):
        rec["derivedAt"] = g["derived_at"]
    if g.get("truth_package"):
        rec["truthPackage"] = g["truth_package"]
    return rec


# The columns that name a stored `case` or `golden` row by its content hash:
# (table, column, the table it names).
HASH_REFERENCES = (("set_member", "case_sha", "case"), ("set_member", "golden_sha", "golden"),
                   ("answer", "case_sha", "case"), ("answer", "golden_sha", "golden"))


def dangling_hashes(rows: dict[str, list[dict]]) -> list[dict]:
    """Every hash a `set_member` or `answer` row names that no stored row has.

    `rows` maps a table name to its rows, each a dict of column to value, as
    any reader gives them (record.py's CSVs, a DuckDB query); a table left out
    is read as empty. A `case_sha` must match the `content_sha` of a `case` row
    of the same target and qid, a `golden_sha` that of a `golden` row. An empty
    hash names nothing and is not checked (an answer with no golden).

    Returns one dict per missing reference, sorted by target, qid and table:
    {"table", "column", "target", "qid", "sha", "by"}, where `by` is the
    referencing row's `run_id` (an answer) or `set_sha` (a set member).
    An empty list means every reference resolves. `dangling_lines` words them."""
    have = {t: {(str(r.get("target") or ""), str(r.get("qid") or ""), str(r.get("content_sha") or ""))
                for r in rows.get(t) or []} for t in ("case", "golden")}
    out, seen = [], set()
    for table, col, names in HASH_REFERENCES:
        for r in rows.get(table) or []:
            sha = str(r.get(col) or "")
            k = (str(r.get("target") or ""), str(r.get("qid") or ""), sha)
            if not sha or k in have[names]:
                continue
            by = str(r.get("run_id") or r.get("set_sha") or "")
            if (table, col, *k, by) in seen:
                continue
            seen.add((table, col, *k, by))
            out.append({"table": table, "column": col, "target": k[0], "qid": k[1], "sha": sha, "by": by})
    return sorted(out, key=lambda m: (m["target"], m["qid"], m["table"], m["column"], m["by"]))


def dangling_lines(missing: list[dict]) -> list[str]:
    """One line per question `dangling_hashes` found, naming each missing hash."""
    by_q: dict[tuple, list[str]] = {}
    for m in missing:
        what = f"{m['column']} {m['sha'][:12]} named by {m['table']} {m['by'] or '(no id)'}"
        by_q.setdefault((m["target"], m["qid"]), []).append(what)
    return [f"{t}/{q}: {'; '.join(ws)}" for (t, q), ws in sorted(by_q.items())]


def halves(qids: list[str]) -> dict[str, dict[str, list[str]]]:
    """Two slices, dealt by a hash of the qid, so a run can answer one half a turn."""
    order = sorted(qids, key=lambda q: hashlib.sha256(q.encode()).hexdigest())
    return {"half-a": {"qids": order[0::2]}, "half-b": {"qids": order[1::2]}}


# The package that holds every target's history and truth model, one per
# environment. check_contamination.HISTORY_PACKAGE is the same name.
HISTORY_PACKAGE = "optimization"


def write_set(target: str, rows: dict[str, list[dict]], set_dir: pathlib.Path) -> dict[str, int]:
    """Write the selected cases of `target` as a set directory, and the others
    to NOT_SELECTED with no golden: `sample_logs.py` reads them so a retired
    question is not sampled again, and `record.py review --select` brings one
    back. Files the stored rows do not hold (eval.toml, and slices.json when
    there is one) are left alone.
    Returns counts only: no golden value is printed by any caller."""
    mine = {t: [r for r in rs if str(r.get("target") or "") == target] for t, rs in rows.items()}
    meta = latest(mine.get("set_meta", []), ("target",))
    if not meta:
        raise SystemExit(f"No set_meta row for {target}: the set has no set.json in storage. "
                         f"Fix: store one first (record.py set-rows --from <a set directory>).")
    cases = latest(mine.get("case", []))
    splits = first_split(mine.get("case", []))
    goldens = latest(mine.get("golden", []))
    reviews = mine.get("review", [])
    set_dir.mkdir(parents=True, exist_ok=True)
    gold = set_dir / "gold"
    for d in (gold, set_dir / ledger.SEALED / "gold"):
        if d.is_dir():
            for f in d.glob("*.json"):
                f.unlink()
    (set_dir / ledger.SEALED / "cases.jsonl").unlink(missing_ok=True)
    gold.mkdir(exist_ok=True)
    counts = {"cases": 0, "goldens": 0, "not_selected": 0}
    out, rest = [], []
    for k in sorted(cases, key=lambda k: k[1]):
        c = cases[k]
        try:     # a stored qid becomes a file name
            ledger.safe_name(c.get("qid"), "qid")
        except ValueError as e:
            raise SystemExit(f"{e} (in the stored rows of {target})") from None
        if (c.get("state") or "selected") != "selected":
            counts["not_selected"] += 1
            rest.append(to_case(c, None, [], splits.get(k)))
            continue
        g = goldens.get(k)
        case = to_case(c, g, reviews, splits.get(k))
        out.append(case)
        counts["cases"] += 1
        if g:
            counts["goldens"] += 1
            st = case["golden"]["status"]
            counts[st] = counts.get(st, 0) + 1
            rec = record_of(g)
            if rec:
                (gold / f"{c['qid']}.json").write_text(json.dumps(rec, indent=1, ensure_ascii=False) + "\n")
    (set_dir / "cases.jsonl").write_text("".join(json.dumps(c, ensure_ascii=False) + "\n" for c in out))
    (set_dir / NOT_SELECTED).write_text("".join(json.dumps(c, ensure_ascii=False) + "\n" for c in rest))
    set_json = loads(next(iter(meta.values()))["set_json"])
    (set_dir / "set.json").write_text(json.dumps(set_json, indent=2, ensure_ascii=False) + "\n")
    # The set's own slices are not in storage, so they are kept: replacing them
    # with the hash halves lost every slice a person or run_store had named.
    # The halves are written only when the set has no slices.json yet.
    if not (set_dir / "slices.json").exists():
        (set_dir / "slices.json").write_text(json.dumps(halves([c["qid"] for c in out]), indent=1) + "\n")
    # The holdout and test goldens go to the sealed folder: the conductor reads
    # the working copy, and never those.
    ledger.seal_set(set_dir)
    return counts
