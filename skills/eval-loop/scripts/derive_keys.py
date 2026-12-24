#!/usr/bin/env python3
"""Turn sampled log questions into eval cases, each with a golden a
separate agent derives. Stdlib only, plus `claude`.

  . /tmp/eval-env.sh && python3 derive_keys.py --candidates /tmp/logs/candidates.jsonl \\
    --set /tmp/set --source "logs 2026-11-24..2026-12-01" [--minutes 7] \\
    --truth-url <url> --truth-environment <env> \\
    --truth-package optimization --truth-model truth/feederwatch/truth.malloy [--truth-version 0.1.2]

For each candidate question an agent derives the golden the way `eval-import`
says to when nothing arrived with a question: a query, its value, the
entities used, `status: provisional`. It answers with one JSON object, which
this script turns into a case. It never verifies its own golden: another agent
does (verify_goldens.py --promote, which R sample-logs keys runs next).

Where it derives: with the --truth-* flags, on the frozen truth model in
the history package (`optimization`), over REST. The model's text is fetched into the
agent's working directory, and its only shell command is `truth_query.py`,
which runs one query there. Never on the package being optimized: a golden
derived through a model with a flaw would carry the flaw. Without them (a
set with no truth model), through the model server's MCP (`--mcp-url`).

You, the conductor, never read the goldens. This script prints only each
question's id and outcome (`key`, `refusal_key`, `two_readings`, `not_answerable`,
`failed`)
and writes the cases to `<candidates dir>/new_cases.jsonl`, which you append to
the set without opening.

The work stops starting new questions after `--minutes` (default 7), so it
ends inside one turn; run it again in the next turn and it skips every
question already written. A question the data cannot answer, confirmed by two
different queries, becomes a case whose golden is a refusal (`kind:
unanswerable`): naming the gap passes, a figure fails. A question with two
defensible readings gets the golden of a term nobody defines
(golden_rules.undefined_golden): each reading in words, judged by the set's
policy for an unclear question. An unconfirmed "cannot answer", or readings
that name no term, still becomes a case with no golden. A run does not answer
it until it has a verified golden (it is counted as not scorable); it is kept
so the set holds what people asked, and a person can write its golden.

Each case's id is collect_rules.question_id (the one question id), and its
group is collect_rules.split_for: by a hash of the id against the bands of
the set's tier, counted with the new questions. A set under 100 questions
with one group stays one group, so a grown set passes its own audit. A case
keeps its group once given. Each is tagged `from_logs`, which tells the set
audit it has no patterns and that its id is its family.

WRITING THE GOLDENS OF AN EXISTING SET, AGAIN OR FOR THE FIRST TIME

  python3 derive_keys.py --set <set> --rewrite <work folder> --max-usd 30 [--qid Q ...]

One paid call a question, on the model eval.toml's [model] serves. The agent
is given the question, its `givens`, the questions asked before it, the set's
conventions and the model's files, never the golden there is. Its reply goes to the work folder (a held-out question's to
`held-out/` in it, which you do not open) the moment it arrives, and its golden
then goes into the set. A run that stopped at any point goes on from there. It
asks nothing twice, but for a call that gave no golden or one it cut off, and it
leaves a golden it wrote as it is now. A reply counts for the question (with its
givens and what was asked before it), conventions and model it was given: when one of them changed, it asks again. To
ask again for any other reason, name another work folder.

A golden whose value came out the same keeps all it says, with its raw query,
and gains the new query (`modelQuery`), the authority and the definitions. It is
`provisional` until `verify_goldens.py --promote` confirms it. One that came out
different keeps its value too and goes to `needs_review`, with the new one beside
it (the golden's `disagreement`, or `rewrite` in its gold/ record): a script
does not say which is right. A selected question with no golden gets its first
(`first`), `provisional`, under the id and split it has. Its value is written
only when the agent's query, run here, gives it. Then run `import_cases.py --stamp`, since the
goldens may rest on other conventions.
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import contextlib
import fcntl
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile
import threading
import time
from typing import Any, Iterable, Iterator

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import agent_harness  # noqa: E402
import config  # noqa: E402
import confirm_golden  # noqa: E402
import golden_routes  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import publisher_rest  # noqa: E402
from boxes import golden_rules  # noqa: E402
from boxes.collect_rules import GROUPS, LOG_TAG, question_id, split_for  # noqa: E402

TOOLS = ("mcp__publisher__get_context", "mcp__publisher__execute_query",
         "mcp__publisher__compile_model", "Read", "Grep", "Glob")
TRUTH_QUERY = HERE / "truth_query.py"
# The most one derivation may cost under --max-usd, and so what must be left of it to start one.
DERIVE_USD = 1.5


def model_folder(root: pathlib.Path, into: pathlib.Path) -> list[str]:
    """Copy into `into` the model files under `root` and each file their text names that is there (the data a
    source reads), and return their paths. Nothing else of the folder: a test file in it may hold the questions."""
    files = {f.relative_to(root).as_posix(): f for f in config.malloy_files(root)}
    for text in [f.read_text(errors="replace") for f in files.values()]:
        for said in re.findall(r"['\"]([^'\"\n]+)['\"]", text):
            if pathlib.PurePath(said).is_absolute() or ".." in pathlib.PurePath(said).parts:
                continue
            try:
                found = [f for f in (root.glob(said) if re.search(r"[*?\[]", said) else [root / said]) if f.is_file()]
            except (OSError, ValueError, NotImplementedError):
                continue
            files.update({p: f for f in found if config.is_model_file(root, p := f.relative_to(root).as_posix())})
    for path, f in files.items():
        (into / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, into / path)
    return sorted(files)


def not_read(cwd: pathlib.Path, *folders: pathlib.Path | None) -> tuple[str, ...]:
    """Permission rules that keep the agent out of these folders by path (agent_harness.set_denied). Where its own
    folder `cwd` is inside one, everything else in that one is named instead: a rule beats what is allowed."""
    out: list[str] = []
    cwd = cwd.resolve()
    for d in (pathlib.Path(f).resolve() for f in folders if f):
        while d != cwd and d in cwd.parents:
            down = d / cwd.relative_to(d).parts[0]
            out += [f"Read(/{x}/**)" if x.is_dir() else f"Read(/{x})" for x in sorted(d.iterdir()) if x != down]
            d = down
        if d != cwd:
            out.append(f"Read(/{d}/**)")
    return tuple(dict.fromkeys(out))


def model_only(cwd: pathlib.Path, mcp_url: str | None, *folders: pathlib.Path | None) -> dict[str, Any]:
    """How a writer that reads the model is started: it searches, queries and compiles, and reads files in its own
    folder. No shell, no other tool of the model server (get_skill reads a package's own files), and none of `folders`."""
    import read_model
    return {"tools": TOOLS[:3], "cwd": cwd, "builtins": ("Read", "Grep", "Glob"), "blocked": (
        *agent_harness.NO_EDITS, *agent_harness.NO_SHELL, *not_read(cwd, *folders),
        *read_model.mcp_denied(mcp_url, TOOLS[:3]))}


def truth_tools() -> tuple[str, ...]:
    """The truth deriver's tools: read the model text, and run truth_query.py."""
    return ("Read", "Grep", "Glob", f"Bash(python3 {TRUTH_QUERY}:*)")


TRUTH_HOW = """The model is the truth model, whose text is in your working
directory ({files}). You have no Publisher tools. Run each Malloy query, one
at a time, with exactly:

    python3 {script} '<the Malloy query>'

It prints the rows as JSON. Use the source and field names in the model text."""

PROMPT = """You derive the golden for one question people asked of a
Malloy model. Follow {{skills_dir}}/eval-import/reference/deriving-a-golden.md
exactly.

Question: {question}

Answer with ONE JSON object and nothing after it, in one of three shapes:

- A golden: {{"golden": {{"kind": "scalar" | "rows", "value": <see below>,
  "authority": "<who has the authority over the answer: data, model_definition,
  business_definition, attested_value or nobody>", "definitions": [{{"term":
  "<word>", "source": "model" | "attested" | "nobody", "field":
  "<kind:source:name>"}}], "canonicalQuery": "<Malloy>", "status": "provisional"}},
  "expectedEntities": {{"required": ["kind:source:name", ...]}}}}
- Two or more defensible readings, because neither the question nor the model
  defines a term: {{"two_readings": {{"term": "<the undefined word>", "readings":
  [{{"reading": "<one reading, in words>", "value": <as for a golden, where you
  have it>, "query": "<the Malloy that gave it>"}}, ...]}}}}. The question is
  scored: the set's policy for an unclear question decides. Never pick one.
- Not answerable from this model: {{"not_answerable": "<why, one sentence>",
  "missing": "<what the data lacks that the question needs, e.g. the 2019
  season>", "covered": "<what the data does hold instead, e.g. seasons 1950 to
  2017>", "evidence": [{{"query": "<Malloy>", "result": [<the rows it returned,
  as they came; [] for none>]}},
  {{"query": "<a second Malloy query, by another route>", "result": [...]}}]}}.
  Confirm the absence twice, by two different queries you ran (for a period:
  the range the data covers, and a filter to the period asked that returns no
  rows). With two that agree, the case is scored: a refusal that names what
  is missing passes, and a figure fails. Without them it is only counted.

A script runs your query again later, and an agent that did not write the
golden checks it. It is told the question, the query and the value, and nothing
you say about them, so:

- `authority` is `model_definition` for a golden that uses any term, filter or
  measure the model defines, and `definitions` names each one with its field.
  `data` is only for a question none of whose words needs a choice (how many
  rows, the latest date). A word two people could read two ways is not data.
- `value` is exactly what `canonicalQuery` returns. For `scalar`, one row:
  an object mapping its column name to the value, `{{"wins": 91}}`, never a
  bare number. For `rows`, the list of row objects as returned.
- Look for what would make it wrong before you answer: rows a join counts
  twice, a filter value that matches nothing, nulls. If you cannot tell whether
  the value is right, answer {{}}.
- Return only what the question asks for: for "who has the most X", one row
  with the name and the figure, not a top ten. If the answer ties at the
  cut-off, answer `two_readings` with how a tie is broken as the term.

Never write a value you did not get from a query you ran."""


def conventions_text(set_dir: pathlib.Path) -> str:
    """The set's conventions, for the prompt: what the business said a word means, which neither the question nor
    the model holds. The question ids a convention lists are left out: the deriver decides which one applies."""
    kept = [{k: c[k] for k in ("id", "term", "means") if c.get(k)} for c in golden_routes.conventions_told(set_dir)]
    if not kept:
        return ""
    return ("\n\nThe business said what these words mean, and it is settled where one applies to the question. A "
            "golden that uses one has the authority `business_definition`, and names it in `definitions` as "
            '{"term": "<word>", "source": "attested", "convention": "<id>"}:\n\n'
            + json.dumps(kept, indent=1, ensure_ascii=False))


def asked_text(c: dict[str, Any], truth: bool = False) -> str:
    """What was sent with the question, for the prompt: the values the model takes, and the questions asked before
    it. The agent that checks the golden is told the same (confirm_golden.asked_of). The truth model's query script
    (`truth`) sends no value."""
    said = {k: v for k, v in confirm_golden.asked_of(c).items() if v and k != "question"}
    if not said:
        return ""
    how = [*(["`askedAfter`: what the person asked before it, oldest first. The question follows on from them. Answer "
              "the question itself, not them."] if "askedAfter" in said else []),
           *(["`givens`: the values the model was given with the question. " + (
               "The truth model is sent none of them, so where one limits the rows, filter to it in your query."
               if truth else "Send them as `givens` on every execute_query call: without them the model may refuse "
               "the query or give other rows.")] if "givens" in said else [])]
    return "\n\nAsked with the question:\n\n" + json.dumps(said, indent=1, ensure_ascii=False) + "\n\n" + "\n".join(how)


def refusal_golden(got: dict[str, Any]) -> dict[str, Any] | None:
    """The golden for a question the data cannot answer, when two different
    queries confirmed it lacks what was asked: the pass is a refusal that names
    the gap, and a figure is a no_match. `verify_goldens.py --promote` marks it
    verified, as every golden with no value to re-derive is."""
    ev = [e for e in got.get("evidence") or [] if isinstance(e, dict) and str(e.get("query") or "").strip()]
    missing, covered = str(got.get("missing") or "").strip(), str(got.get("covered") or "").strip()
    if len(ev) < 2 or len({e["query"].strip() for e in ev}) < 2 or not missing:
        return None
    holds = f" (it holds {covered})" if covered else ""
    return {"kind": "unanswerable", "status": "provisional", "authority": "data",
            "rubric": {"notes": (f"Correct if it says this data cannot answer the question because it does not "
                       f"hold {missing}{holds}. Naming the range the data does cover is welcome and not "
                       f"required. Wrong if it gives a figure for what is missing, whether made up, "
                       f"taken from outside this data, or computed from something else and presented "
                       f"as the answer.")},
            "evidence": [{"query": str(e["query"]), "result": r if isinstance(r := e.get("result", ""), str) else
                          json.dumps(r, ensure_ascii=False)} for e in ev[:2]]}


def two_readings_golden(said: Any) -> dict[str, Any] | None:
    """The golden for a question whose term nobody defines: every reading the
    deriver named, none picked. None without a term and two readings."""
    said = said if isinstance(said, dict) else {}
    readings = [r for r in said.get("readings") or [] if isinstance(r, dict) and str(r.get("reading") or "").strip()]
    term = str(said.get("term") or "").strip()
    if not term or len(readings) < 2:
        return None
    return golden_rules.undefined_golden([{"term": term, "source": "nobody"}], readings)


def authority_said(g: dict[str, Any]) -> Any:
    """The authority a deriver may claim: a golden that itself names a definition is not settled by the data."""
    from_ = {d.get("source") for d in g.get("definitions") or [] if isinstance(d, dict)}
    if g.get("authority") != "data" or not from_ & {"model", "attested"}:
        return g.get("authority")
    return "business_definition" if "attested" in from_ else "model_definition"


def to_case(c: dict[str, Any], got: dict[str, Any] | None, source: str,
            set_size: int = 0, groups: tuple[str, ...] = ()) -> tuple[dict[str, Any], str]:
    """The case for one picked question. `set_size` is the set's size with
    every new question counted, `groups` the groups it already uses: both
    choose the case's group (collect_rules.split_for)."""
    qid = question_id(c["question"])
    case: dict[str, Any] = {"qid": qid, "question": c["question"], "state": "selected",
                            "split": split_for(qid, set_size, groups), "source": source,
                            "tags": [LOG_TAG], "family": qid, "weight": c.get("asks", 1),
                            **{k: c[k] for k in ("givens", "context") if c.get(k)}}
    if not got:
        return case, "failed"
    if isinstance(got.get("golden"), dict):
        g = dict(got["golden"])
        if g.get("kind") not in ("scalar", "rows"):
            case["sourceNote"] = f"The golden deriver gave kind {g.get('kind')!r}, not scalar or rows"
            return case, "failed"
        if g.get("kind") == "scalar" and not isinstance(g.get("value"), dict):
            # A bare number names no column, so no re-run can check it.
            case["sourceNote"] = "The golden deriver gave a scalar with no column name"
            return case, "failed"
        if g.get("kind") == "rows" and not isinstance(g.get("value"), list):
            case["sourceNote"] = "The golden deriver gave rows with no list of them"
            return case, "failed"
        g["status"] = "provisional"  # verify_goldens.py --promote alone marks a golden verified
        g["authority"] = authority_said(g)
        case["golden"] = g
        if isinstance(got.get("expectedEntities"), dict):
            case["expectedEntities"] = got["expectedEntities"]
        return case, "key"
    if got.get("two_readings"):
        golden = two_readings_golden(got["two_readings"])
        if not golden:
            case["sourceNote"] = "The golden deriver gave two readings, and no term or fewer than two in words"
            return case, "failed"
        case["golden"] = golden
        return case, "two_readings"
    if got.get("not_answerable"):
        case["sourceNote"] = "Not answerable from the model: " + str(got["not_answerable"])
        golden = refusal_golden(got)
        if golden:
            case["golden"] = golden
            return case, "refusal_key"
        return case, "not_answerable"
    return case, "failed"


class TruthMissing(SystemExit):
    """The truth model is not in the version of the package read."""


def fetch_truth(a, into: pathlib.Path) -> list[str]:
    """The truth model's text, from the Publisher that serves it, into `into`.
    Every model in the truth model's folder comes too: it may import them.
    Read from the pinned version (`--truth-version`) when one is named."""
    import urllib.error
    version = getattr(a, "truth_version", None)
    which = f"version {version}" if version else "its latest version"
    pin = ("Fix: name the version that holds it as `version = \"<v>\"` under [truth] in the set's "
           "eval.toml (or --truth-version). A version whose search index failed to build is served "
           "but never made latest, so the newest one may need naming.")
    folder = a.truth_model.rsplit("/", 1)[0] + "/" if "/" in a.truth_model else ""
    served: list[str] = []
    try:
        served = publisher_rest.model_paths(a.truth_url, a.truth_environment, a.truth_package, version)
        wanted = [a.truth_model] + [p for p in served if p != a.truth_model and p.startswith(folder)]
        models = publisher_rest.package_models(a.truth_url, a.truth_environment, a.truth_package, wanted,
                                               version=version)
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")[:200]
        raise TruthMissing(f"Cannot read the truth model {a.truth_model} from {a.truth_package} "
                           f"({which}) at {a.truth_url}: HTTP {exc.code} {body}. Its model list names "
                           f"{', '.join(served) or 'nothing'}. {pin}")
    if not models.get(a.truth_model, "").strip():
        raise TruthMissing(f"{a.truth_package} ({which}) has no text for {a.truth_model}. A server leaves "
                           f"out the text of an unlisted file that imports another: write the truth model as one "
                           f"file. {pin}")
    for path, text in models.items():
        dest = into / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text)
    return list(models)


def unparsed_json(target_texts: list[str], truth_texts: list[str]) -> list[str]:
    """The JSON columns the target model parses that the truth model never
    does. The truth server refuses JSON functions in an ad-hoc query, so a
    golden that needs one of these cannot be derived there: each such
    derivation spends a model call and fails. Matched by column name."""
    import init_truth_package as itp
    target = {col.split(".")[-1].lower() for t in target_texts for _, col, _ in itp.json_columns(t)}
    truth = {col.split(".")[-1].lower() for t in truth_texts for _, col, _ in itp.json_columns(t)}
    return sorted(target - truth)


def target_folder(a) -> pathlib.Path | None:
    """The target model's folder: [model] repo in the set's eval.toml, else --target-dir; None when neither names one."""
    root = None
    try:
        repo = config.load(a.set_dir).get("model", "repo")
        root = pathlib.Path(repo) if repo else None
    except Exception:  # noqa: BLE001 -- no eval.toml: fall back to the flag
        root = None
    root = root or a.target_dir
    return pathlib.Path(root) if root and pathlib.Path(root).is_dir() else None


def target_texts(a) -> list[str]:
    root = target_folder(a)
    return [f.read_text(errors="replace") for f in config.malloy_files(root)] if root else []


# How a golden may write what a query gives as a date or a number: the Malloy for it, and the same in Python.
AS_WRITTEN: tuple[tuple[str, Any], ...] = (
    ("`{0}`", lambda v: v),
    ("cast(`{0}`::date as string)", lambda v: str(v)[:10]),                # 2024-01-31
    ("substr(cast(`{0}`::date as string), 1, 7)", lambda v: str(v)[:7]),   # 2024-01
    ("concat(substr(cast(`{0}` as string), 1, 4), '-', substr(cast(`{0}` + 1 as string), 3, 2))",   # 2023-24
     lambda v: f"{v}-{str(v + 1)[2:]}" if isinstance(v, int) else v))


def as_golden_names(query: str, new: list[dict[str, Any]], old: list[dict[str, Any]],
                    of: Iterable[str] | None = None) -> str | None:
    """`query` giving the golden's rows (`old`) under the golden's column names, or None when what it gave (`new`)
    is something else. Column names, the order of the rows and how a date is written are how a query was written,
    not what it found: a last stage sets them, and whoever calls this runs it.

    Only the columns `of` hold the answer (default: every one). One the query gave beside them is not looked at,
    since a golden of 7 would match any 7 there. A column of the golden's own name is that one, or none."""
    same = golden_rules.close_enough
    names = [k for k in (old[0] if old else {}) if k not in golden_rules.NOT_AN_ANSWER]
    if not names or len(new) != len(old):
        return None
    answer = [c for c in (new[0] if of is None else of) if c in new[0]]
    free, cols = [c for c in answer if c not in names], {}
    for k in names:
        cols[k] = next(((c, how, as_) for how, as_ in AS_WRITTEN for c in ([k] if k in answer else free)
                        if all(any(same(o.get(k), as_(n.get(c))) for n in new) for o in old)), None)
        if cols[k] and cols[k][0] in free:
            free.remove(cols[k][0])
    left = list(new)
    for o in old:
        hit = next((n for n in left if all(c and same(o.get(k), c[2](n.get(c[0]))) for k, c in cols.items())), None)
        if hit is None:
            return None
        left.remove(hit)
    if all(same(o.get(k), n.get(k)) for o, n in zip(old, new) for k in names):
        return query
    # The first column the golden's rows are in the order of, so that the last stage keeps it.
    order = next((f"; order_by: `{k}`{way}" for k in names if len(old) > 1 and None not in [o.get(k) for o in old]
                  for way in ("", " desc") if all((x[k] > y[k]) if way else (x[k] < y[k]) for x, y in zip(old, old[1:]))), "")
    return f"{query.rstrip()}\n-> {{ select: {', '.join(f'`{k}` is {c[1].format(c[0])}' for k, c in cols.items())}{order} }}"


def first_golden(case: dict[str, Any], new: dict[str, Any] | None, server: Any) -> tuple[dict[str, Any] | None, str]:
    """(the golden of a question that has none, "first" | "failed"). A value is written only when the agent's query,
    run here, gives it. The query is on the model, so it is the golden's `modelQuery`, as every such query is."""
    if not new or new.get("value") is None:   # a refusal or two readings hold none
        return (new, "first") if new and new.get("kind") not in ("scalar", "rows") else (None, "failed")
    wrote = str(new.get("canonicalQuery"))
    got = golden_routes.send(server, golden_routes.route_path(server), wrote, case.get("givens"))
    said = new["value"] if isinstance(new["value"], list) else [new["value"]]
    query = None
    if publisher_rest.outcome(got) in confirm_golden.USABLE:
        # No rows, as it said, name no column to compare.
        query = as_golden_names(wrote, got["rows"], said) if said or got["rows"] else wrote
    if not query:
        return None, "failed"
    return {**{k: v for k, v in new.items() if k != "canonicalQuery"}, "modelQuery": query}, "first"


def rewritten(case: dict[str, Any], new: dict[str, Any] | None, set_dir: pathlib.Path, server: Any
              ) -> tuple[dict[str, Any] | None, str]:
    """(the case's golden once it was written again, "same" | "differs" | "failed"). `new`: the golden the agent
    wrote. Its query is run here, and what it gives is compared, not what the agent said it gave. "first" for a
    question that had no golden (first_golden)."""
    old = case.get("golden")
    if not old:
        return first_golden(case, new, server)
    keep = {k: v for k, v in old.items() if k not in ("verifiedBy", "needsReviewBecause", "disagreement", "modelQuery")}
    if not new:
        return old, "failed"
    if new["kind"] == old.get("kind") == "unanswerable":
        return {**keep, "status": "provisional", "authority": new["authority"], "evidence": new["evidence"]}, "same"
    try:
        value = golden_rows.key_value(old, set_dir, case["qid"])
    except golden_rows.GoldenRowsError:   # its words name the question, which may be held out
        return old, "failed"
    if new.get("value") is None or value is None:
        return {**keep, "status": "needs_review", "needsReviewBecause": golden_rules.UNCHECKED}, "differs"

    def ask(q: str) -> dict[str, Any]:
        return golden_routes.send(server, golden_routes.route_path(server), q, case.get("givens"))
    wrote = str(new.get("canonicalQuery"))
    got = ask(wrote)
    if publisher_rest.outcome(got) not in confirm_golden.USABLE:
        return old, "failed"
    said = new["value"] if isinstance(new["value"], list) else [new["value"]]
    query = as_golden_names(wrote, got["rows"], value if isinstance(value, list) else [value],
                            list(dict.fromkeys(k for r in said if isinstance(r, dict) for k in r)))
    if query and confirm_golden.gives_value(case, set_dir, ask(query)):
        return {**keep, "status": "provisional", "modelQuery": query, "authority": new["authority"],
                "definitions": new.get("definitions") or []}, "same"
    shown = got["rows"] if len(got["rows"]) <= golden_routes.VALUE_ROWS else got["rows"][:golden_rules.MODEL_VALUE_SHOWN]
    return golden_rules.mark_disagreed(keep, wrote, at=golden_routes.now(), cut=len(shown) < len(got["rows"]),
                                       model_value=shown), "differs"


@contextlib.contextmanager
def only_one(folder: pathlib.Path) -> Iterator[None]:
    """Hold a folder while its questions are paid for. It ends with the process, however that ends."""
    fd = os.open(folder, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    except BlockingIOError:
        raise SystemExit(f"Refused: another --rewrite is at work on {folder}. Wait for it to end.") from None
    finally:
        os.close(fd)


def same_but_when(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether two goldens say the same, whenever a disagreement in them was written down."""
    a, b = ({**g, "disagreement": {**(g.get("disagreement") or {}), "at": ""}} for g in (a, b))
    return a == b


def holds_first(golden: dict[str, Any] | None, new: dict[str, Any] | None) -> bool:
    """Whether a question's golden is the one this reply gave it, read from the two texts: the data may have moved
    since. What confirms it later (`status` and beside it) is not looked at."""
    query = str((new or {}).get("canonicalQuery") or "").rstrip()
    return bool(golden and new) and all(golden.get(k) == v for k, v in new.items() if k not in ("canonicalQuery", "status")) \
        and str(golden.get("modelQuery") or "").startswith(query)


def put_golden(set_dir: pathlib.Path, qid: str, reply: dict[str, Any], is_for: Any, server: Any) -> str:
    """Write the golden of one reply into the set as the set is now: "same" | "differs" | "first" | "failed" |
    "changed" (the question or the conventions are no longer those the reply is for, `is_for`). Run twice, it changes
    nothing."""
    new = reply["golden"]
    while True:
        case = golden_routes.cases_by_qid(set_dir).get(qid)
        if not case or not is_for(case):
            return "changed"
        if reply.get("first") and holds_first(case.get("golden"), new):
            return "first"   # written before a stop
        golden, what = rewritten(case, new, set_dir, server)
        if what == "failed" or what != "first" and same_but_when(golden, case["golden"]):
            return what
        now = golden_routes.cases_by_qid(set_dir).get(qid)
        if now == case:   # else it was edited while the queries ran
            break
    if what == "first":
        # The question keeps its id, its split and all else it has, the fields a person said it needs among them.
        ledger.rewrite_goldens(set_dir, {qid: {**case, "golden": golden, "goldenRevision": 1, **(
            {"expectedEntities": reply["expectedEntities"]} if reply.get("expectedEntities") and not case.get("expectedEntities") else {})}})
        return what
    if what == "differs":   # what a person reads to decide
        ledger.write_gold_record(set_dir, qid, rewrite=new)
    golden_routes.rewrite_cases(set_dir, {qid: golden}, revised=golden_rules.fixed_part(
        {**case, "golden": golden}) != golden_rules.fixed_part(case))
    return what


def kept_reply(f: pathlib.Path) -> dict[str, Any]:
    """One reply of the work folder. A damaged one is refused: it holds what a paid call said, and what it cost. A
    held-out question's file is not named, since its name is the question's id."""
    try:
        got = json.loads(f.read_text())
    except ValueError:
        got = None
    if isinstance(got, dict) and isinstance(got.get("spentUsd"), (int, float)):
        return got
    held = f.parent.name == ledger.SEALED
    raise SystemExit(f"Refused before any call: {f'a held-out reply in {f.parent}' if held else f} is damaged: it is not "
                     f"a whole reply.\nFix: restore it from a backup. With no copy of it, delete it: its question is "
                     f"asked again, a new paid call, and what the lost reply cost is no longer counted in --max-usd")


def rewrite(a: argparse.Namespace) -> int:
    """--rewrite: each golden of the set written again, or for the first time (the module's text says how). A question's reply is one file in
    the work folder: `spentUsd` for every call it took, `for` what the reply was given, and `written` once its golden
    is in the set. A call is there at its full limit before it is made, so one that a kill cuts off is counted."""
    set_dir, work, deadline = a.set_dir.resolve(), a.rewrite, time.monotonic() + a.minutes * 60
    conventions = conventions_text(set_dir)
    server = golden_routes.Server(set_dir)
    pinned = golden_routes.pin_server(server)
    chosen = [c for c in golden_routes.cases_by_qid(set_dir).values()
              if (c.get("golden") or (c.get("state") or "selected") == "selected")
              and (not a.qid or c["qid"] in a.qid)]
    if unknown := set(a.qid or []) - {c["qid"] for c in chosen}:
        raise SystemExit(f"Refused: {', '.join(sorted(unknown))} is no selected question of {set_dir}.")
    files, partial = publisher_rest.served_model_files(server.publisher, server.environment, server.package)
    if partial:
        raise SystemExit(f"Refused: {partial}")
    held = {c["qid"] for c in chosen if ledger.is_held_out(c)}
    model = golden_routes.values.sha(files)
    # The model's files and nothing else: beside them in the repository are the goldens there are.
    cwd = work / "model" / model
    for name, text in files.items():
        (cwd / name).parent.mkdir(parents=True, exist_ok=True)
        (cwd / name).write_text(text)
    mcp_url = a.mcp_url or config.load(set_dir).model_mcp_url()
    reads = model_only(cwd, mcp_url, set_dir, server.repo)

    def given(c: dict[str, Any], said: str) -> str:
        return golden_routes.values.sha({"asked": confirm_golden.asked_of(c), "conventions": said,
                                         "model": pinned or model})

    def file(qid: str) -> pathlib.Path:
        return work / (ledger.SEALED if qid in held else "replies") / f"{qid}.json"
    for name in ("replies", ledger.SEALED):
        (work / name).mkdir(exist_ok=True)
    kept = {f: kept_reply(f)
            for name in ("replies", ledger.SEALED) for f in (work / name).glob("[!.]*.json")}
    # What was paid, and what the calls now running may cost. A call that said no cost counts at its limit.
    counted, counting = sum(r["spentUsd"] for r in kept.values()), threading.Lock()

    def ask(c: dict[str, Any]) -> dict[str, Any] | None:
        """The question's reply: the one kept, or a paid call's. None when there is no time or money for the call."""
        nonlocal counted
        f = file(c["qid"])
        had, sha = kept.get(f) or {}, given(c, conventions)
        if had.get("golden") and had.get("for") == sha:
            return had
        with counting:
            if time.monotonic() > deadline or a.max_usd is not None and counted + DERIVE_USD > a.max_usd:
                return None
            counted += DERIVE_USD
        got = {"qid": c["qid"], "for": sha, "spentUsd": had.get("spentUsd", 0) + DERIVE_USD, "outcome": "failed"}
        ledger.write_whole(f, json.dumps(got) + "\n")
        r = agent_harness.spawn_agent(
            PROMPT.format(question=c["question"]) + asked_text(c) + conventions, skills=[], files=agent_harness.role_files("deriver"),
            skills_root=agent_harness.skills_roots(), model=a.model,
            mcp_url=mcp_url, turns=30, timeout=max(60, int(deadline - time.monotonic()) + 120), **reads,
            **({"max_usd": DERIVE_USD, "estimate_usd": DERIVE_USD} if a.max_usd is not None else {}))
        case, outcome = to_case({"question": c["question"]}, agent_harness.last_json_object(r.text or ""), "")
        cost = r.cost_usd if isinstance(r.cost_usd, (int, float)) else None
        got.update(outcome=outcome, costUsd=cost, golden=case.get("golden"), note=case.get("sourceNote"),
                   first=not c.get("golden"), expectedEntities=case.get("expectedEntities"),
                   spentUsd=got["spentUsd"] + (0 if cost is None else cost - DERIVE_USD))
        ledger.write_whole(f, json.dumps(got, ensure_ascii=False) + "\n")
        with counting:
            counted += got["spentUsd"] - had.get("spentUsd", 0) - DERIVE_USD
        return got

    came: dict[str, list[str]] = {}
    pool = futures.ThreadPoolExecutor(max_workers=max(1, a.parallel))
    try:
        asked = {pool.submit(ask, c): c for c in chosen}
        for done in futures.as_completed(asked):
            c, got = asked[done], done.result()
            if got is None:
                what = "not asked"
            elif got.get("written"):
                what = "written before"
            else:
                def still(now: dict[str, Any], sha: str = got["for"]) -> bool:
                    return given(now, conventions_text(set_dir)) == sha
                what = put_golden(set_dir, c["qid"], got, still, server) if got.get("golden") else "failed"
                if what in ("same", "differs", "first"):
                    ledger.write_whole(file(c["qid"]), json.dumps({**got, "written": what}, ensure_ascii=False) + "\n")
                if c["qid"] not in held:   # what a held-out question came to is never beside its id
                    print(f"{c['qid']}  {got['outcome']:<14} {what:<8} {money(got.get('costUsd'))}", flush=True)
            came.setdefault(what, []).append(c["qid"])
    finally:   # a stop starts no more calls, and keeps the replies of those it waits for
        pool.shutdown(wait=True, cancel_futures=True)
    for what in ("first", "same", "differs", "failed", "changed", "written before", "not asked"):
        if of := came.get(what):   # an id and one word of it, and never a value
            which = "" if what in ("same", "written before") else f" ({golden_routes.named(of, held)})"
            print(f"{what}: {len(of)}{which}")
    print(f"# {money(round(counted, 4))} in all for the replies in {work}", file=sys.stderr)
    if came.get("changed") or came.get("not asked"):
        print("Run it again for those not asked, and those whose question or conventions changed while it ran, with more "
              "--minutes or --max-usd if one ran out")
        return 3
    return 0


def money(usd: float | None) -> str:
    return "cost unknown" if usd is None else f"${usd:.2f}"


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--candidates", type=pathlib.Path)
    what.add_argument("--rewrite", type=pathlib.Path, metavar="WORK",
                      help="write the goldens of the set's own questions, again or for the first time; the replies "
                      "are kept in this folder")
    ap.add_argument("--qid", action="append", help="with --rewrite: only this question (repeatable)")
    ap.add_argument("--max-usd", type=float, help=f"with --rewrite: start no call that could take the total past this, "
                    f"what the work folder's replies cost included. Each call stops at ${DERIVE_USD:.2f}")
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--target-dir", type=pathlib.Path, default=None,
                    help="the model's directory, when eval.toml has no [model] repo: the agent gets a copy of "
                         "its model files and the files they name")
    ap.add_argument("--truth-url", default=None, help="the Publisher serving the truth model "
                    "(the truth server, or your host's address)")
    ap.add_argument("--truth-environment", default=None)
    ap.add_argument("--truth-package", default=None, help="the package holding it: the history package, optimization")
    ap.add_argument("--truth-model", default="truth.malloy", help="its path in that package")
    ap.add_argument("--truth-version", default=None,
                    help="the published version of that package to read (default: latest)")
    ap.add_argument("--source", help="where the questions came from, e.g. the log window")
    ap.add_argument("--mcp-url", default=None, help="default: http://127.0.0.1:4040/mcp, and with --rewrite the "
                    "server [model] names in eval.toml")
    ap.add_argument("--model", default="opus")
    ap.add_argument("--parallel", type=int, default=6)
    ap.add_argument("--minutes", type=float, default=7)
    ap.add_argument("--allow-unparsed-json", action="store_true",
                    help="derive even when the target parses a JSON column the truth model does not")
    a = ap.parse_args(argv)
    if a.rewrite:
        if a.truth_url or a.target_dir:
            ap.error("--rewrite writes on the model eval.toml's [model] serves: leave out --truth-* and --target-dir")
        a.rewrite.mkdir(parents=True, exist_ok=True)
        with only_one(a.set_dir), only_one(a.rewrite):
            return rewrite(a)
    if a.qid or a.max_usd is not None or not a.source:
        ap.error("--candidates needs --source, and takes no --qid or --max-usd")

    out = a.candidates.parent / "new_cases.jsonl"
    done = {json.loads(l)["qid"] for l in out.read_text().splitlines() if l.strip()} if out.is_file() else set()
    have = [json.loads(l) for l in (a.set_dir / "cases.jsonl").read_text().splitlines()
            if l.strip()] if (a.set_dir / "cases.jsonl").is_file() else []
    # A question already in the set is matched by its id and by the id of its
    # text, so the same question cannot enter twice under two ids.
    in_set = {c.get("qid") for c in have} | {question_id(c.get("question") or "") for c in have}
    todo = [c for c in (json.loads(l) for l in a.candidates.read_text().splitlines() if l.strip())
            if question_id(c["question"]) not in done | in_set]
    measured = [c for c in have if (c.get("state") or "selected") == "selected"]
    set_size = len(measured) + len(done) + len(todo)
    groups = tuple(g for g in GROUPS if any(c.get("split") == g for c in measured))
    deadline = time.monotonic() + a.minutes * 60
    truth = bool(a.truth_url)
    if truth:
        if not (a.truth_environment and a.truth_package):
            ap.error("--truth-url needs --truth-environment and --truth-package")
        cwd = a.candidates.parent / "truth-model"
        files = fetch_truth(a, cwd)
        missing = unparsed_json(target_texts(a), [(cwd / f).read_text() for f in files])
        if missing and not a.allow_unparsed_json:
            raise SystemExit(
                f"Refused: the target model parses the JSON column(s) {', '.join(missing)}, and the truth "
                f"model {a.truth_model} parses none of them. The truth server refuses JSON functions "
                f"(json_value! and the like) in an ad-hoc query, so a golden that needs one fails, one model "
                f"call each.\nFix: add a JSON-path dimension to the truth model for each path the goldens "
                f"need (init_truth_package.py prints one per parse), reload it, then derive again; or pass "
                f"--allow-unparsed-json if no question needs them.")
        os.environ.update(EVAL_TRUTH_URL=a.truth_url, EVAL_TRUTH_ENVIRONMENT=a.truth_environment,
                          EVAL_TRUTH_PACKAGE=a.truth_package, EVAL_TRUTH_MODEL=a.truth_model)
        if a.truth_version:
            os.environ["EVAL_TRUTH_VERSION"] = a.truth_version
        else:
            os.environ.pop("EVAL_TRUTH_VERSION", None)
        how = TRUTH_HOW.format(files=", ".join(files), script=TRUTH_QUERY)
        print(f"# deriving on {a.truth_package}/{a.truth_model} "
              f"({'version ' + a.truth_version if a.truth_version else 'latest'}) at {a.truth_url}",
              file=sys.stderr)
    else:
        scratch = tempfile.TemporaryDirectory(prefix="golden-writer-")   # removed when this command ends
        cwd, how = pathlib.Path(scratch.name), ""
        root = target_folder(a)
        print(f"# the writer reads {len(model_folder(root, cwd))} file(s) of {root}: the model's, and those they name"
              if root else "# no folder holds the model ([model] repo, --target-dir): the writer reads it from the server",
              file=sys.stderr)
        a.mcp_url = a.mcp_url or "http://127.0.0.1:4040/mcp"
        print(f"# no truth model: deriving through {a.mcp_url}; each golden will rest on the model only",
              file=sys.stderr)

    conventions = conventions_text(a.set_dir)
    # The set, the package's own files, and the goldens this command wrote.
    apart = (a.set_dir, target_folder(a), a.candidates.parent)
    reads = {"tools": truth_tools(), "cwd": cwd, "blocked": (*agent_harness.NO_EDITS, *not_read(cwd, *apart))} \
        if truth else model_only(cwd, a.mcp_url, *apart)
    reads["blocked"] += (f"Read(/{(a.candidates.parent / 'new_cases.jsonl').resolve()})",)

    def derive(c: dict[str, Any]) -> tuple[dict[str, Any], str] | None:
        if time.monotonic() > deadline:
            return None
        r = agent_harness.spawn_agent(
            PROMPT.format(question=c["question"]) + asked_text(c, truth) + conventions + ("\n\n" + how if how else ""),
            skills=[], files=agent_harness.role_files("deriver"),
            skills_root=agent_harness.skills_roots(), model=a.model,
            mcp_url=None if truth else a.mcp_url, turns=30, **reads,
            timeout=max(60, int(deadline - time.monotonic()) + 120))
        case, outcome = to_case(c, agent_harness.last_json_object(r.text or ""), a.source, set_size, groups)
        # What deriving it cost, kept with the case as provenance.
        cost = getattr(r, "cost_usd", None)
        case["deriveCostUsd"] = round(cost, 4) if isinstance(cost, (int, float)) else None
        if getattr(r, "cost_estimated_usd", 0):
            case["deriveCostEstimatedUsd"] = round(r.cost_estimated_usd, 4)
        return case, outcome

    counts: dict[str, int] = {}
    spent: list[float] = []
    unknown = held_n = 0
    written = ledger.read_jsonl(out) if out.is_file() else []
    ledger.write_events(out, written)
    with futures.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as pool:
        for ended in futures.as_completed([pool.submit(derive, c) for c in todo]):
            res = ended.result()
            if res is None:
                counts["not_started"] = counts.get("not_started", 0) + 1
                continue
            case, outcome = res
            written.append(case)
            ledger.write_events(out, written)   # each as it arrives, whole: a kill loses no reply that was paid for
            counts[outcome] = counts.get(outcome, 0) + 1
            cost = case.get("deriveCostUsd")
            if cost is None:
                unknown += 1
            else:
                spent.append(cost)
            if ledger.is_held_out(case):
                held_n += 1   # counted below: what a held-out question came to is never beside its id
            else:
                print(f"{case['qid']}  {case['split']:<8} {outcome:<14} {money(cost)}")
    if held_n:
        print(f"{held_n} held out: their goldens are sealed when they join the set")
    total = round(sum(spent), 4) if spent else None
    print(f"# derived {sum(counts.values())} question(s): {money(total)} in all"
          + (f" ({unknown} with no cost reported)" if unknown else ""), file=sys.stderr)
    print(json.dumps({"written_to": str(out), **counts, "cost_usd": total,
                      "cost_unreported": unknown}))
    return 0 if not counts.get("not_started") else 3


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
