#!/usr/bin/env python3
"""Verify a golden with a value: an agent that did not write it checks it. Stdlib only.

  python3 ../../eval-answer/scripts/verify_goldens.py --set <set> --promote   # what runs this, for every golden
  python3 confirm_golden.py query '<one Malloy query>'                        # the agent's only query tool

The one way a golden with a value becomes `verified`. A query gives its value now, in every column, on the served
model a person let in or, where that model has no query for it, on the raw data. Then another agent checks it, and
this script runs every check again before it believes the reply (`golden_rules.confirm_outcome` is the rule).

The agent is given the question, the value, the query and the model's files. It is never given what the writer
reasoned: no rubric, note or commit. It picks its own checks. Each is a query it ran through `query`, which keeps
the rows, and one sentence on what they show.

No raw data is needed. Where there is some and it gives another value than the model, no agent is asked: the golden
goes to a person with both values. What a golden rests on is kept with it (the model only, raw data only, or both).

What was found is kept in the question's derivation record (`gold/<qid>.json`, `confirmation`). The lines for a
reader (`outcome_lines`) hold question ids and counts, and no value; held-out questions are counted and never named.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import shutil
import sys
import tempfile
import time
import types
from typing import Any, Callable, NamedTuple

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))

import config  # noqa: E402
import golden_routes  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import publisher_rest  # noqa: E402
import verify_goldens  # noqa: E402
from boxes import golden_rules  # noqa: E402

HERE = pathlib.Path(__file__).resolve()
TARGET_FILE = "query.json"   # in the agent's folder: where `query` sends
RAN_DIR = "ran"              # in the agent's folder: one file per query it ran, with its rows
MAX_ROWS = 200
USABLE = (publisher_rest.ROWS, publisher_rest.EMPTY)
# What one call may cost, and what one that reports no cost is counted at.
CALL_USD = 1.0

PROMPT = """Someone wrote this answer to a question about data. Find out whether it is right. You did not write
it, and nobody will tell you how it was reached.

Follow {skills_dir}/malloy-analysis/SKILL.md for how to work and what goes wrong, and malloy-queries beside it for
Malloy. You have no get_context: the model is in the files under model/ in your folder. Read the ones the query
uses, and what their fields and joins are built on.

Run a query on that model with this command, exactly as written, from your folder:

  {command} '<one Malloy query>'

It prints a check number and the rows. A result over {max_rows} rows is cut and cannot be a check, so aggregate.
You may define a source or a field inside the query. You cannot read a table the model does not declare.

Decide two things. Does the query answer the question as it is asked? Is the value right for this data? The query
gives this value now, so running it again shows nothing. Choose your own checks for what could make this answer
wrong: rows a join counts twice, duplicate rows, nulls, how a filter's value is spelled in the data, what a distinct
count counts, the dates covered, whether the parts add up to the total. Try to prove the answer wrong before you
accept it.

Then reply with one JSON object and nothing after it:

  {{"verdict": "confirmed" | "wrong" | "cannot_tell",
    "why": "<one or two sentences; for wrong, what is wrong and what the right answer is>",
    "missing": "<for cannot_tell: what is missing, or what a person must decide>",
    "checks": [{{"n": <the check number>, "shows": "<one sentence: what its rows show>"}}],
    "modelFinding": {{"field": "<source.field>", "what": "<what is wrong with it>"}}}}

- confirmed and wrong each need at least one check. List only checks your verdict rests on. Each is run again.
- wrong is for an answer the data shows to be wrong. If the question has two fair readings and this answer takes one
  of them, or a word's meaning is not written down, that is cannot_tell.
- A definition the model or the list below states is settled, even if you would define it another way.
- modelFinding is for a mistake in the model itself, whatever your verdict. Leave it out when there is none.

{item}
"""


def bare_query(q: Any) -> str:
    """A query without its comments and `#` lines, which may hold what its writer reasoned. Text in quotes stays."""
    kept = re.sub(r"""('(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*"|`[^`\n]*`)|/\*.*?\*/|(?://|--)[^\n]*|^[ \t]*\#[^\n]*""",
                  lambda m: m.group(1) or "", str(q or ""), flags=re.S | re.M)
    return "\n".join(line.rstrip() for line in kept.splitlines() if line.strip())


# ---------------------------------------------------------------- the agent's query command

def run_query(query: str, folder: pathlib.Path) -> int:
    """Run one query for the agent, keep it with its rows in `folder`, and print its number and rows."""
    at = next((d for d in (folder, *folder.parents) if (d / TARGET_FILE).is_file()), None)
    if at is None or not query.strip():
        print(f"Refused: no {TARGET_FILE} here, or an empty query. Fix: run this from your own folder with one query.")
        return 2
    t = json.loads((at / TARGET_FILE).read_text())
    got = publisher_rest.timed_query(t["publisher"], t["environment"], t["package"], t["path"], query, timeout=120,
                                     **{k: t[k] for k in ("givens", "version") if t.get(k)})
    rows, what = got.get("rows") or [], publisher_rest.outcome(got)
    if what == publisher_rest.ROWS and len(rows) > MAX_ROWS:
        what = publisher_rest.CUT
    (at / RAN_DIR).mkdir(exist_ok=True)
    n = 1
    while True:   # two queries sent at once take two numbers
        try:
            with (at / RAN_DIR / f"{n}.json").open("x") as f:
                json.dump({"query": query, "outcome": what, "rows": rows[:MAX_ROWS]}, f, default=str)
            break
        except FileExistsError:
            n += 1
    if got.get("error"):
        print(got["error"])
        return 1
    print(f"check {n}: {len(rows)} row(s)" + (", cut, so this cannot be a check" if what == publisher_rest.CUT else ""))
    print(json.dumps(rows[:MAX_ROWS], default=str))
    return 0


# ---------------------------------------------------------------- asking the agent

SPAWN: Callable[..., Any] | None = None   # the agent, replaced in tests


def ask_agent(item: dict[str, Any], server: Any, files: dict[str, str], *, givens: Any = None, model: str = "opus",
              max_usd: float = CALL_USD, timeout: int = 900, retries: int = 2,
              transcript: pathlib.Path | None = None) -> dict[str, Any]:
    """Ask about one golden: {"reply", "ran" ({number: the query, its outcome and rows}), "costUsd", "seconds",
    "error"}. `item` is all it is told of the golden, and `files` the model's files. Its folder holds a golden's
    value, so it is deleted."""
    import agent_harness
    work = pathlib.Path(tempfile.mkdtemp(prefix="confirm-"))
    try:
        for name, text in files.items():
            f = work / "model" / name
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(text)
        (work / TARGET_FILE).write_text(json.dumps({
            "publisher": server.publisher, "environment": server.environment, "package": server.package,
            "path": golden_routes.route_path(server), "givens": publisher_rest.as_givens(givens),
            "version": getattr(server, "version", None)}))
        command = f"python3 {HERE} query"
        r = (SPAWN or agent_harness.spawn_agent)(
            PROMPT.format(skills_dir=agent_harness.SKILLS_DIR, command=command, max_rows=MAX_ROWS,
                          item=json.dumps(item, indent=1, ensure_ascii=False, default=str)),
            skills=[], files=agent_harness.role_files("confirmer"), skills_root=agent_harness.skills_roots(),
            model=model, mcp_url=None, tools=("Read", "Grep", "Glob", f"Bash({command}:*)"),
            builtins=("Read", "Grep", "Glob", "Bash"), blocked=agent_harness.NO_EDITS, cwd=work, turns=40,
            timeout=timeout, retries=retries, save_transcript=transcript, estimate_usd=max_usd, max_usd=max_usd)
        ran = {int(f.stem): json.loads(f.read_text()) for f in (work / RAN_DIR).glob("*.json")}
        return {"reply": agent_harness.last_json_object(getattr(r, "text", "") or ""), "ran": ran,
                "costUsd": getattr(r, "cost_usd", None), "seconds": getattr(r, "wall_seconds", None),
                "error": getattr(r, "error", None)}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def same_text(one: str, other: str) -> bool:
    """Whether two queries are one, comments and spacing aside."""
    return bare_query(one).split() == bare_query(other).split()


def recheck(reply: dict[str, Any] | None, ran: dict[int, dict[str, Any]], golden_query: str,
            send: Callable[[str], dict[str, Any]]) -> list[dict[str, Any]]:
    """The reply's checks, each run again: [{"query", "shows", "rows", "again"}], `again` being a CHECK_ word. One
    that cites no query the agent ran, says nothing, gave no usable rows, or is the golden's own query is no check."""
    out = []
    listed = reply.get("checks") if isinstance(reply, dict) else None
    for c in listed if isinstance(listed, list) else []:
        n = str(c.get("n")) if isinstance(c, dict) else ""
        was = ran.get(int(n)) if n.isdecimal() else None
        if not was or not str(c.get("shows") or "").strip() or was["outcome"] not in USABLE \
                or same_text(golden_query, was["query"]):
            continue
        got = send(was["query"])
        again = (golden_rules.CHECK_UNKNOWN if publisher_rest.outcome(got) not in USABLE else
                 golden_rules.CHECK_HOLDS if golden_rules.rows_disagreement(was["rows"], got["rows"]) is None else
                 golden_rules.CHECK_CHANGED)
        out.append({"query": was["query"], "shows": str(c["shows"]).strip(), "rows": was["rows"], "again": again})
    return out


# ---------------------------------------------------------------- one golden

def gives_value(case: dict[str, Any], set_dir: pathlib.Path, got: dict[str, Any]) -> bool | None:
    """Whether an answer is the golden's value: every column it states, and no row more. None when unusable."""
    if publisher_rest.outcome(got) not in USABLE:
        return None
    want = golden_rows.key_value(case["golden"], set_dir, case["qid"])
    return (len(got["rows"]) == (len(want) if isinstance(want, list) else 1)
            and verify_goldens.value_against(case, got["rows"], set_dir, every_column=True)[0] == "ok")


def model_query(case: dict[str, Any], set_dir: pathlib.Path,
                send: Callable[[str], dict[str, Any]]) -> tuple[str | None, str, dict[str, Any]]:
    """(the golden's query that gives its value on the model served, "", what it gave), or (None, a CONFIRM_OUTCOMES
    word, {"query", "rows"} of one that gives another value). A route stored on an older model version counts: it is
    run now, on this one. One written for another reading of the rubric does not."""
    g = case["golden"]
    line = golden_routes.latest_routes(set_dir).get(case["qid"]) or {}
    queries = [g.get("modelQuery"), *(r.get("query") for r in golden_rules.own_routes(line.get("routes"))
                                      if r.get("state") in ("reproduces", "differs") and not r.get("reading")),
               g.get("canonicalQuery")]
    said, other = [], {}
    for q in dict.fromkeys(str(q) for q in queries if str(q or "").strip()):
        got = send(q)
        if gives_value(case, set_dir, got):
            return q, "", got
        what = publisher_rest.outcome(got)
        if what in USABLE:
            other = other or {"query": q, "rows": got["rows"]}
        said.append("not_its_value" if what in USABLE else
                    "no_query" if what in (publisher_rest.REFUSED, publisher_rest.NOT_FOUND) else "unknown")
    return None, next((w for w in ("unknown", "not_its_value") if w in said), "no_query"), other


# ---------------------------------------------------------------- where its queries run

class Sides(NamedTuple):
    """The two places a golden's queries can run. `model`: the server, None when what it serves may not say what a
    golden means (`why`). `raw`: the truth package, None when the set names none or nothing serves it."""
    model: Any
    files: dict[str, str]
    why: str
    raw: argparse.Namespace | None


def raw_args(set_dir: pathlib.Path) -> argparse.Namespace | None:
    """The set's truth package, as verify_goldens.truth_rows takes it; None when it names none or no server for it."""
    cfg = config.load(set_dir)
    if not cfg.truth_publisher() or not cfg.set_meta.get("truthPackage"):
        return None
    return argparse.Namespace(
        publisher=cfg.truth_publisher(), environment=cfg.get("truth", "environment"), rewrite=True,
        truth_package=cfg.set_meta["truthPackage"], truth_model=cfg.set_meta.get("truthModel") or "truth.malloy",
        truth_version=cfg.get("truth", "version"))


def raw_send(a: argparse.Namespace, givens: Any) -> Callable[[str], dict[str, Any]]:
    def send(q: str) -> dict[str, Any]:
        rows, err = verify_goldens.truth_rows(a, q, givens)
        return {"rows": rows, "error": err}
    return send


def raw_says(case: dict[str, Any], set_dir: pathlib.Path, a: argparse.Namespace | None
             ) -> tuple[bool | None, dict[str, Any]]:
    """(whether the golden's raw data query gives its value, what it gave). None when the set has no raw data, the
    golden has no query for it, or it had no usable answer."""
    q = str(case["golden"].get("canonicalQuery") or "")
    if a is None or not q.strip():
        return None, {}
    got = raw_send(a, case.get("givens"))(q)
    return gives_value(case, set_dir, got), got


def raw_server(a: argparse.Namespace, givens: Any) -> tuple[Any, dict[str, str], Any]:
    """(the truth package as ask_agent takes a server, its files, the givens it declares). A hosted one is reached
    through MCP, which the agent's query command does not speak: OSError."""
    import derive_keys
    if getattr(a, "hosted", None):
        raise OSError("the truth package is hosted, and the confirming agent has no query tool for it")
    where = (a.publisher, a.environment, a.truth_package, a.truth_model)
    with tempfile.TemporaryDirectory() as t:
        try:
            names = derive_keys.fetch_truth(argparse.Namespace(
                truth_url=a.publisher, truth_environment=a.environment, truth_package=a.truth_package,
                truth_model=a.truth_model, truth_version=a.truth_version), pathlib.Path(t))
        except derive_keys.TruthMissing as exc:
            raise OSError(str(exc)) from None
        files = {n: (pathlib.Path(t) / n).read_text() for n in names}
    return (types.SimpleNamespace(publisher=a.publisher, environment=a.environment, package=a.truth_package,
                                  model_path=a.truth_model, version=a.truth_version), files,
            publisher_rest.givens_taken(*where, publisher_rest.as_givens(givens), a.truth_version))


def told(case: dict[str, Any], set_dir: pathlib.Path, query: str, conventions: list[Any]) -> dict[str, Any]:
    """All the agent is told of one golden."""
    g = case["golden"]
    rests = {str(d.get("convention")) for d in g.get("definitions") or []
             if isinstance(d, dict) and d.get("source") == "attested"}
    out = {"question": case.get("question"), "askedAfter": (case.get("context") or {}).get("priorQuestions"),
           "givens": case.get("givens"), "value": golden_rows.key_value(g, set_dir, case["qid"]),
           "query": bare_query(query),
           "definitions": [{"term": c.get("term"), "means": c.get("means")} for c in conventions
                           if isinstance(c, dict) and str(c.get("id")) in rests]}
    return {k: v for k, v in out.items() if v}


def confirm_one(case: dict[str, Any], set_dir: pathlib.Path, sides: Sides, conventions: list[Any],
                **call: Any) -> dict[str, Any]:
    """What came of one golden: the `confirmation` its derivation record keeps, with `outcome` one of
    CONFIRM_OUTCOMES and, when verified, `restsOn`. A disagreement also has `apart`, for the golden. Writes nothing."""
    g, givens, server = case["golden"], case.get("givens"), sides.model
    out = {"at": golden_routes.now(), "goldenSha": golden_routes.golden_sha(set_dir, case),
           **({"model": server.pinned} if server else {})}
    why = golden_rules.verified_blocker(g, attestation=None,
                                        definition_problems=verify_goldens.definition_problems(g, conventions))
    if server and not why and golden_rules.authority_of(g) == "model_definition":
        line = golden_routes.latest_routes(set_dir).get(case["qid"]) or {}
        lacks = [str(m.get("term")) for m in line.get("missing") or [] if line.get("model") == server.pinned]
        why = f"the model served does not define what it rests on: {', '.join(lacks)}" if lacks else None
    if why:
        return {**out, "outcome": "not_settled", "why": why}

    def send(q: str) -> dict[str, Any]:
        return golden_routes.send(server, golden_routes.route_path(server), q, givens)
    query, what, gave = model_query(case, set_dir, send) if server else (None, "not_merged", {})
    raw, raw_gave = raw_says(case, set_dir, sides.raw)
    if (query and raw is False) or (what == "not_its_value" and raw):
        return {**out, "outcome": "disagreed", "apart": {"query": query, "raw_value": raw_gave["rows"]} if query else
                {"query": gave["query"], "model_value": gave["rows"]}}
    asked, files, rests = server, sides.files, "both" if raw else "model"
    if query is None:
        # Raw data stands in only for a golden the model does not define, and only where the model has no query.
        if what in ("no_query", "not_merged") and not raw:
            what = ("not_its_value" if raw is False else
                    "unknown" if raw_gave and publisher_rest.outcome(raw_gave) in publisher_rest.UNKNOWN else what)
        if not raw or what not in ("no_query", "not_merged") or golden_rules.authority_of(g) == "model_definition":
            return {**out, "outcome": what, **({"why": sides.why} if what == "not_merged" else {})}
        query, rests, send = str(g["canonicalQuery"]), "raw", raw_send(sides.raw, givens)
        asked, files, givens = raw_server(sides.raw, givens)
        query = verify_goldens.rewrite_table_refs(query) if sides.raw.rewrite else query
    got = ask_agent(told(case, set_dir, query, conventions), asked, files, givens=givens, **call)
    reply = got["reply"] or {}
    checks = recheck(reply, got["ran"], query, send)
    what = golden_rules.confirm_outcome(reply, [c["again"] for c in checks])
    if what == "verified" and not (still := gives_value(case, set_dir, send(query))):
        what = "unknown" if still is None else "check_again"
    return {**out, "outcome": what, "query": query, "checks": checks, "costUsd": got["costUsd"],
            **{k: reply[k] for k in ("verdict", "why", "missing", "modelFinding") if reply.get(k)},
            **({"error": got["error"]} if got["error"] else {}),
            **({"restsOn": rests} if what == "verified" else {})}


# ---------------------------------------------------------------- a set

def store(set_dir: pathlib.Path, cases: dict[str, dict[str, Any]], done: dict[str, dict[str, Any]]) -> None:
    """Keep each confirmation in its question's derivation record, and set the status of the goldens it settles.
    The golden says what it said, so its revision stays."""
    changed = {}
    for qid, c in done.items():
        f = ledger.gold_record(set_dir, qid)
        f.parent.mkdir(parents=True, exist_ok=True)
        apart = c.pop("apart", None)
        f.write_text(json.dumps({**(json.loads(f.read_text()) if f.is_file() else {}), "confirmation": c}, indent=1,
                                ensure_ascii=False, default=str) + "\n")
        g = {k: v for k, v in cases[qid]["golden"].items() if k != "needsReviewBecause"}
        if c["outcome"] == "verified":
            changed[qid] = {**g, "status": "verified", "verifiedBy": golden_rules.VERIFIED_BY_CONFIRMED[c["restsOn"]]}
        elif apart:
            side = next(k for k in ("raw_value", "model_value") if k in apart)
            cut = len(apart[side]) > golden_routes.VALUE_ROWS
            changed[qid] = golden_rules.mark_disagreed(g, apart["query"], at=c["at"], cut=cut, **{
                side: apart[side][:golden_rules.MODEL_VALUE_SHOWN] if cut else apart[side]})
        elif c["outcome"] in golden_rules.CONFIRM_FOR_A_PERSON:
            changed[qid] = {**g, "status": "needs_review", "needsReviewBecause": "unchecked"}
    golden_routes.rewrite_cases(set_dir, changed, revised=False)


def approval(set_dir: pathlib.Path, server: Any) -> str:
    """`shown` when [published] or a git remote says a person let the model served in, else `unknown`: only that the
    loop did not make it (golden_routes.unmerged)."""
    return "shown" if "published" in config.load(set_dir).data or (
        server.repo and (golden_routes._git(server.repo, "remote") or "").strip()) else "unknown"


def awaiting(cases: dict[str, dict[str, Any]], qids: list[str] | None = None) -> list[str]:
    """The questions (of `qids`) whose golden holds a value nobody has confirmed. One whose value a person attests
    is not confirmed by an agent."""
    return [q for q in cases if (qids is None or q in qids) and cases[q].get("golden")
            and golden_rules.status_of(cases[q]["golden"]) == "provisional"
            and cases[q]["golden"].get("kind") not in ("criteria", "unanswerable")
            and golden_rules.authority_of(cases[q]["golden"]) != "attested_value"]


def sides_of(set_dir: pathlib.Path, server: Any, raw: argparse.Namespace | None) -> Sides:
    """Where the set's goldens can be checked. SystemExit when neither place can say anything."""
    try:
        server = server or golden_routes.Server(set_dir)
        why = golden_routes.unmerged(set_dir, server)
    except (SystemExit, OSError, ValueError) as exc:
        why = f"the model server cannot be asked what it serves ({(str(exc).splitlines() or [type(exc).__name__])[0]})"
    if why:
        if raw is None:
            raise SystemExit(f"Refused: {why}")
        return Sides(None, {}, why, raw)
    golden_routes.pin_server(server)
    files, partial = publisher_rest.served_model_files(server.publisher, server.environment, server.package)
    if partial:
        raise SystemExit(f"Refused: {partial}, and an agent shown part of a model cannot check what a golden is built "
                         f"on. Fix: start the model server with --rest-include-hidden-files-and-sources")
    return Sides(server, files, "", raw)


def confirm(set_dir: pathlib.Path, server: Any = None, qids: list[str] | None = None, parallel: int = 4, *,
            raw: argparse.Namespace | None = None, minutes: float | None = None,
            **call: Any) -> dict[str, dict[str, Any]]:
    """Confirm the goldens still `awaiting` it (of `qids`), and store what came of each. `raw`: the truth package
    (default: the set's own). No call starts after `minutes`, but the first `parallel` always do: those left out
    are not in what is returned, and the next call takes them."""
    cases = golden_routes.cases_by_qid(set_dir)
    for q in qids or []:
        if q not in cases:
            raise SystemExit(f"Refused: no question {q!r} in {set_dir}.")
    chosen = awaiting(cases, qids)
    if not chosen:
        return {}
    sides = sides_of(set_dir, server, raw or raw_args(set_dir))
    conventions = json.loads((set_dir / "set.json").read_text()).get("conventions") or []
    approved = approval(set_dir, sides.model) if sides.model else None
    started, done = time.monotonic(), {}

    def one(n: int, q: str) -> dict[str, Any] | None:
        if n >= parallel and minutes is not None and time.monotonic() - started > minutes * 60:
            return None
        return confirm_one(cases[q], set_dir, sides, conventions, **call)
    with concurrent.futures.ThreadPoolExecutor(parallel) as pool:
        asked = {pool.submit(one, n, q): q for n, q in enumerate(chosen)}
        for f in concurrent.futures.as_completed(asked):
            # Stored one by one: a stop keeps the calls already paid for.
            try:
                came = f.result()
            except (golden_rows.GoldenRowsError, OSError, ValueError) as exc:   # this one golden cannot be read
                came = {"outcome": "unknown", "at": golden_routes.now(), "error": str(exc)[:300]}
            if came is None:
                continue
            done[asked[f]] = {**came, **({"approval": approved} if approved and came.get("restsOn") != "raw" else {})}
            store(set_dir, cases, {asked[f]: done[asked[f]]})
    return {q: done[q] for q in chosen if q in done}


def outcome_lines(done: dict[str, dict[str, Any]], held: set[str]) -> list[str]:
    """What came of each golden, for a reader: ids and counts, and no value."""
    out = []
    for what, words in golden_rules.CONFIRM_OUTCOMES.items():
        of = [q for q in done if done[q]["outcome"] == what]
        if of:
            why = next((done[q]["why"] for q in of if what == "not_merged" and done[q].get("why")), "")
            out.append(f"{what}: {len(of)} ({golden_routes.named(of, held)}): {words}{f' ({why})' if why else ''}")
    found = [q for q in done if done[q].get("modelFinding")]
    if found:
        out.append(f"a mistake in the model: {len(found)} ({golden_routes.named(found, held)}). It moves no score; read "
                   f"`confirmation.modelFinding` in the question's gold/ record")
    if any(c.get("approval") == "unknown" for c in done.values()):
        out.append("approval unknown: nothing shows a person let this model in, because eval.toml has no [published] "
                   "and the model's repository no git remote")
    paid = [c for c in done.values() if "costUsd" in c]
    return [*out, f"{len(paid)} agent call(s), ${sum(c['costUsd'] or 0 for c in paid):.2f}"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("query").add_argument("text")
    return run_query(ap.parse_args(argv).text, pathlib.Path.cwd())


if __name__ == "__main__":
    sys.exit(main())
