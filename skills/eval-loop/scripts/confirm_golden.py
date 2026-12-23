#!/usr/bin/env python3
"""Ask an agent that did not write a golden whether it is right, and verify the golden on what it checked. Stdlib only.

  python3 confirm_golden.py confirm --set <set> [--qid <qid>] [--model opus]
  python3 confirm_golden.py query '<one Malloy query>'      # the agent's only query tool

A second way to verify a golden, beside `verify_goldens.py --promote`, which stays the default. A golden with a
value is verified when its query runs now on the served model a person let in, gives its value in every column, and
another agent recorded what it checked. No raw data query is needed.

The agent is given the question, the value, the query and the model's files. It is never given what the writer
reasoned: no rubric, note, second query or commit. It picks its own checks. Each is a query it ran through `query`,
which keeps the rows, and one sentence on what they show. This script runs every check again before it believes
the reply (`golden_rules.confirm_outcome` is the rule).

What it found is kept in the question's derivation record (`gold/<qid>.json`, `confirmation`). It prints question ids
and counts, and no value; held-out questions are counted and never named.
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
from typing import Any, Callable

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
                                     **({"givens": t["givens"]} if t.get("givens") else {}))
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
            "path": golden_routes.route_path(server), "givens": publisher_rest.as_givens(givens)}))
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
                or verify_goldens.same_query(bare_query(golden_query), bare_query(was["query"])):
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


def model_query(case: dict[str, Any], set_dir: pathlib.Path, server: Any,
                send: Callable[[str], dict[str, Any]]) -> tuple[str | None, str]:
    """(the golden's query that gives its value on the model served, ""), or (None, a CONFIRM_OUTCOMES word). A
    route stored on an older model version counts: it is run now, on this one."""
    g = case["golden"]
    line = golden_routes.latest_routes(set_dir).get(case["qid"]) or {}
    queries = [g.get("modelQuery"), *(r.get("query") for r in line.get("routes") or [] if r.get("state") == "reproduces"),
               g.get("canonicalQuery")]
    said = []
    for q in dict.fromkeys(str(q) for q in queries if str(q or "").strip()):
        got = send(q)
        if gives_value(case, set_dir, got):
            return q, ""
        what = publisher_rest.outcome(got)
        said.append("not_its_value" if what in USABLE else
                    "no_model_query" if what in (publisher_rest.REFUSED, publisher_rest.NOT_FOUND) else "unknown")
    return None, next((w for w in ("unknown", "not_its_value") if w in said), "no_model_query")


def raw_says(case: dict[str, Any], set_dir: pathlib.Path) -> bool | None:
    """Whether the golden's raw data query gives its value. None when the set names no truth package, the golden
    has no query for it, or it had no usable answer: the label then says model only."""
    cfg = config.load(set_dir)
    package, q = cfg.set_meta.get("truthPackage"), str(case["golden"].get("canonicalQuery") or "")
    if not cfg.truth_publisher() or not package or not q.strip():
        return None
    a = argparse.Namespace(publisher=cfg.truth_publisher(), environment=cfg.get("truth", "environment"),
                           truth_package=package, truth_model=cfg.set_meta.get("truthModel") or "truth.malloy", rewrite=True,
                           truth_version=cfg.get("truth", "version"))
    rows, err = verify_goldens.truth_rows(a, q, case.get("givens"))
    return None if err else gives_value(case, set_dir, {"rows": rows, "error": None})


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


def not_settled(g: dict[str, Any], conventions: list[Any]) -> str | None:
    """What a person must settle before a check on the data can verify a golden: what verified_blocker says of one
    whose value was found every way it asks for, or a term nobody defines."""
    terms = golden_rules.undefined_terms(g)
    return (f"nobody defines {', '.join(terms)}" if terms else golden_rules.verified_blocker(
        g, rederived=True, derivations_agree=True, route="reproduces", attestation=None,
        definition_problems=verify_goldens.definition_problems(g, conventions)))


def confirm_one(case: dict[str, Any], set_dir: pathlib.Path, server: Any, files: dict[str, str],
                conventions: list[Any], **call: Any) -> dict[str, Any]:
    """What came of one golden: the `confirmation` its derivation record keeps, with `outcome` one of
    CONFIRM_OUTCOMES and, when verified, `restsOn`. Writes nothing."""
    def send(q: str) -> dict[str, Any]:
        return golden_routes.send(server, golden_routes.route_path(server), q, case.get("givens"))
    out = {"at": golden_routes.now(), "model": server.pinned, "goldenSha": golden_routes.golden_sha(set_dir, case)}
    why = not_settled(case["golden"], conventions)
    if why:
        return {**out, "outcome": "not_settled", "why": why}
    query, why = model_query(case, set_dir, server, send)
    if query is None:
        return {**out, "outcome": why}
    raw = raw_says(case, set_dir)
    if raw is False:
        return {**out, "outcome": "disagreed", "query": query}
    got = ask_agent(told(case, set_dir, query, conventions), server, files, givens=case.get("givens"), **call)
    reply = got["reply"] or {}
    checks = recheck(reply, got["ran"], query, send)
    what = golden_rules.confirm_outcome(reply, [c["again"] for c in checks])
    if what == "verified" and not (still := gives_value(case, set_dir, send(query))):
        what = "unknown" if still is None else "check_again"
    return {**out, "outcome": what, "query": query, "checks": checks, "costUsd": got["costUsd"],
            **{k: reply[k] for k in ("verdict", "why", "missing", "modelFinding") if reply.get(k)},
            **({"error": got["error"]} if got["error"] else {}),
            **({"restsOn": "both" if raw else "model"} if what == "verified" else {})}


# ---------------------------------------------------------------- a set

def store(set_dir: pathlib.Path, cases: dict[str, dict[str, Any]], done: dict[str, dict[str, Any]]) -> None:
    """Keep each confirmation in its question's derivation record, and set the status of the goldens it settles.
    The golden says what it said, so its revision stays."""
    changed = {}
    for qid, c in done.items():
        f = ledger.gold_record(set_dir, qid)
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps({**(json.loads(f.read_text()) if f.is_file() else {}), "confirmation": c}, indent=1,
                                ensure_ascii=False, default=str) + "\n")
        g = {k: v for k, v in cases[qid]["golden"].items() if k != "needsReviewBecause"}
        if c["outcome"] == "verified":
            changed[qid] = {**g, "status": "verified", "verifiedBy": golden_rules.VERIFIED_BY_CONFIRMED[c["restsOn"]]}
        elif c["outcome"] in golden_rules.CONFIRM_FOR_A_PERSON:
            changed[qid] = {**g, "status": "needs_review", "needsReviewBecause": "unchecked"}
    golden_routes.rewrite_cases(set_dir, changed, revised=False)


def approval(set_dir: pathlib.Path, server: Any) -> str:
    """`shown` when [published] or a git remote says a person let the model served in, else `unknown`: only that the
    loop did not make it (golden_routes.unmerged)."""
    return "shown" if "published" in config.load(set_dir).data or (
        server.repo and (golden_routes._git(server.repo, "remote") or "").strip()) else "unknown"


def confirm(set_dir: pathlib.Path, server: Any, qids: list[str] | None = None, parallel: int = 4,
            **call: Any) -> dict[str, dict[str, Any]]:
    """Confirm the provisional goldens that hold a value (or those of `qids`), and store what came of each."""
    why = golden_routes.unmerged(set_dir, server)
    if why:
        raise SystemExit(f"Refused: {why}")
    cases = golden_routes.cases_by_qid(set_dir)
    for q in qids or []:
        if q not in cases:
            raise SystemExit(f"Refused: no question {q!r} in {set_dir}.")
    chosen = [q for q in qids or cases if (cases[q].get("golden") or {}).get("status") == "provisional"
              and verify_goldens.needs_value_check(cases[q])]
    if not chosen:
        return {}
    golden_routes.pin_server(server)
    files, partial = publisher_rest.served_model_files(server.publisher, server.environment, server.package)
    if partial:
        raise SystemExit(f"Refused: {partial}, and an agent shown part of a model cannot check what a golden is built "
                         f"on. Fix: start the model server with --rest-include-hidden-files-and-sources")
    conventions = json.loads((set_dir / "set.json").read_text()).get("conventions") or []
    approved, done = approval(set_dir, server), {}
    with concurrent.futures.ThreadPoolExecutor(parallel) as pool:
        asked = {pool.submit(confirm_one, cases[q], set_dir, server, files, conventions, **call): q for q in chosen}
        for f in concurrent.futures.as_completed(asked):
            # Stored one by one: a stop keeps the calls already paid for.
            try:
                came = f.result()
            except (golden_rows.GoldenRowsError, OSError, ValueError) as exc:   # this one golden cannot be read
                came = {"outcome": "unknown", "at": golden_routes.now(), "error": str(exc)[:300]}
            done[asked[f]] = {**came, "approval": approved}
            store(set_dir, cases, {asked[f]: done[asked[f]]})
    return done


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("query")
    p.add_argument("text")
    p = sub.add_parser("confirm")
    p.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    p.add_argument("--publisher", default=None, help="the model server (default: eval.toml's [model])")
    p.add_argument("--qid", action="append", help="only these questions (default: every provisional golden with a value)")
    p.add_argument("--model", default="opus")
    p.add_argument("--max-usd-each", type=float, default=CALL_USD, help="the most one agent call may cost")
    a = ap.parse_args(argv)
    if a.cmd == "query":
        return run_query(a.text, pathlib.Path.cwd())
    done = confirm(a.set_dir, golden_routes.Server(a.set_dir, a.publisher), a.qid, model=a.model,
                   max_usd=a.max_usd_each)
    cases = golden_routes.cases_by_qid(a.set_dir)
    held = {q for q in done if ledger.is_held_out(cases[q])}
    for what, words in golden_rules.CONFIRM_OUTCOMES.items():
        of = [q for q in cases if q in done and done[q]["outcome"] == what]
        if of:
            print(f"  {what}: {len(of)} ({golden_routes.named(of, held)}): {words}")
    found = [q for q in cases if q in done and done[q].get("modelFinding")]
    if found:
        print(f"  a mistake in the model: {len(found)} ({golden_routes.named(found, held)}). It moves no score; read "
              f"`confirmation.modelFinding` in the question's gold/ record")
    if any(c["approval"] == "unknown" for c in done.values()):
        print("  nothing shows a person let this model in: eval.toml has no [published] and its repository no git remote")
    print(f"{len(done)} golden(s) asked about, ${sum(c.get('costUsd') or 0 for c in done.values()):.2f}")
    return 0 if all(c["outcome"] == "verified" for c in done.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
