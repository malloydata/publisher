#!/usr/bin/env python3
"""Verify a golden: an agent that did not write it checks it. Stdlib only.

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

A golden that says the data cannot answer is settled free when comparing data settles it (verify_goldens.
refusal_check). When one of its queries returns rows the evidence does not hold, the agent is given the question, the
evidence and those rows, and decides whether they answer it.

What was found is kept in the question's derivation record (`gold/<qid>.json`, `confirmation`). The lines for a
reader (`outcome_lines`) hold question ids and counts, and no value; held-out questions are counted and never named.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile
import threading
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

FRAME = """{intro}

Follow {skills_dir}/malloy-analysis/SKILL.md for how to work and what goes wrong, and malloy-queries beside it for
Malloy. You have no get_context: the model is in the files under model/ in your folder. Read the ones the query
uses, and what their fields and joins are built on.

Run a query on that model with this command, exactly as written, from your folder:

  {command} '<one Malloy query>'

It prints a check number and the rows. A result over {max_rows} rows is cut and cannot be a check, so aggregate.
You may define a source or a field inside the query. You cannot read a table the model does not declare.

{decide}

Then reply with one JSON object and nothing after it:

  {{"verdict": "confirmed" | "wrong" | "cannot_tell",
    "why": "<one or two sentences; for wrong, what is wrong and what the right answer is>",
    "missing": "<for cannot_tell: what is missing, or what a person must decide>",
    "checks": [{{"n": <the check number>, "shows": "<one sentence: what its rows show>"}}],
    "modelFinding": {{"field": "<source.field>", "what": "<what is wrong with it>"}}}}

- confirmed and wrong each need at least one check. List only checks your verdict rests on. Each is run again,
  and must give the same rows: with a limit, order by enough fields that no two rows tie at the cut.
- wrong is for an answer the data shows to be wrong. If the question has two fair readings and this answer takes one
  of them, or a word's meaning is not written down, that is cannot_tell.
- A definition the model or the list below states is settled, even if you would define it another way.
- modelFinding is for a mistake in the model itself, whatever your verdict. Leave it out when there is none.

{item}
"""
# What the agent is asked of a golden with a value, and of one that says the data cannot answer.
VALUE = {"intro": """Someone wrote this answer to a question about data. Find out whether it is right. You did not write
it, and nobody will tell you how it was reached.""",
         "decide": """Decide two things. Does the query answer the question as it is asked? Is the value right for this data? The query
gives this value now, so running it again shows nothing, nor does it with another order or column name, or with a
limit that gives no more rows, nor does a query that reads no field and counts no rows. Choose your own checks for
what could make this answer wrong: rows a join counts twice, duplicate rows, nulls, how a filter's value is spelled
in the data, what a distinct count counts, the dates covered, whether the parts add up to the total. Try to prove
the answer wrong before you accept it."""}
REFUSAL = {"intro": """Someone's answer to a question is that this data cannot answer the question. Find out whether that is right. You
did not write it.""",
           "decide": """Decide whether the data can answer the question as it is asked. `evidence` holds the queries the writer ran, what the
writer recorded of each (`said`) and the rows it gives now (`rowsNow`). Those rows may only show what the data does
hold, such as the years it covers, or they may be the answer the writer missed. Read them, not only what was said of
them. Running one of those queries again shows nothing, nor does a query that reads no field and counts no rows.
Choose your own checks, by another route: a field or a source the writer passed over, another spelling of a filter's
value, the dates covered. Try to answer the question before you accept that nobody can. `confirmed` means the data
cannot answer it. `wrong` means it can: say in `why` what the answer is."""}


def bare_query(q: Any) -> str:
    """A query without its comments and `#` lines, which may hold what its writer reasoned. Text in quotes stays."""
    kept = re.sub(r"""('(?:\\.|[^'\\\n])*'|"(?:\\.|[^"\\\n])*"|`[^`\n]*`)|/\*.*?\*/|(?://|--)[^\n]*|^[ \t]*\#[^\n]*""",
                  lambda m: m.group(1) or "", str(q or ""), flags=re.S | re.M)
    return "\n".join(line.rstrip() for line in kept.splitlines() if line.strip())


WORD = re.compile(r"[A-Za-z_]\w*")
CONSTANTS = ("true", "false", "null", "now", "not", "and", "or", "is", "pick", "when", "else")


def asks(q: Any) -> list[str]:
    """What a query asks, as its words and signs in order: without comments, formatting, limits, order, and the names
    it gives its columns. Two queries with the same list are one. The same thing written another way (`count(id)` for
    `total`, two columns the other way round) is another list, so it is taken for another query."""
    said = re.findall(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`[^`]*`|@[\w-]+|\w+|::|->|[^\s\w]""", bare_query(q))
    said = [w.strip("`") if w.startswith("`") else w for w in said]
    out, i = [], 0
    while i < len(said):
        if said[i] in ("limit", "top", "order_by") and said[i + 1:i + 2] == [":"]:
            i += 2
            while i < len(said) and said[i] not in (";", "}") and said[i + 1:i + 2] != [":"]:
                i += 1
        elif said[i + 1:i + 2] == ["is"] and said[i + 2:i + 3] not in (["not"], ["null"]):
            i += 2
        else:
            out += [] if said[i] in (";", ",") else [said[i]]
            i += 1
    return out


def reads_data(q: Any) -> bool:
    """Whether a query names anything besides the source it runs on: a field, a view, a count. One that selects a
    constant does not. A constant worked out by a function (`abs(1)`) or from a field (`id - id`) is not seen."""
    said = asks(q)
    for i, w in enumerate(said):
        after, before = said[i + 1:i + 2], said[max(0, i - 2):i]
        if w == "*" and after in ([], ["}"]):
            return True
        if WORD.fullmatch(w) and w not in CONSTANTS and after != [":"] and before[-1:] != ["::"] \
                and not (before == ["run", ":"] and after):
            return True
    return False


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


def ran_in(work: pathlib.Path) -> dict[int, dict[str, Any]]:
    """{number: the query, its outcome and rows}. A file cut off while it was written is no check."""
    ran = {}
    for f in (work / RAN_DIR).glob("*.json"):
        try:
            one = json.loads(f.read_text())
            ran[int(f.stem)] = {k: one[k] for k in ("query", "outcome", "rows")}
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return ran


def ask_agent(item: dict[str, Any], server: Any, files: dict[str, str], *, givens: Any = None, model: str = "opus",
              asked: dict[str, str] = VALUE, max_usd: float = golden_rules.CONFIRM_USD,
              timeout: int = 900, retries: int = 2, backoff: float = 20.0,
              transcript: pathlib.Path | None = None, set_dir: pathlib.Path | None = None,
              stop: threading.Event | None = None) -> dict[str, Any]:
    """Ask about one golden: {"reply", "ran" (ran_in), "costUsd", "costEstimatedUsd", "seconds", "error"}. `item` is
    all it is told of the golden, `asked` what it decides (VALUE, REFUSAL), and `files` the model's files.
    Its folder holds a golden's value, so it is deleted.

    Only a call that cost nothing (it never started) is made again, so `max_usd` is the limit for the golden. The CLI
    stops after the turn that passes it. One that says no cost is counted at `max_usd`. None starts after `stop`.

    It reads its own folder and its skills: no file tool is allowed beyond them, and a run with nobody to ask refuses
    the rest. The CLI holds the shell to the one command, and to commands that only read those folders. `set_dir`,
    where the goldens are, is refused by name as well."""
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
        stop = stop or threading.Event()
        for n in range(retries + 1):
            r = (SPAWN or agent_harness.spawn_agent)(
                FRAME.format(**asked, skills_dir=agent_harness.SKILLS_DIR, command=command, max_rows=MAX_ROWS,
                              item=json.dumps(item, indent=1, ensure_ascii=False, default=str)),
                skills=[], files=agent_harness.role_files("confirmer"), skills_root=agent_harness.skills_roots(),
                model=model, mcp_url=None, tools=(f"Bash({command}:*)",), builtins=("Read", "Grep", "Glob", "Bash"),
                blocked=(*agent_harness.NO_EDITS, *agent_harness.set_denied(set_dir)), cwd=work, turns=40,
                timeout=timeout, retries=0, save_transcript=transcript, estimate_usd=max_usd, max_usd=max_usd)
            cost, guessed = r.cost_usd, r.cost_estimated_usd
            if cost is None or (stop.is_set() and not cost):
                cost = guessed = max_usd
            if r.text or cost or n == retries or stop.wait(backoff * (n + 1)):
                break
        return {"reply": agent_harness.last_json_object(r.text or ""), "ran": ran_in(work), "costUsd": cost,
                "costEstimatedUsd": guessed, "seconds": r.wall_seconds, "error": r.error}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def recheck(reply: dict[str, Any] | None, ran: dict[int, dict[str, Any]], golden_query: str, golden_rows_n: int,
            send: Callable[[str], dict[str, Any]]) -> list[dict[str, Any]]:
    """The reply's checks, each run again: [{"query", "shows", "rows", "again"}], `again` being a CHECK_ word. One
    that cites no query the agent ran, says nothing, gave no usable rows, reads no data (reads_data), or asks what the
    golden's own query does (asks) is no check. The same query with a larger limit is one when it gave more than the
    golden's `golden_rows_n` rows: it shows what the limit cut off, such as a tie."""
    out, own = [], asks(golden_query)
    listed = reply.get("checks") if isinstance(reply, dict) else None
    for c in listed if isinstance(listed, list) else []:
        n = str(c.get("n")) if isinstance(c, dict) else ""
        was = ran.get(int(n)) if n.isdecimal() else None
        if not was or not str(c.get("shows") or "").strip() or was["outcome"] not in USABLE \
                or (asks(was["query"]) == own and len(was["rows"]) <= golden_rows_n) or not reads_data(was["query"]):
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


def asked_of(case: dict[str, Any]) -> dict[str, Any]:
    return {"question": case.get("question"), "askedAfter": (case.get("context") or {}).get("priorQuestions"),
            "givens": case.get("givens")}


def told(case: dict[str, Any], set_dir: pathlib.Path, query: str, conventions: list[Any]) -> dict[str, Any]:
    """All the agent is told of one golden."""
    g = case["golden"]
    rests = {str(d.get("convention")) for d in g.get("definitions") or []
             if isinstance(d, dict) and d.get("source") == "attested"}
    out = {**asked_of(case), "value": golden_rows.key_value(g, set_dir, case["qid"]), "query": bare_query(query),
           "definitions": [{"term": c.get("term"), "means": c.get("means")} for c in conventions
                           if isinstance(c, dict) and str(c.get("id")) in rests]}
    return {k: v for k, v in out.items() if v}


def told_sha(item: dict[str, Any], model: Any) -> str:
    """The hash of all an agent is given for one golden: what it is told (told), and the served model's hash, or the
    raw data's files where they stand in for it."""
    return golden_routes.values.sha({"told": item, "model": model})


def answers_now(kept: dict[str, Any], sha: str, by: str | None) -> bool:
    """Whether what an agent said before (`kept`, confirmation) is used, and nobody is asked: it was given the same as
    one would be now (told_sha). A call that gave no word on the golden counts only for the run that made it (`by`),
    so another asks again. The one rule for it, whoever starts the pass."""
    return kept.get("toldSha") == sha and (kept.get("outcome") not in golden_rules.CONFIRM_ASK_AGAIN
                                           or by is not None and kept.get("by") == by)


def confirm_one(case: dict[str, Any], set_dir: pathlib.Path, sides: Sides, conventions: list[Any],
                asking: Callable[[dict[str, Any]], None] = lambda out: None, *, again: bool = False,
                by: str | None = None, **call: Any) -> dict[str, Any]:
    """What came of one golden: the `confirmation` its derivation record keeps, with `outcome` one of
    CONFIRM_OUTCOMES and, when verified, `restsOn`. A disagreement also has `apart`, for the golden. Writes nothing.
    `asking` is called with what is known so far just before the paid call. `again`: ask even where a verdict is kept
    (answers_now). `by`: the workflow run this pass is for."""
    if case["golden"].get("kind") == "unanswerable":
        return confirm_refusal(case, set_dir, sides, asking, again=again, by=by, **call)
    g, givens, server = case["golden"], case.get("givens"), sides.model
    out = {"at": golden_routes.now(), **({"by": by} if by else {}), **({"model": server.pinned} if server else {})}
    why = golden_rules.verified_blocker(g, attestation=None,
                                        definition_problems=verify_goldens.definition_problems(g, conventions))
    if not why and not golden_rules.states_value(golden_rows.key_value(g, set_dir, case["qid"])):
        why = golden_rules.STATES_NO_VALUE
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
    if rests == "raw":
        out["model"] = None   # it is shown the raw data's files, so nothing it says is of the model
    item = told(case, set_dir, query, conventions)
    out["toldSha"] = told_sha(item, files if rests == "raw" else server.pinned)
    if kept := kept_verdict(case, set_dir, out, again, by):
        return kept
    asking(out)
    got = ask_agent(item, asked, files, givens=givens, set_dir=set_dir, **call)
    reply, out = got["reply"] or {}, {**said_by(got, out), "query": query}
    try:
        checks = recheck(reply, got["ran"], query, len((raw_gave if rests == "raw" else gave)["rows"]), send)
        what = golden_rules.confirm_outcome(reply, [c["again"] for c in checks])
        if what == "verified" and not (still := gives_value(case, set_dir, send(query))):
            what = "unknown" if still is None else "check_again"
    except (golden_rows.GoldenRowsError, OSError, ValueError) as exc:   # the call is paid for, whatever comes after it
        return {**out, "outcome": "unknown", "error": str(exc)[:300]}
    return {**out, "outcome": what, "checks": checks, **({"restsOn": rests} if what == "verified" else {})}


def kept_verdict(case: dict[str, Any], set_dir: pathlib.Path, out: dict[str, Any], again: bool, by: str | None
                 ) -> dict[str, Any] | None:
    """What an agent said before, where it still answers (answers_now)."""
    kept = confirmation(set_dir, case["qid"])
    return {**kept, **({"by": by} if by else {})} if not again and answers_now(kept, out["toldSha"], by) else None


def said_by(got: dict[str, Any], out: dict[str, Any]) -> dict[str, Any]:
    """`out` with what the call cost and what the agent replied."""
    reply = got["reply"] or {}
    return {"costUsd": 0.0, **out, **{k: got[k] for k in ("costUsd", "costEstimatedUsd", "error") if got.get(k)},
            **{k: reply[k] for k in ("verdict", "why", "missing", "modelFinding") if reply.get(k)}}


def confirm_refusal(case: dict[str, Any], set_dir: pathlib.Path, sides: Sides,
                    asking: Callable[[dict[str, Any]], None], *, again: bool, by: str | None, **call: Any
                    ) -> dict[str, Any]:
    """confirm_one for a golden that says the data cannot answer. The agent is asked only when its queries return rows
    that comparing data does not settle (verify_goldens.refusal_check)."""
    g, givens, server = case["golden"], case.get("givens"), sides.model
    out = {"at": golden_routes.now(), **({"by": by} if by else {}), **({"model": server.pinned} if server else {})}
    if not golden_rules.rubric_text(g).strip():
        return {**out, "outcome": "not_settled", "why": "it has no rubric, so nothing says what a passing answer names"}
    on_model = (lambda q: golden_routes.send(server, golden_routes.route_path(server), q, givens)) if server else None
    ask = verify_goldens.asker(on_model) if on_model else None
    if sides.raw:
        ask = verify_goldens.raw_or_model(sides.raw, set_dir, givens, ask)
    found = verify_goldens.refusal_check(g, ask, sides.why)
    if not found.unclear:
        return {**out, **({"outcome": "unknown", "why": found.why} if found.why else {"outcome": "verified"})}
    asked, files, send = server, sides.files, on_model
    if server is None:
        try:
            asked, files, givens = raw_server(sides.raw, givens)
        except OSError as exc:
            return {**out, "outcome": "cannot_tell", "why": f"{found.why}, and no agent can look: {str(exc)[:200]}"}
        send = raw_send(sides.raw, givens)
    item = {**asked_of(case), "evidence": [
        {"query": bare_query(e["query"]), "said": e["said"], "rowsNow": e["rowsNow"][:MAX_ROWS],
         **({"rowCount": len(e["rowsNow"])} if len(e["rowsNow"]) > MAX_ROWS else {})} for e in found.evidence]}
    item = {k: v for k, v in item.items() if v}
    out["toldSha"] = told_sha(item, server.pinned if server else files)
    if kept := kept_verdict(case, set_dir, out, again, by):
        return kept
    asking(out)
    got = ask_agent(item, asked, files, asked=REFUSAL, givens=givens, set_dir=set_dir, **call)
    out = said_by(got, out)
    try:
        own = [asks(e["query"]) for e in found.evidence]
        checks = [c for c in recheck(got["reply"], got["ran"], "", 0, send) if asks(c["query"]) not in own]
        what = golden_rules.confirm_outcome(got["reply"], [c["again"] for c in checks])
        if what == "verified":   # its queries must still give what the agent was shown
            now = verify_goldens.refusal_check(g, ask, sides.why)
            if not now.unclear:
                what = "unknown" if now.why else what
            elif any(golden_rules.rows_disagreement(e["rowsNow"], n["rowsNow"])
                     for e, n in zip(found.evidence, now.evidence)):
                what = "check_again"
    except (OSError, ValueError) as exc:   # the call is paid for, whatever comes after it
        return {**out, "outcome": "unknown", "error": str(exc)[:300]}
    return {**out, "outcome": what, "checks": checks}


# ---------------------------------------------------------------- a set

def confirmation(set_dir: pathlib.Path, qid: str) -> dict[str, Any]:
    """What the last pass over a golden kept in its derivation record; {} before the first."""
    return (ledger.read_gold_record(set_dir, qid) or {}).get("confirmation") or {}


def keep(set_dir: pathlib.Path, qid: str, c: dict[str, Any]) -> None:
    """Keep a confirmation in the question's derivation record. `n` counts what was kept, so that a reader can tell a
    new one from the one it saw before: one read back has its `n`, and keeps it. A kill while it writes leaves the
    record as it was."""
    n = c.get("n") or int(confirmation(set_dir, qid).get("n") or 0) + 1
    ledger.write_gold_record(set_dir, qid, confirmation={**c, "n": n})


def store(set_dir: pathlib.Path, cases: dict[str, dict[str, Any]], done: dict[str, dict[str, Any]]) -> None:
    """Keep each confirmation (keep), and set the status of the goldens it settles. The golden says what it said, so
    its revision stays. A pass that asked nobody and learned nothing (`unknown`) does not replace what an agent
    said: only the run that looked (`by`) is noted."""
    changed = {}
    for qid, c in done.items():
        apart = c.get("apart")
        had = confirmation(set_dir, qid) if c["outcome"] == "unknown" and "costUsd" not in c else {}
        keep(set_dir, qid, {**had, **{k: c[k] for k in ("by",) if k in c}} if "toldSha" in had else
             {k: v for k, v in c.items() if k != "apart"})
        g = {k: v for k, v in cases[qid]["golden"].items() if k != "needsReviewBecause"}
        if c["outcome"] == "verified":
            changed[qid] = {**g, "status": "verified", "verifiedBy": golden_rules.VERIFIED_BY_CONFIRMED[c["restsOn"]]
                            if "restsOn" in c else golden_rules.VERIFIED_BY_CRITERIA}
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


def awaiting(cases: dict[str, dict[str, Any]], qids: list[str] | None = None, again: bool = False) -> list[str]:
    """The questions (of `qids`) whose golden holds a value nobody has confirmed, or says the data cannot answer and is
    not verified. `again`: those an agent settled too, for a second opinion. One whose value a person attests is not
    confirmed by an agent."""
    def waits(g: dict[str, Any]) -> bool:
        st = golden_rules.status_of(g)
        return st == "provisional" or again and bool(
            golden_rules.rests_on(g) if st == "verified" else
            st == "needs_review" and g.get("needsReviewBecause") == golden_rules.UNCHECKED)
    return [q for q in cases if (qids is None or q in qids) and cases[q].get("golden")
            and waits(cases[q]["golden"])
            and cases[q]["golden"].get("kind") != "criteria"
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


class NoCallLeft(Exception):
    """This golden needs a paid call, and the pass has made all it may (confirm `calls`)."""


def confirm(set_dir: pathlib.Path, server: Any = None, qids: list[str] | None = None, parallel: int = 4, *,
            raw: argparse.Namespace | None = None, minutes: float | None = None, calls: int | None = None,
            again: bool = False, by: str | None = None, **call: Any) -> dict[str, dict[str, Any]]:
    """Confirm the goldens still `awaiting` it (of `qids`), and store what came of each. `raw`: the truth package
    (default: the set's own). No call starts after `minutes`, but the first `parallel` always do: those left out
    are not in what is returned, and the next call takes them. Nor are those that would take more than `calls` paid
    calls. A verdict kept before is used where it still answers (answers_now), and costs nothing. `again` asks all of
    `qids` anew, those an agent settled included. `by`: the workflow run that asks.

    A stop (Ctrl-C, or an error that ends the pass) starts no more calls, keeps what finished, and is raised again. A
    call is on disk at its full limit before it is made, so one that a stop of any kind cuts off is counted as spent."""
    cases = golden_routes.cases_by_qid(set_dir)
    for q in qids or []:
        if q not in cases:
            raise SystemExit(f"Refused: no question {q!r} in {set_dir}.")
    chosen = awaiting(cases, qids, again)
    if not chosen:
        return {}
    for q in chosen:   # a damaged record is refused before a call is paid for
        confirmation(set_dir, q)
    conventions = golden_routes.conventions_told(set_dir)
    sides = sides_of(set_dir, server, raw or raw_args(set_dir))
    approved = approval(set_dir, sides.model) if sides.model else None
    started, done = time.monotonic(), {}
    usd = call.get("max_usd", golden_rules.CONFIRM_USD)
    paying: dict[str, dict[str, Any]] = {}   # each golden an agent was asked about, as it is on disk until the reply
    writing, stop = threading.Lock(), threading.Event()
    looked = [threading.Event() for _ in chosen]   # each golden's: it took its call, or needs none

    def one(n: int, q: str) -> dict[str, Any] | None:
        if stop.is_set() or n >= parallel and minutes is not None and time.monotonic() - started > minutes * 60:
            looked[n].set()
            return None

        def asking(out: dict[str, Any]) -> None:
            if calls is not None:   # they go to the goldens in order, not to the first thread here
                for earlier in looked[:n]:
                    earlier.wait()
            if stop.is_set():
                raise concurrent.futures.CancelledError
            with writing:
                if calls is not None and len(paying) >= calls:
                    raise NoCallLeft
                paying[q] = {**out, "outcome": "unknown", "costUsd": usd, "costEstimatedUsd": usd,
                             "error": "stopped before the agent's reply was read"}
                keep(set_dir, q, paying[q])
            looked[n].set()
        try:
            return confirm_one(cases[q], set_dir, sides, conventions, asking, again=again, by=by, stop=stop, **call)
        except NoCallLeft:
            return None
        finally:
            looked[n].set()

    def take(f: concurrent.futures.Future, q: str) -> None:
        # Stored one by one: a stop keeps the calls already paid for.
        try:
            came = f.result()
        except (golden_rows.GoldenRowsError, OSError, ValueError) as exc:   # this one golden cannot be read
            came = {"at": golden_routes.now(), **paying.get(q, {}), "outcome": "unknown", "error": str(exc)[:300]}
        if came is None:
            return
        came = {**came, **({"approval": approved} if approved and came.get("restsOn") != "raw" else {})}
        with writing:
            store(set_dir, cases, {q: came})
        done[q] = {k: v for k, v in came.items() if k != "apart"}
    asked: dict[concurrent.futures.Future, str] = {}
    with concurrent.futures.ThreadPoolExecutor(parallel) as pool:
        try:
            for n, q in enumerate(chosen):
                asked[pool.submit(one, n, q)] = q
            for f in concurrent.futures.as_completed(asked):
                take(f, asked[f])
        except BaseException:
            stop.set()
            pool.shutdown(wait=True, cancel_futures=True)
            for f, q in asked.items():
                if q not in done and not f.cancelled() and f.exception() is None:
                    take(f, q)
            raise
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
        out.append(f"a mistake in the model: {len(found)} ({golden_routes.named(found, held)}). It moves no score. "
                   f"diagnose.py files it with the next run on this model (in gold/: `confirmation.modelFinding`)")
    if any(c.get("approval") == "unknown" for c in done.values()):
        out.append("approval unknown: nothing shows a person let this model in, because eval.toml has no [published] "
                   "and the model's repository no git remote")
    kept = sum(1 for c in done.values() if "n" in c)   # read back from its record (keep): paid for before
    paid = [c for c in done.values() if "costUsd" in c and "n" not in c]
    return [*out, f"{len(paid)} agent call(s), ${sum(c['costUsd'] or 0 for c in paid):.2f}"
            + (f"; {kept} kept verdict(s) used, free (to ask again: --promote --qid <q>)" if kept else "")]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("query").add_argument("text")
    return run_query(ap.parse_args(argv).text, pathlib.Path.cwd())


if __name__ == "__main__":
    sys.exit(main())
