#!/usr/bin/env python3
"""The model reader (DI2): an agent reads one model version before any answer run. Stdlib only.

  python3 read_model.py request --set <set> --out <dir>           the request and its working folder
  python3 read_model.py ask     --set <set> --record <out>         start the agent, check its reply, store it
  python3 read_model.py check   --set <set> --record <out> --reply <reply.json>
  python3 read_model.py show    --record <out> --subject <id>      the stored findings of a model version

The model reader is Diagnose with a model version as its only input and no
scores (reference/framework.md, "Where to look for a failure", V1). It follows
the malloy-review skill, reads every model file, and may compile and search
the served model. It reports only what reading the model can show: two
definitions or two descriptions of one thing, a default that is not stated, a
wrong route left reachable, an example that does not compile
(diagnose_rules.MODEL_READER_CODES). The agent judges; this script only checks
what the agent claims:

  same_expression   two fields share one expression: each quoted definition
                    is in the model text, and the expressions are equal once
                    spaces are ignored.
  example_fails     a description's example does not compile: the served
                    model compiles it (POST .../compile), and it fails.
  different_numbers two queries that would return the same number if the
                    names and descriptions were right: the served model runs
                    both (free), and they differ. The reader cannot run a
                    query, so it names the pair and the script finds out.
                    The same number refutes the claim; a query that does not
                    run leaves it "not checked by a script", with why.
  published_copy    a source built on another source, both published: the
                    model's files declare the one on the other, and the
                    served model publishes both (read from the server, never
                    guessed). Search then returns the copy of every field of
                    the source it is built on, and a curate edit fixes it.
  (any other)       kept, marked "not checked by a script".

A claim the check refutes is reported and not stored. Each other finding is
stored as a Finding (instrument `model_reader`) whose parent is the Subject,
with its failure group (diagnose_rules.finding_group); `R show` lists them.

The reader runs once for a workflow run: on the model the run starts from,
before the base check. After a kept edit it is not run again in that run; the
next run reads the kept model as its base.

Cost: one agent call (opus by default, at most 30 turns), before the base
check. Nothing else is paid. The agent holds Read, Grep, Glob and two
Publisher tools, get_context and compile_model, and no other tool exists in
its session (BUILTINS, MCP_TOOLS, `mcp_denied`).
`ask` prints what the call cost and keeps it, with the session's transcript,
in the reading's note: <record>/model-reader/<subject>.json (`cost_usd`,
`transcript`, `workflow`), which R's spend line reads.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import re
import shutil
import sys
from typing import Any, Callable

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

from boxes import diagnose_rules, score_rules, values  # noqa: E402

import ledger  # noqa: E402

INSTRUMENT = "model_reader"
# The one item of a model reader's Finding stands for the model, not a question.
MODEL_ITEM = "(model)"
CLAIMS = ("same_expression", "example_fails", "different_numbers", "published_copy")
# What one reading is expected to cost, for a budget check before it is paid for. Three paid readings
# of storefront (six model files, opus) cost $0.31 to $0.48 each, as the script printed them.
READ_USD = 0.5
REQUEST = """You are the model reader. Follow the malloy-review skill ({skills_dir}/malloy-review/SKILL.md) to
read the whole model under test before any question is answered.

Your working folder holds every model file ({files}). Read every one. You may compile a fragment and
search the served model with the Publisher tools (environment "{environment}", package "{package}").

Report only what reading the model shows, each as one finding with one of these codes:
{codes}

Look in particular for these four, which cost real answer runs when nobody read for them:
- Two fields with one name, one label or one description, on one source or on two, that can return
  different numbers (a `customer_count` on two sources; a dimension and a measure with one label).
  Code CONFLICTING-DEFINITIONS, or AMBIGUOUS when the model states no default between them. Give a
  `different_numbers` claim: you cannot run a query, so name the two queries and a script runs both.
- A measure whose description does not say which rows it counts (every line, or only some
  statuses; every customer, or only those with an order). Code AMBIGUOUS, with a `quote` claim.
- A description that the model's own filters or joins contradict (a source described as every
  customer that a `where:` or an inner join narrows; a parameter described as a minimum that the
  filter treats as an exact value). Code MISLED, with a `different_numbers` claim when two queries
  would agree if the description were true, else a `quote` claim.
- A source built on another source of the package (`source: tiles is orders extend {{ ... }}`, in a
  report file, a data app's file or a model file) when the package publishes both: it has no
  `index.malloy` at its root, or its `index.malloy` exports both. Search then returns that source's
  copy of every field of the one it is built on, and a query on the copy can read other rows (a
  `where:` on it). Code REACHABLE-WRONG-ROUTE, with a `published_copy` claim. One finding per source
  that others are built on, naming every source built on it. A script reads the served model for
  whether each is published.

Answer with ONE JSON object and nothing after it:

{{"findings": [
  {{"code": "<one of the codes above>",
    "fields": ["<kind:source:name>", ...],
    "what": "<one or two plain sentences: what a reader of this model would get wrong>",
    "claim": {{"kind": "same_expression",
               "definitions": ["<the first definition, quoted from the file: `name is <expression>`>",
                               "<the second definition, quoted the same way>"]}}
          or {{"kind": "example_fails", "example": "<the Malloy text of the example, quoted>",
               "where": "<file and the field or source whose description holds it>"}}
          or {{"kind": "different_numbers",
               "queries": ["run: <source> -> {{ aggregate: n is <the first field> }}",
                           "run: <source> -> {{ aggregate: n is <the second field> }}"]}}
          or {{"kind": "published_copy", "built_on": "<the source the others are built on>",
               "sources": ["<a source built on it>", ...]}}
          or {{"kind": "quote", "text": "<the lines of the model that show it, quoted>"}}}}
]}}

- Quote definitions and examples exactly as the files hold them: a script checks each claim, and drops
  one it cannot find or that does not hold.
- A `different_numbers` claim names two queries over what the model publishes (never `.table(` or
  `.sql(`), each returning one number, that a reader of the names and descriptions would expect to
  agree. A script runs both on the served model and keeps the finding only when they differ.
- Nothing about any question or golden: you see the model only.
- No finding is a valid reply: {{"findings": []}}.
"""


# The model server and repo the set's eval.toml names (golden_routes.Server), replaced in tests.
SERVER: Callable[..., Any] | None = None


def server_of(set_dir: pathlib.Path, publisher: str | None = None) -> Any:
    if SERVER is not None:
        return SERVER(set_dir, publisher)
    import golden_routes  # noqa: E402
    return golden_routes.Server(set_dir, publisher)


def model_files(repo: pathlib.Path) -> list[pathlib.Path]:
    """The package's model files, as golden_routes.request lays them down."""
    return [f for f in sorted(repo.rglob("*.malloy"))
            if not any(p in ("node_modules", "evals", "publisher_data") or p.startswith(".")
                       for p in f.relative_to(repo).parts)]


def request(set_dir: pathlib.Path, out_dir: pathlib.Path, skills_dir: str = "{skills_dir}") -> str:
    """Lay down the reader's working folder (the model text only) and return the request."""
    server = server_of(set_dir)
    if not server.repo or not server.repo.is_dir():
        raise SystemExit("Refused: eval.toml's [model] repo names no folder, so there is no model to read.\n"
                         "Fix: set [model] repo to the package folder.")
    out_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for f in model_files(server.repo):
        rel = f.relative_to(server.repo)
        (out_dir / "model" / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, out_dir / "model" / rel)
        files.append(f"model/{rel.as_posix()}")
    codes = "\n".join(f"- `{c}`: {diagnose_rules.FAILURE_GROUPS[diagnose_rules.group_of(c)]['words']}"
                      for c in diagnose_rules.MODEL_READER_CODES)
    return REQUEST.format(skills_dir=skills_dir, files=", ".join(files), codes=codes,
                          environment=server.environment, package=server.package)


# ---------------------------------------------------------------- checking the claims

def flat(text: str) -> str:
    """Text with every run of spaces made one space."""
    return " ".join(str(text or "").split())


def expression(definition: str) -> str | None:
    """The expression of a quoted definition `name is <expression>`, spaces made one."""
    m = re.match(r"^\s*[\w.`]+\s+is\s+(.+)$", flat(definition))
    return m.group(1).strip() if m else None


def check_same_expression(claim: dict[str, Any], model_text: str) -> tuple[str, str]:
    """(confirmed | refuted, why) for a claim that two fields share one expression."""
    defs = [d for d in claim.get("definitions") or [] if isinstance(d, str)]
    if len(defs) != 2:
        return "refuted", "the claim quotes no two definitions"
    text = flat(model_text)
    missing = [d for d in defs if flat(d) not in text]
    if missing:
        return "refuted", f"not in the model text: {missing[0][:80]}"
    a, b = (expression(d) for d in defs)
    if a is None or b is None or a != b:
        return "refuted", "the two expressions differ"
    return "confirmed", f"both define `{a[:80]}`"


# How an example is compiled: publisher_rest.compiled_sql, replaced in tests.
COMPILE: Callable[..., tuple[str | None, str | None]] | None = None


def check_example_fails(claim: dict[str, Any], model_text: str, compile_on: Callable[[str], tuple]) -> tuple[str, str]:
    """(confirmed | refuted, why) for a claim that an example in the model does not compile."""
    ex = str(claim.get("example") or "")
    if not ex.strip() or flat(ex) not in flat(model_text):
        return "refuted", "the example is not quoted from the model text"
    sql, why = compile_on(ex)
    if sql is None and why and (why.startswith("compile error") or why.startswith("HTTP 4")):
        return "confirmed", why[:160]
    return "refuted", "it compiles" if sql else f"it could not be checked: {why}"


# How a query is run: publisher_rest.timed_query, replaced in tests.
QUERY: Callable[..., dict[str, Any]] | None = None
# A claim's query reads only what the model publishes, as a golden's route does.
REFUSED_IN_QUERY = (".table(", ".sql(")
UNCHECKED = "not checked by a script"


def number_said(rows: list[Any]) -> str:
    """What a query returned, short: its one value, or how many rows."""
    if len(rows) == 1:
        vals = list(rows[0].values()) if isinstance(rows[0], dict) else [rows[0]]
        if len(vals) == 1:
            return f"{vals[0]!r}"
    return f"{len(rows)} row(s)"


def check_different_numbers(claim: dict[str, Any], run_on: Callable[[str], dict[str, Any]] | None) -> tuple[str, str]:
    """(confirmed | refuted | not checked by a script, why) for a claim that two queries a reader
    would expect to agree return different numbers. Each is run on the served model. They differ:
    confirmed. They agree: refuted, which is evidence. One did not run: no evidence either way, so
    the claim is kept unchecked and the reason says which query and why."""
    qs = [q.strip() for q in claim.get("queries") or [] if isinstance(q, str) and q.strip()]
    if len(qs) != 2:
        return "refuted", "the claim names no two queries"
    bad = [x.strip() for q in qs for x in REFUSED_IN_QUERY if x in f" {q} "]
    if bad:
        return "refuted", f"a query uses {', '.join(sorted(set(bad)))}: it must read only what the model publishes"
    if run_on is None:
        return UNCHECKED, "no model server to run the two queries on"
    got = []
    for n, q in enumerate(qs, 1):
        r = run_on(q) or {}
        if r.get("error") or r.get("rows") is None:
            return UNCHECKED, f"query {n} did not run: {str(r.get('error') or 'no rows came back')[:160]}"
        got.append(r["rows"])
    a, b = ([list(r.values()) if isinstance(r, dict) else r for r in rows] for rows in got)
    if score_rules.rows_close(a, b):
        return "refuted", f"both return {number_said(got[0])}"
    return "confirmed", f"they differ: {number_said(got[0])} against {number_said(got[1])}"


# The package's sources as its files declare them (each with the source it is built on), and the
# sources the served model publishes: (golden_routes.declared_sources, golden_routes.compiled).
SURFACE: Callable[..., tuple[dict[str, Any], set[str]]] | None = None


def surface(set_dir: pathlib.Path, publisher: str | None) -> Callable[[], tuple[dict[str, Any], set[str]]]:
    """How the claim check reads which sources are built on which (the model's files) and which the
    served model publishes (the server's own list, so a curated package reads as curated)."""
    def read() -> tuple[dict[str, Any], set[str]]:
        if SURFACE is not None:
            return SURFACE(set_dir, publisher)
        import golden_routes  # noqa: E402
        s = server_of(set_dir, publisher)
        return golden_routes.declared_sources(s), set(golden_routes.compiled(s))
    return read


def check_published_copy(claim: dict[str, Any],
                         read: Callable[[], tuple[dict[str, Any], set[str]]] | None) -> tuple[str, str]:
    """(confirmed | refuted | not checked by a script, why) for a claim that sources built on another
    source are published beside it. Built on: the model's files declare it so, directly or through
    another source (golden_rules.built_on). Published: the served model lists the source. Confirmed
    names every published source built on it, whether or not the claim did."""
    from boxes import golden_rules
    base = str(claim.get("built_on") or "").strip()
    said = [str(x).strip() for x in claim.get("sources") or [] if str(x).strip()]
    if not base or not said:
        return "refuted", "the claim names no source and the sources built on it"
    if read is None:
        return UNCHECKED, "no model server to read the published sources from"
    try:
        defs, published = read()
    except Exception as exc:  # noqa: BLE001 -- a server that cannot be read says nothing either way
        return UNCHECKED, f"the published sources could not be read: {str(exc)[:160]}"
    built = golden_rules.built_on({k: (v or {}).get("parent") for k, v in defs.items()}, base)
    wrong = [x for x in said if x not in built]
    if wrong:
        return "refuted", f"the model's files do not declare {', '.join(wrong)} on {base}"
    if base not in published:
        return "refuted", f"the served model does not publish {base}"
    live = [x for x in built if x in published]
    if not live:
        return "refuted", f"the served model publishes none of the sources built on {base} ({', '.join(built)})"
    return "confirmed", f"the served model publishes {base} and, built on it, {', '.join(live)}"


def check(reply: dict[str, Any], model_text: str, compile_on: Callable[[str], tuple],
          run_on: Callable[[str], dict[str, Any]] | None = None,
          surface_of: Callable[[], tuple[dict[str, Any], set[str]]] | None = None) -> list[dict[str, Any]]:
    """Each finding of the reply with `checked` (confirmed, refuted, not checked by a script) and why.
    A finding whose code is not a model reader's is refuted."""
    out = []
    for f in reply.get("findings") or []:
        if not isinstance(f, dict):
            continue
        claim = f.get("claim") if isinstance(f.get("claim"), dict) else {}
        if f.get("code") not in diagnose_rules.MODEL_READER_CODES:
            state, why = "refuted", f"{f.get('code')!r} is not a model reader's code"
        elif claim.get("kind") == "same_expression":
            state, why = check_same_expression(claim, model_text)
        elif claim.get("kind") == "example_fails":
            state, why = check_example_fails(claim, model_text, compile_on)
        elif claim.get("kind") == "different_numbers":
            state, why = check_different_numbers(claim, run_on)
        elif claim.get("kind") == "published_copy":
            state, why = check_published_copy(claim, surface_of)
        else:
            state, why = UNCHECKED, "a quote: the agent's reading"
        out.append({**f, "checked": state, "check_why": why})
    return out


def findings(checked: list[dict[str, Any]], subject_id: str, at: str = "") -> list[values.Finding]:
    """The stored Findings: every finding the check did not refute, its parent the Subject."""
    return [values.Finding(
        instrument=INSTRUMENT, scorecard_id="", measurement_id="", subject_id=subject_id,
        need=", ".join(str(x) for x in f.get("fields") or []), cause=str(f.get("what") or "")[:500],
        code=f["code"], owner="model", model={},
        # No question: the model reader reads the model alone. The item names the model in the qid's place.
        items=[{"qid": MODEL_ITEM, "fields": f.get("fields") or [], "claim": f.get("claim") or {},
                "checked": f["checked"], "check_why": f["check_why"]}],
        at=at, failure_group=diagnose_rules.finding_group(f["code"]))
        for f in checked if f["checked"] != "refuted"]


def lines(fs: list[values.Finding]) -> list[str]:
    """What R show and `show` print: one line a finding, grouped by failure group."""
    out = []
    for f in sorted(fs, key=lambda x: (x.failure_group, x.code)):
        i = f.items[0] if f.items else {}
        out.append(f"{f.failure_group} {f.code}: {f.need or '(no field named)'}: {f.cause} ({i.get('checked')})")
    return out


# ---------------------------------------------------------------- the command

def model_text(set_dir: pathlib.Path) -> str:
    repo = server_of(set_dir).repo
    return "\n".join(f.read_text() for f in model_files(repo)) if repo and repo.is_dir() else ""


def compiler(set_dir: pathlib.Path, publisher: str | None) -> Callable[[str], tuple]:
    import publisher_rest  # noqa: E402
    s = server_of(set_dir, publisher)
    fn = COMPILE or publisher_rest.compiled_sql
    return lambda text: fn(s.publisher, s.environment, s.package, s.model_path, text)


def runner(set_dir: pathlib.Path, publisher: str | None) -> Callable[[str], dict[str, Any]]:
    """Run one query on the served model: free, and it changes nothing."""
    import publisher_rest  # noqa: E402
    s = server_of(set_dir, publisher)
    fn = QUERY or publisher_rest.timed_query
    return lambda text: fn(s.publisher, s.environment, s.package, s.model_path, text)


def open_workflow(record_dir: pathlib.Path) -> str | None:
    """The workflow run open in this record folder: `workflow` in R's state.json. None when there is none."""
    try:
        return json.loads((pathlib.Path(record_dir) / "state.json").read_text()).get("workflow") or None
    except (OSError, ValueError, AttributeError):
        return None


def read_in(record_dir: pathlib.Path, workflow: str | None) -> list[dict[str, Any]]:
    """The reading notes of one workflow run in this record folder; empty when the model was not read in it."""
    out = []
    for f in sorted((pathlib.Path(record_dir) / "model-reader").glob("*.json")):
        try:
            note = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if workflow and isinstance(note, dict) and note.get("workflow") == workflow:
            out.append(note)
    return out


def store_reply(set_dir: pathlib.Path, record_dir: pathlib.Path, reply: dict[str, Any],
                publisher: str | None = None, call: dict[str, Any] | None = None
                ) -> tuple[list[values.Finding], list[dict[str, Any]]]:
    """Check the reply's claims and store what holds, under the served model's Subject. `call` is what
    `ask` kept of the agent call (its cost and transcript); None for a reply checked from a file."""
    from boxes import pin
    from boxes.store import Store
    server = pin.server_of(set_dir)
    if publisher:
        server.publisher = publisher
    s = pin.subject(server)
    st = Store(record_dir, s.package)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    checked = check(reply, model_text(set_dir), compiler(set_dir, publisher), runner(set_dir, publisher),
                    surface(set_dir, publisher))
    fs = findings(checked, s.id, at=ledger.now())
    st.write_findings(s.id, fs, batch=f"model_{s.id}")
    refuted = [c for c in checked if c["checked"] == "refuted"]
    # That the model was read, with nothing found too, what was refuted, and what the call cost: R show
    # and R's spend line read it.
    call = call or {}
    f = reading_file(record_dir, s.id)
    f.parent.mkdir(parents=True, exist_ok=True)
    workflow = open_workflow(record_dir)
    # A second reading of this model in the same workflow run replaces the findings and adds its cost:
    # `cost_usd` is what the run paid for readings of this model, over `calls` agent calls.
    before = next((n for n in read_in(record_dir, workflow) if n.get("subject") == s.id), {})
    paid = [c for c in (before.get("cost_usd"), call.get("cost_usd")) if c is not None]
    f.write_text(json.dumps({"subject": s.id, "at": ledger.now(), "stored": [x.id for x in fs],
                             "refuted": [{"code": r.get("code"), "why": r["check_why"]} for r in refuted],
                             "workflow": workflow, "cost_usd": round(sum(paid), 4) if paid else None,
                             "calls": int(before.get("calls") or 0) + (1 if call else 0),
                             "transcript": call.get("transcript") or before.get("transcript"),
                             "turns": call.get("turns"),
                             "tools_outside": call.get("tools_outside") or []}, indent=1))
    return fs, refuted


def reading_file(record_dir: pathlib.Path | str, subject_id: str) -> pathlib.Path:
    """Where a model reading of one Subject is noted, beside the record's rows."""
    return pathlib.Path(record_dir) / "model-reader" / f"{subject_id}.json"


# The agent, replaced in tests, and what it may use: the model files, the compiler and search.
SPAWN: Callable[..., Any] | None = None
# The CLI's own tools that exist in the reader's session: these and no other (`--tools`).
BUILTINS = ("Read", "Grep", "Glob")
# The Publisher tools it holds, by bare name. Every other tool the server offers is taken out of its
# session by name (`mcp_denied`): paid run 7's reader was offered all thirteen and spent 4 of its 13
# turns on `execute_query` calls that were refused.
MCP_TOOLS = ("get_context", "compile_model")
TOOLS = (*(f"mcp__publisher__{t}" for t in MCP_TOOLS), *BUILTINS)


def mcp_denied(mcp_url: str | None, held: tuple[str, ...] = MCP_TOOLS) -> tuple[str, ...]:
    """The Publisher tools the reader does not hold, to remove from its session: every tool this
    server is known to offer (run_baseline.PUBLISHER_MCP_TOOLS) and every one it lists now, less
    `held` (MCP_TOOLS for the reader). The live list covers a tool the server gained since the known list was written."""
    import agent_harness  # noqa: E402
    from run_baseline import PUBLISHER_MCP_TOOLS  # noqa: E402
    return agent_harness.mcp_denied(held, [*PUBLISHER_MCP_TOOLS, *agent_harness.mcp_tool_names(mcp_url)])


def ask(set_dir: pathlib.Path, work: pathlib.Path, model: str = "opus",
        record_dir: pathlib.Path | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Send the request to the model reader. Returns (its reply, what the call left: `cost_usd`,
    `turns`, `transcript` (the session's stream, kept under <record>/model-reader/, as a path from
    the record folder), `tools_outside` (tools its session held that are not the reader's)).

    The reader reads and reports; it edits nothing and runs nothing. `--allowedTools` only says which
    tools need no permission: it removes none. Paid run 6's reader held Bash for that reason and ran
    a command with it. So the built-ins are named (`builtins`, which is `--tools`: no other exists in
    the session) and the edit and shell tools are blocked by name as well. The Publisher tools are
    not built-ins: each one the reader does not hold is blocked by name too (`mcp_denied`)."""
    import agent_harness  # noqa: E402
    from boxes import pin
    text = request(set_dir, work)
    spawn = SPAWN or agent_harness.spawn_agent
    mcp_url = pin.server_of(set_dir).mcp_url
    keep = None
    if record_dir is not None:
        stamp = ledger.now().replace("-", "").replace(":", "")
        keep = pathlib.Path(record_dir) / "model-reader" / f"reading-{stamp}.jsonl"
    r = spawn(text, skills=[], files=agent_harness.role_files("model_reader"),
              skills_root=agent_harness.skills_roots(), model=model, mcp_url=mcp_url,
              tools=TOOLS, builtins=BUILTINS,
              blocked=(*agent_harness.NO_EDITS, *agent_harness.NO_SHELL, *mcp_denied(mcp_url)),
              cwd=work, turns=30, timeout=900, save_transcript=keep)
    held = agent_harness.held_tools(getattr(r, "events", None) or [])
    call = {"cost_usd": getattr(r, "cost_usd", None), "turns": getattr(r, "num_turns", None),
            "transcript": str(keep.relative_to(record_dir)) if keep is not None and keep.is_file() else None,
            "tools_outside": sorted(t for t in held if t not in TOOLS)}
    return agent_harness.last_json_object(getattr(r, "text", "") or "") or {}, call


def cost_said(call: dict[str, Any]) -> str:
    """'$0.82, 14 turns' for the agent call; says so when the agent reported no cost."""
    cost = call.get("cost_usd")
    return ("cost not reported by the agent" if cost is None else f"${float(cost):.2f}") + (
        f", {call['turns']} turns" if call.get("turns") else "")


def read(set_dir: pathlib.Path, record_dir: pathlib.Path, model: str = "opus", work: pathlib.Path | None = None,
         publisher: str | None = None) -> tuple[list[values.Finding], list[dict[str, Any]], dict[str, Any]]:
    """One reading: ask the agent, check its claims, store what holds and the note. Returns
    (the stored Findings, the refuted claims, what the call left). `eval.py optimize` calls this."""
    import tempfile
    reply, call = ask(set_dir, work or pathlib.Path(tempfile.mkdtemp(prefix="model-reader-")), model, record_dir)
    fs, refuted = store_reply(set_dir, record_dir, reply, publisher, call)
    return fs, refuted, call


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("request", "ask", "check", "show"):
        p = sub.add_parser(name)
        if name != "show":
            p.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
            p.add_argument("--publisher", default=None, help="the model server (default: eval.toml's [model])")
        if name in ("ask", "check", "show"):
            p.add_argument("--record", required=True, type=pathlib.Path, help="the out folder R writes to")
        if name == "request":
            p.add_argument("--out", required=True, type=pathlib.Path)
        if name == "ask":
            p.add_argument("--work", type=pathlib.Path, default=None, help="the working folder (default: a temp one)")
            p.add_argument("--model", default="opus")
        if name == "check":
            p.add_argument("--reply", required=True, type=pathlib.Path)
        if name == "show":
            p.add_argument("--subject", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "request":
        print(request(a.set_dir, a.out))
        return 0
    if a.cmd == "show":
        from boxes.store import Store
        for line in lines(Store(a.record, "").model_findings(a.subject)) or ["no finding stored"]:
            print(line)
        return 0
    if a.cmd == "ask":
        fs, refuted, call = read(a.set_dir, a.record, a.model, a.work, a.publisher)
    else:
        call = {}
        fs, refuted = store_reply(a.set_dir, a.record, json.loads(a.reply.read_text()), a.publisher)
    print(f"model reader: {len(fs)} finding(s) stored, {len(refuted)} claim(s) refuted"
          + (f"; the agent call: {cost_said(call)}" if a.cmd == "ask" else ""))
    if call.get("transcript"):
        print(f"  transcript: {a.record / call['transcript']}")
    if call.get("tools_outside"):
        print(f"! the reader's session held tools that are not its own: {', '.join(call['tools_outside'])}")
    for line in lines(fs):
        print(f"  {line}")
    for r in refuted:
        print(f"  refuted: {r.get('code')}: {r['check_why']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
