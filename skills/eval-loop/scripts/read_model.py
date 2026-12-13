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
  (any other)       kept, marked "not checked by a script".

A claim the check refutes is reported and not stored. Each other finding is
stored as a Finding (instrument `model_reader`) whose parent is the Subject,
with its failure group (diagnose_rules.finding_group); `R show` lists them.

Cost: one agent call (opus by default, at most 30 turns, Read, Grep, Glob and
the Publisher tools), before the base check. Nothing else is paid.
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

from boxes import diagnose_rules, values  # noqa: E402

import ledger  # noqa: E402

INSTRUMENT = "model_reader"
# The one item of a model reader's Finding stands for the model, not a question.
MODEL_ITEM = "(model)"
CLAIMS = ("same_expression", "example_fails")
REQUEST = """You are the model reader. Follow the malloy-review skill ({skills_dir}/malloy-review/SKILL.md) to
read the whole model under test before any question is answered.

Your working folder holds every model file ({files}). Read every one. You may compile a fragment and
search the served model with the Publisher tools (environment "{environment}", package "{package}").

Report only what reading the model shows, each as one finding with one of these codes:
{codes}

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
          or {{"kind": "quote", "text": "<the lines of the model that show it, quoted>"}}}}
]}}

- Quote definitions and examples exactly as the files hold them: a script checks each claim, and drops
  one it cannot find or that does not hold.
- Nothing about any question or golden: you see the model only.
- No finding is a valid reply: {{"findings": []}}.
"""


def model_files(repo: pathlib.Path) -> list[pathlib.Path]:
    """The package's model files, as golden_routes.request lays them down."""
    return [f for f in sorted(repo.rglob("*.malloy"))
            if not any(p in ("node_modules", "evals", "publisher_data") or p.startswith(".")
                       for p in f.relative_to(repo).parts)]


def request(set_dir: pathlib.Path, out_dir: pathlib.Path, skills_dir: str = "{skills_dir}") -> str:
    """Lay down the reader's working folder (the model text only) and return the request."""
    import golden_routes  # noqa: E402
    server = golden_routes.Server(set_dir)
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


def check(reply: dict[str, Any], model_text: str, compile_on: Callable[[str], tuple]) -> list[dict[str, Any]]:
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
        else:
            state, why = "not checked by a script", "a quote: the agent's reading"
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
    import golden_routes  # noqa: E402
    repo = golden_routes.Server(set_dir).repo
    return "\n".join(f.read_text() for f in model_files(repo)) if repo and repo.is_dir() else ""


def compiler(set_dir: pathlib.Path, publisher: str | None) -> Callable[[str], tuple]:
    import golden_routes  # noqa: E402
    import publisher_rest  # noqa: E402
    s = golden_routes.Server(set_dir, publisher)
    fn = COMPILE or publisher_rest.compiled_sql
    return lambda text: fn(s.publisher, s.environment, s.package, s.model_path, text)


def store_reply(set_dir: pathlib.Path, record_dir: pathlib.Path, reply: dict[str, Any],
                publisher: str | None = None) -> tuple[list[values.Finding], list[dict[str, Any]]]:
    """Check the reply's claims and store what holds, under the served model's Subject."""
    from boxes import pin
    from boxes.store import Store
    server = pin.server_of(set_dir)
    if publisher:
        server.publisher = publisher
    s = pin.subject(server)
    st = Store(record_dir, s.package)
    if not st.rows("subject", subject_id=s.id):
        st.write_subject(s)
    checked = check(reply, model_text(set_dir), compiler(set_dir, publisher))
    fs = findings(checked, s.id, at=ledger.now())
    st.write_findings(s.id, fs, batch=f"model_{s.id}")
    refuted = [c for c in checked if c["checked"] == "refuted"]
    # That the model was read, with nothing found too, and what was refuted: R show reads it.
    f = reading_file(record_dir, s.id)
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(json.dumps({"subject": s.id, "at": ledger.now(), "stored": [x.id for x in fs],
                             "refuted": [{"code": r.get("code"), "why": r["check_why"]} for r in refuted]}, indent=1))
    return fs, refuted


def reading_file(record_dir: pathlib.Path | str, subject_id: str) -> pathlib.Path:
    """Where a model reading of one Subject is noted, beside the record's rows."""
    return pathlib.Path(record_dir) / "model-reader" / f"{subject_id}.json"


# The agent, replaced in tests, and what it may use: the model files, the compiler and search.
SPAWN: Callable[..., Any] | None = None
TOOLS = ("mcp__publisher__get_context", "mcp__publisher__compile_model", "Read", "Grep", "Glob")


def ask(set_dir: pathlib.Path, work: pathlib.Path, model: str = "opus") -> dict[str, Any]:
    """Send the request to the model reader and return its reply."""
    import agent_harness  # noqa: E402
    from boxes import pin
    text = request(set_dir, work)
    spawn = SPAWN or agent_harness.spawn_agent
    r = spawn(text, skills=[], files=agent_harness.role_files("model_reader"),
              skills_root=agent_harness.skills_roots(), model=model, mcp_url=pin.server_of(set_dir).mcp_url,
              tools=TOOLS, cwd=work, turns=30, timeout=900)
    return agent_harness.last_json_object(getattr(r, "text", "") or "") or {}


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
        import tempfile
        reply = ask(a.set_dir, a.work or pathlib.Path(tempfile.mkdtemp(prefix="model-reader-")), a.model)
    else:
        reply = json.loads(a.reply.read_text())
    fs, refuted = store_reply(a.set_dir, a.record, reply, a.publisher)
    print(f"model reader: {len(fs)} finding(s) stored, {len(refuted)} claim(s) refuted")
    for line in lines(fs):
        print(f"  {line}")
    for r in refuted:
        print(f"  refuted: {r.get('code')}: {r['check_why']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
