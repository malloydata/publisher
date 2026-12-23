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
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import os
import pathlib
import sys
import time
from typing import Any

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))

import agent_harness  # noqa: E402
import ledger  # noqa: E402
from boxes import golden_rules  # noqa: E402
from boxes.collect_rules import GROUPS, LOG_TAG, question_id, split_for  # noqa: E402

TOOLS = ("mcp__publisher__get_context", "mcp__publisher__execute_query",
         "mcp__publisher__compile_model", "Read", "Grep", "Glob")
TRUTH_QUERY = HERE / "truth_query.py"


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
  2017>", "evidence": [{{"query": "<Malloy>", "result": "<what it returned>"}},
  {{"query": "<a second Malloy query, by another route>", "result": "..."}}]}}.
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
    f = set_dir / "set.json"
    said = json.loads(f.read_text()).get("conventions") if f.is_file() else None
    kept = [{k: c[k] for k in ("id", "term", "means") if c.get(k)} for c in said or [] if isinstance(c, dict)]
    if not kept:
        return ""
    return ("\n\nThe business said what these words mean, and it is settled where one applies to the question. A "
            "golden that uses one has the authority `business_definition`, and names it in `definitions` as "
            '{"term": "<word>", "source": "attested", "convention": "<id>"}:\n\n'
            + json.dumps(kept, indent=1, ensure_ascii=False))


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
            "evidence": [{"query": str(e["query"]), "result": str(e.get("result", ""))} for e in ev[:2]]}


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
                            "tags": [LOG_TAG], "family": qid, "weight": c.get("asks", 1)}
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
    import publisher_rest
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


def target_texts(a) -> list[str]:
    """The target model's text: [model] repo in the set's eval.toml, else
    --target-dir; none when neither names a folder."""
    import config
    root = None
    try:
        repo = config.load(a.set_dir).get("model", "repo")
        root = pathlib.Path(repo) if repo else None
    except Exception:  # noqa: BLE001 -- no eval.toml: fall back to the flag
        root = None
    root = root or a.target_dir
    if not root or not pathlib.Path(root).is_dir():
        return []
    return [f.read_text(errors="replace") for f in config.malloy_files(pathlib.Path(root))]


def money(usd: float | None) -> str:
    return "cost unknown" if usd is None else f"${usd:.2f}"


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--candidates", required=True, type=pathlib.Path)
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--target-dir", type=pathlib.Path, default=None,
                    help="without --truth-url: the model's directory, the agent's working directory")
    ap.add_argument("--truth-url", default=None, help="the Publisher serving the truth model "
                    "(the truth server, or your host's address)")
    ap.add_argument("--truth-environment", default=None)
    ap.add_argument("--truth-package", default=None, help="the package holding it: the history package, optimization")
    ap.add_argument("--truth-model", default="truth.malloy", help="its path in that package")
    ap.add_argument("--truth-version", default=None,
                    help="the published version of that package to read (default: latest)")
    ap.add_argument("--source", required=True, help="where the questions came from, e.g. the log window")
    ap.add_argument("--mcp-url", default="http://127.0.0.1:4040/mcp")
    ap.add_argument("--model", default="opus")
    ap.add_argument("--parallel", type=int, default=6)
    ap.add_argument("--minutes", type=float, default=7)
    ap.add_argument("--allow-unparsed-json", action="store_true",
                    help="derive even when the target parses a JSON column the truth model does not")
    a = ap.parse_args(argv)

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
        cwd, how = a.target_dir, ""
        print(f"# no truth model: deriving through {a.mcp_url}; each golden will rest on the model only",
              file=sys.stderr)

    conventions = conventions_text(a.set_dir)

    def derive(c: dict[str, Any]) -> tuple[dict[str, Any], str] | None:
        if time.monotonic() > deadline:
            return None
        r = agent_harness.spawn_agent(
            PROMPT.format(question=c["question"]) + conventions + ("\n\n" + how if how else ""),
            skills=[], files=agent_harness.role_files("deriver"),
            skills_root=agent_harness.skills_roots(), model=a.model,
            mcp_url=None if truth else a.mcp_url,
            tools=truth_tools() if truth else TOOLS, cwd=cwd, turns=30,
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
    with futures.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as pool, out.open("a") as f:
        for res in pool.map(derive, todo):
            if res is None:
                counts["not_started"] = counts.get("not_started", 0) + 1
                continue
            case, outcome = res
            f.write(json.dumps(case) + "\n")
            f.flush()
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
