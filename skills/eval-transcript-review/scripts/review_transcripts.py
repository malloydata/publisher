#!/usr/bin/env python3
"""Review a sample of chat transcripts against a rubric. Stdlib only, plus `claude`.

  python3 review_transcripts.py --out <dir> --run <run-dir> [--run ...]
                                [--transcripts '<glob>' ...] [--set <set-dir>]
                                [--sample 20] [--seed 1] [--rubric rubric.md]
                                [--mcp-url URL --mcp-server NAME]
                                [--model opus] [--parallel 4] [--facts-only]
                                [--findings <run-dir>]

skill:eval-transcript-review is the procedure. This script draws the sample,
works out each transcript's facts (transcript_facts.py), spawns one reviewer
agent per transcript, and writes:

  <out>/facts.jsonl     one line per transcript: its path, id and facts
  <out>/reviews.jsonl   one line per reviewed transcript: every check's result
  <out>/summary.json    pass rates per check, failures by check and owner, and
                        what the reviewers cost (`costUsd`)
  <out>/summary.md      the same, for a person: worst examples per group

No golden is read. A review asks how the agent behaved, not whether its
number was right, so a sample of real traffic needs nothing but its
transcripts. With `--mcp-url` the reviewer can call get_context and
execute_query on the package the transcript used, to re-run a query or to look
for a field search did not return. Without it, the reviewer judges from the
transcript alone, and says so in each check it could not confirm.

THE REVIEWER'S FENCE

It reads; it never edits, never runs a shell, and has no other MCP server
(agent_harness's fence: `--strict-mcp-config`, ALWAYS_BLOCKED, plus Edit,
Write, Bash, Grep and Glob here). Its only file is a copy of the transcript
in a scratch folder, so nothing it can open holds a golden.

`--facts-only` writes facts.jsonl and a facts summary with no agent at all,
which is how to look over thousands of transcripts in seconds.

`--findings <run-dir>` writes one open `issue` event per failed check and owner
group (not `platform`), with `diagnosedBy: eval-transcript-review`, into the
run's findings.jsonl (ledger.replace_findings, replacing what an earlier review
wrote), so the conductor's improve step (skill:eval-improve) picks model
findings up the same way it picks up eval-diagnose's.
"""
from __future__ import annotations

import argparse
import concurrent.futures as futures
import glob
import json
import pathlib
import random
import re
import shutil
import sys
import tempfile
from typing import Any, Callable

HERE = pathlib.Path(__file__).resolve().parent
SKILLS = HERE.parent.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(SKILLS / "eval-loop" / "scripts"))
sys.path.insert(0, str(SKILLS / "eval-answer" / "scripts"))
import transcript_facts  # noqa: E402
from agent_harness import AgentResult  # noqa: E402
from boxes import diagnose_rules  # noqa: E402

DEFAULT_RUBRIC = HERE.parent / "rubric.md"
RESULTS = ("pass", "fail", "na")
# The owners a review may name, and the one it reports without filing
# (boxes/diagnose_rules.py).
OWNERS = diagnose_rules.REVIEW_OWNERS
# A rendered call result is cut here in the prompt; the reviewer reads the
# whole transcript file when it needs more.
RESULT_CAP = 1500
PROMPT_CAP = 60000


def check_ids(rubric: str) -> list[str]:
    """The rubric's checks: every `## <id>` heading."""
    return re.findall(r"^##\s+([a-z][a-z0-9_]*)\s*$", rubric, re.M)


def gather(runs: list[pathlib.Path], patterns: list[str]) -> list[pathlib.Path]:
    found: list[pathlib.Path] = []
    for r in runs:
        found += sorted(r.glob("artifacts/*/answerer.jsonl"))
    for p in patterns:
        found += sorted(pathlib.Path(x) for x in glob.glob(p, recursive=True))
    seen, out = set(), []
    for p in found:
        if p.resolve() not in seen and p.is_file():
            seen.add(p.resolve())
            out.append(p)
    return out


def transcript_id(path: pathlib.Path) -> str:
    """`<run>/<qid>` for an answerer transcript, else the file's stem."""
    if path.name == "answerer.jsonl" and path.parent.parent.name == "artifacts":
        return f"{path.parent.parent.parent.name}/{path.parent.name}"
    return path.stem


def questions(set_dir: pathlib.Path | None) -> dict[str, str]:
    if not set_dir:
        return {}
    cases = set_dir / "cases.jsonl"
    out = {}
    if cases.is_file():
        for line in cases.read_text().splitlines():
            try:
                c = json.loads(line)
            except ValueError:
                continue
            if c.get("qid") and c.get("question"):
                out[c["qid"]] = c["question"]
    return out


def set_rubric(set_dir: pathlib.Path | None, given: pathlib.Path | None) -> pathlib.Path:
    if given:
        return given
    if set_dir and (set_dir / "review-rubric.md").is_file():
        return set_dir / "review-rubric.md"
    return DEFAULT_RUBRIC


def render_transcript(events: list[dict[str, Any]]) -> str:
    """The transcript as numbered calls, results cut to RESULT_CAP, and the
    final answer whole."""
    uses: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for e in events:
        for b in transcript_facts._blocks(e):
            if b.get("type") == "tool_use" and b.get("id"):
                uses[b["id"]] = {"tool": transcript_facts.short_name(b.get("name", "")),
                                 "input": b.get("input")}
                order.append(b["id"])
            elif b.get("type") == "tool_result" and b.get("tool_use_id") in uses:
                uses[b["tool_use_id"]]["result"] = transcript_facts.result_text(b.get("content"))
    lines = []
    for i, cid in enumerate(order, 1):
        u = uses[cid]
        if u["tool"] == "Skill":
            lines.append(f"#{i} Skill {json.dumps(u['input'])}")
            continue
        res = u.get("result", "(no result)")
        cut = f" ... [{len(res) - RESULT_CAP} more characters]" if len(res) > RESULT_CAP else ""
        lines.append(f"#{i} {u['tool']} input: {json.dumps(u['input'], ensure_ascii=False)}")
        lines.append(f"   result: {res[:RESULT_CAP]}{cut}")
    lines.append("FINAL ANSWER:")
    lines.append(transcript_facts.final_answer(events) or "(none)")
    return "\n".join(lines)


PROMPT = """You are reviewing how an analytics agent behaved in one chat transcript.
Follow skill:eval-transcript-review (read its SKILL.md first). You have no golden
and must not look for one: judge behaviour, not whether the number is right.

The question: {question}

The transcript is at {path} (Claude Code stream-json: tool_use and
tool_result blocks). A numbered rendering, results cut, is below; read the file
when you need a result whole.

{tools_note}

THE FACTS (worked out by transcript_facts.py; the lists are leads, not findings):
{facts}

THE RUBRIC (answer every check):
{rubric}

THE TRANSCRIPT:
{rendering}

Reply with ONE JSON object and nothing after it:
{{"checks": [{{"id": "<check id>", "result": "pass|fail|na", "owner": "<owner, for a fail>",
  "confidence": <1-10>, "reason": "<one line>",
  "evidence": [{{"call": "#<n> or answer", "quote": "<short quote>"}}]}}],
 "summary": "<one line: how the agent did>"}}
Owners: {owners}.
"""


def build_prompt(path: pathlib.Path, question: str, facts: dict[str, Any], rubric: str,
                 events: list[dict[str, Any]], can_query: bool) -> str:
    tools_note = ("You may call get_context and execute_query on the package the "
                  "transcript used, to re-run a query the answer relied on or to see "
                  "whether search could have found a better field. Use them only to "
                  "check a lead; a handful of calls at most."
                  if can_query else
                  "You have no data tools in this review. Judge from the transcript "
                  "alone, and lower your confidence where a check needed a query.")
    p = PROMPT.format(question=question or "(not recorded; infer it from the transcript)",
                      path=path, tools_note=tools_note,
                      facts=transcript_facts.render(facts), rubric=rubric,
                      rendering=render_transcript(events), owners=", ".join(OWNERS))
    return p if len(p) <= PROMPT_CAP else p[:PROMPT_CAP] + "\n[rendering cut; read the file]"


def clip(text: Any, n: int) -> str:
    """Cut text to at most n characters at a word boundary, marking the cut."""
    text = str(text or "")
    if len(text) <= n:
        return text
    return text[:n - 3].rsplit(" ", 1)[0].rstrip(" ,;:") + "..."


def parse_review(text: str, ids: list[str]) -> dict[str, Any] | None:
    """The reviewer's JSON, kept to the rubric's checks and known values; a
    check it skipped comes back `missing`, never guessed."""
    import agent_harness  # noqa: PLC0415
    obj = agent_harness.last_json_object(text or "")
    if not isinstance(obj, dict) or not isinstance(obj.get("checks"), list):
        return None
    got: dict[str, dict[str, Any]] = {}
    for c in obj["checks"]:
        if not isinstance(c, dict) or c.get("id") not in ids or c["id"] in got:
            continue
        result = c.get("result") if c.get("result") in RESULTS else "missing"
        owner = c.get("owner") if c.get("owner") in OWNERS else None
        try:
            conf = max(1, min(10, int(c.get("confidence"))))
        except (TypeError, ValueError):
            conf = None
        ev = [e for e in (c.get("evidence") or []) if isinstance(e, dict)][:5]
        got[c["id"]] = {"id": c["id"], "result": result,
                        "owner": owner if result == "fail" else None,
                        "confidence": conf, "reason": clip(c.get("reason"), 400),
                        "evidence": [{"call": str(e.get("call") or "")[:20],
                                      "quote": clip(e.get("quote"), 200)} for e in ev]}
    checks = [got.get(i) or {"id": i, "result": "missing", "owner": None, "confidence": None,
                             "reason": "the reviewer did not answer this check", "evidence": []}
              for i in ids]
    return {"checks": checks, "summary": clip(obj.get("summary"), 400)}


# The reviewer agent's result: its text, and its cost, which the run records.
Reviewer = Callable[[str, pathlib.Path], AgentResult]


def spawn_reviewer(a: argparse.Namespace) -> Reviewer:
    import agent_harness  # noqa: PLC0415
    tools = ["Read"]
    if a.mcp_url:
        tools += [f"mcp__{a.mcp_server}__get_context", f"mcp__{a.mcp_server}__execute_query"]
    blocked = (*agent_harness.NO_EDITS, *agent_harness.NO_SHELL, "Grep", "Glob")

    def review(prompt: str, workdir: pathlib.Path) -> AgentResult:
        return agent_harness.spawn_agent(
            # The rubric is in the prompt, so the default rubric.md is not
            # installed beside it (agent_harness.ROLE_FILES).
            prompt, skills=[], files=agent_harness.role_files("reviewer"),
            skills_root=agent_harness.skills_roots(), model=a.model,
            mcp_url=a.mcp_url, mcp_server=a.mcp_server, tools=tools, blocked=blocked,
            add_dirs=[workdir], turns=a.turns, timeout=a.timeout)
    return review


def review_one(path: pathlib.Path, *, question: str, rubric: str, ids: list[str],
               reviewer: Reviewer, can_query: bool) -> dict[str, Any]:
    events = transcript_facts.read_events(path)
    facts = transcript_facts.facts(events, question)
    work = pathlib.Path(tempfile.mkdtemp(prefix="review-"))
    try:
        copy = work / "transcript.jsonl"
        shutil.copyfile(path, copy)
        r = reviewer(build_prompt(copy, question, facts, rubric, events, can_query), work)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    parsed = parse_review(r.text or "", ids)
    row = {"transcript": str(path), "id": transcript_id(path), "queried": can_query,
           "cost_usd": r.cost_usd}
    if parsed is None:
        return {**row, "error": "the reviewer returned no review", "checks": [], "summary": ""}
    return {**row, **parsed}


def summarize(reviews: list[dict[str, Any]], ids: list[str]) -> dict[str, Any]:
    per_check = {}
    for i in ids:
        cs = [c for r in reviews for c in r.get("checks", []) if c["id"] == i]
        n = {k: sum(1 for c in cs if c["result"] == k) for k in (*RESULTS, "missing")}
        judged = n["pass"] + n["fail"]
        per_check[i] = {**n, "pass_rate": round(n["pass"] / judged, 3) if judged else None}
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in reviews:
        for c in r.get("checks", []):
            if c["result"] == "fail":
                groups.setdefault((c["id"], c.get("owner") or "unknown"), []).append(
                    {"id": r["id"], "transcript": r["transcript"], **c})
    failures = []
    for (check, owner), rows in sorted(groups.items(), key=lambda kv: -len(kv[1])):
        rows.sort(key=lambda c: -(c.get("confidence") or 0))
        failures.append({"check": check, "owner": owner, "count": len(rows),
                         "transcripts": [x["id"] for x in rows],
                         "examples": [{k: x[k] for k in ("id", "transcript", "confidence", "reason", "evidence")}
                                      for x in rows[:3]]})
    return {"reviewed": len(reviews), "errors": sum(1 for r in reviews if r.get("error")),
            # Every reviewer was paid, a review that did not parse included.
            "costUsd": round(sum(r.get("cost_usd") or 0 for r in reviews), 4),
            "queried": sum(1 for r in reviews if r.get("queried")),
            "per_check": per_check, "failures": failures}


def facts_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    f = [r["facts"] for r in rows]
    n = len(f) or 1
    after: dict[str, int] = {}
    for x in f:
        for a in x["after_poor"]:
            k = f"{a['status']} then " + ("answered" if a["next"] == "answered" else
                                         "same call" if "same input" in a["next"] else "another call")
            after[k] = after.get(k, 0) + 1
    def share(key: str) -> float:
        return round(sum(1 for x in f if x[key]) / n, 3)
    return {"transcripts": len(f),
            "calls": sum(len(x["calls"]) for x in f),
            "with_repeated_calls": share("repeated"),
            "with_listing_calls": share("listing"),
            "with_poor_results": share("after_poor"),
            "after_poor_results": after,
            "with_names_not_returned": share("names_not_returned"),
            "with_names_from_files": share("names_from_files"),
            "with_unmatched_figures": share("unmatched_figures"),
            "answer_figures": sum(x["answer_figures"] for x in f),
            "unmatched_figures": sum(len(x["unmatched_figures"]) for x in f),
            "with_several_packages": round(sum(1 for x in f if len(
                {(s.get("environment"), s.get("package")) for s in x["scopes"] if s.get("package")}) > 1) / n, 3),
            "without_answer": sum(1 for x in f if not x["has_answer"])}


def pct(x: float | None) -> str:
    return "n/a" if x is None else f"{round(100 * x)}%"


def summary_md(s: dict[str, Any], fs: dict[str, Any]) -> str:
    out = ["# Transcript review", "",
           f"{s['reviewed']} transcripts reviewed"
           + (f", {s['errors']} with no review" if s["errors"] else "")
           + (f"; the reviewer re-ran queries on {s['queried']}" if s["queried"] else
              "; no queries were re-run, so checks that needed one are judged from the transcript alone")
           + ".", "", "## By check", "",
           "| Check | Pass rate | Pass | Fail | N/a | Unanswered |", "| --- | --- | --- | --- | --- | --- |"]
    for i, c in s["per_check"].items():
        out.append(f"| {i} | {pct(c['pass_rate'])} | {c['pass']} | {c['fail']} | {c['na']} | {c['missing']} |")
    out += ["", "## Failures by check and owner", ""]
    if not s["failures"]:
        out.append("No check failed.")
    for g in s["failures"]:
        out.append(f"### {g['check']}, owner {g['owner']}: {g['count']}")
        out.append("")
        for ex in g["examples"]:
            ev = "; ".join(f"{e['call']} \"{e['quote']}\"" for e in ex["evidence"] if e.get("call") or e.get("quote"))
            out.append(f"- `{ex['id']}` (confidence {ex['confidence']}): {ex['reason']}" + (f" Evidence: {ev}" if ev else ""))
        out.append("")
    out += ["## Facts over the whole sample", "",
            f"{fs['transcripts']} transcripts, {fs['calls']} tool calls.",
            f"- With a repeated identical call: {pct(fs['with_repeated_calls'])}",
            f"- With a listing-mode get_context call: {pct(fs['with_listing_calls'])}",
            f"- With an error, empty or thin result: {pct(fs['with_poor_results'])} ({fs['after_poor_results']})",
            f"- With a query name no search returned: {pct(fs['with_names_not_returned'])}",
            f"- With an answer figure in no tool result: {pct(fs['with_unmatched_figures'])}"
            f" ({fs['unmatched_figures']} of {fs['answer_figures']} figures)",
            f"- Naming more than one package: {pct(fs['with_several_packages'])}",
            f"- With no final answer: {fs['without_answer']}", ""]
    return "\n".join(out)


def ledger_issues(s: dict[str, Any]) -> list[dict[str, Any]]:
    """One open issue per failed check and owner group, with its status."""
    from ledger import event, now  # noqa: PLC0415
    out = []
    for g in s["failures"]:
        if g["owner"] in (*diagnose_rules.REPORTED_ONLY, "unknown"):
            continue
        ex = g["examples"][0] if g["examples"] else {}
        out.append(event(
            "issue", issue_id=f"review-{g['check']}-{g['owner']}",
            qids=sorted({t.split("/")[-1] for t in g["transcripts"]}),
            primary_code=f"REVIEW-{g['check'].upper()}", component=g["check"],
            owner=g["owner"],
            diagnosis=clip(f"{g['count']} reviewed transcripts failed the {g['check']} check. "
                           f"First example: {ex.get('reason', '')}", 600),
            evidence=[{"transcript": e["transcript"], "evidence": e["evidence"]} for e in g["examples"]],
            subject=g["check"], diagnosedBy="eval-transcript-review",
            # Judged from transcripts, never probed (diagnose_rules.unprobed
            # would say the same of a diagnosis with no probe).
            sufficiency="unknown"))
        out.append(event("issue_status", issue_id=out[-1]["issue_id"], status="open", at=now()))
    return out


def main(argv: list[str], reviewer: Reviewer | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, type=pathlib.Path)
    ap.add_argument("--run", action="append", default=[], type=pathlib.Path)
    ap.add_argument("--transcripts", action="append", default=[])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path)
    ap.add_argument("--sample", type=int, default=20, help="0 reviews every transcript")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rubric", type=pathlib.Path)
    ap.add_argument("--mcp-url")
    ap.add_argument("--mcp-server", default="publisher")
    ap.add_argument("--model", default="opus")
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--turns", type=int, default=20)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--facts-only", action="store_true")
    ap.add_argument("--findings", type=pathlib.Path, metavar="RUN_DIR",
                    help="the run folder whose findings.jsonl gets the issues")
    a = ap.parse_args(argv)

    paths = gather(a.run, a.transcripts)
    if not paths:
        print("No transcripts found. Fix: --run <run dir> (reads artifacts/*/answerer.jsonl) "
              "or --transcripts '<glob>'.", file=sys.stderr)
        return 2
    rubric_path = set_rubric(a.set_dir, a.rubric)
    rubric = rubric_path.read_text()
    ids = check_ids(rubric)
    if not ids:
        print(f"{rubric_path}: no checks. Fix: one '## <id>' heading per check, as in {DEFAULT_RUBRIC}.",
              file=sys.stderr)
        return 2
    qs = questions(a.set_dir)
    a.out.mkdir(parents=True, exist_ok=True)

    fact_rows = []
    for p in paths:
        q = qs.get(p.parent.name, "")
        fact_rows.append({"transcript": str(p), "id": transcript_id(p), "question": q,
                          "facts": transcript_facts.facts_for(p, q)})
    with (a.out / "facts.jsonl").open("w") as f:
        for r in fact_rows:
            f.write(json.dumps(r) + "\n")
    fs = facts_summary(fact_rows)
    if a.facts_only:
        (a.out / "summary.json").write_text(json.dumps({"facts": fs}, indent=1) + "\n")
        print(json.dumps(fs, indent=1))
        return 0

    sample = [r for r in fact_rows if r["facts"]["has_answer"]]
    if a.sample and len(sample) > a.sample:
        sample = random.Random(a.seed).sample(sample, a.sample)
    reviewer = reviewer or spawn_reviewer(a)
    print(f"Reviewing {len(sample)} of {len(paths)} transcripts against {len(ids)} checks "
          f"({rubric_path.name}){'' if a.mcp_url else ', with no data tools'}.", file=sys.stderr)

    def one(r: dict[str, Any]) -> dict[str, Any]:
        return review_one(pathlib.Path(r["transcript"]), question=r["question"], rubric=rubric,
                          ids=ids, reviewer=reviewer, can_query=bool(a.mcp_url))
    with futures.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as pool:
        reviews = list(pool.map(one, sample))
    with (a.out / "reviews.jsonl").open("w") as f:
        for r in reviews:
            f.write(json.dumps(r) + "\n")
    s = summarize(reviews, ids)
    (a.out / "summary.json").write_text(json.dumps({**s, "facts": fs, "rubric": str(rubric_path)}, indent=1) + "\n")
    (a.out / "summary.md").write_text(summary_md(s, fs))
    if a.findings:
        import ledger  # noqa: PLC0415
        mine = {e["issue_id"] for e in ledger.read_findings(a.findings)
                if e.get("diagnosedBy") == "eval-transcript-review"}
        ledger.replace_findings(
            a.findings, keep=lambda e: e.get("issue_id") not in mine
            and e.get("diagnosedBy") != "eval-transcript-review", new=ledger_issues(s))
    print((a.out / "summary.md").read_text())
    print(f"cost ${s['costUsd']:.2f}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
