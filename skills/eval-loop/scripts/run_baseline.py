#!/usr/bin/env python3
"""Run an eval arm headlessly and write a conformant ledger. Stdlib only.

  python run_baseline.py --set <set-dir> --model sonnet --label sonnet-baseline
  # servers, names and the run directory come from the set's eval.toml;
  # eval.py run takes the same flags

Each case gets one fresh `claude -p` answerer holding the Publisher MCP tools and
nothing else, then one fresh judge that sees the golden and the answer but never
the model. Both phases append to `events.jsonl` per
`skills/eval-answer/reference/ledger-schema.md`.

SKILLS, AND WHY ISOLATION HAD TO CHANGE (2026-09-01)

The answerer loads the skills the product ships -- `--answerer-manifest`,
default `analysis-app` -- because otherwise the run measures a bare model
holding two MCP tools, not the agent we sell, and no skills A/B is possible.
Every run before this date accidentally measured the bare model.

That forced the isolation model to change, because `--restricted` and skill
loading are mutually exclusive: --restricted ignores the project settings that
load `.claude/skills/`. It was also doing two jobs at once, and dropping it
restored the FULL host toolset -- Bash, Task and the rest -- which is a worse
leak than the one it was preventing. So confinement is now three things:

  --setting-sources project   loads the workspace's skills
  --disallowedTools           names every host tool, Bash and Task included
  cwd is a workspace holding ONLY the skills and an MCP config; the eval set is
                              never passed as an --add-dir, so Read cannot
                              reach a golden
  --strict-mcp-config         ignores every MCP server but the one named here

Read stays available, unlike before, because a SKILL.md that points at a
reference file is a dead end without it.

A flag list is a claim, not a guarantee, so every attempt reads the CLI's own
`init` event back and records any host tool it was granted but should not have
had, plus any MCP server that failed to connect. Both mark the attempt
contaminated: an answer that may not have come through the model is not
evidence about the model, and a refusal caused by a dead server is not a fact
about the model either. `check_contamination.py` still runs over the tool log.

Do NOT add `--bare`. It looks right for an answerer, and it disables keychain
auth, so every attempt returns "Not logged in" as a successful zero-token run.

WHAT IS CAPTURED, AND WHY IT MATTERS

`--output-format stream-json` exposes each tool call's INPUT as well as its
result. That closes the gap in the ledger schema, where `tool_call` records
`rankedSummary` (what came back) with no field for what was asked, leaving "the
agent searched for the wrong thing" indistinguishable from "retrieval ranked the
right thing poorly". Here the get_context `targets` are recorded beside the
entities they returned, so the two are separable.

Token counts and cost come off the result event and land on the attempt. The
schema counts calls but not tokens, and the product claim is about both.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import concurrent.futures as futures
import copy
import hashlib
import itertools
import json
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterable

# What the answerer may call: discover, run, and look up syntax. Nothing else.
# The answerer reads a FIXED, PUBLISHED model and never edits one, so the
# authoring surface has no place in it -- `compile_model` compiles submitted
# Malloy against the package, which is a tool for changing a model, not for
# querying one, and `execute_query` already returns a compile error when a
# query is malformed. None of the eleven skills the analysis manifest loads
# mentions it, so removing it strands the answerer against nothing.
#
# These are now `HOSTED_TOOLS_DEFAULT` under Publisher's prefix, so the local
# and platform arms of one measurement hold the same three capabilities and a
# local-vs-platform comparison is between agents that could do the same things.
# `test_the_two_arms_hold_the_same_capabilities` pins that.
# The local Publisher's default MCP endpoint, and the value a platform run must
# NOT be left holding.
LOCAL_MCP_URL = "http://localhost:4040/mcp"

def platform_url_error(target: str, mcp_url: str, server: str) -> str | None:
    """Why a platform run must not keep the local default URL, or None.

    `--mcp-url` is the whole of the three-way choice: a local Publisher, the
    hosted engine through an editor extension's local bridge, or the hosted
    engine directly. Only the first has a sensible default, so a platform run
    that never set it points every answerer at a LOCAL Publisher -- a different
    model over different data than the run says it measured. The reachability
    probe would fail on it, but as "tools unreachable", which reads as an OAuth
    problem and sends the reader somewhere else entirely.
    """
    if target != "platform" or mcp_url != LOCAL_MCP_URL:
        return None
    return (f"--target platform with --mcp-url still {LOCAL_MCP_URL}, which is "
            f"a LOCAL Publisher. Pass the hosted URL: the editor extension's "
            f"local bridge (a localhost URL it prints, no OAuth), or the "
            f"hosted endpoint itself (https, needs a cached OAuth login under "
            f"--hosted-mcp-server {server}).")


# Every tool this server exposes, so the two lists above can be checked to
# PARTITION it rather than merely not overlap. That is the answer to the one
# weakness of enumerating a deny-list: a tool Publisher gains later would
# otherwise be offered to the answerer silently, and instead it fails
# `test_the_lists_partition_the_publisher_surface` until someone decides which
# side it belongs on. Read from `get_status`/`tools/list` on a running server
# when this needs re-checking; the authority is the server's registration, and
# a mismatch here is a decision, not a lint.
PUBLISHER_MCP_TOOLS = ("compile_model", "execute_query", "get_context",
                       "get_skill", "get_skill_set", "get_status",
                       "get_workflow", "list_packages", "list_reports",
                       "reload_package",
                       "report_api", "search_database_schema",
                       "search_malloy_docs", "show_report")
# The platform target: a hosted MCP server exposing the same two operations
# under its own names. The CLI addresses a tool as `mcp__<server>__<tool>`, so
# both halves are configuration -- `--hosted-mcp-server` names the server (which
# is also the OAuth cache key, so it must match what the user authenticated) and
# `--hosted-tools` names the bare tools. Nothing here is specific to one vendor.
#
# Grant every tool the hosted surface ships, not just the two: a run that
# withholds one measures a narrower product than users get, and an un-granted
# tool surfaces mid-attempt as a permission-prompt error. Add a host's own
# extras (its product-doc search, say) with --hosted-tools.
#
# The answerer must authenticate once interactively (`claude` + /mcp) so the
# OAuth token is cached before a headless run.
HOSTED_TOOLS_DEFAULT = ("get_context", "execute_query", "search_malloy_docs")


def hosted_tools(server: str, bare: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(f"mcp__{server}__{t}" for t in bare)


sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import config  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import slices  # noqa: E402
import publisher_rest  # noqa: E402
from publisher_rest import (package_identity, package_skill_names,  # noqa: E402
                            package_version, served_model_bytes,
                            served_package_dir)
from score_retrieval import (  # noqa: E402
    cascade, coverage_report_summary, load_coverage_report, score_case,
    split_counts, split_line, summarise)
import verify_goldens  # noqa: E402
import verify_definitions  # noqa: E402

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import agent_harness  # noqa: E402
from agent_harness import (default_manifest,  # noqa: E402
                           manifest_skills,
                           package_skill_dirs, package_skills_sha,
                           skills_roots)
from boxes import golden_rules, loop_rules, measure_rules, pin, pin_rules, score_rules  # noqa: E402
from boxes.measure_answer import (RESOURCE, ModelMoved, _strip_v, answer_all, parse_scope,  # noqa: E402
                                  recover_voided, recovery_marker, resource_json, result_text, served_moved,
                                  server_alive)
from boxes import score_answer  # noqa: E402
from boxes.score_answer import JUDGE_PROMPT, VOTE_ONLY_KEYS, golden_refusal, settle_verdict  # noqa: E402


SKILLS_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
REPO_ROOT = SKILLS_ROOT.parent

# What the judge is allowed to know. Grain, fan-out and query-shape knowledge
# so it can tell a wrong answer from a wrong golden -- and nothing that
# teaches it how the answerer was told to work.
# The judge is a SKILL, installed into its workspace like every other agent's
# doctrine, not 20KB pasted into the prompt. Two reasons beyond consistency: the
# prompt stops having to define everything, and a judge that needs to understand
# a Malloy query can reach for the skills beside it instead of being handed a
# transcription of them.
JUDGE_SKILLS = ("eval-judge", "malloy-queries")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def question_sha(case: dict[str, Any]) -> str:
    """Hash of the question this case asked, for comparing two runs.

    A case MAY carry `questionSha`, the seal stamped when it was converted;
    the ecommerce set writes `sha256(question)[:16]`, and a set without one
    left this null. The fallback hashes the text the answerer saw, so two runs
    are comparable on whether they asked the same thing either way.

    Neither form catches a question edited between runs, because both follow
    the case as it now reads. What catches that is comparing the seal with the
    question, which `verify_goldens.py` does before every arm
    (`skill:eval-loop`, `reference/auditing-a-golden.md`).
    """
    return case.get("questionSha") or sha256(case["question"].encode())


def git_sha(path: pathlib.Path, scope: pathlib.Path | None = None) -> str | None:
    """HEAD of the repo containing `path`, with a dirty marker. None if not a repo.

    `-dirty` is decided over `scope` (default: the whole tree). Every run pin
    so far ended `-dirty` because the repo had unrelated uncommitted files --
    a scratch notebook, a run directory -- which says nothing about whether the
    MODEL bytes match the commit. Scoped to the package directory the answerer
    was served from, the marker means what a reader takes it to mean.
    """
    # Resolved, always, for the same reason `ledger.skills_git_sha` resolves:
    # the path is used BOTH as git's working directory and as its pathspec, and
    # a relative one means different things in those two positions. Given
    # `--model-repo ../samples/ecommerce`, git ran IN that directory and then
    # looked for `../samples/ecommerce` relative to it, which matches nothing --
    # so a dirty model repo read clean and the pin silently stopped pinning.
    path = path.resolve()
    scope = scope.resolve() if scope is not None else None
    if scope is not None and not scope.exists():
        # `git status -- <missing path>` exits 0 with empty output, so a typo
        # (`pgk`) or a doubled path (`--model-repo repo/pkg --model-dir pkg`)
        # read as a clean model. No pin is the honest answer here too.
        return None
    try:
        d = path if path.is_dir() else path.parent
        head = subprocess.run(["git", "-C", str(d), "rev-parse", "HEAD"],
                              capture_output=True, text=True, timeout=10)
        if head.returncode != 0:
            return None
        cmd = ["git", "-C", str(d), "status", "--porcelain"]
        if scope is not None:
            cmd += ["--", str(scope)]
        dirty = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if dirty.returncode != 0:
            # A scope outside the repo makes git exit 128 with empty stdout,
            # which read as "clean" and dropped the marker on a dirty model.
            # No pin beats a wrong one: the schema says absent is honest.
            return None
        return head.stdout.strip() + ("-dirty" if dirty.stdout.strip() else "")
    except Exception:  # noqa: BLE001
        return None


def model_scope(repo: pathlib.Path | None, model_dir: pathlib.Path | None
                ) -> pathlib.Path | None:
    """The path the -dirty marker is decided over. A relative --model-dir is
    resolved against --model-repo, not the working directory: given from
    anywhere but the repo root it pointed outside the repo, git status exited
    128 with empty stdout, and a dirty model pinned as clean."""
    if repo is None:
        return None
    if model_dir is None:
        return repo
    return model_dir if model_dir.is_absolute() else repo / model_dir


# --- Run naming --------------------------------------------------------------
#
# A run's label is what every comparison, flip table and report prints, so a set
# of hand-typed names -- base, rejudged, rejudged2, r3, post1, post2 -- becomes
# unreadable within one afternoon and cannot be sorted, grouped or matched to an
# arm. Runs are named for what they ARE, from fields the run already carries:
#
#     <set>-<phase>-<nn>        ecommerce-baseline-01, ecommerce-baseline-02
#                               ecommerce-blind_gate-01
#
# `phase` is the ledger's own vocabulary (baseline / loop / blind_gate / canary
# / final), so the A/A pair is two runs of the SAME phase and the post-edit arms
# are two runs of `blind_gate`. The sequence number is assigned by looking at
# what already exists beside this run, so a second arm cannot silently overwrite
# the first or be given a name that sorts before it.
#
# `--label` still overrides, for the rare run that needs a human name.


def next_run_label(out: pathlib.Path, set_name: str, phase: str) -> str:
    """`<set>-<phase>-<nn>`, with nn the next free number beside `out`.

    Numbers are taken from sibling directory NAMES and from the `label` in
    each sibling's `run.json`. The names alone were not enough: every
    documented example hand-names `--out` (`results/smoke`, `results/arm1`),
    so no sibling ever matched the stem and four runs in one afternoon were
    all labelled `-01`, which the run package then showed as one arm.
    """
    stem = f"{set_name}-{phase}"
    used = set()
    if out.parent.exists():
        for s in out.parent.iterdir():
            if not s.is_dir() or s == out:
                continue
            names = [s.name]
            rj = s / "run.json"
            if rj.exists():
                try:
                    names.append(str(json.loads(rj.read_text()).get("label") or ""))
                except (json.JSONDecodeError, OSError):
                    pass
            for nm in names:
                tail = nm[len(stem) + 1:] if nm.startswith(stem + "-") else ""
                if tail.isdigit():
                    used.add(int(tail))
    n = 1
    while n in used:
        n += 1
    return f"{stem}-{n:02d}"


def imply_flags(a: argparse.Namespace) -> argparse.Namespace:
    """`--rejudge` is `--rebuild`'s answer half plus a fresh judge, so it sets
    `rebuild`. Without this, `--rejudge` alone reached every `if a.rebuild`
    gate as a fresh run: it spawned a new answerer per case ($0.33 each) against
    the flag's own help text, and with `--only` it took the ledger's full-write
    path and left a 12-case run holding one case. `--from` already set both;
    this makes the bare flag mean what it says."""
    if getattr(a, "rejudge", False):
        a.rebuild = True
    return a


def existing_run_refusal(out: pathlib.Path) -> str | None:
    """Why a fresh arm may not write into `out`, or None when it may.

    A second run into a directory that already holds one overwrote
    `events.jsonl` in place and left the artifacts of both runs side by side
    under one ledger that described only the second: measured on a smoke
    directory, three events became two and a second case's transcript appeared
    beside the first. `--rebuild`, `--rejudge` and `--from` are the ways to
    revisit a run; a plain arm needs an empty or absent directory.
    """
    if not out.exists():
        return None
    record = [f for f in ("run.json", "events.jsonl") if (out / f).exists()]
    art = out / "artifacts"
    n_art = sum(1 for d in art.iterdir() if d.is_dir()) if art.exists() else 0
    if not record and not n_art:
        return None
    what = ", ".join(record + ([f"{n_art} artifact dir(s)"] if n_art else []))
    return (f"{out} already holds a run ({what}). A new arm would overwrite "
            f"its events.jsonl and mix its artifacts. Use a fresh --out, or "
            f"--rebuild / --rejudge to re-derive this run in place, or "
            f"--from {out} --out <new> to re-score it.")


def transcript_qids(art: pathlib.Path) -> set[str]:
    """The cases a rebuild can actually re-derive: those with a transcript.

    `--from` copies the source run's transcripts and then walked EVERY case in
    the set, so a run made with `--only` (every smoke, every targeted run) hit
    four cases with no transcript, tripped the four-strikes abort, and exited
    reporting `0 of 0 decided`. A rebuild's case list is the transcripts it
    has, unless `--only` narrows it further.
    """
    if not art.exists():
        return set()
    return {d.name for d in art.iterdir()
            if d.is_dir() and (d / "answerer.jsonl").exists()}


def models_reported(art: pathlib.Path, qids: Iterable[str]) -> list[str]:
    """The models the CLI said it answered with, from each saved transcript's
    init event (its first lines). A logged session has none."""
    out = set()
    for q in qids:
        f = art / q / "answerer.jsonl"
        if not f.exists():
            continue
        with f.open() as fh:
            events = [json.loads(l) for l in itertools.islice(fh, 5) if l.startswith("{") and '"init"' in l]
        used = agent_harness.model_reported(events)
        if used:
            out.add(used)
    return sorted(out)


# Tools only the open-source Publisher exposes. A skill naming these is a
# host/router skill written for Publisher, and on a hosted target it teaches the
# answerer tools it does not have. That does not error -- the answerer simply
# reads instructions for a different surface -- so it has to be said out loud or
# the run quietly measures a different system than the one it names.
#
# Keyed on tools Publisher HAS and a hosted target does not. It used to be keyed
# on the `malloy_` prefix, on the reasoning that a bare name was the portable
# spelling and a prefixed one meant Publisher. That distinction is gone:
# Publisher's tools are bare names now, so `get_context` and `execute_query` are
# what BOTH surfaces call them and neither can mark a skill as Publisher-only.
# Authoring, catalog and health have no hosted counterpart, so they still can.
PUBLISHER_ONLY_TOOLS = ("compile_model", "reload_package",
                        "list_packages", "get_status")


def publisher_only_skills(names: list[str],
                          roots: list[pathlib.Path]) -> list[str]:
    """Which of `names` name a Publisher-only tool in their SKILL.md."""
    out = []
    for name in names:
        for r in roots:
            f = r / "skills" / name / "SKILL.md" if (r / "skills").is_dir() else r / name / "SKILL.md"
            if f.exists():
                text = f.read_text()
                if any(tool in text for tool in PUBLISHER_ONLY_TOOLS):
                    out.append(name)
                break
    return out


def judge_pins(judge_md: pathlib.Path) -> tuple[str, str | None]:
    """(JUDGE_VERSION, content sha) declared by the judge file itself.

    Parsed rather than hardcoded: a judge version that lives in two places is a
    judge version that will disagree with itself, and every verdict is stamped
    with it.
    """
    if not judge_md.exists():
        return "0", None
    text = judge_md.read_text()
    m = re.search(r"^JUDGE_VERSION:\s*(\S+)", text, re.M)
    return (m.group(1) if m else "0"), sha256(text.encode())


# --- The model the answerer actually queried -------------------------------
#
# A judge that cannot read the model cannot tell a wrong answer from a rubric
# describing a model that no longer exists. That is not hypothetical: a fix to
# `lifetime_orders` left two rubrics asserting the old definition, and the judge
# went on failing correct answers because the rubric's claim was the only
# account of the model it had.
#
# The model to show it is the one the SERVER was serving, which on a snapshot
# host is not the working tree. So resolve it through the Publisher's own
# project location and snapshot it into the run directory, where `--rejudge` can
# still find it after the served copy has moved on.


# Reading search readiness out of a get_context answer is Pin's rule
# (boxes/pin_rules.py); the names stay importable from this module.
from boxes.pin_rules import (ERROR_ADVICE, RETRY_MODE, AuthRequired,  # noqa: E402,F401
                             retrieval_error_message, retrieval_of,
                             withheld_key_message)


def mcp_call(url: str, tool: str, arguments: dict[str, Any],
             timeout: int = 60,
             headers: dict[str, str] | None = None) -> Any:
    """One MCP `tools/call`, returning the tool's parsed JSON payload.

    `headers` are added to the request as given (an auth header for a server
    that needs one, say). Nothing here supplies or stores a credential.

    Stateless streamable HTTP, so the reply is either a JSON body or one SSE
    `data:` frame; both are accepted because which one arrives is the
    transport's business, not this caller's.

    The payload arrives one of three ways and all three are handled, because
    which one a build uses is not this caller's business either: as an EMBEDDED
    RESOURCE (`content[].resource.text`, which is what this server actually
    does -- verified 2026-09-08), as plain `content[].text`, or as text
    carrying the `[Resource from publisher at ...]` prefix that `RESOURCE`
    already matches for the transcript parser. Reading only `text` returned
    "no text content" against a live server whose reply was perfectly good.
    """
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": tool, "arguments": arguments}})
    req = urllib.request.Request(
        url, data=body.encode(), method="POST",
        headers={"Content-Type": "application/json",
                 "Accept": "application/json, text/event-stream",
                 **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode()
    if raw.lstrip().startswith("event:") or "\ndata: " in raw:
        frames = [l[6:] for l in raw.splitlines() if l.startswith("data: ")]
        if not frames:
            raise ValueError("SSE reply carried no data frame")
        raw = frames[-1]
    envelope = json.loads(raw)
    if "error" in envelope:
        raise ValueError(str(envelope["error"])[:200])
    result = envelope.get("result") or {}
    texts = [t for t in ((ch.get("text") or (ch.get("resource") or {}).get("text"))
                         for ch in result.get("content") or []) if t]
    if result.get("isError"):
        # A tool error is an ordinary reply. Its text may be plain prose (an
        # argument validation failure) or a JSON payload followed by prose
        # (`jsonToolError`, which is how get_context reports a retrieval
        # failure). Parsing the prose as JSON reported "Expecting value: line
        # 1 column 1" and hid what the server said, so raise with the text,
        # and carry the payload when there is one for a caller that reads it.
        raise McpToolError(tool, " ".join(texts), _first_json(texts))
    for text in texts:
        m = RESOURCE.search(text)
        return json.loads(m.group(1) if m else text)
    raise ValueError("tools/call returned no readable content")


def _first_json(texts: list[str]) -> Any:
    """The first text chunk that parses as JSON, else None."""
    for text in texts:
        m = RESOURCE.search(text)
        try:
            return json.loads(m.group(1) if m else text)
        except ValueError:
            continue
    return None


class McpToolError(ValueError):
    """A `tools/call` reply with `isError: true`.

    `payload` is the reply's JSON payload when it carried one (the
    `{error, suggestions, ...}` object `jsonToolError` builds), else None.
    """

    def __init__(self, tool: str, said: str, payload: Any = None):
        self.payload = payload
        super().__init__(
            f"{tool} returned isError: {said[:500] or '(no message)'}")


def probe_arguments(a: argparse.Namespace) -> dict[str, Any]:
    """The arguments of the one cheap `get_context` every probe makes.

    Defined once because two probes make this call and they must make the SAME
    one. `search_targets` and `scopes` are both REQUIRED by the tool -- a call
    with neither is a validation error, not a minimal call -- and the hosted
    reachability probe used to ask for one with no arguments at all. It got the
    rejection any server with required parameters gives, which is not the
    reachability answer it was there to get.
    """
    return {"search_targets": [{"target_type": "source",
                                "search_text": "data"}],
            "scopes": [{"environment": a.environment, "package": a.package}]}


def retrieval_probe(a: argparse.Namespace, seen: dict[str, Any] | None = None) -> tuple[str | None, str | None]:
    """One cheap `get_context`, reduced to (mode, detail). `seen`, when given, receives the answer as
    `seen["payload"]`, for a caller that reads more of it (Pin reads which model picks the fields).

    A server with no embedding provider is a permanent lexical server, not a
    warming one. It is reported as mode None so the gate below stops rather
    than waiting for something that cannot arrive. `retrieval_of` says how
    such a server is recognised.
    """
    try:
        # `mcp_headers` is set by retrieval_replay.py, whose requests carry
        # extra headers; an answer run's namespace has none.
        payload = mcp_call(a.mcp_url, "get_context", probe_arguments(a),
                           headers=getattr(a, "mcp_headers", None))
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            raise AuthRequired(e.code, a.mcp_url) from e
        raise
    except McpToolError as e:
        # get_context reports a retrieval-provider failure (a bad API key,
        # say) as an error reply whose payload says `retrieval: "error"`.
        # That is an answer the gate stops on, not a failed probe to retry.
        # Any other error reply (an unknown package) stays a failed probe.
        if isinstance(e.payload, dict) and e.payload.get("retrieval") == "error":
            return retrieval_of(e.payload)
        raise
    if seen is not None:
        seen["payload"] = payload
    return retrieval_of(payload)


def resolve_target_version(scope: str | None, target_version: str | None
                           ) -> tuple[str | None, list[str]]:
    """The one pin for a platform run, normalised however it was spelled.

    The leading-`v` strip used to live only inside `parse_scope`, which runs
    only when `--scope` is given. So `--target-version v0.0.58` alone kept its
    `v` all the way into `run.json`, and `diagnose.py` interpolated that
    straight into the agent's instructions -- `_strip_v`'s own stated failure
    mode, a `v` reaching the API as part of the name.

    `parse_scope` still receives what was TYPED, so its refusal over two
    disagreeing pins can quote the user's own spelling back at them.
    """
    if scope:
        _, _, resolved, notes = parse_scope(scope, target_version)
        # One pin, wherever it came from, so run.json and the calls cannot
        # disagree about which build answered.
        return resolved, notes
    return _strip_v(target_version, "--target-version")


def measure_coverage(a: argparse.Namespace) -> str | None:
    """Run check_coverage.py for this model version, into the run directory.

    Coverage is the first of the four things a run reports -- can the model
    express an answer at all, did retrieval deliver it, did the agent get it
    right, what did it cost -- and the only one that says whether a failure
    was ever winnable. A run that skips it cannot tell a model gap from a
    retrieval miss from a bad answer, so it is measured rather than left to a
    follow-up command nobody runs.

    It reads the MODEL through the REST API, not the answers and not a local
    checkout, so it needs no `--model-repo` and is valid for every arm against
    this model version: keep the file and pass `--coverage` next time.

    A failure here does not stop the arm. Coverage is one step of the report,
    and losing it is worth saying loudly and continuing; killing a run over a
    side measurement would cost the answerers instead.
    """
    out = a.out / "coverage.json"
    script = (pathlib.Path(__file__).resolve().parent.parent.parent
              / "eval-answer" / "scripts" / "check_coverage.py")
    cmd = [sys.executable, str(script), "--set", str(a.set_dir),
           "--publisher", a.publisher, "--environment", a.environment,
           "--package", a.package, "--out", str(out),
           "--parallel", str(a.parallel),
           *(["--mcp-url", a.mcp_url] if getattr(a, "mcp_url", None) else [])]
    # `--only` narrows the arm, so it must narrow this too: without it a
    # one-case re-run paid a claude -p call for every case in the set.
    if a.only:
        cmd += ["--only", a.only]
    print("measuring coverage: can the model express each answer at all "
          "(reads the model; no answerer, no judge, no warehouse)", flush=True)
    try:
        # A guard against a hang. A model read in parts asks up to about seven times for a gap, not once.
        r = subprocess.run(cmd, timeout=a.timeout * 6)
    except Exception as e:  # noqa: BLE001 -- any failure is the same call here
        a.coverage_failed = str(e)
        print(f"  ! coverage not measured ({e}); the covered? step will be "
              f"blank and no failure can be attributed to a model gap",
              flush=True)
        return None
    if r.returncode != 0 or not out.exists():
        try:
            first = json.loads(out.read_text()).get("firstError")
        except (OSError, ValueError, AttributeError):
            first = None
        a.coverage_failed = f"check_coverage.py exited {r.returncode}" + (f"; its first error: {first}" if first else "")
        print(f"  ! coverage not measured ({a.coverage_failed}); the covered? step will be blank and no "
              "failure can be attributed to a model gap", flush=True)
        return None
    return str(out)


def run_retrieval_gate(a: argparse.Namespace) -> str:
    """Hold the arm until the server is ready to measure, and say what happened.

    Ready is Pin's one check (`pin_rules.ready`): the model is not stale, and
    search answers the way it will for the whole run. It aborts rather than
    warns: an arm that straddles the cold-start changeover measures two
    retrievers and reports one number, and four runs came back inconclusive to
    exactly that. `--no-retrieval-gate` skips the search half and run.json says
    so; nothing skips the stale half.

    On a platform run the reachability probe's own replies count first. They
    came back through the CLI, which is the only client here that carries
    credentials; the gate's own probe is a raw POST, and a hosted server that
    refuses its sign-in refuses the run, like any other server that does.

    Returns the line for `run.json`. An opt-out reads differently from a gate
    that passed, which is the whole point of recording it.
    """
    if a.rebuild or a.rejudge:
        # Nothing will be answered: the transcripts exist, and the retriever
        # that produced them is already recorded against them.
        return "not run (no answering phase)"
    publisher = getattr(a, "publisher", None)
    where = (publisher, getattr(a, "environment", None), getattr(a, "package", None))
    model = (pin_rules.model_state(*where)
             if getattr(a, "target", "local") != "platform" and publisher else None)
    a.boot_id = (model or {}).get("bootId")  # each attempt's check compares it (measure_answer.server_alive)
    ok, said, _ = pin_rules.ready(None, model=model, where=where)
    if not ok:
        raise SystemExit(said)
    if a.no_retrieval_gate:
        note = "skipped by --no-retrieval-gate"
        print(f"  ! {note}: the first calls after a restart return "
              f"`retrieval: indexing` with no sources, so this arm may "
              f"measure empty results as well as real ones")
        return note
    seen = [retrieval_of(p) for p in getattr(a, "probe_payloads", None) or []]
    ready, said, _ = pin_rules.ready(lambda: retrieval_probe(a), seen=seen)
    if seen:
        said += f"; {len(seen)} of the answers came from the hosted reachability probe"
    print(f"  {'' if ready else '! '}retrieval gate: {said}")
    if not ready:
        raise SystemExit(
            f"retrieval is not ready, so this arm would measure two retrievers "
            f"and report one number.\n"
            f"  the gate said: {said}\n"
            f"  Wait for the index to settle and re-run, or pass "
            f"--no-retrieval-gate to answer anyway and have run.json say so.")
    a.search_index = index_for_run(a, publisher, where)
    return f"ready: {said}"


def index_for_run(a: argparse.Namespace, publisher: str | None, where: tuple) -> dict[str, Any] | None:
    """The state of the search index this run answers on (pin_rules.index_record): the caller's, when it read
    one (--search-index-file), else read here from a local server and refused when it is not whole. None when
    there is none to read (a hosted target, a server that describes no index). A file the caller named and
    this cannot read stops the run: read as "none", the run would answer with no index kept and none checked."""
    given = getattr(a, "search_index_file", None)
    if given:
        try:
            kept = json.loads(pathlib.Path(given).read_text())
            if not isinstance(kept, dict):
                raise ValueError("not a JSON object")
        except (OSError, ValueError) as exc:
            raise SystemExit(f"Invalid --search-index-file {given}: expected the search index's state as R "
                             f"wrote it (search_index.json), got {exc}. Nothing was answered.\n"
                             f"  Fix: name the file R wrote, or drop the flag and the run reads the index "
                             f"itself.") from None
        return kept
    if getattr(a, "target", "local") == "platform" or not publisher or not all(where):
        return None
    try:
        index = pin_rules.index_state(*where)
    except Exception:  # noqa: BLE001 -- not readable: the gate above already found search steady
        return None
    why = pin_rules.index_not_whole(index, None)
    if why:
        raise SystemExit(f"{where[2]}'s search index is not whole: {why}. Nothing was answered.\n"
                         f"  Wait for its build or fix what it names (the server's log has the build's line), "
                         f"then run again.")
    return pin_rules.index_record(index)


def index_pin(a: argparse.Namespace, answers_exist: bool) -> dict[str, Any] | None:
    """The `searchIndex` a run.json carries: the index this run answered on (index_for_run, read at its
    gate). A re-score answers nothing (`answers_exist`: --rebuild, --rejudge, --from), so it keeps the pin of
    the run its answers came from, as it keeps that run's package version, and never reads today's index."""
    if answers_exist:
        return prior_run_json(getattr(a, "from_run", None) or a.out).get("searchIndex") or None
    return getattr(a, "search_index", None)


def probe_outcome(events: list[dict[str, Any]], tools: tuple[str, ...]
                  ) -> tuple[str, str, Any]:
    """(outcome, what it said, the payload) out of a probe transcript.

    Read from the TRANSCRIPT rather than from the agent's prose, because the
    three things that can happen are three different problems and the prose
    collapses them into one sentence:

      not_granted  no call to an allowed tool appears at all. Nothing was
                   reachable -- most often no cached OAuth token, so the server
                   contributed no tools.
      rejected     the call was made and the server ANSWERED IT WITH AN ERROR.
                   The endpoint is reachable and authenticated; the arguments
                   or the tool names are wrong. Reporting this as "not
                   authenticated" sends someone to redo a login that was fine.
      reached      the call returned a payload.

    `rejected` used to read as `reached`: a bare `tool_use` returned True
    without ever looking at its result, so a probe whose only call was refused
    passed the gate it exists to be.
    """
    said, pending, payload = "", {}, None
    outcome = "not_granted"
    for e in events:
        if e.get("type") == "assistant":
            for c in e["message"].get("content") or []:
                if c.get("type") == "text":
                    said += c["text"]
                if c.get("type") == "tool_use" and c["name"] in tools:
                    pending[c.get("id")] = c["name"]
        elif e.get("type") == "user":
            for c in e["message"].get("content") or []:
                if c.get("type") != "tool_result":
                    continue
                name = pending.pop(c.get("tool_use_id"), None)
                if name is None:
                    continue
                text = result_text(c)
                if c.get("is_error"):
                    # Kept only while nothing better has arrived: one refused
                    # call and one good call means the server works.
                    if outcome != "reached":
                        outcome, said = "rejected", f"{name}: {text[:300]}"
                    continue
                outcome = "reached"
                said = name
                payload = payload if payload is not None else resource_json(text)
    if pending and outcome == "not_granted":
        # Called, and the transcript ended before a result came back. The tool
        # was granted, so this is not the missing-login case.
        outcome, said = "rejected", (f"{sorted(pending.values())[0]} was called "
                                     f"and no result came back")
    return outcome, (said.strip()[:300] or "no reply"), payload


def probe_payloads(events: list[dict[str, Any]], tools: tuple[str, ...]) -> list[Any]:
    """Every get_context payload a probe transcript returned, in order. The
    readiness check counts them as answers already read (`pin_rules.ready`'s
    `seen`)."""
    pending, out = {}, []
    for e in events:
        for c in (e.get("message") or {}).get("content") or []:
            if e.get("type") == "assistant" and c.get("type") == "tool_use" and c.get("name") in tools:
                pending[c.get("id")] = c["name"]
            elif (e.get("type") == "user" and c.get("type") == "tool_result"
                  and pending.pop(c.get("tool_use_id"), None) and not c.get("is_error")):
                payload = resource_json(result_text(c))
                if payload is not None:
                    out.append(payload)
    return out


def hosted_tools_reachable(a: argparse.Namespace
                           ) -> tuple[str, str, Any]:
    """Spawn ONE cheap agent to prove the hosted tools are actually granted.

    A headless answerer cannot complete an OAuth flow. Without a cached token
    the hosted server contributes no tools, and the failure does not look like
    a missing login: every answerer runs, finds nothing to call, and says the
    model cannot answer. A whole arm comes back looking like a terrible model,
    and the bill is the same as a real one.

    So one probe before the arm, costing a single small call. Returns
    (outcome, what it said, the get_context payload) -- see `probe_outcome`.

    It asks for the SAME call the retrieval gate makes, through
    `probe_arguments`, and for the same reason the gate makes it that way:
    `search_targets` and `scopes` are both required, so a `get_context` with no
    arguments is a validation error on any server that enforces them. This
    probe used to ask for exactly that, "or the closest tool you have" -- which
    sent the agent at whatever else it could find, usually something outside
    the allowed list, and the whole thing came back reported as a login
    problem.
    """
    work = tempfile.mkdtemp(prefix="hostedprobe-")
    try:
        mcp = os.path.join(work, "mcp.json")
        with open(mcp, "w") as fh:
            json.dump({"mcpServers": {a.hosted_mcp_server: {
                "type": "http", "url": a.mcp_url}}}, fh)
        # Twice, one call after the other: the readiness check wants
        # pin_rules.CONFIRMATIONS semantic answers in a row, and these replies
        # are the only ones that carry the CLI's sign-in.
        events = agent_harness.claude(
            "Call get_context exactly twice, one call after the other, each "
            "time with these arguments and no others:\n\n"
            f"{json.dumps(probe_arguments(a), indent=2)}\n\n"
            "Do not call any other tool, and do not retry with different "
            "arguments if it fails. Then reply with one line saying what "
            "happened.",
            work, "sonnet", mcp=mcp, tools=a.hosted_tools, turns=6,
            timeout=120, skills=False, retry=0)
        a.probe_payloads = probe_payloads(events, a.hosted_tools)
        return probe_outcome(events, a.hosted_tools)
    finally:
        shutil.rmtree(work, ignore_errors=True)


# The ledger events this script writes. Every other kind in a run's ledger
# (an `issue` from eval-diagnose, a `retrieval_score`) belongs to another stage.
OWN_EVENT_KINDS = ("attempt", "tool_call", "score")


def store_events(path: pathlib.Path, events: list[dict[str, Any]],
                 replaced_qids: set[str]) -> None:
    """Write this arm's events for `replaced_qids` into the ledger, keeping the rest.

    Only the lines this script owns (OWN_EVENT_KINDS) for the cases it just
    derived are replaced. A case it did not derive keeps its lines, and another
    stage's lines are kept for every case: a full `--rebuild` used to write the
    file from scratch and dropped the `candidate` events eval-improve had added.
    The write goes through a temporary file and a rename, so a crash mid-write
    leaves the old ledger whole.
    """
    ledger.replace_events(path, keep=lambda e: not (e.get("kind") in OWN_EVENT_KINDS
                                                    and e.get("qid") in replaced_qids),
                          new=events)


def retrieval_summary(attempts: Iterable[dict[str, Any]]
                      ) -> tuple[str, dict[str, int]]:
    """Which retriever answered this run's get_context calls, and the tally.

    Only a RANKING call names a retriever: the marker is written where the
    ranking happens, so a call that enumerates a type or looks a name up comes
    back without one on a fully semantic server. `unreported` counts calls that
    did not rank; it is not evidence that anything fell back.

    `semantic` or `lexical` when every ranking call agreed, `mixed` when they
    did not (the embedding path fell over partway, which is exactly the case a
    reader must not average across), `unavailable` when ANY call was answered
    `indexing` or `error` (the server could not rank at all, so that call has
    no result to score and reads as a miss), and `unreported` when nothing in the run
    ranked at all: usually no embedding provider configured, which is the
    silent degradation eval-mvp's standing gate exists to catch, and which
    `retrieval_probe` settles before the arm starts by always passing a
    search_text.

    Counting an unranked call as a partial fall-back read a run of
    semantic 100 / lexical 0 / unreported 43 as `mixed`, and told it not to
    report the discoverability findings it had just paid for.
    """
    tally = {"semantic": 0, "lexical": 0, "indexing": 0, "error": 0,
             "unreported": 0}
    for att in attempts:
        for c in att.get("calls") or []:
            if c.get("tool") != "get_context":
                continue
            mode = c.get("retrieval_mode")
            tally[mode if mode in ("semantic", "lexical", "indexing", "error")
                  else "unreported"] += 1
    if tally["indexing"] or tally["error"]:
        return "unavailable", tally
    seen = [k for k in ("semantic", "lexical") if tally[k]]
    if not seen:
        return "unreported", tally
    if len(seen) == 1:
        return seen[0], tally
    return "mixed", tally

def models_of_run(attempts) -> dict[str, Any]:
    """`retrievalModel` and `retrievalJudgeModel` over the run's searches.

    Each is the one value every `get_context` call reported, a sorted list
    when calls disagreed (a golden or model changed mid-run, which flip_table
    then refuses), or None when no call reported one.
    """
    found: dict[str, set[str]] = {"retrieval_model": set(),
                                  "judge_model": set()}
    for att in attempts:
        for c in att.get("calls") or []:
            if c.get("tool") != "get_context":
                continue
            for key, values in found.items():
                if c.get(key) is not None:
                    values.add(str(c[key]))

    def one(values: set[str]) -> Any:
        if not values:
            return None
        return next(iter(values)) if len(values) == 1 else sorted(values)
    return {"retrievalModel": one(found["retrieval_model"]),
            "retrievalJudgeModel": one(found["judge_model"])}


def ranking_fallback(attempts) -> int:
    """How many of the run's get_context answers say their sources came back
    in search's order because the model's ordering step did not answer
    (`ranking: search`, measure_rules.ordered_by_search). A hosted answer
    says this even when it names no retriever, so it is the one fallback a
    hosted run can record."""
    return sum(1 for att in attempts for c in att.get("calls") or []
               if c.get("tool") == "get_context" and c.get("ranking") == "search")


GAP_BY_LABEL = "the set's own `coverage` label says a gap; not measured"


def cascade_lines(c: dict | None, measured: bool = True) -> list[str]:
    """The three metrics as a funnel: covered, retrieved, correct.

    Each step conditions the next, because three flat percentages read as three
    unrelated problems and the shape of a failure is the reason to have three
    numbers instead of one.

    No step names an owner the run has not established. The retrieval algorithm
    is fixed, so a miss is the docs or the search wording, and only diagnose can
    tell those apart; a delivered-but-wrong answer is the agent's or the docs'
    for the same reason. Without a coverage report (`measured` False) a "no" is
    the label the set's author wrote on the case, and the line says so. An earlier version asserted the docs on a retrieval
    miss and was wrong on the first real run: the agent had searched only for a
    source and a dimension, so the measure it needed could not come back, and
    the documented measure was blamed. The one mechanical exception is that
    case, `never asked`, which is labelled per case because it cannot be the
    docs' fault.
    """
    if not c or not c.get("total"):
        return []
    covered = (c["total"] - c["not covered"] - c["unmeasured"]
               - c["no entities named"])
    # Retrieval does NOT inherit coverage's denominator, and it must not be
    # derived from the funnel either. `cascade()` is an elif chain: a row whose
    # coverage was never measured stops at the first step, so `not retrieved` is
    # structurally 0 whenever coverage did not run, and computing the step from
    # it reports every retrieval as a success. `recall_scored` / `recall_short`
    # are tallied outside the chain, over the rows whose recall was actually
    # computed, which is what this step is supposed to say.
    retrieved = c.get("recall_scored", 0) - c.get("recall_short", 0)
    not_retrieved = c.get("recall_short", 0)
    # A pass that stops on an earlier step is reported there. Otherwise the
    # last step reads as the pass count and disagrees with the headline.
    anyway = lambda n: f"; {n} answered correctly anyway" if n else ""
    anyway_bare = lambda n: f" ({n} correct anyway)" if n else ""
    # Both side steps carry their own pass count, for the same reason the two
    # main ones do: these are where an ordinary case lands (`expectedEntities`
    # is optional by design), so without them the passes on them appeared in no
    # number on this block and the steps did not reconcile with the headline.
    covered_tail = ""
    if c["unmeasured"]:
        covered_tail += (f", {c['unmeasured']} unmeasured"
                         f"{anyway_bare(c.get('passed_unmeasured', 0))}")
    if c["no entities named"]:
        covered_tail += (f", {c['no entities named']} name no entities"
                         f"{anyway_bare(c.get('passed_no_entities_named', 0))}")
    scored_tail = f", {c['not scored']} not scored" if c["not scored"] else ""
    lines = [f"  cascade       {c['total']} cases",
             f"    covered?      {covered} yes, {c['not covered']} no ("
             f"{'model gap' if measured else GAP_BY_LABEL}{anyway(c.get('passed_not_covered', 0))})" + covered_tail,
             f"    retrieved?    {retrieved} yes, {not_retrieved} no "
             f"(the entity exists and did not come back: the docs, or the "
             f"search wording; diagnose decides"
             f"{anyway(c.get('passed_not_retrieved', 0))})",
             f"    correct?      {c['delivered, right']} yes, "
             f"{c['delivered, wrong']} no (delivered, wrong: agent or docs; "
             f"diagnose decides)" + scored_tail]
    early = (c.get("passed_not_covered", 0) + c.get("passed_not_retrieved", 0)
             + c.get("passed_unmeasured", 0)
             + c.get("passed_no_entities_named", 0))
    if early:
        lines.append(f"                the last step counts {c['delivered, right']}, "
                     f"not the pass rate: {early} more passed on an earlier step")
    return lines


def skill_lines(skill_uses: dict | None, _unused: int | None = None) -> list[str]:
    """Which of the answerer's skills it actually opened.

    A run names the skills it granted, and that reads as though they shaped the
    answers. They only do when the agent opens them: skills load on demand, and
    an answerer that finds a question easy reads none. Measured on a real run,
    every attempt invoked zero, so an edit to a skill could not have changed
    anything and nothing said so. The count is not a target -- an agent that
    answers correctly without opening a skill is fine -- but a skill edit
    justified by an eval needs it.
    """
    if not skill_uses or not skill_uses.get("attempts"):
        return []
    n, total = skill_uses["with_skill"], skill_uses["attempts"]
    lines = ["", "SKILLS",
             f"  invoked       {n} of {total} attempt(s) opened a skill"
             + (f": {', '.join(skill_uses['skills'][:5])}"
                if skill_uses.get("skills") else "")]
    if n == 0:
        lines += ["                ! none of the granted skills was read, so "
                  "this run measures the tools and the model, not the skills. "
                  "A skill edit cannot be credited or blamed from it."]
    return lines


def rerun_qids(ap: argparse.ArgumentParser, a: argparse.Namespace) -> str:
    """--rerun: the questions the acceptance check's result asks to run again on one side, as --only takes them."""
    if not (a.rerun and a.rerun_side) or a.only or a.slice or a.tag:
        ap.error("--rerun RESULT and --rerun-side baseline|candidate go together, without --only, --slice or --tag")
    try:
        qids = list(json.loads(a.rerun.read_text())["rerunTries"][a.rerun_side])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        ap.error(f"--rerun: {a.rerun} is not an acceptance check's result ({type(exc).__name__}). Fix: name the "
                 f"file eval.py accept printed")
    if not qids:
        ap.error(f"--rerun: {a.rerun} asks for no rerun on the {a.rerun_side} side")
    return ",".join(qids)


def some(qids: list[str], held: set[str]) -> str:
    """The first eight questions a line may name, then how many are held out."""
    from golden_routes import named
    may = [q for q in qids if q not in held]
    return named([*may[:8], *(["..."] if len(may) > 8 else []), *(q for q in qids if q in held)], held)


def evidence_lines(evidence: dict | None) -> list[str]:
    """What the pass rate rests on, or nothing when no ledger was read.

    A run has never said this. Every golden used to be raw-derived, so there was
    one answer and it went without saying; once a golden may instead rest on a
    validated definition, a score that does not name its evidence is claiming
    more than it has. Silent without a ledger rather than reassuring: absent is
    not the same fact as checked.
    """
    if not evidence or not evidence.get("ledgerSize"):
        return []
    c = evidence["counts"]
    order = ("independent", "definitions", "unchecked", "disagrees")
    parts = [f"{c[k]} {k}" for k in order if c.get(k)]
    lines = ["", "EVIDENCE", "  basis         " + ", ".join(parts)]
    if c.get("unchecked"):
        lines += ["                ! those cases rest on a definition nobody "
                  "has validated. Not a failure, and not a pass either: run "
                  "verify_definitions.py against this model."]
    if evidence.get("disagreeing"):
        lines += ["                ! a definition these cases depend on "
                  "DISAGREES with its own expression or an authored control, "
                  "so the model is wrong before the answer is, whatever the "
                  "goldens rest on: "
                  + ", ".join(evidence["disagreeing"][:4])]
    if evidence.get("stale"):
        lines += [f"                ! {len(evidence['stale'])} ledger row(s) "
                  f"stale: the definition moved since it was checked"]
    return lines


def tag_breakdown(cases: list[dict[str, Any]],
                  verdicts: dict[str, dict[str, Any]]) -> dict[str, tuple[int, int]]:
    """tag -> (passed, decided), by score_rules: decided is passed plus
    failed over the answers that count, as in the headline, so the tag rows
    add up to it wherever every case carries one tag. A case with several
    tags counts under each."""
    out: dict[str, list[dict[str, Any]]] = {}
    for c in cases:
        v = verdicts.get(c["qid"])
        for t in c.get("tags") or []:
            out.setdefault(t, []).append(v or {})
    return {t: (n["passed"], n["decided"]) for t, rows in sorted(out.items())
            for n in (score_rules.tally(rows),) if n["decided"]}


def score_totals(verdicts: dict[str, dict[str, Any]]) -> dict[str, int]:
    """The run summary's counts: score_rules.tally over every verdict."""
    return score_rules.tally(verdicts.values())


# Flags whose value run.json records as what the run measured. A `--rebuild`
# rewrites run.json from its own flags, so a recovery command that leaves one
# out records the default instead (a `--max-turns 40` arm re-run at 30, doubled
# to 60, and stamped `maxTurns: 30`), and accept refuses to compare it.
RERUN_DESTS = ("model", "judge_model", "effort", "max_turns", "timeout",
               "target", "scope", "environment", "package", "mcp_url",
               "hosted_mcp_server", "hosted_tools", "target_version",
               "package_skills", "model_path", "answerer_manifest",
               "no_answerer_skills", "phase")


def rerun_flags(ap: argparse.ArgumentParser, a: argparse.Namespace) -> str:
    """The `RERUN_DESTS` flags this invocation set away from their default,
    as command-line text. Read before anything fills a default in."""
    out: list[str] = []
    for act in ap._actions:
        if act.dest not in RERUN_DESTS or not act.option_strings:
            continue
        v = getattr(a, act.dest, act.default)
        if v == act.default:
            continue
        flag = act.option_strings[0]
        out += [flag] if v is True else [flag, shlex.quote(str(v))]
    return " ".join(out)


def summary_lines(*, out: pathlib.Path, set_dir: pathlib.Path, events_n: int,
                  attempted: int, decided: int, passed: int,
                  human: int, doubted: list, vetoed: list, alt_path: int,
                  unscorable: int, unparseable: list[str] | None = None,
                  unjudged: list[str] | None = None,
                  truncated: list[str] | None = None,
                  contaminated: list[str] | None = None,
                  aborted: bool = False,
                  failed: list[str] | None = None,
                  left_out: bool = False,
                  recovered: list[str] | None = None,
                  unfinished: list[str] | None = None,
                  contamination_reasons: dict[str, int] | None = None,
                  max_turns: int | None = None,
                  rerun_flags: str = "",
                  retrieval_mode: str, tally: dict, rs: dict,
                  answerer_cost: float, judge_cost: float,
                  evidence: dict | None = None,
                  coverage_report: dict | None = None,
                  coverage_failed: str | None = None,
                  cascade: dict | None = None,
                  skill_uses: dict | None = None,
                  source: str = "spawned",
                  queried: dict[str, int] | None = None,
                  by_tag: dict[str, tuple[int, int]] | None = None,
                  split: dict | None = None,
                  not_scored: dict[str, str] | None = None,
                  conducted: bool = False, held: Iterable[str] = ()) -> list[str]:
    """The end-of-run report, in three layers. `held`: the held-out questions,
    counted in it and never named.

    `conducted`: the run is one step of a workflow R conducts (`--conducted`,
    which R measure and R decide pass). Its conductor reads the run through R
    show and must not open the run folder or run diagnose and package by hand,
    so the report leaves those out, and it points a doubted golden at what R
    says of it, which depends on the question's other tries.

    `not_scored`: {qid: golden status} for the questions with no scorable
    golden, answered or not, named beside the score.

    A run produces four different kinds of fact and they used to arrive in one
    flat stream, interleaved: the headline number, two alarms that are about
    the DATASET rather than the model, the retrieval attribution that says
    where to fix a failure, and the cost. Read top to bottom that reads as one
    list of equals, and the reader has to know which is which to act on any of
    it.

    So: what the run scored, then anything that makes that score untrustworthy,
    then the two measurements you click into when the score is not what you
    expected, then the commands that open the run properly. Coverage is named
    in that third layer even though this run does not compute it, because it is
    the question a low score raises first ("could the model express this at
    all?") and it is cheap and separate.

    Pure, so the shape is pinned by tests rather than only by reading a run.
    """
    # A pass rate over an arm that did not finish is a number nobody earned, so
    # it is WITHHELD rather than printed with a caveat beside it. `eval-loop`'s
    # prime directive already says "never diagnose a sick system", and measured
    # against a real run a directive does not hold: an arm that has already
    # been paid for gets its number quoted whatever the caveat said. On the run
    # that motivated this, four truncated attempts were judged as wrong answers
    # and the reported figure was 42% against a real 39%. So the suppression is
    # mechanical, and it names the command that finishes the arm.
    #
    # Only the HARNESS-owned exclusions (measure_rules.VOID_KINDS) suppress
    # it. `unscorable` (no
    # established golden) and `unreadable` (the judge's reply) are reported
    # beside it and do not: the first is a dataset state that an arm cannot
    # fix, and the second already has a retry.
    trunc, contam, fail = list(truncated or []), list(contaminated or []), list(failed or [])
    # `left_out`: each voided case was answered a second time and at most half
    # are voided still. The rate is then over cases that have a verdict, with
    # the rest named, which is a number somebody earned. Without the second
    # attempt it is still withheld.
    incomplete = (0 if left_out and not aborted
                  else len(trunc) + len(contam) + len(fail) + bool(aborted))
    from golden_routes import named
    held = set(held)
    who = lambda qids: named(sorted(qids), held)  # noqa: E731
    rate, note = None, ""
    if left_out and (trunc or contam or fail) and not aborted:
        note = (f"  -- {len(trunc) + len(contam) + len(fail)} voided after a second attempt, "
                f"left out of the rate")
    if incomplete:
        why = ", ".join(
            ["the arm ABORTED"] * bool(aborted)
            + [f"{len(trunc)} truncated"] * bool(trunc)
            + [f"{len(contam)} contaminated"] * bool(contam)
            + [f"{len(fail)} failed"] * bool(fail))
        rate, note = "no rate", f"  -- INCOMPLETE: {why}; no pass rate until re-run"
    # Score's one line, the same words R check and the history app use.
    score = score_rules.score_line(score_rules.score_parts(
        {"passed": passed, "decided": decided, "unsure": human}, attempted), rate)
    # The questions of the set this run was about: the ones answered, and the ones left out unanswered.
    not_scored = not_scored or {}
    total = attempted + max(len(not_scored) - unscorable, 0)
    left = golden_rules.not_scored_words(not_scored, total, held)
    easy = loop_rules.too_easy_words(passed, decided)
    # Retrieval first: whether search found everything each answer needed,
    # then how many of those were right (score_retrieval.split_line). It
    # carries right and wrong counts, so it is withheld with the pass rate.
    found = ([f"  search        {split_line(split, 'case')}"]
             if split and not incomplete else [])
    lines = ["", "=" * 64,
             f"RESULTS  {out.name}  ({attempted} cases)",
             *found,
             f"  score         {score}{f'; {left}' if left else ''}{note}",
             *([f"  ! {easy}"] if easy and not incomplete else []),
             # On its own line rather than folded into `neither`: an
             # undecided case is a run result, and a case whose golden
             # nobody has established is a DATASET state that no answerer can
             # change. A rate over the wrong denominator hid both.
             f"  unscorable    {unscorable} (no established golden)",
             # Separate from `unscorable`, which is a DATASET state, and from
             # `needs_human`, which is a verdict. This is the harness failing
             # to read its own judge: the case was answered and judged, and the
             # reply could not be parsed. It counts in none of the verdict
             # buckets, so without this line it simply left the denominator and
             # the pass rate was printed over the remainder with nothing said.
             f"  unreadable    {len(unparseable or [])} (the judge's reply "
             f"could not be parsed, after retries)"]
    if unparseable:
        lines += [f"                {who(unparseable)}"]
    if unjudged:
        lines += [f"  no verdict    {len(unjudged)} (the judge call failed, or a rebuild found "
                  f"no saved verdict; left out of the rate, --rejudge judges again)",
                  f"                {who(unjudged)}"]
    # The two harness-owned exclusions, each naming what to do about it. Both
    # were invisible before: a truncated attempt was judged as a wrong answer,
    # and a contaminated one left the denominator with nothing printed at all,
    # which read as verdicts being lost on the ledger's write path.
    if trunc:
        cap = f" at --max-turns {max_turns}" if max_turns else ""
        lines += [f"  truncated     {len(trunc)} (hit the turn cap{cap}; not "
                  f"judged, and not evidence about the model)",
                  f"                {who(trunc)}",
                  *([f"                answer them again in place, at double "
                     f"the cap:",
                     f"                  eval.py run --set {set_dir} --label "
                     f"{out.name} --rebuild --recover"
                     + (f" {rerun_flags}" if rerun_flags else "")] if not left_out else
                    [f"                each was answered twice; raise --max-turns "
                     f"for the set, or read why the case needs so many"])]
    if contam:
        lines += [f"  contaminated  {len(contam)} (isolation breached; the "
                  f"judge's verdict is kept as judge_verdict and withheld)",
                  f"                {who(contam)}"]
        for reason, n in sorted((contamination_reasons or {}).items(),
                                key=lambda kv: (-kv[1], kv[0])):
            lines += [f"                {n}x {reason}"]
    if fail:
        lines += [f"  failed        {len(fail)} (the environment failed under the "
                  f"answer: an error, or the server was not there; not judged, "
                  f"and not evidence about the model)",
                  f"                {who(fail)}",
                  *([f"                answer them again in place:",
                     f"                  eval.py run --set {set_dir} --label "
                     f"{out.name} --rebuild --recover"
                     + (f" {rerun_flags}" if rerun_flags else "")] if not left_out else [])]
    if unfinished:
        lines += [f"  unfinished    {len(unfinished)} ended the turn on a promise to answer and wrote none. Counted "
                  f"as not right,",
                  f"                and not failures of the model: {who(unfinished)}"]
    if recovered:
        lines += [f"  recovered     {len(recovered)} answered a second time "
                  f"(first attempts kept under voided/)",
                  f"                {who(recovered)}"]
    if by_tag and not incomplete:
        # Per tag, so a slice's movement shows against the kind of question it
        # targets. Withheld with the headline on an incomplete arm, for the
        # same reason.
        lines += ["  by tag        " + ", ".join(f"{t} {p}/{d}" for t, (p, d) in by_tag.items())]
    lines += [
             f"  cost          ${answerer_cost:.2f} answerer"
             + (f" + ${judge_cost:.2f} judge" if judge_cost else "")]

    # Alarms next, and phrased as dataset problems, because acting on them as
    # model failures is the most expensive wrong turn available here.
    if doubted:
        # "the judge does not believe" was true of every row until a status the
        # SET declared could reach this list. It can now, and a set-declared
        # `verified_wrong` is a golden somebody already settled, not an opinion the
        # judge formed this run -- so each row says which, and the header no
        # longer attributes all of them to the judge.
        lines += ["", f"! {len(doubted)} golden(s) not believed. "
                      f"Dataset issues, NOT model failures:"]
        # Status and qid only. The judge's `judge_doubt_note` describes the golden it
        # doubts (in one live run, the golden's date window), and this console is
        # the conductor's, which must never see a golden. The note stays on the
        # score event in events.jsonl, a key file, for the repair agent.
        sealed = sum(q in held for q, _, _ in doubted)
        if sealed:
            lines += [f"    {sealed} held out"]
        for qid, status, declared_by in doubted:
            if qid in held:
                continue
            whose = ("the set declares" if declared_by == "set"
                     else "the judge says")
            lines += [f"    {status:15s} {qid}  ({whose})"]
        # One piece of advice, in the place the conductor reads it. Inside a workflow what a doubt means
        # depends on the question's other tries, which this run does not see: R check and R decide do.
        lines += ["  This run is one step of a workflow: do nothing about these from this line. "
                  "R check and R decide say",
                  "  what each doubt means for the run, and R show names the repair agent when "
                  "one is due (reference/keep-rule.md,",
                  "  \"A golden the judge doubted\")."] if conducted else [
                  "  Route via the golden side door in skill:eval-loop before "
                  "improving: the repair agent reads why."]
    if vetoed:
        lines += ["", f"! {len(vetoed)} answer(s) used a field the golden "
                      f"forbids (golden.mustNotUse).",
                  "  Scored no_match by the script, not the judge:"]
        sealed = sum(q in held for q, _ in vetoed)
        if sealed:
            lines += [f"    {sealed} held out"]
        for qid, hits in vetoed:
            if qid in held:
                continue
            lines += [f"    {qid}: {'; '.join(hits)}"]

    if source == "logs":
        # The session ran in the host's own agent, with the host's skills.
        # This harness granted it none, so "none of the granted skills was
        # read" would describe a run that never happened.
        lines += ["", "SKILLS",
                  "  not measured  logged sessions ran with the host's skills, "
                  "not ones this harness granted"]
        # What the run actually measured, since --scope did not bind it.
        if queried:
            lines += ["", "PACKAGES",
                      "  queried       " + ", ".join(
                          f"{k} ({n})" for k, n in sorted(
                              queried.items(), key=lambda kv: (-kv[1], kv[0])))]
            if len(queried) > 1:
                lines += ["                ! the same set was answered from "
                          "more than one package, so a verdict describes the "
                          "package that answered it, not one model"]
    else:
        lines += skill_lines(skill_uses)
    lines += evidence_lines(evidence)

    lines += ["", "COVERAGE & RETRIEVAL"]
    lines += cascade_lines(cascade, bool(coverage_report))
    lines += [f"  retrieval     {retrieval_mode} (semantic {tally['semantic']},"
              f" lexical {tally['lexical']},"
              f" indexing {tally.get('indexing', 0)}, error {tally.get('error', 0)},"
              f" unreported {tally['unreported']})"]
    if retrieval_mode == "unavailable":
        lines += ["                ! some searches were answered `indexing` or "
                  "`error`, so they returned nothing to score and count as "
                  "misses. This run does not measure retrieval; wait for the "
                  "index to be ready and re-run. flip_table.py refuses a pair "
                  "with an arm like this."]
    elif retrieval_mode != "semantic" and source == "logs":
        lines += ["                the host's logged responses do not say "
                  "which retriever ranked them. That is the host's record, "
                  "not a local fallback to lexical; flip_table.py still "
                  "refuses to pair it with a semantic arm."]
    elif retrieval_mode != "semantic":
        lines += ["                ! not a semantic run. Local retrieval "
                  "degrades to lexical without an embedding key, and comparing "
                  "across that reads as a model change; flip_table.py refuses "
                  "the pair unless both sides match."]
    if rs.get("retrieval_scored"):
        lines += [f"  entity recall mean {100 * rs['mean_recall']:.1f}%, "
                  f"complete on {rs['complete_retrievals']} of "
                  f"{rs['retrieval_scored']} scored"]
        # Breadth, which does not depend on the set authoring `acceptable`:
        # how much get_context handed back against how much the answer named.
        if rs.get("mean_returned"):
            lines += [f"  entity breadth {rs['mean_returned']:.0f} returned per "
                      f"attempt for {rs['mean_required']:.0f} the answer named"]
        if rs.get("mean_precision") is not None:
            authored = rs.get("cases_with_acceptable") or 0
            lines += [f"  entity precision mean "
                      f"{100 * rs['mean_precision']:.1f}%"]
            if authored == 0:
                lines += ["                ! precision is not meaningful for this "
                          "set: no case authored `acceptable`, so every entity "
                          "beyond the strictly required ones counted as noise, "
                          "and a low figure here is not a finding. Read it as "
                          "breadth; author `acceptable` to make it a measure."]
            elif authored < (rs.get("retrieval_scored") or 0):
                lines += [f"                ! only {authored} of "
                          f"{rs['retrieval_scored']} cases authored "
                          f"`acceptable`, so precision is uneven across them"]
        if alt_path:
            lines += [f"                {alt_path} passing case(s) answered "
                      f"without every required entity -- check whether "
                      f"`required` over-specifies the path"]
    if rs.get("failures_by_where_to_fix"):
        lines += ["  where to fix  " + ", ".join(
            f"{k} {v}" for k, v in
            sorted(rs["failures_by_where_to_fix"].items()))]
    if coverage_report:
        # A report was consumed, so "not measured here" would be false. Name
        # it, and say how much of the set it actually decided: 4 of 49 is a
        # sample size, not a coverage number.
        cr = coverage_report
        lines += [f"  coverage      from {cr.get('path')} (version "
                  f"{cr.get('version') or '?'}, judge "
                  f"{cr.get('agentModel') or '?'}): {cr.get('decided')} of "
                  f"{cr.get('cases')} cases decided; its per-case verdict "
                  f"charged the failures above"]
        if (cr.get("decided") or 0) < (cr.get("cases") or 0):
            lines += ["                ! undecided cases fell back to the "
                      "authored label, or to nobody; `coverage_source` on "
                      "each retrieval row says which"]
        if cr.get("modelPartial"):
            lines += [f"                ! {cr['modelPartial']}, so it names no gap"]
        if cr.get("errors"):
            lines += [f"                ! {cr['errors']} of the coverage calls failed, which says nothing about "
                      f"the model. The first error: {cr.get('firstError')}"]
    elif coverage_failed:
        lines += [f"  coverage      FAILED, so no gap above was measured: {coverage_failed}. Fix that, run "
                  f"check_coverage.py --set {set_dir}, and hand its --out report back with --coverage"]
    else:
        lines += ["  coverage      not measured here: it reads the MODEL, not "
                  "the answers, and asks whether a",
                  "                correct answer is expressible at all. Ask "
                  "it when the score is low, then hand the",
                  "                report back with --coverage so it charges "
                  "the failures:",
                  f"                python3 skills/eval-answer/scripts/"
                  f"check_coverage.py --set {set_dir} --model <package-dir> "
                  f"--out coverage.json"]

    # The register command and the two URLs are printed by the builder, the
    # one place that knows the package's path and which server it goes on.
    # A copy here drifted: it skipped diagnose, built into /tmp and named the
    # model server, which the answerer can read, for a package holding the golden.
    if conducted:
        # The conductor of a workflow reads the run through R show, and runs diagnose as R show prints it.
        return lines + ["=" * 64]
    lines += ["", "DEEP DIVE",
              "  A run directory is JSONL, which is a record, not a report.",
              "  Diagnose the failures, then build the report: a Malloy",
              "  package with run_report.malloy for the aggregate",
              "  tables and an HTML app for the case matrix. The builder",
              "  refuses a run with no diagnosis, then registers the report",
              "  on the truth server and prints both of its URLs:",
              "",
              f"    python3 skills/eval-loop/scripts/eval.py diagnose "
              f"--set {set_dir} --run {out}",
              f"    python3 skills/eval-loop/scripts/eval.py package "
              f"--set {set_dir} --run {out}",
              "",
              f"  Raw events: {out}/events.jsonl ({events_n} events)",
              "=" * 64]
    return lines


def routes_lint(cases: list[dict[str, Any]], set_dir: pathlib.Path,
                content_sha: str | None) -> tuple[list[str] | None, list[str]]:
    """The questions with no usable route on the served model version, and what to print.

    What an answer needs is its routes for this model version (the set's
    routes files, golden_routes.py), not a list written once on the case. A
    question with no route that reproduces its golden, and no definition the
    routes say the model lacks, has its route left unchecked and its search
    not judged (score_rules.search_outcome, the one rule): that is the
    set's to fix before a dollar is spent, not a search miss to read
    afterwards. None when the served model's content hash is not known, so
    nothing could be looked up.
    """
    if not content_sha:
        return None, []
    import golden_routes
    lines = golden_routes.routes_for(set_dir, content_sha)
    # A question with no golden yet has no value for a route to reproduce.
    scored = [c for c in cases if c.get("qid") and (c.get("golden") or ledger.is_held_out(c))]
    without = sorted(c["qid"] for c in scored
                     if not score_rules.lacks(lines.get(c["qid"])) and not score_rules.usable_routes(lines.get(c["qid"])))
    if not without:
        return without, []
    return without, [f"  ! {len(without)} of {len(scored)} question(s) have no route that reproduces "
                     f"their golden on this model version ({content_sha[:12]}), so their route is not "
                     f"checked and their search is not scored: "
                     + some(without, {c["qid"] for c in scored if ledger.is_held_out(c)}),
                     f"      {score_rules.NO_ROUTES}"]


def golden_check_note(golden_check: str, without_routes: list[str] | None) -> str:
    """`goldenCheck` with the in-arm routes lint's result and what it could not cover.

    `run_baseline` calls `verify()` without `model=`, so verify_goldens' two
    model-text audits (the set's names, and stale rubric claims) return
    nothing: `goldenCheck` read "49 ok, 0 drifted, 0 other finding(s)", a clean
    result asserted for checks that never happened. What an answer needs is
    now the routes' for this model version, so the routes lint above this call
    stands in for the names audit and its count goes where the claim is.
    Nothing in-arm covers the rubric-claim audit, so the field says so
    outright rather than letting a zero stand for it.

    `without_routes` is None when the served model version is not known, so
    no route could be looked up. A `goldenCheck` that already says it did not
    run is left alone: there is no claim in it to correct.
    """
    if not golden_check or golden_check.startswith(("skipped", "not run")):
        return golden_check
    if without_routes is None:
        return golden_check + ", routes not checked (the served model version is not known)"
    return (golden_check + f", {len(without_routes)} question(s) with no route on this model version"
            + ", rubric-claim audit not run in-arm")


def reexecution_summary(art: pathlib.Path, qids: Iterable[str],
                        judged: set[str] | None = None) -> dict[str, int]:
    """How many predictions were actually re-executed, from the cached files.

    `predictionsReExecuted` is one bool for the whole run meaning "the server
    was serving the bytes this run is pinned to", which reads far stronger than
    it is: it says nothing about whether any given query ran, or returned rows.
    These counts do.

    Every case lands in exactly one of `ok`, `failed`, `noQuery`,
    `notReExecuted`, `notJudged` and `missing`, so those six sum to the case
    count and a reader can check them against it. `notJudged` is a case the
    judge was never handed, when the caller says which those were: a golden
    refused before judging, an attempt that submitted nothing, or every case
    under `--no-judge`. Before it existed those all landed in `missing`, and a
    freshly imported set (every golden `provisional`) read as forty corrupt
    artifacts rather than forty cases nobody judged. `attempted` is not one of the six: it is
    `ok + failed`, kept because it is the number anyone asks for first. Two
    paths used to fall out of the buckets entirely -- a prediction file that is
    absent or unreadable, and one carrying the "not re-executed" notice -- and
    summing the four against the case count gave the wrong denominator with
    nothing saying which cases were unaccounted for.
    """
    out = {"attempted": 0, "ok": 0, "failed": 0, "noQuery": 0,
           "notReExecuted": 0, "notJudged": 0, "missing": 0}
    for qid in qids:
        if judged is not None and qid not in judged:
            out["notJudged"] += 1
            continue
        f = art / qid / "prediction.json"
        if not f.exists():
            out["missing"] += 1
            continue
        try:
            c = json.loads(f.read_text())
        except json.JSONDecodeError:
            out["missing"] += 1
            continue
        rendered = c.get("rendered") or ""
        if not c.get("query"):
            out["noQuery"] += 1
        elif rendered.startswith("(re-execution failed"):
            out["attempted"] += 1
            out["failed"] += 1
        elif rendered.startswith("(not re-executed"):
            out["notReExecuted"] += 1
        else:
            out["attempted"] += 1
            out["ok"] += 1
    return out


# ------------------------------------------------------------------ recovery


def may_leave_out(still: list[str], recovered: list[str], n_cases: int) -> bool:
    """May the cases still voided be left out of the rate, and the run recorded?

    Only when every one of them has had its second attempt, and not too many
    are voided (measure_rules.too_void). Read off the attempts, not off
    `--recover`, so a later `--rebuild` or `--rejudge` of a recovered run
    reaches the same answer without the flag.
    """
    return bool(still and not measure_rules.too_void(len(still), n_cases)
                and all(q in recovered for q in still))


def run_status(aborted: bool, moved: Any, still: list[str], left_out: bool,
               judge_errors: list[str] = (), n_cases: int = 0) -> str:
    """`complete`, `incomplete` or `aborted`, for run.json: Measure's one rule
    (measure_rules.run_status), with this run's void answers.

    `still` is every answer still void (truncated, contaminated or failed). A
    run whose void answers each had a second attempt is `complete` with those
    cases named: its rate is over the cases that have a verdict, and a
    comparison sets the named ones aside (flip_table reads the lists). A case
    the judge could not judge (`judge_errors`) has no verdict either, so it
    counts with the void ones toward the share that makes a run `incomplete`.
    A run whose every answer failed is incomplete, never "complete, 0 of 0".
    `left_out` is `may_leave_out`'s answer: false means some void answer has
    not had its second attempt, or too many are void.
    """
    unretried = 0 if left_out else len(still)
    return measure_rules.run_status(stopped=aborted, moved=moved, items=n_cases,
                                    void=len(still) + len(judge_errors),
                                    unretried=unretried)


def run_provenance(attempts) -> tuple[str, str]:
    """`source` and `sourceTier` for a whole run, from its attempts.

    The tier is the WEAKEST any attempt had, not the best or the most common: a
    run is only as quotable as its poorest source, and reporting T2 for a set
    where half the sessions kept no prose would put a pass rate on a
    denominator that silently excluded them. One logged attempt likewise makes
    the run `logs`, because a mixed run cannot be read as a spawned one.
    """
    rows = list(attempts)
    if not rows:
        return "spawned", "T3"
    logged = [r for r in rows if not r.get("host_log", True)]
    if not logged:
        return "spawned", "T3"
    return "logs", ("T1" if any(not r.get("answer_captured", True)
                                for r in rows) else "T2")


def prior_judge_cost(out: pathlib.Path) -> float | None:
    """`judgeCostUsd` already in this run directory, or None.

    Must be read BEFORE `run_config` rewrites run.json. Read afterwards it is
    always None, which is the version of this that silently does nothing.
    """
    return prior_run_json(out).get("judgeCostUsd")


def base_version(package_dir: pathlib.Path | None) -> str | None:
    """`version` from the served package's publisher.json, or None."""
    try:
        v = json.loads((package_dir / "publisher.json").read_text()).get("version")
    except (TypeError, OSError, ValueError, AttributeError):
        return None
    return v if isinstance(v, str) and v else None


def version_pin(a: argparse.Namespace) -> dict[str, Any] | None:
    """The `packageVersion` block for run.json: which package version answered.

    The same shape for both targets, so runs on a laptop and runs on a host
    line up by version. On a local Publisher it is read from the server
    (`publisher_rest.package_version`), and `--target-version` must name the
    version serving `latest`, because the local MCP tools cannot pin one: the
    answerer gets `latest` whatever the run asks for. An unversioned package
    records `id: null` and the `baseVersion` its publisher.json names, which is
    a working copy, not a published version.
    """
    if a.target == "platform":
        return ({"id": a.target_version, "served": "platform"}
                if a.target_version else None)
    pv = package_version(a.publisher, a.environment, a.package)
    if not pv:
        if a.target_version:
            raise SystemExit(
                f"--target-version {a.target_version}: could not read the package's "
                f"versions from {a.publisher}. Fix: check the server is up, or "
                f"drop --target-version to score the working copy.")
        return None
    if a.target_version and pv.get("id") is None:
        raise SystemExit(
            f"Invalid --target-version on '{a.package}': expected a published "
            f"version, got a package with none. Fix: start the server with "
            f"PUBLISHER_PACKAGE_VERSIONING=on and publish the package "
            f"(POST /api/v0/environments/{a.environment}/packages with its "
            f"location), or drop --target-version to score the working copy.")
    if a.target_version and pv["id"] != a.target_version:
        raise SystemExit(
            f"Invalid --target-version on '{a.package}': expected the version "
            f"serving latest, got {a.target_version} while latest is {pv['id']}. "
            f"The local MCP tools cannot pin a version, so this run would score "
            f"{pv['id']}. Fix: PUT /api/v0/environments/{a.environment}/packages/"
            f"{a.package}/latest {{\"version\": \"{a.target_version}\"}}, or pass "
            f"--target-version {pv['id']}.")
    block = {"id": pv.get("id"), "contentHash": pv.get("contentHash"),
             "latest": pv.get("latest"), "served": "publisher"}
    base = base_version(served_package_dir(a.publisher, a.environment, a.package))
    if base:
        block["baseVersion"] = base
    return block


def judge_all(cases: list[dict[str, Any]], judge: Any, a: argparse.Namespace
              ) -> tuple[dict[str, dict[str, Any]], str | None]:
    """Judge every case with `judge(case)`, `a.parallel` at a time. Returns the verdicts, and why judging
    stopped early when the served model moved (measure_answer.served_moved): the judge reads rows run again
    on that model, and no verdict is asked for after it. A rebuild reads verdicts already saved and is never
    stopped."""
    verdicts: dict[str, dict[str, Any]] = {}
    moved: str | None = None

    def one(c: dict[str, Any]) -> dict[str, Any]:
        why = None if a.rebuild else served_moved(a)
        if why:
            raise ModelMoved(why)
        return judge(c)
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(one, c): c for c in cases}
        for i, f in enumerate(futures.as_completed(fut), 1):
            c = fut[f]
            try:
                verdicts[c["qid"]] = f.result()
            except futures.CancelledError:
                continue
            except ModelMoved as exc:
                if not moved:
                    moved = str(exc)
                    ex.shutdown(wait=False, cancel_futures=True)
                    print(f"  !! {moved} -- no more answers are judged", flush=True)
                continue
            except Exception as e:
                verdicts[c["qid"]] = {"verdict": None,
                                      "reason": f"judge_error: {e}"[:200],
                                      "confidence": None}
            print(f"  [{i}/{len(cases)}] " + (
                "a held-out question: judged" if ledger.is_held_out(c) else
                f"{c['qid']} {verdicts[c['qid']].get('verdict')}"), flush=True)
    return verdicts, moved


def version_moved(a: argparse.Namespace, pin: dict[str, Any] | None) -> str | None:
    """The version now serving `latest`, when it is not the one the run started on.

    Checked after the answers, because the answerer reaches whatever is
    `latest` at each call: a publish or a promotion mid-run splits one arm
    across two versions, and nothing in the attempts would show it.
    """
    if a.target == "platform" or not pin or not pin.get("id"):
        return None
    now = package_version(a.publisher, a.environment, a.package).get("id")
    return now if now and now != pin["id"] else None


def prior_run_json(out: pathlib.Path) -> dict[str, Any]:
    """The run.json already in this directory, or {} when absent or unreadable."""
    try:
        return json.loads((out / "run.json").read_text())
    except (json.JSONDecodeError, OSError):
        return {}


def carry_judge_cost(judge_cost: float,
                     prior: float | None) -> tuple[float, bool]:
    """(what to record, whether it was carried from a previous judging).

    A `--rebuild` reuses saved verdicts, so no judge runs and `judge_cost` is 0.
    Writing that over the figure the ORIGINAL judging cost loses it, and the run
    then reports $0.00 for verdicts somebody paid for -- which is how a report
    written off a rebuilt run ends up disagreeing with the arm that produced its
    verdicts. Same shape as the answerer cost, opposite direction: there the
    figure is copied and must be marked, here it is real and must be kept.

    A run that DID judge always wins, so a `--rejudge` records what it spent.
    """
    if judge_cost:
        return judge_cost, False
    if prior:
        return prior, True
    return judge_cost, False


# Beside model.malloy (the one file the run is pinned to): every model file of the package, as the judge
# read them, so a later re-judge reads the same model.
MODEL_FILES = "model_files.json"


def judge_model_files(a, default: str, same: bool, folder: pathlib.Path | None) -> tuple[dict[str, str], str | None]:
    """Every model file the judge may be shown, and what of them is missing. Kept in the run's `folder`. Read
    from the server only while it serves what the run is pinned to (`same`); else the pinned file alone."""
    kept = folder / MODEL_FILES if folder else None
    if kept and kept.is_file():
        d = json.loads(kept.read_text())
        return d["files"], d.get("partial")
    files: dict[str, str] = {}
    partial = None
    if same:
        try:
            files, partial = publisher_rest.served_model_files(a.publisher, a.environment, a.package)
        except (OSError, ValueError) as exc:
            print(f"  ! the package's other model files could not be read ({exc})")
    if not files:
        return ({a.model_path: default} if default else {}), f"only {a.model_path} was read"
    if kept:
        kept.write_text(json.dumps({"files": files, "partial": partial}))
    return files, partial


def case_model_src(a, case: dict[str, Any], attempt: dict[str, Any], files: dict[str, str],
                   partial: str | None) -> str:
    """The model text the judge of THIS case is shown (score_answer.model_for_judge). A package holds many
    model files, and a judge shown one of them reports a good golden as `suspect` ("no such field")."""
    about = json.dumps([case.get("question"), case.get("golden"), attempt.get("queries"),
                        attempt.get("final_query")], default=str)
    return score_answer.model_for_judge(files, case.get("modelPath") or a.model_path, about, partial)


def skip_unscorable(cases: list[dict[str, Any]]
                    ) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """(the cases to answer, {qid: why} for the ones left out).

    Which items go in is Pin's rule (boxes/pin_rules.items), which asks Golden
    whether each golden can be scored; the name stays here for its callers.
    """
    return pin_rules.items(cases)


def rows_golden_problems(cases: list[dict[str, Any]],
                         set_dir: pathlib.Path) -> list[str]:
    """One line per `rows` golden the judge will be shown whose `path` cannot
    be read.

    Checked before any model call, so a missing or misplaced file stops the run
    where it costs nothing instead of surfacing as a judge error per case. A
    golden `golden_refusal` withholds a verdict for is never rendered, so its
    file is not this run's problem and does not stop it.
    """
    out = []
    for c in cases:
        g = c.get("golden") or {}
        if g.get("kind") != "rows" or golden_refusal(g):
            continue
        try:
            golden_rows.load_rows(g, set_dir, c["qid"])
        except golden_rows.GoldenRowsError as exc:
            out.append(str(exc))
    return out


def renders_goldens(a: argparse.Namespace) -> bool:
    """Whether this run shows any golden to a judge.

    `--no-judge` judges nothing, and a rebuild without `--rejudge` reuses the
    saved verdicts, so neither reads a golden's file.
    """
    return not a.no_judge and (not a.rebuild or bool(a.rejudge))


def unscorable_preflight(cases: list[dict[str, Any]], set_name: str
                         ) -> tuple[list[str], list[str], str | None]:
    """(unscorable qids, of those the ones with no golden, warning or None).

    A case with NO golden is not the same as a case whose golden nobody has
    derived, and only one of them makes a run pointless.

    `skill:eval-import` is explicit that a question with no golden is a case and
    not a reject: such a set "already measures whether the model can express an
    answer at all, and the answers it produces are what the goldens get derived
    from". Running it is how a set gets keys, so a run with any golden-less case
    proceeds and only says what will not be scored. Refusing to start on one
    broke the documented way to bootstrap a set.

    A set whose every case HOLDS an underived key is the other thing. No answer
    this run produces can promote those -- only a re-derivation through the
    truth package can -- so it spends in full to print "0 of 0 decided". The
    caller warns (`say_unscorable`) and goes ahead: the answers and
    transcripts may still be what the run is for.
    """
    refusals = {c["qid"]: golden_refusal(c.get("golden")) for c in cases}
    unscorable = [q for q, why in refusals.items() if why]
    derivable = [q for q, why in refusals.items() if why == "golden_missing"]
    if not cases or len(unscorable) != len(cases) or derivable:
        return unscorable, derivable, None
    return unscorable, derivable, (
        f"every one of the {len(cases)} goldens in {set_name} holds a golden "
        "nobody has established (provisional, invalid or ambiguous), so no "
        "case can take a verdict and no answer this run produces can change "
        "that. Three ways forward, and they are different jobs:\n"
        "  - Establish the goldens: re-derive them through the truth package and "
        "promote what agrees --\n"
        "      python3 verify_goldens.py --set <set> --publisher <truth> "
        "--promote\n"
        "    (`--refresh` rewrites a drifted VALUE; it does not verify a "
        "golden.)\n"
        "  - No truth package? Validate the definitions the goldens rest on "
        "instead --\n"
        "      python3 verify_definitions.py --model <model> --publisher "
        "<server> --out <ledger>\n"
        "      python3 verify_goldens.py --set <set> --definitions <ledger> "
        "--promote\n"
        "    A golden is trustworthy if it was derived independently OR if "
        "every definition\n"
        "    it tests is validated. Promotion still needs the golden's second "
        "derivation.\n"
        "  - Measure what the model can express at all, which needs no goldens "
        "and no answerer --\n"
        "      python3 check_coverage.py --set <set> --model <package>\n"
        "    `skill:eval-import` names this as the honest day-one number for a "
        "set of underived keys.")


def say_unscorable(cases: list[dict[str, Any]], set_name: str
                   ) -> tuple[list[str], list[str]]:
    """unscorable_preflight, with its finding printed as a warning: a run of
    a set whose every golden is underived goes ahead, and decides nothing."""
    unscorable, derivable, warning = unscorable_preflight(cases, set_name)
    if warning:
        print(f"  ! warning: {warning}\n  The run goes ahead: its answers and "
              f"transcripts are kept, and no case takes a verdict.")
    return unscorable, derivable


LOW_CONFIDENCE = score_rules.LOW_CONFIDENCE


def previous_run(a: argparse.Namespace) -> pathlib.Path | None:
    """The run a changed verdict is measured against: `--previous-run`, else
    the most recently started other judged run in the directory this run is
    in."""
    if getattr(a, "previous_run", None):
        return a.previous_run
    here = a.out.resolve()
    best: tuple[str, pathlib.Path] | None = None
    for rj in a.out.parent.glob("*/run.json"):
        run = rj.parent
        if run.resolve() == here or run.name.startswith(".") \
                or not (run / "events.jsonl").is_file():
            continue
        try:
            started = json.loads(rj.read_text()).get("started") or ""
            # A replay or an unjudged run has no verdicts to compare with.
            if '"kind": "score"' not in (run / "events.jsonl").read_text():
                continue
        except (OSError, ValueError):
            continue
        if best is None or started > best[0]:
            best = (started, run)
    return best[1] if best else None


def previous_outcomes(a: argparse.Namespace,
                      cases: list[dict[str, Any]]) -> dict[str, str]:
    """qid -> the outcome (`score_rules.outcome`) the previous run recorded,
    for questions whose golden has not changed since. A verdict against another
    key revision is not the same question's verdict."""
    run = previous_run(a)
    if run is None or not (run / "events.jsonl").is_file():
        return {}
    from flip_table import verdicts as run_verdicts
    try:
        prev = run_verdicts(run)
    except (OSError, ValueError):
        return {}
    rev = {c["qid"]: c.get("goldenRevision") for c in cases}
    return {q: r["outcome"] for q, r in prev.items()
            if q in rev and r.get("verdict") is not None
            and (r.get("golden_revision") is None or rev[q] is None
                 or str(r["golden_revision"]) == str(rev[q]))}


def resolve_package_skills(a: argparse.Namespace,
                           prior: dict[str, Any] | None = None) -> None:
    """Settle --package-skills against what the server actually serves.

    The mode is a claim about the answerer's environment, and its parts live in
    different places: the flag, the files in the model repo, and whether the
    package under test ships them at all. A run that asked
    for one arm and measured another is worse than a run that refused, because
    the label on the result is wrong and nothing downstream can tell.

    So each mode is checked, not assumed:

    - `install`: the package's `default` skill set must hold skills to
      copy, and the server (which must be reachable) must report serving
      exactly those skills. Nothing to copy means this arm is silently the
      `off` arm; a different set means it differs in content, not delivery.
    - `tool`: the server must be serving the package's skills, or the answerer
      has nothing to fetch and this arm is silently the `off` arm too.
    - `off`: the served package must hold no skills, or the answerer can reach
      guidance the baseline is supposed to exclude. Point --package at a copy
      of the package without its `default` skill set.

    A run that spawns no answerer (`--rebuild`, `--rejudge`, `--from`, signalled
    by a non-None `prior`) resolves nothing: it carries the prior run's recorded
    mode and sha, since the files and the server may have moved since. A
    platform run records null: the hosted workspace's skills are not reachable
    from here. A package that ships no skills under the default `tool` mode is
    recorded as `off` (the answerer is denied get_skill, so that is what it
    measures) rather than refused.

    Sets `package_skills_dirs` (the `default` skill set's folder, the one
    to install) and `package_skills_sha` (a content hash of the
    skills those folders hold, pinned on the run, so two runs differing only in
    guidance are distinguishable in the ledger).
    """
    a.package_skills_dirs = []
    a.package_skills_sha = None
    # Directory names of the package skills this run INSTALLS. The answerer
    # addresses a skill by that name, and the provenance check below needs to
    # tell one this run put there deliberately from one of the CLI's own.
    a.package_skill_names: list[str] = []

    if prior is not None:
        a.package_skills = prior.get("packageSkillsMode")
        a.package_skills_sha = prior.get("packageSkillsSha")
        return
    if a.target == "platform":
        a.package_skills = None
        return
    if a.package_skills == "install" and a.no_answerer_skills:
        raise SystemExit(
            "--package-skills=install with --no-answerer-skills installs "
            "nothing, so the run would be labelled install while measuring "
            "the 'off' arm. Drop one of the two.")

    # The SERVED copy, not the working tree. The `tool` arm fetches what the
    # server holds, so installing those same bytes is what makes the two arms
    # differ only in delivery -- which is the whole comparison. An explicit
    # --package-skills-dir wins, for a server whose tree is not local.
    local: list[pathlib.Path] = []
    if a.package_skills_dir_override:
        # Checked here rather than left to build_workspace: this resolver runs
        # before the first spawn precisely so a mistyped path stops the run at
        # second zero instead of after it has started answering.
        for given in a.package_skills_dir_override:
            override = pathlib.Path(given)
            if not override.is_dir():
                raise SystemExit(
                    f"--package-skills-dir {override} is not a directory.")
            local.append(override)
    else:
        pkg_dir = served_package_dir(a.publisher, a.environment, a.package)
        default = default_skill_set(pkg_dir) if pkg_dir is not None else None
        local = [default] if default is not None else []
    try:
        installable = package_skill_dirs(local)
    except (OSError, ValueError) as e:
        raise SystemExit(str(e))
    served = package_skill_names(a.publisher, a.environment, a.package)

    if a.package_skills == "install":
        if not installable:
            raise SystemExit(
                "--package-skills=install, but the package's `default` "
                "skill set was not found holding a skill. Installing "
                "nothing measures the 'off' arm under the 'install' label. "
                "Pass --package-skills-dir, or pick another mode.")
        # The server decides what it serves (a refused default set, a
        # skill it sets aside), so what is installed must be what it reports.
        if sorted(installable) != served:
            raise SystemExit(
                f"--package-skills=install would install "
                f"{', '.join(sorted(installable))}, but the server serves "
                f"{', '.join(served) or 'no package skills'} for "
                f"{a.environment}/{a.package}. The arms would differ in "
                f"content, not delivery. Check the package's load warnings "
                f"for a refused default set or a skipped skill.")
        a.package_skills_dirs = local
        a.package_skill_names = sorted(installable)
    elif a.package_skills == "tool":
        if not served:
            print(f"  ! the server serves no package skills for "
                  f"{a.environment}/{a.package}; recording packageSkillsMode "
                  f"'off' (get_skill is denied) rather than 'tool'.")
            a.package_skills = "off"
    elif a.package_skills == "off":
        if served:
            raise SystemExit(
                "--package-skills=off, but the server IS serving package "
                f"skills for {a.environment}/{a.package}: "
                f"{', '.join(served)}. The answerer could fetch them with "
                "get_skill, so this is not a baseline. Serve a copy of the "
                "package without its `default` skill set.")

    # The pin is of guidance the answerer can reach: skills the server serves
    # and this machine holds the same names of, never a hash of nothing.
    if served and sorted(installable) == served:
        a.package_skills_sha = package_skills_sha(installable)


def default_skill_set(pkg_dir: pathlib.Path) -> pathlib.Path | None:
    """The folder `skillSets.default.path` names in `publisher.json`, or None.

    Read from the served copy's manifest. A path that is not a directory
    inside the package gives None. This does not apply the server's manifest
    rules (it refuses a set for a bad or repeated path, an unknown key and
    more); the caller checks the result against the skills the server reports
    serving.
    """
    try:
        manifest = json.loads((pkg_dir / "publisher.json").read_text())
        entry = manifest["skillSets"]["default"]["path"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if not isinstance(entry, str):
        return None
    path = pkg_dir
    for part in pathlib.PurePosixPath(entry).parts:
        path = path / part
        if path.is_symlink():
            raise SystemExit(
                f"{path} is a link; refusing to read or install "
                f"through it, since it can point at the eval set.")
    path = pkg_dir / entry
    if path.is_dir() and path.resolve().is_relative_to(pkg_dir.resolve()):
        return path
    return None


def resolve_config(a: argparse.Namespace) -> config.Config:
    """Fill every unset server, name and path from the set's eval.toml.

    A platform run is the exception for the environment and package: there
    they name a hosted organization and workspace, which a local config file
    does not describe, so they are never taken from it.
    """
    cfg = config.load(a.set_dir)
    if a.target == "platform":
        if not (a.environment and a.package):
            raise SystemExit(
                "--target platform needs --environment (the hosted "
                "organization) and --package (the workspace). They are never "
                "read from eval.toml, which describes a local server.")
        a.mcp_url = a.mcp_url or LOCAL_MCP_URL   # refused below, by name
    else:
        a.environment = cfg.need(a.environment, "model", "environment",
                                 "--environment")
        a.package = cfg.need(a.package, "model", "package", "--package")
        a.mcp_url = a.mcp_url or cfg.model_mcp_url()
        a.model_repo = a.model_repo or cfg.get("model", "repo")
    a.publisher = a.publisher or cfg.model_publisher()
    a.truth_publisher = a.truth_publisher or cfg.truth_publisher()
    a.truth_environment = a.truth_environment or cfg.get("truth", "environment")
    # Two truth servers is a refusal, as in verify_goldens: the golden check
    # would quietly pick one, and run.json could not say which it re-derived
    # against.
    if getattr(a, "truth_mcp_url", None) and a.truth_publisher:
        raise SystemExit(
            f"--truth-mcp-url and --truth-publisher name two truth servers "
            f"({a.truth_mcp_url} and {a.truth_publisher}); pass one. A "
            f"--truth-publisher you did not pass comes from the [truth] "
            f"section of eval.toml.")
    a.skills_root = a.skills_root or cfg.get("paths", "skills_root")
    # The flag wins over the file; with neither, the default is chosen once
    # the skills roots are known (default_manifest).
    a.answerer_manifest = getattr(a, "answerer_manifest", None) or cfg.get("answerer", "manifest")
    if a.out is None:
        runs = cfg.workdir() / "runs"
        a.label = a.label or next_run_label(runs / "_", cfg.set_name, a.phase)
        a.out = runs / a.label
        print(f"run directory: {a.out}")
    outer = config.enclosing_package(a.out)
    if outer:
        raise SystemExit(
            f"Invalid --out {a.out}: it is inside the Malloy package {outer}. "
            f"The run writes a model.malloy snapshot there, which puts that "
            f"package into loadErrors. Fix: pass an --out outside any package, "
            f"or omit it for {cfg.workdir() / 'runs'}")
    return cfg


def attempt_event(c: dict[str, Any], att: dict[str, Any], phase: str | None,
                  served_identity: dict[str, Any]) -> dict[str, Any]:
    """The ledger `attempt` event for one case's attempt."""
    return ledger.event(
        "attempt", qid=c["qid"], sample=None, phase=phase,
        question_sha=question_sha(c),
        submitted=att["submitted"],
        final_query=att["final_query"],
        final_query_source=att.get("final_query_source"),
        # The runtime parameters the final query ran under.
        # Without them a replay of final_query runs unscoped.
        final_givens=att.get("final_givens"),
        # The model file the final query was sent to. A query replay
        # runs it there; null means the run's default model path.
        final_model_path=att.get("final_model_path"),
        # The revision that actually answered. Documented
        # as "package revision actually queried" and left
        # None until now, so nothing could tell an attempt
        # answered before a reload from one answered after.
        servedRevision=served_identity.get("servedRevision"),
        n_get_context=att["n_get_context"],
        n_execute=att["n_execute"],
        n_execute_errors=att["n_execute_errors"],
        host_tool_uses=att["host_tool_uses"],
        mcp_tool_uses=att.get("mcp_tool_uses"),
        skills_invoked=att.get("skills_invoked") or [],
        reported_calls=att["n_get_context"] + att["n_execute"],
        # "unknown" is the contract's word for "no host log exists", which is
        # exactly a transcript rebuilt from request logs: the server saw the
        # MCP calls and could not have seen a Read of a gold CSV. Writing
        # False there would claim a check that never ran.
        # A dead server is `failed`, not contaminated (measure_rules.void_kind);
        # its breach is still listed in contamination_reasons.
        contaminated=(measure_rules.void_kind(att) == "contaminated"
                      if att.get("host_log", True) else "unknown"),
        contamination_reasons=att.get("breaches") or [],
        answer_captured=att.get("answer_captured", True),
        queriedPackages=att.get("queried_packages") or [],
        input_tokens=att.get("input_tokens"),
        output_tokens=att.get("output_tokens"),
        cache_read_tokens=att.get("cache_read_tokens"),
        cache_write_tokens=att.get("cache_write_tokens"),
        cost_usd=att.get("cost_usd"),
        **({"cost_estimated_usd": att["cost_estimated_usd"]} if att.get("cost_estimated_usd") else {}),
        num_turns=att.get("num_turns"),
        wall_seconds=att.get("wall_seconds"),
        answer_text=att.get("answer_text"),
        **({"unfinished": True} if att.get("unfinished") else {}),
        run_error=att.get("error"),
        # Present only on a case answered a second time: why the first attempt
        # was voided, what it cost, and the turn cap this one ran under.
        **({"recovered_from": att["recovered_from"]} if att.get("recovered_from") else {}),
        # A follow-up's earlier turns that hit the turn cap (prior_cut_off).
        **({"prior_truncated": att["prior_truncated"]} if att.get("prior_truncated") else {}),
        transcriptPath=att["transcriptPath"])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--out", type=pathlib.Path, default=None,
                    help="the run directory. Default: <workdir>/runs/<label>, "
                         "outside the repository (config.py says why)")
    ap.add_argument("--model", default="sonnet")
    ap.add_argument("--judge-model", default="sonnet")
    ap.add_argument("--label", default=None)
    ap.add_argument("--effort", default=None)
    # The local Publisher's default MCP port. Named so a platform run can be
    # refused when it was left pointing here -- see the guard below.
    ap.add_argument("--target", choices=("local", "platform"), default="local",
                    help="local: a local Publisher serving working files. "
                         "platform: a hosted MCP server over a PUBLISHED "
                         "version -- the deployed retrieval engine and its "
                         "indexes; requires --target-version, and a cached "
                         "OAuth login for the MCP URL (run `claude`, /mcp, "
                         "authenticate once)")
    ap.add_argument("--hosted-mcp-server", default="hosted",
                    help="platform only: the MCP server name, which is both "
                         "the OAuth cache key and the `mcp__<server>__<tool>` "
                         "prefix. Must match the name the answerer "
                         "authenticated under")
    ap.add_argument("--hosted-tools", default=",".join(HOSTED_TOOLS_DEFAULT),
                    help="platform only: comma-separated BARE tool names the "
                         "hosted server exposes; the server prefix is added. "
                         f"Default: {','.join(HOSTED_TOOLS_DEFAULT)}")
    ap.add_argument("--target-version", default=None,
                    help="the published package version under test. Required "
                         "on a platform target. On a local Publisher it must be "
                         "the version serving latest (the local MCP cannot pin "
                         "one), and the run is refused if latest moves")
    ap.add_argument("--scope", default=None, metavar="ENV/PACKAGE[@VERSION]",
                    help="platform only: the one package the answerer is told "
                         "to scope every call to, as environment/package, and "
                         "with @version the one build too. A workspace can "
                         "serve many packages (a personal one serves every "
                         "package the user can read); unscoped, the run also "
                         "measures package selection. Without a version, every "
                         "call answers from whatever the workspace serves at "
                         "the time, whatever run.json says it measured; "
                         "--target-version fills it in when @version is absent")
    ap.add_argument("--environment", default=None,
                    help="local: the Publisher environment, default [model] "
                         "environment in eval.toml. "
                         "platform: the hosted ORGANIZATION, always passed")
    ap.add_argument("--package", default=None,
                    help="local: the served package, default [model] package "
                         "in eval.toml, else set.json targetPackage. "
                         "platform: the hosted WORKSPACE, always passed")
    ap.add_argument("--mcp-url", default=None,
                    help="where the answerer's MCP tools live, which is what "
                         "separates the three ways to run: a LOCAL Publisher "
                         f"({LOCAL_MCP_URL}); the hosted engine through an "
                         "editor extension's local MCP bridge (a localhost URL "
                         "the extension prints, no OAuth because it holds the "
                         "credential); or the hosted engine directly (its "
                         "https endpoint, needing a cached OAuth login). The "
                         "last two are both --target platform. Default: "
                         "from [model] mcp_port in eval.toml, else "
                         f"{LOCAL_MCP_URL}")
    ap.add_argument("--package-skills", choices=("install", "tool", "off"),
                    default="tool",
                    help="how the package's own skills reach the answerer. "
                         "install = copied into its workspace, so they load "
                         "like any other skill. tool = not installed; the "
                         "answerer must call get_skill, which is what a real "
                         "agent against this server does. off = the served package "
                         "ships none (serve a copy without its `default` "
                         "skill set), the "
                         "baseline arm. "
                         "The default is `tool` because it is the unmodified "
                         "product behaviour.")
    ap.add_argument("--package-skills-dir", dest="package_skills_dir_override",
                    action="append", default=None,
                    help="a skill-set folder (one holding <skill>/SKILL.md) to "
                         "install for --package-skills=install; repeat it for "
                         "several, first wins a name clash. Defaults to the "
                         "served package's `default` skill set, which is what "
                         "the `tool` arm would fetch; "
                         "pass this only when the served tree is not "
                         "reachable locally.")
    ap.add_argument("--publisher", default=None,
                    help="Publisher REST base, used to re-execute the answerer's "
                         "final query so the judge sees rows rather than prose. "
                         "Default: from [model] port in eval.toml")
    ap.add_argument("--model-path", default=None,
                    help="model within the package; defaults to set.json targetModelPath")
    ap.add_argument("--model-repo", default=None, type=pathlib.Path,
                    help="the git checkout the MODEL is versioned in, recorded "
                         "as modelGitSha (dirty-marked over --model-dir, or over "
                         "this whole path without it). The "
                         "Publisher serves a copy under publisher_data/, so "
                         "there is no way to infer it; without this the run "
                         "carries modelSha, the content pin, and no git pin")
    ap.add_argument("--model-dir", default=None, type=pathlib.Path,
                    help="the package directory inside --model-repo the answerer "
                         "was served from. The -dirty marker on modelGitSha is "
                         "decided over this path, so an unrelated untracked file "
                         "elsewhere in the repo (a scratch notebook, a run "
                         "directory) does not stamp a clean model dirty. A "
                         "relative path is taken from --model-repo (not from the "
                         "working directory, unlike diagnose.py's --model-dir); "
                         "a path that does not exist records no pin. Recorded as "
                         "modelDir; defaults to the whole repo")
    ap.add_argument("--skills-root", default=None,
                    help="a checkout holding skills/ and manifests/ to load the "
                         "answerer's and judge's doctrine from -- a Publisher "
                         "checkout, for the open-source skills. Searched before "
                         "this checkout, which still supplies the eval-* skills. "
                         "Also EVAL_SKILLS_ROOT. Recorded as skillsRoot; "
                         "skillsVersion pins ITS git sha and harnessVersion this one's")
    ap.add_argument("--answerer-manifest", default=None,
                    help="the shipped manifest whose skills the answerer "
                         "loads, so the run measures the product rather than "
                         "a bare model. Default: analysis-app where that "
                         "exists (a private skills repo), else publisher-local#analysis "
                         "(a Publisher checkout). name#group takes one group")
    ap.add_argument("--no-answerer-skills", action="store_true",
                    help="run the answerer with no skills at all. This is a "
                         "DIFFERENT measurement -- the semantic model alone, "
                         "not the product -- and every run before 2026-09-01 "
                         "was accidentally this. Recorded in run.json so the "
                         "two can never be compared by mistake")
    ap.add_argument("--truth-environment", default=None,
                    help="the environment name on the TRUTH server, when it "
                         "differs from --environment. A truth package is "
                         "usually served on its own server, which the answerer "
                         "has no route to, and that server names its "
                         "environments independently. Default: [truth] "
                         "environment in the set's eval.toml")
    ap.add_argument("--truth-mcp-url", default=None,
                    help="platform target: re-derive goldens against a truth "
                         "package PUBLISHED ON THE HOST, through this MCP URL "
                         "and the --hosted-mcp-server login. Needs "
                         "--truth-organization and --truth-environment")
    ap.add_argument("--truth-organization", default=None,
                    help="with --truth-mcp-url: the organization publishing "
                         "the truth package")
    ap.add_argument("--truth-publisher", default=None,
                    help="the Publisher serving the set's truthPackage, for the "
                         "pre-run golden check. Default: the [truth] server in "
                         "the set's eval.toml; with no [truth] section, "
                         "--publisher on a local target, and on a platform "
                         "target the check is skipped unless this is given")
    ap.add_argument("--skip-golden-check", action="store_true",
                    help="start even if goldens do not re-derive. The run is "
                         "then measuring against numbers nobody can reproduce, "
                         "and run.json records that you said so")
    ap.add_argument("--search-index-file", type=pathlib.Path, default=None,
                    help="the state of the search index the caller read before this run (R's "
                         "search_index.json): kept in run.json as `searchIndex`. Without it the run reads "
                         "the index itself, and refuses one that is not whole")
    ap.add_argument("--no-retrieval-gate", action="store_true",
                    help="answer cases without waiting for the semantic index "
                         "to warm. The gate exists because a restart leaves it "
                         "cold and the first calls return `retrieval: indexing` "
                         "with no sources, so an arm started immediately "
                         "measures empty results as well as real ones. run.json records "
                         "that you opted out, which is a different fact from a "
                         "gate that passed")
    ap.add_argument("--definitions", default=None,
                    help="a definition ledger (verify_definitions.py --out). "
                         "Without it the run reports no EVIDENCE block, which "
                         "is a different fact from reporting a clean one")
    ap.add_argument("--coverage", default=None,
                    help="a check_coverage.py --out report for this model version. "
                         "Its per-case verdict beats the authored `coverage` label "
                         "in retrieval attribution, and run.json records which "
                         "report was read. Without it an unlabelled case is "
                         "attributed to nobody, not to the model")
    ap.add_argument("--no-coverage", action="store_true",
                    help="skip measuring coverage. The covered? step goes "
                         "blank and no failure can be attributed to a model "
                         "gap, so a low score cannot be told from an "
                         "unanswerable set")
    ap.add_argument("--parallel", type=int, default=measure_rules.PARALLEL)
    ap.add_argument("--max-turns", type=int, default=measure_rules.MAX_TURNS)
    ap.add_argument("--timeout", type=int, default=measure_rules.ANSWER_TIMEOUT_S)
    ap.add_argument("--limit", type=int, default=None,
                    help="how many to process; each one spawns a real agent. Omit for no limit. 0 means zero, not unlimited.")
    ap.add_argument("--only", default=None, help="comma-separated qids")
    ap.add_argument("--rerun", type=pathlib.Path, default=None, metavar="RESULT",
                    help="answer the questions an acceptance check asked to rerun (eval.py accept writes RESULT): "
                         "the held-out ones among them are taken from the file and never named")
    ap.add_argument("--rerun-side", choices=("baseline", "candidate"), default=None,
                    help="with --rerun: the model that is served, whose reruns these are")
    ap.add_argument("--include-unscorable", action="store_true",
                    help="also answer the cases whose golden cannot be scored (no golden, "
                         "or one that is provisional, invalid, ambiguous or waiting for "
                         "review). By default they are skipped and counted: no answer "
                         "to one can take a verdict, so answering it buys nothing")
    slices.add_arguments(ap)
    ap.add_argument("--phase", default="baseline")
    ap.add_argument("--no-judge", action="store_true")
    ap.add_argument("--no-code-scorer", action="store_true",
                    help="send every answer to the judge, even one a script "
                         "can score (see code_score)")
    ap.add_argument("--judge-once", action="store_true",
                    help="one judge vote per answer: never judge again when the "
                         "judge is unsure or the verdict changed since the "
                         "previous run")
    ap.add_argument("--previous-run", type=pathlib.Path, default=None,
                    help="the run whose verdicts a changed verdict is judged "
                         "against; default: the latest other run beside --out")
    ap.add_argument("--rebuild", action="store_true",
                    help="re-derive events.jsonl from saved transcripts, "
                         "calling no model")
    ap.add_argument("--from", dest="from_run", type=pathlib.Path, default=None,
                    help="re-score into a NEW run directory: copy this run's "
                         "transcripts and pins to --out, then --rebuild "
                         "--rejudge them. The manual dance this replaces (cp -R, "
                         "delete events.jsonl, find -name judge.md -delete) was "
                         "done three times on one set")
    ap.add_argument("--rejudge", action="store_true",
                    help="reuse the saved answers but score them again, for a "
                         "judge or rubric change. Implies --rebuild")
    ap.add_argument("--max-cost-usd", type=float, default=None,
                    help="stop starting answerers once they have cost this "
                         "much. Attempts already running finish, so the run "
                         "can pass it by up to --parallel cases. The run is "
                         "then aborted: it has no number and is not shared")
    ap.add_argument("--conducted", action="store_true",
                    help="this run is one step of a workflow R conducts (R measure and R "
                         "decide pass it). The report leaves out the diagnose and package "
                         "commands and the run folder's path, which that workflow's "
                         "conductor does not use, and points a doubted golden at what R "
                         "says of it")
    ap.add_argument("--served-load", default=None, metavar="REVISION",
                    help="the load (servedRevision) R checked before it started this run: with another one "
                         "served, the run stops before its first answer")
    ap.add_argument("--recover", action="store_true",
                    help="answer each truncated, contaminated or failed case once more (an "
                         "unfinished one always is, except on a rebuild) "
                         "(a truncated one at double --max-turns), keeping the "
                         "first attempt under voided/. With --rebuild it "
                         "finishes a run that ended incomplete, in place. A run "
                         "with at most half its cases still voided is then "
                         "recorded, with those cases left out of the score")
    a = ap.parse_args(argv)
    a.rerun_flags = rerun_flags(ap, a)
    cfg = resolve_config(a)
    imply_flags(a)
    if a.rerun or a.rerun_side:
        a.only = rerun_qids(ap, a)
    # A slice becomes `--only` here, before anything reads `a.only` (the
    # coverage check, the rebuild, the case list), and run.json records it.
    a.slice_used = (slices.narrow(a, a.set_dir, ledger.read_cases(a.set_dir))
                    if (a.slice or a.tag) else None)
    # Resolved once here rather than per attempt: the answerer's granted tool
    # list is part of what a run measured, so it must not vary within a run.
    a.hosted_tools = hosted_tools(
        a.hosted_mcp_server,
        tuple(s.strip() for s in a.hosted_tools.split(",") if s.strip()))

    if a.from_run:
        # A re-score is a new run that shares the old run's answers: same
        # transcripts, fresh judge, new run.json (new judge/rubric/dataset
        # pins), and the old verdicts left untouched where they were.
        if a.out.exists() and any(a.out.iterdir()):
            raise SystemExit(f"--from: {a.out} exists and is not empty")
        src_art = a.from_run / "artifacts"
        if not src_art.exists():
            raise SystemExit(f"--from: {src_art} not found")
        (a.out / "artifacts").mkdir(parents=True)
        for d in src_art.iterdir():
            if d.is_dir():
                (a.out / "artifacts" / d.name).mkdir()
                for f in ("answerer.jsonl", "answer.md"):
                    if (d / f).exists():
                        shutil.copy(d / f, a.out / "artifacts" / d.name / f)
        if (a.from_run / "model.malloy").exists():
            shutil.copy(a.from_run / "model.malloy", a.out / "model.malloy")
        if (a.from_run / MODEL_FILES).exists():
            shutil.copy(a.from_run / MODEL_FILES, a.out / MODEL_FILES)
        a.rebuild = a.rejudge = True
        print(f"re-scoring {a.from_run.name} into {a.out.name}: answers copied, "
              f"judge and predictions fresh")

    # Resolved once, before any spawn: a missing manifest or a dangling skill
    # must stop the run, not produce 49 attempts that quietly held no doctrine.
    a.roots = skills_roots(a.skills_root)
    ext_repo = a.roots[0].parent if a.skills_root else None
    if not a.answerer_manifest:
        a.answerer_manifest = default_manifest("analysis", ext_repo or REPO_ROOT)
    # A run that spawns no answerer must not die resolving the answerer's
    # doctrine. `--rejudge`, `--rebuild` and `--from` score answers that
    # already exist, so a manifest that has since been renamed, moved, or left
    # behind in another checkout is a fact about today's tree and not about
    # those answers -- and refusing there strands a run whose whole purpose is
    # to re-score what is already on disk. It is still resolved when it can be,
    # because `answererManifest` is a pin and dropping it would lose which
    # doctrine those answers were produced under; only the FAILURE is downgraded.
    answers_exist = bool(a.rebuild or a.rejudge or a.from_run)
    try:
        a.answerer_skills = ([] if a.no_answerer_skills
                             else manifest_skills(a.answerer_manifest,
                                                  ext_repo or REPO_ROOT))
    except FileNotFoundError:
        if not answers_exist:
            raise
        print(f"  ! answerer manifest {a.answerer_manifest!r} does not resolve "
              f"in this checkout. No answerer runs here, so this is not fatal; "
              f"the run's answererManifest pin is left unset.")
        a.answerer_skills = []
        a.answerer_manifest = None
    a.judge_skills = list(JUDGE_SKILLS)
    # The reachability probe's own `get_context` reply, when one was made. The
    # retrieval gate reads it rather than making a second call it cannot
    # authenticate; None means no probe ran.
    a.probe_payload = None
    a.probe_payloads = []
    if a.target == "platform" and not a.rebuild:
        outcome, said, a.probe_payload = hosted_tools_reachable(a)
        if outcome == "not_granted":
            raise SystemExit(
                f"no hosted tool could be called, so every answerer in this run "
                f"would find nothing to call and the arm would read as a "
                f"terrible model.\n"
                f"  the probe said: {said}\n"
                f"  looked for: {', '.join(a.hosted_tools)}\n"
                f"  Most likely NOT AUTHENTICATED: a headless answerer cannot "
                f"complete an OAuth flow, so the token has to be cached first, "
                f"under the SAME server name this run uses (the cache is keyed "
                f"on the name):\n"
                f"      claude mcp add --transport http "
                f"{a.hosted_mcp_server} {a.mcp_url}\n"
                f"      claude mcp login {a.hosted_mcp_server}\n"
                f"  `login` is the command that authenticates, and it needs a "
                f"real terminal: it opens a browser and waits for the "
                f"redirect, so a detached runner cannot complete it. Over SSH, "
                f"`claude mcp login {a.hosted_mcp_server} --no-browser` prints "
                f"the URL and takes the redirect pasted back.\n"
                f"  Otherwise the server exposes tools under other names: "
                f"--hosted-tools takes the BARE names it actually has (the "
                f"prefix is added). A local proxy fronting a hosted engine may "
                f"expose either surface depending on how it is configured.")
        if outcome == "rejected":
            raise SystemExit(
                f"the hosted server is reachable and authenticated, and it "
                f"REFUSED the probe call. This is not a login problem.\n"
                f"  the probe said: {said}\n"
                f"  it called get_context with:\n"
                f"{json.dumps(probe_arguments(a), indent=6)}\n"
                f"  Check --environment and --package name something this "
                f"workspace serves, and that the tool takes these arguments on "
                f"the version you are pointed at.")
        print(f"  hosted tools reachable via {a.hosted_mcp_server}")
    url_error = platform_url_error(a.target, a.mcp_url, a.hosted_mcp_server)
    if url_error:
        raise SystemExit(url_error)
    if a.target == "platform" and not a.scope and "/workspace/" not in a.mcp_url:
        # A hosted MCP is reachable as a global endpoint (scope passed per call)
        # or as a scoped one (the URL is the scope). For an answerer being
        # MEASURED the difference matters: the prompt can only ASK it to stay in
        # one package, and an answerer that wanders into another workspace was
        # not answering the question the case asked. A scoped URL enforces it.
        print("  ! platform run on what looks like a global endpoint with no "
              "--scope: the answerer is only ASKED to stay in one package.")
        print("    Prefer a scoped URL (the host's per-org or per-workspace "
              "form), which enforces it, or pass --scope ENV/PACKAGE.")
    if a.target == "platform" and a.answerer_skills:
        mismatched = publisher_only_skills(a.answerer_skills, a.roots)
        if mismatched:
            print(f"  ! {len(mismatched)} answerer skill(s) name Publisher-only "
                  f"tools on a PLATFORM run: {', '.join(mismatched)}")
            print(f"    The answerer holds mcp__{a.hosted_mcp_server}__* tools "
                  f"and will be told to call Publisher-only ones. Point "
                  f"--answerer-manifest at a manifest written for this host, or "
                  f"--skills-root at the checkout that ships it.")
    print(f"answerer skills: "
          + (f"{a.answerer_manifest} ({len(a.answerer_skills)} skills)"
             if a.answerer_skills else "NONE -- measuring the model, not the product"))

    cases = ledger.read_cases(a.set_dir)
    total_cases = len(cases)
    held_out = {c["qid"] for c in cases if ledger.is_held_out(c)}
    if a.only:
        want = {q.strip() for q in a.only.split(",")}
        cases = [c for c in cases if c["qid"] in want]
    if a.rebuild:
        have = transcript_qids(a.out / "artifacts")
        if not have:
            raise SystemExit(f"--rebuild: no transcript under {a.out / 'artifacts'}, "
                             f"so there is nothing to re-derive")
        missing_t = [c["qid"] for c in cases if c["qid"] not in have]
        if a.only and missing_t:
            raise SystemExit(f"--rebuild: --only names {len(missing_t)} case(s) "
                             f"with no transcript here: {', '.join(missing_t[:6])}")
        if missing_t:
            print(f"  rebuild: {len(have)} of {len(cases)} cases have a transcript "
                  f"here; the other {len(missing_t)} were not part of this run")
        cases = [c for c in cases if c["qid"] in have]
    skipped_unscorable: dict[str, str] = {}
    if a.rebuild and (a.out / "run.json").is_file():
        # The run left these unanswered, and its score is read beside them whoever re-derives it.
        skipped_unscorable = json.loads((a.out / "run.json").read_text()).get("skippedUnscorable") or {}
    if not a.rebuild and not a.conducted:
        # Before anything is paid for. Inside a workflow R says it, once a check (record.cmd_measure).
        marked = golden_rules.question_at_fault_words(cases, held_out)
        if marked:
            print(f"  ! {marked}.")
    if not a.rebuild and not a.include_unscorable:
        cases, skipped_unscorable = skip_unscorable(cases)
        if skipped_unscorable:
            by_why: dict[str, int] = {}
            for why in skipped_unscorable.values():
                by_why[why] = by_why.get(why, 0) + 1
            ids = sorted(skipped_unscorable)
            print(f"  skipped {len(ids)} case(s) whose golden cannot be scored ("
                  + ", ".join(f"{n} {why.removeprefix('golden_')}" for why, n in sorted(by_why.items()))
                  + f"): {some(ids, held_out)}. "
                  f"{len(cases)} case(s) will be answered. --include-unscorable answers them too.")
            # Golden's fix for each kind, named once, on its first question.
            for why in sorted(set(skipped_unscorable.values()) - {"golden_missing"}):
                first = min((q for q, w in skipped_unscorable.items() if w == why), key=lambda q: (q in held_out, q))
                print("    " + golden_rules.unscorable_message("a held-out question" if first in held_out else first,
                                                               why.removeprefix("golden_")))
    # `is not None`: see diagnose.py's select_cases. 0 means zero cases,
    # not every case -- this one spawns a fresh answerer per case, so the
    # fail-open reading was the most expensive of the three.
    if a.limit is not None:
        cases = cases[:a.limit]
    if not cases:
        raise SystemExit("no cases selected")
    # A narrowed rebuild in place (`--only`, a slice or tag, `--limit`) names
    # the cases to judge again, not the cases the run holds. run.json's status,
    # voided lists and costs describe the whole run, and computed from the named
    # cases alone they rewrote a 3-case run with one truncated case as a
    # complete 1-case run. So every case with a transcript is re-derived, and
    # only the named ones are re-judged; the rest reuse their saved verdicts,
    # which is free. `--from` writes a new run, whose cases are the named ones.
    rejudge_only: set[str] | None = None
    if a.rebuild and not a.from_run and (a.only or a.limit is not None):
        rejudge_only = {c["qid"] for c in cases}
        cases = [c for c in ledger.read_cases(a.set_dir) if c["qid"] in have]

    # Goldens must re-derive from the truth package before a dollar is spent:
    # 8 of 16 ecommerce goldens once drifted in four hours and every verdict
    # on them was noise. The check needs the truth server; on a platform
    # target there may not be one, and then it is skipped and said so.
    golden_check = "skipped"
    truth = a.truth_publisher or (a.publisher if a.target != "platform" else None)
    hosted_truth = None
    if getattr(a, "truth_mcp_url", None):
        if not (a.truth_organization and a.truth_environment):
            raise SystemExit("--truth-mcp-url needs --truth-organization and "
                             "--truth-environment: where the truth package is "
                             "published")
        hosted_truth = {"mcp_url": a.truth_mcp_url,
                        "server": a.hosted_mcp_server,
                        "organization": a.truth_organization,
                        "environment": a.truth_environment,
                        "workdir": a.out / ".truth"}
    if a.rebuild:
        golden_check = "not run (rebuild)"
    elif (truth or hosted_truth) and not a.skip_golden_check:
        print("checking goldens against the truth package")
        # The truth server is a SEPARATE server and names its environments
        # however it likes; assuming it reuses the model server's environment
        # name made the check report "nothing to re-derive against" on a truth
        # package that was serving correctly two ports away.
        # `target_package` makes the isolation guard live. It reads
        # `set.json`'s `targetPackage` otherwise -- a field written by nothing,
        # named in no schema and present on no set, so the guard that catches a
        # "truth" server also serving the package under test had never once
        # fired. This caller knows the package, so it says so.
        # Audit the cases this arm is about to RUN, not the whole file. A set
        # is built incrementally, so one un-derivable golden elsewhere in
        # cases.jsonl blocked an arm over a subset that did not include it,
        # and the only way past was --skip-golden-check -- which switches the
        # audit off for the cases that would have passed and stamps
        # "skipped" into run.json, so the run cannot show it verified
        # anything. `cases` is already narrowed by --only, --limit and
        # --rebuild above.
        checked_qids = {c["qid"] for c in cases}
        r = verify_goldens.verify(a.set_dir, truth,
                                  a.truth_environment or a.environment,
                                  qids=checked_qids,
                                  target_package=a.package,
                                  quiet=True,
                                  definitions=(pathlib.Path(a.definitions)
                                               if a.definitions else None),
                                  hosted=hosted_truth)
        # The audits run with or without a truth package, so their findings are
        # read on BOTH paths. Taking the skip branch and dropping `findings`
        # put the set-name lint -- the check a truthPackage-less set most needs
        # -- behind the one thing that set cannot do.
        hard = [f for f in r["findings"] if not f.startswith("review ")]
        if r.get("skipped"):
            # A skip the ledger validated is a different fact from a skip.
            via = (" -- every value-bearing case rests on validated definitions"
                   if r.get("ledgerValidated") else "")
            golden_check = f"{r['skipped']}{via} ({len(hard)} other finding(s))"
            print(f"  ! {golden_check}")
        else:
            # Say WHAT was checked, not just how it went: "12 ok" over a
            # 100-case set means something different depending on whether the
            # arm ran 12 cases or 100, and run.json is where that is settled
            # months later.
            scope = ("the whole set" if len(checked_qids) == total_cases
                     else f"the {len(checked_qids)} case(s) this arm runs, "
                          f"of {total_cases} in the set")
            unrederivable = r["tally"].get("unrederivable", 0)
            golden_check = (f"{r['tally'].get('ok', 0)} ok, {r['drifted']} drifted, "
                            + (f"{unrederivable} not yet re-derivable, "
                               if unrederivable else "")
                            + f"{len(hard)} other finding(s), over {scope}")
            print(f"  {golden_check}")
        if r["drifted"] or hard:
            verify_goldens.print_places(hard, False, indent="    ",
                                        held={c["qid"] for c in cases if ledger.is_held_out(c)})
            raise SystemExit(
                "the golden check found problems; fix or refresh the goldens "
                "(verify_goldens.py --refresh, then --promote) or pass --skip-golden-check to "
                "run anyway and have run.json say so")
    elif a.skip_golden_check:
        golden_check = "skipped by --skip-golden-check"
    else:
        print("  ! no truth server for a golden check on a platform target "
              "(--truth-mcp-url for one published on the host, or "
              "--truth-publisher for a local one); goldens are taken as they "
              "stand")

    served_identity = package_identity(a.publisher, a.environment, a.package)
    # What each paid call is checked against (measure_answer.served_moved).
    a.served_at_start = served_identity
    if not a.rebuild and a.served_load and served_identity.get("servedRevision") not in (None, a.served_load):
        raise SystemExit(f"stopped: the server loaded {a.package} again between R's check of it and this run's "
                         f"start, so no question was answered and nothing was paid for. Fix: run it again")
    if a.target != "platform" and a.target_version:
        a.target_version, notes = _strip_v(a.target_version, "--target-version")
        for n in notes:
            print(f"  ! {n}")
    resolve_package_skills(
        a, prior_run_json(a.from_run or a.out) if answers_exist else None)
    set_meta = {}
    if (a.set_dir / "set.json").exists():
        set_meta = json.loads((a.set_dir / "set.json").read_text())
    if not (a.rebuild or a.rejudge or a.from_run):
        refusal = existing_run_refusal(a.out)
        if refusal:
            raise SystemExit(refusal)
    # The set's declared name, not its directory: a set copied to `scratch/set`
    # is still the ecommerce set, and its runs should say so.
    label = a.label or next_run_label(a.out, set_meta.get("name") or a.set_dir.name,
                                      a.phase)
    art = a.out / "artifacts"
    art.mkdir(parents=True, exist_ok=True)

    rubric_path = (pathlib.Path(__file__).parent.parent.parent
                   / "eval-judge" / "SKILL.md")
    # Not pasted any more -- read only to PIN it. A verdict still has to say
    # which judge produced it, and the skill's own content is that identity.
    rubric = ""
    JUDGE_VERSION, RUBRIC_SHA = judge_pins(rubric_path)

    if not a.model_path:
        a.model_path = set_meta.get("targetModelPath") or "model.malloy"

    # Pin the model by CONTENT, in the run directory. `modelGitSha` was null on
    # every run this harness had produced, and a git sha would not have been
    # enough anyway: a snapshot host serves a copy, so the bytes answered
    # against are often a dirty working tree that no commit names. The snapshot
    # is what makes a re-judge months later still describe the right model.
    #
    # A platform target has no local file to snapshot: the pin is the PUBLISHED
    # version (--target-version), and the judge grades without re-executed rows
    # or model source -- a weaker verdict, stamped on the run so nobody reads a
    # platform score as if it had the local judge's evidence.
    if a.target == "platform":
        # Parse FIRST, then gate on the version that actually resolved. Asking
        # whether the raw string contained an '@' let `env/pkg@` pass a guard it
        # could not satisfy, and the else-branch warning below was skipped too
        # because a.scope was truthy -- so the run went out unpinned and silent,
        # which is the one thing this pin exists to prevent.
        a.target_version, notes = resolve_target_version(a.scope,
                                                          a.target_version)
        for n in notes:
            print(f"  ! {n}")
        if not a.target_version:
            raise SystemExit(
                "Invalid pins for --target platform: expected a published "
                "version, got none. Pass --target-version, or a --scope of "
                "environment/package@version (the version the workspace "
                "serves). Fix: --scope samples/ecommerce@0.0.58")
        if not a.scope:
            print("  ! no --scope, so the version reaches run.json but not the "
                  "calls: the answerer will get whatever version the workspace "
                  "serves. Pass --scope ENV/PACKAGE@VERSION to pin them.")
        model_src, pinned_sha, reexec, served = "", None, False, None
        print("  ! platform target: predictions are not re-executed and the "
              "judge does not see the model source; verdicts rest on the "
              "answer text and the golden alone")
    else:
        snap = a.out / "model.malloy"
        served = served_model_bytes(a.publisher, a.environment, a.package,
                                    a.model_path)
        served_sha = sha256(served) if served else None
        if snap.exists():
            model_src, pinned_sha = snap.read_text(), sha256(snap.read_bytes())
        elif served:
            snap.write_bytes(served)
            model_src, pinned_sha = snap.read_text(), served_sha
        else:
            model_src, pinned_sha = "", None

        reexec = bool(served_sha and pinned_sha and served_sha == pinned_sha)
        if not reexec:
            why = ("the Publisher is serving different bytes than this run is "
                   f"pinned to (served {str(served_sha)[:12]}, pinned "
                   f"{str(pinned_sha)[:12]})"
                   if served_sha and pinned_sha else
                   "the served model is unknown (said above)")
            print(f"  ! not re-executing predictions: {why}")

    # Lint the set's routes before a dollar is spent: a question with no
    # route on the served model version has its route left unchecked and its
    # search not scored, which read as misses until someone checked by hand.
    without_routes, lint = routes_lint(cases, a.set_dir, served_identity.get("sourceContentSha"))
    for line in lint:
        print(line)
    if without_routes is None:
        print("  ! routes not checked: the served model's content hash is not known")

    # Before a dollar is spent -- but a case with NO golden is not the same as
    # a case whose golden nobody has derived, and only one of them makes a run
    # pointless.
    #
    # `skill:eval-import` is explicit that a question with no golden is a case
    # and not a reject: such a set "already measures whether the model can
    # express an answer at all, and the answers it produces are what the goldens
    # get derived from". Running it is how the set gets keys. Refusing to start
    # on one broke the documented way to bootstrap a set, so a run that has any
    # golden-less case proceeds and only says what will not be scored.
    #
    # A set whose every case HOLDS an underived key is the other thing. No
    # answer can promote those -- only a re-derivation through the truth
    # package can -- so the run decides nothing. It is warned, not refused:
    # its answers and transcripts can still be worth having.
    unscorable_goldens, derivable = say_unscorable(cases, a.set_dir.name)
    unreadable = (rows_golden_problems(cases, a.set_dir)
                  if renders_goldens(a) else [])
    if unreadable:
        raise SystemExit(
            "a rows golden names a file the run cannot read, so the judge "
            "would be shown no golden for it:\n  " + "\n  ".join(unreadable))
    if unscorable_goldens:
        print(f"  ! {len(unscorable_goldens)} of {len(cases)} cases will take "
              f"no verdict (no established golden): "
              + some(unscorable_goldens, {c["qid"] for c in cases if ledger.is_held_out(c)}))
        if derivable:
            print(f"    {len(derivable)} of those have no golden at all, which "
                  f"is what this run is for: their answers are what keys get "
                  f"derived from.")

    golden_check = golden_check_note(golden_check, without_routes)

    retrieval_gate = run_retrieval_gate(a)

    # Coverage is one of the four things a run measures -- whether the model
    # can express an answer AT ALL, before any question of whether retrieval
    # found it or the agent got it right. A model that cannot express an answer
    # cannot succeed at it, so a run without coverage cannot say whether a
    # failure was ever winnable. It is measured by default for that reason.
    #
    # It reads the MODEL, not the answers, so it is the same for every arm
    # against one model version: pass `--coverage` to reuse a report you
    # already have, and it is used as given. Otherwise the run measures it
    # once, here, before the answerers are paid for -- a `claude -p` per case
    # with no warehouse, no judge and no answerer. `--no-coverage` skips it.
    if a.coverage and not pathlib.Path(a.coverage).exists():
        raise SystemExit(
            f"--coverage {a.coverage} does not exist. It should be a "
            f"check_coverage.py --out report for the model version this run "
            f"answers from.")
    # `--rejudge` re-scores saved answers and calls no answerer, so it must
    # not re-measure coverage either; it does not set `rebuild` (only
    # `--from` does), so it needs naming here.
    if not a.coverage and not a.no_coverage and not a.rebuild \
            and not getattr(a, 'rejudge', False):
        a.coverage = measure_coverage(a)
    coverage_report = coverage_report_summary(a.coverage) if a.coverage else None

    # BEFORE the fresh run.json overwrites it: a rebuild reuses saved verdicts
    # and spends nothing on judging, and `run_config` does not carry the
    # previous judging spend forward. Read at the end, this is already gone.
    prior_judge = prior_judge_cost(a.out)
    # Which version answered. A re-score did not answer anything now, so it
    # keeps the version its answers came from rather than reading today's.
    version_block = ((prior_run_json(a.from_run or a.out).get("packageVersion")
                      if answers_exist else None)
                     or (None if answers_exist else version_pin(a)))
    # Through Pin's one writer, which refuses a run.json missing a pin every
    # runner writes (pin_rules.PIN_KEYS).
    pin_rules.write_pins(a.out, dict(
        retrievalGate=retrieval_gate,
        # The state of the search index the run answered on, when it was read (index_pin).
        **({"searchIndex": index_pin(a, answers_exist)} if index_pin(a, answers_exist) else {}),
        coverageReport=coverage_report,
        runId=a.out.name, label=label, target=a.target,
        targetVersion=a.target_version,
        packageVersion=version_block,
        scope=a.scope if a.target == "platform" else None,
        answererModel=a.model, judgeModel=a.judge_model,
        effort=a.effort, phase=a.phase,
        # A rebuild in place re-derives the run that is there, so it keeps that
        # run's slice: a narrowing names what to re-judge, not what was run.
        slice=(prior_run_json(a.out).get("slice") if a.rebuild and not a.from_run
               else a.slice_used),
        # The answerer's cap, pinned with the rest. `eval-loop` step 6 says to
        # freeze the call budget for the whole arm and this is it; until now it
        # was a flag that left no trace, so a run could not be compared with a
        # later one on the one setting that decides whether a case finished.
        # Four cases on a 29-case customer arm died at the default 30 with a
        # median completed-case cost of 17 turns, and nothing in the run said
        # what the cap had been.
        maxTurns=a.max_turns, answererTimeout=a.timeout,
        # The run's cost cap and how many answered at once: both decide which
        # cases got answered, so a run that cannot say them cannot be compared.
        maxCostUsd=a.max_cost_usd, parallel=a.parallel,
        started=ledger.now(),
        judgeVersion=JUDGE_VERSION, rubricSha=RUBRIC_SHA,
        # The prompt the judge is actually SHOWN, hashed. `rubricSha` covers
        # `eval-judge/SKILL.md` -- the doctrine the judge loads -- and not this
        # file's JUDGE_PROMPT, which carries the golden rendering, the evidence
        # blocks and the reply shape. Two runs whose prompts differed
        # therefore compared as the same judge, which is exactly the blind spot
        # that let a golden-rendering defect run for three arms: every test
        # passed, because the tests covered the code paths and not the text the
        # model sees. Additive, so no run written before this moves a pin.
        judgePromptSha=sha256(JUDGE_PROMPT.encode()),
        datasetVersion=set_meta.get("datasetVersion"),
        # Content hash of the set, beside the human-readable version. A golden
        # repair moves this without anyone remembering to bump anything.
        datasetSha=ledger.dataset_sha(a.set_dir),
        # The held-out questions it answered: what compares this run later (flip_table.py) counts them and
        # names none, with no set at hand.
        heldOut=sorted(c["qid"] for c in cases if ledger.is_held_out(c)),
        # What the SERVER says it served, taken rather than recomputed.
        # packageSha covers every model path, skill and agent in the package, so
        # an edit to an imported file moves it where a sha of --model-path does not.
        packageSha=served_identity.get("sourceContentSha"),
        servedRevision=served_identity.get("servedRevision"),
        bootId=getattr(a, "boot_id", None),
        environment=a.environment, package=a.package,
        modelPath=a.model_path, modelSha=pinned_sha,
        # The model repo, when the caller names one. It used to be the tree
        # containing the SERVED copy, which is inside the Publisher's
        # `publisher_data/` and is a different repo, usually not one at all --
        # so the field read as a pin on the model while naming whatever
        # happened to hold the server's storage. `modelSha` is the pin that
        # always works (the bytes themselves); this one is the pointer to where
        # those bytes are versioned, and it is absent rather than wrong when
        # nobody said where that is.
        modelRepo=str(a.model_repo) if a.model_repo else None,
        modelDir=str(a.model_dir) if a.model_dir else None,
        modelGitSha=(git_sha(a.model_repo, scope=model_scope(a.model_repo, a.model_dir))
                     if a.model_repo else None),
        skillsVersion=ledger.skills_git_sha(a.roots[0]),
        skillsRoot=str(a.roots[0]),
        harnessVersion=ledger.skills_git_sha(),
        packageSkillsMode=a.package_skills,
        packageSkillsSha=a.package_skills_sha,
        answererManifest=a.answerer_manifest if a.answerer_skills else None,
        answererSkills=a.answerer_skills or [],
        judgeSkills=a.judge_skills or [],
        mcpUrl=ledger.public_url(a.mcp_url), publisher=ledger.public_url(a.publisher),
        evalConfig=cfg.summary(),
        # Who signs off a change to a golden's fixed part during this run:
        # eval.toml's [signoff] (a person unless one turned the review agent
        # on), or, when R conducts, what its workflow run began with
        # (pin.run_signoff), which a setting changed during the run does not move.
        signoff=pin.run_signoff(cfg.data.get("signoff"))[0],
        predictionsReExecuted=reexec,
        goldenCheck=golden_check,
        # The cases this run did not answer because their golden cannot be
        # scored, with why: qid -> golden_<status>.
        skippedUnscorable=skipped_unscorable,
        # The questions with no usable route on the served model version
        # (routes_lint): their route is unchecked and their search not scored,
        # which a reader of run.json could otherwise take for misses. `null`
        # when the model version was not known, which is a different fact
        # from an empty list.
        questionsWithoutRoutes=without_routes,
    ), indent=2)

    if a.rebuild:
        print(f"re-deriving {len(cases)} cases from saved transcripts")
    else:
        print(f"{len(cases)} cases, answerer {a.model}, judge {a.judge_model}, "
              f"{a.parallel} at a time")

    # Measure is handed the items alone: the answerer never holds a golden.
    items = {c["qid"]: pin.item_of(c) for c in cases}
    attempts, aborted, abort_reason = answer_all(list(items.values()), a, art)
    if not a.rebuild:
        server_alive(a)  # once more: the last answers too came from the server the run began with
    if aborted and not attempts:
        raise SystemExit("stopped: no question was answered, so nothing was paid for. Fix: run it again once "
                         "what the line above names is settled")
    if aborted:
        cases = [c for c in cases if c["qid"] in attempts]

    recovered = (recover_voided([items[c["qid"]] for c in cases if rejudge_only is None
                                 or c["qid"] in rejudge_only], attempts, a, art)
                 if (a.recover or not a.rebuild) and not aborted else [])
    # A rebuild re-derives each attempt from its transcript, which does not
    # say the case was answered twice. The marker beside the first attempt does.
    for qid, att in attempts.items():
        if "recovered_from" not in att:
            marker = recovery_marker(a.out, qid)
            if marker:
                att["recovered_from"] = marker
    # A case answered again in this pass has no saved verdict to reuse, so on a
    # rebuild it is judged fresh while the rest keep theirs.
    fresh = copy.copy(a)
    fresh.rebuild = fresh.rejudge = False
    # A case a narrowed rebuild did not name keeps its saved verdict.
    saved = copy.copy(a)
    saved.rebuild, saved.rejudge = True, False

    def judge_with(qid: str) -> argparse.Namespace:
        if qid in recovered:
            return fresh
        return saved if rejudge_only is not None and qid not in rejudge_only else a
    reused = {c["qid"] for c in cases
              if judge_with(c["qid"]).rebuild and not judge_with(c["qid"]).rejudge}
    # A saved verdict does not carry what judging it cost; the old ledger does.
    old_judge_cost = {e.get("qid"): e.get("judge_cost_usd")
                      for e in (ledger.read_jsonl(a.out / "events.jsonl")
                                if (a.out / "events.jsonl").exists() and not a.from_run else [])
                      if e.get("kind") == "score" and e.get("judge_cost_usd")}
    old_judge_guess = {e.get("qid"): e.get("judge_cost_estimated_usd")
                       for e in (ledger.read_jsonl(a.out / "events.jsonl") if old_judge_cost else [])
                       if e.get("kind") == "score"}

    verdicts: dict[str, dict[str, Any]] = {}
    a.previous_outcomes = previous_outcomes(a, cases)
    fresh.previous_outcomes = a.previous_outcomes
    if not a.no_judge:
        print("judging")
        model_files, model_partial = (judge_model_files(a, model_src, reexec, a.out) if model_src else ({}, None))
        if model_partial:
            print(f"  ! the judge does not see the whole model: {model_partial}")
        verdicts, moved_judging = judge_all(cases, lambda c: score_answer.run_judge(
            c, attempts[c["qid"]], judge_with(c["qid"]), art, rubric,
            case_model_src(a, c, attempts[c["qid"]], model_files, model_partial), reexec), a)
        if moved_judging and not aborted:
            aborted, abort_reason = True, "model_moved"

    # A run that stopped after judging and before it wrote its ledger has no old ledger: what each
    # verdict cost is kept beside the judge's saved replies (score_answer.saved_judge_cost).
    for q in reused:
        if q in verdicts and not verdicts[q].get("judge_cost_usd"):
            paid, guess = ((old_judge_cost[q], old_judge_guess.get(q)) if old_judge_cost.get(q) else
                           score_answer.saved_judge_costs(art / q))
            if paid:
                verdicts[q]["judge_cost_usd"] = paid
            if guess:
                verdicts[q]["judge_cost_estimated_usd"] = guess

    events: list[dict[str, Any]] = []
    vetoed: list[tuple[str, list[str]]] = []
    for c in cases:
        qid = c["qid"]
        att = attempts[qid]
        base = {"qid": qid, "sample": None, "phase": a.phase}
        events.append(attempt_event(c, att, a.phase, served_identity))
        for call in att["calls"]:
            events.append(ledger.event("tool_call", **base, **call,
                                       traceId=None))
        v = verdicts.get(qid)
        if v is not None:
            hits = settle_verdict(v, c, att)
            if hits:
                vetoed.append((qid, hits))
            mnu = {"hits": hits}
            tainted = measure_rules.void_kind(att) == "contaminated"
            # `judge_cost_usd` rides onto the event now rather than being
            # stripped with `gold_status_from`. It was collected per case,
            # summed for the run total, and then discarded, so the ledger could
            # say what judging cost in aggregate and never which case was
            # expensive -- and a case that burned its turns without producing a
            # verdict is exactly the one worth finding. `gold_status_from` is
            # still stripped: it is for this run's own report and the score
            # schema has no row for it.
            sc = {k: x for k, x in v.items() if k not in VOTE_ONLY_KEYS}
            events.append(ledger.event("score", **base, **sc,
                          judge_version=JUDGE_VERSION,
                          rubric_sha=RUBRIC_SHA,
                          golden_revision=c.get("goldenRevision"),
                          contaminated=bool(tainted),
                          must_not_use_hits=mnu["hits"] or None,
                          artifactPath=f"artifacts/{qid}/judge.md"))

    store_events(a.out / "events.jsonl", events, {c["qid"] for c in cases})

    # The counts and the pass rate are score_rules': passes over passes plus
    # fails, over the answers that count. "Judges not sure" is neither, on its
    # own line; an answer whose golden the judge says is wrong is in no total.
    totals = score_totals(verdicts)
    ok, conf = totals["passed"], totals["decided"]
    human = totals["unsure"]
    # A recovered case was paid for twice, and the run spent both.
    cost = sum((a.get("cost_usd") or 0)
               + ((a.get("recovered_from") or {}).get("cost_usd") or 0)
               for a in attempts.values())
    # Printed rather than left in the ledger: a doubted golden sends the
    # next agent to fix a model that is already right, and the whole point of
    # asking the judge was to catch that before anyone acts on the run.
    # The judge's doubts, and the goldens the set itself says are wrong.
    from golden_routes import named
    doubted = sorted((q, v.get("judge_doubt"), "judge") if v.get("judge_doubt") in score_rules.DOUBTED
                     else (q, v.get("golden_status"), "set")
                     for q, v in verdicts.items() if score_rules.golden_doubted(v))
    unknown_doubts = sorted((q, v["judge_doubt_unknown"]) for q, v in verdicts.items()
                            if v.get("judge_doubt_unknown"))
    if unknown_doubts:
        print("! the judge wrote a judge_doubt outside its four words (verified, verified_benign, "
              "suspect, verified_wrong), so none was recorded: "
              + named([f"{q} ({w})" for q, w in unknown_doubts],
                      {f"{q} ({w})" for q, w in unknown_doubts if q in held_out}))

    # Retrieval was always recorded and never read: the entity IDs go onto every
    # tool_call event, but scoring them only happened in build_run_package, so a
    # run you never packaged had no attribution at all. That is the half of the
    # verdict that says WHERE to fix a failure, so it belongs in the run summary.
    # A measured coverage verdict per case, when a report was given. The label
    # on the case is a standing hand judgement about the question; the report
    # is a measurement against this build, which is what an attribution is
    # about. Loaded once here, never re-derived per row.
    measured = load_coverage_report(a.coverage) if a.coverage else {}
    retr = [score_case(c, events, (c["qid"], None, a.phase),
                       verdicts.get(c["qid"], {}).get("verdict"),
                       measured.get(c["qid"]))
            for c in cases]
    rs = summarise(retr)
    funnel = cascade(retr)
    # The search split (score_rules.search_group): every answer with a
    # verdict, an unsure one in its own groups.
    split = split_counts((r["recall"], score_rules.row_outcome(verdicts.get(r["qid"]) or {}),
                          r.get("n_found"), r.get("n_required"),
                          r.get("n_found_exact"))
                         for r in retr)
    skill_uses = {
        "attempts": len(attempts),
        "with_skill": sum(1 for x in attempts.values() if x.get("skills_invoked")),
        "skills": sorted({s for x in attempts.values()
                          for s in (x.get("skills_invoked") or [])})}
    # Recall below 1.0 on a PASSING case means the required list named one path
    # to an answer the agent reached by another. That is an expectation defect,
    # not a retrieval miss, and it is why mean recall is a weaker number than
    # the attribution beside it.
    alt = sum(1 for r in retr
              if r["recall"] is not None and r["recall"] < 1.0
              and not r["failed"] and r["verdict"] is not None)
    # What the score rests on. Pure hash comparison against the ledger, no
    # queries, so it costs nothing and runs whether or not a ledger exists.
    # Absent ledger means no EVIDENCE block at all, rather than a reassuring one.
    # NOT `ledger`: this module imports a module by that name, and binding it
    # here made it a local for the whole of main(), so `ledger.run_config` at
    # the run.json write above raised UnboundLocalError on EVERY run. No unit
    # test caught it because none of them calls main().
    def_ledger = verify_definitions.load_ledger(
        pathlib.Path(a.definitions) if a.definitions else None)
    # The run's OWN snapshot, not `--model` (which names the answerer's LLM) and
    # not the served tree: `model.malloy` is the bytes this run pinned, so a
    # staleness check against it answers "did the ledger describe what actually
    # answered", which is the only version the score is about.
    snapshot = a.out / "model.malloy"
    evidence = verify_definitions.evidence_basis(
        cases, def_ledger,
        verify_definitions.stale_ids(def_ledger,
                                     snapshot if snapshot.exists() else None),
        a.set_dir)

    # Spent by this invocation: a reused verdict cost nothing now.
    judge_cost = sum((v.get("judge_cost_usd") or 0) for q, v in verdicts.items() if q not in reused)
    mode, tally = retrieval_summary(attempts.values())
    unscorable = sum(1 for v in verdicts.values()
                     if (v.get("reason") or "").startswith("golden_"))
    # Read off `verdicts` rather than `scored`, because a case the judge could
    # not be read on has no judge_doubt either and must not be filtered out by
    # the one thing that would have named it.
    unparseable = sorted(q for q, v in verdicts.items()
                         if v.get("reason") == "judge_unparseable")
    # The answers with no verdict for a reason that is the harness's, not the
    # model's: Measure's one rule (measure_rules.void_kind), read off the
    # attempts, so a run judged or not names the same ones. All three suppress
    # the pass rate; see `summary_lines`.
    void = {c["qid"]: measure_rules.void_kind(attempts[c["qid"]]) for c in cases}
    truncated = sorted(q for q, k in void.items() if k == "truncated")
    contaminated = sorted(q for q, k in void.items() if k == "contaminated")
    failed = sorted(q for q, k in void.items() if k == "failed")
    # Why isolation broke, counted. One breach repeated across every case is a
    # harness misconfiguration to fix once; one breach on one case is that
    # answerer going somewhere it should not have. The distinction is the whole
    # value of the histogram, and the raw reasons are already on every attempt.
    contamination_reasons: dict[str, int] = {}
    for qid in contaminated:
        for reason in attempts.get(qid, {}).get("breaches") or []:
            contamination_reasons[reason] = \
                contamination_reasons.get(reason, 0) + 1

    # Every case answered twice, in this pass or an earlier one, and whether
    # what is still voided may be left out of the rate.
    recovered_all = sorted(q for q, x in attempts.items() if x.get("recovered_from"))
    still = truncated + contaminated + failed
    left_out = may_leave_out(still, recovered_all, len(cases))
    # The cases with no verdict because judging them failed: run_status
    # counts them with the voided ones.
    judge_errors = sorted(q for q, v in verdicts.items()
                          if (v.get("reason") or "").startswith("judge_error")
                          or v.get("reason") in ("judge_unparseable", "no_saved_verdict"))

    # Read off the attempts before the summary, which words its warnings by
    # where the answers came from.
    source, tier = run_provenance(attempts.values())
    queried: dict[str, int] = {}
    for att in attempts.values():
        for pkg in att.get("queried_packages") or []:
            queried[pkg] = queried.get(pkg, 0) + 1

    for line in summary_lines(
            out=a.out, set_dir=a.set_dir, events_n=len(events),
            attempted=len(cases), decided=conf, passed=ok,
            human=human, doubted=doubted, vetoed=vetoed, alt_path=alt,
            unscorable=unscorable, unparseable=unparseable,
            unjudged=sorted(set(judge_errors) - set(unparseable)),
            truncated=truncated, contaminated=contaminated, failed=failed,
            unfinished=sorted(q for q, v in verdicts.items() if v.get("wrong_tag") == measure_rules.UNFINISHED),
            aborted=aborted,
            left_out=left_out, recovered=recovered_all,
            contamination_reasons=contamination_reasons,
            max_turns=a.max_turns, rerun_flags=a.rerun_flags,
            retrieval_mode=mode, tally=tally, rs=rs, evidence=evidence,
            coverage_report=coverage_report, coverage_failed=getattr(a, "coverage_failed", None), cascade=funnel,
            skill_uses=skill_uses, source=source, queried=queried,
            by_tag=tag_breakdown(cases, verdicts), split=split,
            not_scored={**{q: w.removeprefix("golden_") for q, w in skipped_unscorable.items()},
                        **{q: v["reason"].removeprefix("golden_") for q, v in verdicts.items()
                           if (v.get("reason") or "").startswith("golden_")}},
            answerer_cost=cost, judge_cost=judge_cost, conducted=a.conducted,
            held=held_out):
        print(line)

    # Recorded, not only printed. The next command is usually diagnose, and a
    # doubted golden sends a modelling agent to fix a model that is already right,
    # the most expensive wrong turn this loop can take. A warning that exists
    # only as console text is one scrollback away from being missed, so the run
    # itself carries the list and the conductor can read it from run.json.
    # The cases the judge was actually handed. A golden refused before judging
    # and an attempt that submitted nothing never reach `prediction_for`, and
    # under --no-judge nothing does; counting those as `missing` predictions
    # read as corrupt artifacts.
    judged_qids = {q for q, v in verdicts.items()
                   if not (v.get("reason") or "").startswith("golden_")
                   and v.get("reason") not in ("not_submitted",
                                               "no_answer_captured")}
    # Whose money `answererCostUsd` is. A re-judge and a `--from` copy the
    # source run's attempt events verbatim, `cost_usd` included, so the new run
    # reports answerer spend for a run in which no answerer executed -- one
    # re-judge claimed $17.56 of it. The figure is right for the attempts and
    # wrong as this run's spend, and summing run files double-counts it. Naming
    # the source is what lets a total skip it; `None` means this run paid.
    copied_from = (str(a.from_run) if a.from_run
                   else a.out.name if (a.rebuild or a.rejudge) else None)
    # A rebuild that reuses saved verdicts spends nothing on judging, and
    # writing that 0 over the figure the ORIGINAL judging cost loses it: the
    # run then reports $0.00 judge for verdicts somebody paid for. Same shape
    # as the answerer cost above and the opposite direction, so it is kept
    # rather than overwritten, and `judgeCostCopiedFrom` says it was not spent
    # again. Found by writing a report off a rebuilt run and having the cost
    # line disagree with the arm that produced the verdicts.
    judge_kept, judge_carried = carry_judge_cost(judge_cost, prior_judge)
    # What the reused verdicts cost when they were judged: from the old ledger, else from beside the
    # judge's saved replies (a run that stopped before it wrote its ledger).
    carried = sum((verdicts[q].get("judge_cost_usd") or 0) for q in verdicts if q in reused)
    if rejudge_only is not None:
        # Narrowed: what the verdicts now standing cost. The named cases'
        # new judging, plus what the others cost.
        judge_kept, judge_carried = judge_cost + carried, bool(carried)
    elif not judge_kept and carried:
        # A rebuild of a run whose run.json never recorded what judging cost.
        judge_kept, judge_carried = carried, True
    # Where the answers came from, read off the attempts rather than taken from
    # a flag, so it describes what was actually scored. Written here and not
    # with the opening pins because it is not knowable until the transcripts
    # have been read: a `--rebuild` over a directory somebody else filled does
    # not know what filled it.
    # A logged run did not answer from --scope. Leaving the scope's version as
    # the pin would claim one model version answered sessions that, measured,
    # ran on three different packages; the attempts carry what each one used.
    if source == "logs":
        ledger.update_run(a.out, targetVersion=None, packageVersion=None,
                          queriedPackages=sorted(queried))
    moved = None if answers_exist else version_moved(a, version_block)
    if moved:
        print(f"\n! latest moved from {version_block['id']} to {moved} during "
              f"this run. Its answers came from two package versions, so its "
              f"scores belong to neither. Re-run with nothing publishing.")
        ledger.update_run(a.out, packageVersionMovedTo=moved)
    reported = models_reported(art, attempts)
    for used in [] if answers_exist else reported:   # a re-score asked nothing of the answerer
        agent_harness.warn_model(a.model, used)
    ledger.update_run(a.out, source=source, sourceTier=tier,
                      answererModelsReported=reported or None,
                      answererCostUsd=round(cost, 4),
                      answererCostCopiedFrom=copied_from,
                      judgeCostCopiedFrom=copied_from if judge_carried else None,
                      judgeCostUsd=round(judge_kept, 4),
                      retrievalMode=mode, retrievalCalls=tally,
                      # Counts only: score_retrieval.SPLIT's six groups.
                      retrievalSplit=split,
                      # The models get_context reported. `judgeModel` above
                      # is the eval's own judge, so the retrieval judge is
                      # `retrievalJudgeModel`.
                      **models_of_run(attempts.values()),
                      rankingFallback=ranking_fallback(attempts.values()),
                      reExecution=reexecution_summary(
                          art, [c["qid"] for c in cases], judged=judged_qids),
                      # No `judge_doubt_note`: the conductor reads run.json, and
                      # the note describes the golden.
                      doubtedGoldens=[{"qid": q, "judge_doubt": st,
                                       "declaredBy": src}
                                      for q, st, src in doubted],
                      truncated=truncated, contaminated=contaminated,
                      failed=failed, recovered=recovered_all,
                      # `incomplete` beside `complete` and `aborted`: the arm
                      # ran to the end and still cannot report a rate, which is
                      # a different state from both. Recorded rather than only
                      # printed, because the reader who quotes the number a day
                      # later has the run directory and not the scrollback, and
                      # because `flip_table.py` reads `truncated` and
                      # `contaminated` off this file to name which cases one
                      # arm left unscored that the other scored.
                      abortReason=abort_reason, judgeErrors=judge_errors,
                      status=run_status(aborted, moved, still, left_out,
                                        judge_errors, len(cases)))
    # An aborted arm wrote a partial ledger and said so in run.json; it did not
    # do what was asked, and a caller reading 0 would treat it as an arm. A run
    # split across two package versions is refused the same way.
    return 1 if (aborted or moved) else 0


if __name__ == "__main__":
    sys.exit(main())
