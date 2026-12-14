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
import json
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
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


ANSWER_TOOLS = ("mcp__publisher__get_context",
                "mcp__publisher__execute_query",
                "mcp__publisher__search_malloy_docs")

# Granted on top of ANSWER_TOOLS only to the `--package-skills=tool` arm, and
# denied everywhere else, so the one divergence from the hosted default is
# explicit and local to that arm.
TOOL_ARM_TOOLS = ("mcp__publisher__get_skill",)

# Publisher tools the answerer must NOT hold. `--allowedTools` grants
# permission, it does not restrict availability, so the four above were the
# allow list while all EIGHT of this server's tools were offered. Two of the
# extras undo the measurement:
#
#   search_database_schema  finds the raw table behind a gap in the model,
#                           which is the proxy ANSWER_PROMPT tells the answerer
#                           not to substitute. An answer routed through it is
#                           not an answer about the model.
#   reload_package          recompiles the package mid-attempt, so the model
#                           under measurement is not the one the run pinned.
#
#   compile_model           authoring surface.
#   get_workflow            adopting a package workflow changes what the answerer
#                           is told to do; the run measures the model, not a brief.
#   get_skill_set           reading a named skill set does the same: it hands the
#                           answerer guidance the run did not pin.
#
# `get_status` and `list_packages` reveal the other packages on the server and
# are no use to an answerer given its scope in the prompt.
#
#   report_api              a second query path, under REST rules rather than
#                           execute_query's; its answer is not one about the model.
#   show_report             draws a panel for a person; a headless answerer gets
#   list_reports            only text, and report titles and descriptions are
#                           discovery outside get_context, the thing measured.
#
# Enumerated, because deny beats allow: naming the server (`mcp__publisher`,
# or `mcp__publisher__*`) removes ALL of its tools including the ones wanted,
# verified 2026-09-08.
ANSWER_DENIED = ("mcp__publisher__compile_model",
                 "mcp__publisher__get_workflow",
                 "mcp__publisher__get_skill_set",
                 "mcp__publisher__search_database_schema",
                 "mcp__publisher__reload_package",
                 "mcp__publisher__get_status",
                 "mcp__publisher__list_packages",
                 "mcp__publisher__list_reports",
                 "mcp__publisher__show_report",
                 "mcp__publisher__report_api")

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


# get_context and executeQuery results arrive as "[Resource from publisher at
# <uri>] {json}". Nothing else in the payload is machine-readable.
RESOURCE = re.compile(r"\[Resource from publisher at [^\]]+\]\s*(\{.*)", re.S)

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import config  # noqa: E402
import golden_rows  # noqa: E402
import ledger  # noqa: E402
import slices  # noqa: E402
from ledger import read_jsonl  # noqa: E402
from mcp_payload import (doc_tokens, entity_hits,  # noqa: E402
                         entity_ids, search_targets, search_terms,
                         target_shapes)
from publisher_rest import (package_identity, package_skill_names,  # noqa: E402
                            package_version, served_model_path,
                            served_package_dir, try_query_cut)
from score_retrieval import (  # noqa: E402
    cascade, coverage_report_summary, load_coverage_report, score_case,
    split_counts, split_line, summarise)
from json_scan import json_objects  # noqa: E402
from check_contamination import check as path_check  # noqa: E402
from check_must_not_use import check as must_not_use_check  # noqa: E402
from check_must_not_use import judge_note as must_not_use_note  # noqa: E402
import verify_goldens  # noqa: E402
import verify_definitions  # noqa: E402
import check_findable  # noqa: E402
import score_targets  # noqa: E402

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from agent_harness import (ALWAYS_BLOCKED, NO_EDITS, NO_SHELL,  # noqa: E402
                           build_workspace, default_manifest,
                           manifest_skills, no_events, no_text,
                           package_skill_dirs, package_skills_sha,
                           run_cli, skills_roots)
from flip_table import counts_toward_score, outcome, passed as verdict_passed  # noqa: E402

# `--restricted` used to do two jobs at once: hide the settings that load
# skills, AND strip the host toolset down to nothing. Turning it off to get
# skills restored the FULL default toolset -- Bash, Task, ToolSearch and the
# rest -- which was verified on 2026-09-01 by reading an answerer transcript's
# init event. So the deny-list has to name them: an answerer holding Bash can
# reach the eval set on disk no matter what its cwd is, and one holding Task
# can spawn a sub-agent that is confined by nothing at all.
#
# The answerer writes nothing and runs nothing, so its fence is the whole of
# the role-independent core plus both role-dependent groups. Composed rather
# than retyped: this list and the one in `agent_harness` were two hand-kept
# enumerations, 28 names and 2, and every agent spawned through the sibling
# helper got the short one. Defined here after the import rather than above it
# because that is where the groups become available.
BLOCKED_TOOLS = (*ALWAYS_BLOCKED, *NO_EDITS, *NO_SHELL)

SKILLS_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
REPO_ROOT = SKILLS_ROOT.parent

# What the judge is allowed to know. Grain, fan-out and query-shape knowledge
# so it can tell a wrong answer from a wrong answer key -- and nothing that
# teaches it how the answerer was told to work.
# The judge is a SKILL, installed into its workspace like every other agent's
# doctrine, not 20KB pasted into the prompt. Two reasons beyond consistency: the
# prompt stops having to define everything, and a judge that needs to understand
# a Malloy query can reach for the skills beside it instead of being handed a
# transcription of them.
JUDGE_SKILLS = ("eval-judge", "malloy-queries")


def usage_fields(usage: dict[str, Any] | None) -> dict[str, Any]:
    """The four token counts a run needs to reprice itself from its own ledger.

    `cost_usd` comes from the CLI's `total_cost_usd`, which already prices cache
    reads and writes at their rates, so the total was always right. What was
    missing was the breakdown that could reproduce it: `cache_creation_input_tokens`
    was never captured, and on one analysed run cache writes were 44% of the
    agent's cost -- the single largest line. The ledger held the right total and
    an incomplete account of it.

    Read `input_tokens` with care. It is only the tokens after the last cache
    breakpoint. One run recorded 224 of them for 24 questions, beside 2.4M cache
    reads; the 224 is not the context volume, and nothing that reports it
    without the cache columns beside it is telling the truth about size.
    """
    u = usage or {}
    return {"input_tokens": u.get("input_tokens"),
            "output_tokens": u.get("output_tokens"),
            "cache_read_tokens": u.get("cache_read_input_tokens"),
            "cache_write_tokens": u.get("cache_creation_input_tokens")}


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
    (`skill:eval-loop`, `reference/auditing-an-answer-key.md`).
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


def cut_said(n: int) -> str:
    """What the judge is told about a re-executed result the server cut off."""
    return (f"(first {n} rows; the result was cut by the server's default limit, so it may "
            f"leave rows out. Judge from the rows shown and the answer, and lower your "
            f"confidence for anything that needs the rest.)")


def format_rows(rows: list[dict], limit: int = 60) -> str:
    if not rows:
        return "(the query returned no rows)"
    head = rows[:limit]
    cols = list(head[0].keys())
    out = [" | ".join(cols), "-+-".join("-" * len(c) for c in cols)]
    out += [" | ".join("" if r.get(c) is None else str(r.get(c)) for c in cols)
            for r in head]
    if len(rows) > limit:
        out.append(f"... {len(rows) - limit} more rows (of {len(rows)} total)")
    return "\n".join(out)


# A tool result too large for the model's context is not returned inline: the
# host writes it to a file and hands back a notice naming the path. The
# ANSWERER is unaffected -- it reads the file and carries on -- but the notice
# is not JSON, so this module parsed nothing and recorded an empty entity list.
# An empty list is not "nothing came back"; it scores as a total retrieval miss
# on a call that returned a full response, and a run then reports a recall it
# did not measure. Seen twice in one arm: 86.4% printed against 95% actual, and
# diagnose went on to explain the phantom miss with an index-readiness story
# that was not true.
# One note, one regex, one reader. The CLI names the file it spilled a result
# to in two spellings ("<persisted-output> ... Full output saved to: <path>" and
# "Output has been saved to <path>.txt."), sometimes with a colon, sometimes
# with a trailing period. Two regexes and two readers for this one concept
# handled those differently, and a rebuild after the CLI's temporary file was
# gone matched one, missed the other, and scored the call as zero entities.
# Only the CLI's own note counts, in either of its spellings, and only a
# .json or .txt path: a looser "saved to|written to" also matched a source doc
# that said "nightly extract is written to /etc/hosts" inside an ordinary JSON
# result, replaced the result with that file, and scored the call as zero.
SAVED_TO = re.compile(
    r"(?:<persisted-output>.*?Full output saved to|Output has been saved to):?"
    r"\s+(/[^\s'\"]+?\.(?:json|txt))\.?(?=\s|$)", re.S)


def saved_result(text: str) -> tuple[pathlib.Path | None, str | None]:
    """(path, body) for a result the host spilled to a file.

    (None, None) when the text names no file; (path, None) when it names one
    that cannot be read, which is the ordinary state of a rebuild since the
    CLI's tool-results/ files are temporary; (path, body) when it can. Only
    ever reads a path the host itself named in the result it returned.
    """
    m = SAVED_TO.search(text or "")
    if not m:
        return None, None
    path = pathlib.Path(m.group(1))
    try:
        return path, path.read_text()
    except OSError:
        return path, None


def offloaded_json(text: str) -> dict[str, Any] | None:
    """The response body a host spilled to a file, read back, or None."""
    _, body = saved_result(text)
    return resource_json(body) if body is not None else None


def resource_json(text: str) -> dict[str, Any] | None:
    """The machine-readable part of a tool result. Publisher wraps it in a
    '[Resource from publisher at ...]' preamble; a hosted MCP may return
    the JSON body directly, so a bare parse is the fallback."""
    m = RESOURCE.search(text or "")
    if m:
        try:
            return json.loads(m.group(1))
        except json.JSONDecodeError:
            return None
    s = (text or "").strip()
    if s.startswith("{"):
        try:
            parsed = json.loads(s)
            return parsed if isinstance(parsed, dict) else None
        except json.JSONDecodeError:
            return None
    return None


# What an answerer is allowed to hold, checked against what the host actually
# granted. A deny-list alone cannot hold this line: the host ships new tools,
# and each one would arrive silently enabled. The CLI announces its real
# toolset in the `init` event, so the run reads it back and treats anything
# unexpected as a breach of isolation rather than trusting the flags took.
ANSWERER_ALLOWED = {"Read", "Skill", "Glob", "Grep", "TodoWrite",
                    "AskUserQuestion", "ExitPlanMode", "EnterPlanMode"}


def used_tools(events: list[dict[str, Any]]) -> set[str]:
    """Every tool the answerer actually invoked, by the name the CLI used."""
    return {c["name"] for e in events if e.get("type") == "assistant"
            for c in (e["message"].get("content") or [])
            if c.get("type") == "tool_use" and c.get("name")}


def isolation_breaches(events: list[dict[str, Any]],
                       mcp_tools: tuple[str, ...]) -> list[str]:
    """Tools the answerer held that it should not have, plus any MCP server
    that failed. Both make an attempt unusable as evidence: the first because
    the answer may not have come through the model, the second because a
    refusal caused by a dead server is not a fact about the model.

    On the MCP surface this reports what the answerer CALLED, not what it was
    offered, and the difference is deliberate. A tool merely granted and never
    touched did not contaminate an answer, and `breaches` is not a soft signal:
    a non-empty list voids the verdict downstream. The grant side is closed
    where it can be -- `ANSWER_DENIED` removes the off-list Publisher tools
    from the local arm outright -- and on the platform arm the hosted server's
    surface is not ours to enumerate, so a call to something off-list is the
    honest place to catch it.

    It used to end in `and not t.startswith("mcp__")`, exempting the whole MCP
    category from even the call check, on the assumption that
    `--strict-mcp-config` confined MCP to the configured server. That
    assumption was false twice over: the flag was passed only when a config
    accompanied it, so an account's own connectors arrived as `mcp__*` and were
    exempted by name; and this server offers eight tools where the answerer is
    allowed four."""
    init = next((e for e in events
                 if e.get("type") == "system" and e.get("subtype") == "init"),
                None)
    if init is None:
        return ["no init event: cannot verify what the answerer held"]
    granted = set(init.get("tools") or [])
    allowed = ANSWERER_ALLOWED | set(mcp_tools) | {
        t.split("__")[-1] for t in mcp_tools}
    unexpected = sorted(t for t in granted
                        if t not in allowed and not t.startswith("mcp__"))
    out = [f"host tool available to the answerer: {t}" for t in unexpected]
    out += [f"answerer called an MCP tool outside its allow list: {t}"
            for t in sorted(used_tools(events))
            if t.startswith("mcp__") and t not in allowed]
    out += [f"mcp server {s.get('name')!r} {s.get('status')}"
            for s in (init.get("mcp_servers") or [])
            if s.get("status") != "connected"]
    return out


def path_breaches(events: list[dict[str, Any]],
                  set_dir: pathlib.Path, package: str | None = None) -> list[str]:
    """Host tool uses that touched the eval set or a gold path.

    `isolation_breaches` checks what the answerer was GRANTED; this checks
    what it DID. A skills-loaded answerer legitimately holds Read/Glob/Grep,
    so the grant check alone would pass an answerer that grepped the gold
    file. `check_contamination.check` has carried the path rules since the
    loop was written and had no caller until 2026-09-01.
    """
    uses = []
    for e in events:
        if e.get("type") != "assistant":
            continue
        for c in e["message"].get("content") or []:
            if c.get("type") == "tool_use":
                uses.append({"name": c["name"], "input": c.get("input") or {}})
    # Absolute, always: passed `--set .`, a relative path becomes the needle "."
    # and matches every tool input, voiding every verdict in the run.
    # With the package under test named, a call that names another package,
    # the history package (where the goldens live) or a stored table voids
    # the attempt too.
    r = path_check({"tool_uses": uses}, eval_paths=[str(set_dir.resolve())], target_package=package)
    return list(r["reasons"])


def result_text(block: dict[str, Any]) -> str:
    """The text of one tool_result block, with a spilled result read back.

    Above a size the CLI decides, a tool result reaches the answerer as a note
    naming a file plus a 2 KB preview. Measured on the first arm against a real
    model, 14 of 74 get_context results (53 to 70 KB each) arrived that way and
    the answerer followed the path with Read every time. Reading the note as
    the payload scored those calls as zero entities delivered. When the file is
    still there its content is the result; when it is gone (the CLI's
    tool-results/ files are temporary, so a later rebuild always lands here)
    the note comes back unchanged and the caller records the call as
    unmeasured through `saved_result`, never as zero. Text that already parses
    as a result is returned as it is, whatever paths it mentions.
    """
    text = _raw_result_text(block)
    if resource_json(text) is not None:
        # Already a result. A note naming a file is looked for only when the
        # text is not one, so a doc string that mentions a real path inside a
        # JSON result is never read in its place.
        return text
    _, body = saved_result(text)
    if body is None:
        return text
    try:
        blocks = json.loads(body)
    except json.JSONDecodeError:
        return body
    if isinstance(blocks, list):
        return "\n".join(b.get("text", "") for b in blocks
                         if isinstance(b, dict) and b.get("type") == "text")
    if isinstance(blocks, dict) and blocks.get("type") == "text":
        return blocks.get("text", "")
    return body


def _raw_result_text(block: dict[str, Any]) -> str:
    c = block.get("content")
    if isinstance(c, str):
        return c
    if isinstance(c, list):
        return "\n".join(x.get("text", "") for x in c if isinstance(x, dict))
    return ""


def claude(prompt: str, cwd: str, model: str, *, mcp: str | None,
           tools: tuple[str, ...] = (), denied: tuple[str, ...] = (),
           builtins: tuple[str, ...] | None = None,
           turns: int = 30,
           effort: str | None = None, timeout: int = 900,
           skills: bool = True, retry: int = 2,
           backoff: float = 20.0,
           retry_when: Any = no_events,
           resume: str | None = None) -> list[dict[str, Any]]:
    """One `claude -p` run. `resume` continues that session (a follow-up
    question after the earlier ones), with every fence below set again. With `skills=True` the workspace's
    `.claude/skills/` is loaded; see ISOLATION in the module docstring for how
    the answerer is confined once `--restricted` is off."""
    cmd = ["claude", "-p", prompt, "--model", model,
           "--output-format", "stream-json", "--verbose",
           "--max-turns", str(turns)]
    if resume:
        cmd += ["--resume", resume]
    # `--restricted` and skill loading are mutually exclusive: --restricted
    # ignores user, project and local settings, and project settings are what
    # load `.claude/skills/`. With skills on, isolation comes from the
    # deny-list plus a cwd holding nothing but the skills and an MCP config.
    cmd += ["--setting-sources", "project"] if skills else ["--restricted"]
    # Read stays available only when skills are loaded, because a SKILL.md that
    # points at a reference file is a dead end without it. It reaches the
    # workspace and nothing else: the eval set is never passed as an --add-dir.
    blocked = BLOCKED_TOOLS if skills else (*BLOCKED_TOOLS, "Read")
    # `denied` is how a caller names MCP tools its role must not hold. It can
    # only add: there is no path here that widens the fence.
    blocked = tuple(dict.fromkeys((*blocked, *denied)))
    cmd += ["--disallowedTools", *blocked]
    # `builtins` names the CLI's own tools the session may hold, and no others
    # exist in it. The deny-list above can only name tools that were known when
    # it was written, and the CLI keeps adding them: `Artifact`, the Task*
    # family and `PublishPlugin` each arrived later and, unlisted, flagged
    # every attempt of a run contaminated (`PublishPlugin` all 12 of a
    # storefront run on CLI 2.1.322). An allowlist does not go stale that way.
    # MCP tools are not built-ins, so this leaves them to `tools`.
    if builtins is not None:
        names = [b for b in builtins if skills or b != "Read"]
        cmd += ["--tools", *(names or [""])]
    if effort:
        cmd += ["--effort", effort]
    # Unconditional, for the reason spelled out in `agent_harness.spawn_agent`:
    # the judge below is called with `mcp=None`, and without this flag that
    # granted it the operator's account connectors -- including a live
    # `execute_query` it could have settled a verdict with.
    cmd += ["--strict-mcp-config"]
    if mcp:
        cmd += ["--mcp-config", mcp]
    if tools:
        cmd += ["--allowedTools", *tools]
    # The subprocess, the stream-json parse and the retry are shared with
    # `agent_harness.spawn_agent`; only the retry predicate differs. The
    # DEFAULT is `no_events`, which retries a dead process or a rate limit and
    # does NOT retry an attempt that came back with events but no text -- that
    # is a real failed answer, and re-rolling it would put a second sample
    # where the run records one. That rule is the ANSWERER's, so it is a
    # default and not a constant: instrumentation callers pass their own, and
    # the parameter is what reaches `run_cli` -- passing the default literally
    # here would silently disable every caller's predicate.
    events, _text, stderr, _attempts, _wall = run_cli(
        cmd, cwd=cwd, timeout=timeout, retry_when=retry_when,
        retries=retry, backoff=backoff)
    if not events:
        subtype = "timeout" if "timeout after" in (stderr or "") else "no_output"
        events = [{"type": "result", "subtype": subtype, "is_error": True,
                   "stderr": (stderr or "")[-500:]}]
    return events


ANSWER_PROMPT = """You are answering a business question against a published Malloy semantic model.

Environment: {environment}
Package: {package}

Question: {question}

Use get_context to find the entities you need, then execute_query to run a
Malloy query against the model. Base the answer only on what the model
returns. If the model genuinely cannot answer the question, say so plainly and
name the specific data that is missing rather than substituting a proxy.

Finish with the number or rows you found, and the final Malloy query you ran."""

PLATFORM_PROMPT = """You are answering a business question against a published Malloy semantic model served by a hosted platform.

Organization: {environment}
Workspace: {package}
{scope_line}
Question: {question}

Use get_context to find the entities you need, then execute_query to run a
Malloy query against the model. Base the answer only on what the model
returns. If the model genuinely cannot answer the question, say so plainly and
name the specific data that is missing rather than substituting a proxy.

Finish with the number or rows you found, and the final Malloy query you ran."""

# A workspace can serve many packages -- a personal workspace serves every
# package the user can read -- and the same environment often holds an old and
# a new package with near-identical entities. Unscoped, the run also measures
# whether retrieval picks the right package, which is a different question
# from whether the model answers. So the answerer is told the one package the
# run is about and asked to pass it as an explicit scope on every call.
SCOPE_LINE = """
This run is about one package only: environment "{env}", package "{pkg}".
Pass scopes=[{{"environment": "{env}", "package": "{pkg}"}}] on every
get_context call, and environment="{env}", package="{pkg}" on every
execute_query call. Do not query any other package, even if get_context
suggests one.
"""

# The same instruction with the version carried on both calls. Omitting it does
# not mean "no version": both tools document the omitted case as the PINNED
# version, so an unversioned call answers from whatever the workspace serves
# right now, and a run that publishes mid-flight measures two builds under one
# label.
SCOPE_LINE_VERSIONED = """
This run is about one package at one version only: environment "{env}",
package "{pkg}", version "{version}".
Pass scopes=[{{"environment": "{env}", "package": "{pkg}", "version": "{version}"}}]
on every get_context call, and environment="{env}", package="{pkg}",
version="{version}" on every execute_query call. The version is not optional
here: omitting it answers from whatever version the workspace serves now, which
is not necessarily the one this run is about. Do not query any other package or
version, even if get_context suggests one.
"""


def server_alive(a: argparse.Namespace) -> bool:
    """Is the thing the answerer is about to talk to actually up?

    A dead Publisher returns an empty body that the answerer reads as a bad
    answer and the judge scores as a miss (Publisher's own friction log, item
    7; a past run's server died mid-session and a raw probe caught it,
    not the harness). So every attempt asks first. Local: the REST root.
    Platform: any HTTP answer from the MCP URL -- it says 405 to a bare GET,
    which is fine; refusal or timeout is not.
    """
    url = (a.mcp_url if a.target == "platform"
           else a.publisher.rstrip("/") + "/api/v0/projects")
    try:
        urllib.request.urlopen(urllib.request.Request(url, method="GET"),
                               timeout=8)
        return True
    except urllib.error.HTTPError as e:
        return e.code < 500
    except Exception:  # noqa: BLE001 -- refused, reset, timed out
        return False


def wait_alive(a: argparse.Namespace, tries: int = 3, pause: float = 10.0) -> bool:
    for i in range(tries):
        if server_alive(a):
            return True
        if i < tries - 1:
            time.sleep(pause)
    return False


# When an embedding provider is configured, `get_context` never answers
# lexically. While the index builds it returns a normal result with
# `retrieval: "indexing"`, empty `sources` and `retrieval_progress`; that is
# the only state worth waiting on. After a failure it returns
# `retrieval: "error"` with a `retrieval_reason`, and retrying that burns the
# clock to arrive at the same answer. With no provider the `retrieval` field is
# absent. That rule is the server's own, stated in `get_context`'s tool
# description.
RETRY_MODE = "indexing"

# What to do about each `retrieval_reason` an error result can carry.
ERROR_ADVICE = {
    "too-many-entities": ("the package has more entities than an older "
                          "Publisher will embed. Upgrade Publisher: current "
                          "releases have no entity cap"),
    "cooldown": ("the embedding provider failed and the package is waiting "
                 "out a cool-down (about 60 seconds). Wait, then re-run"),
    "provider-error": ("the embedding provider rejected the request (often a "
                       "bad PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY or embedding model). Fix the "
                       "provider settings and re-run"),
    "unavailable": ("semantic search cannot serve this package. Read the "
                    "Publisher log for the cause, fix it and re-run"),
    "no-credential": ("the Publisher has no embedding key: the file named by "
                      "retrieval.embedding.credentialFile is missing, cannot "
                      "be read, or holds no key. Write the key to it and "
                      "re-run; no restart is needed"),
}


def withheld_key_message(reason: str | None) -> str:
    """The stop message for a lexical result that says why it is lexical.

    `credential-withheld`: the credential file says there is no key for now.
    `vectors-rebuild-failed`: a key arrived, building the vectors with it
    failed, and the build waits to be tried again. Either way every search would be
    lexical until the operator acts, so the gate stops rather than waits.
    """
    if reason == "vectors-rebuild-failed":
        return ("the Publisher's index has no vectors: building them with its "
                "new embedding key failed (retrieval_reason "
                "'vectors-rebuild-failed'). "
                "Read the Publisher log, fix the provider, and re-run")
    return (f"the Publisher has no embedding key for now (retrieval_reason "
            f"{reason!r}), so every search would be lexical. Re-run once its "
            f"credential file holds a key")


def retrieval_error_message(reason: str | None) -> str:
    """The stop message for a `retrieval: "error"` result."""
    advice = ERROR_ADVICE.get(reason or "",
                              "read the Publisher log for the cause")
    return (f"retrieval_reason {reason or 'not given'!r}: {advice}. "
            f"Waiting does not change it")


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


class AuthRequired(Exception):
    """The MCP endpoint refused the probe for want of credentials.

    Its own class because it is the one probe failure that waiting cannot fix,
    and because it is not a fact about retrieval at all. `mcp_call` is a raw
    urllib POST from this process: it carries no token, reads no credential
    store, and there is nothing a CLI login can do for it. Folded into the
    generic handler it read as "the index is still warming", which is what sent
    a hosted run into twelve probes and a two-minute wait before it blamed the
    retriever for an auth failure.
    """

    def __init__(self, code: int, url: str):
        self.code, self.url = code, url
        super().__init__(f"{url} returned {code}")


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


def retrieval_probe(a: argparse.Namespace) -> tuple[str | None, str | None]:
    """One cheap `get_context`, reduced to (mode, detail).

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
    return retrieval_of(payload)


def retrieval_of(payload: Any) -> tuple[str | None, str | None]:
    """(mode, detail) out of a `get_context` payload, however it was fetched.

    Mode is `retrieval` as the server sent it: "semantic", "indexing",
    "error", "lexical", or None for a server with no embedding provider.
    Detail depends on the mode: for "indexing" the progress as
    "embedded/total"; for "error" and "lexical" the `retrieval_reason`;
    otherwise None.

    No embedding provider reads two ways. An older server left `retrieval`
    out. A current one answers "lexical" with no reason, names its
    `judge_model`, and names no `retrieval_model`, because there is no
    embedding model to name. A bare "lexical" from a server that names
    neither model stays "lexical": that is an old server that could answer
    so while a configured provider was still warming, and the gate refuses
    it.
    A "lexical" answer whose reason is "vectors-rebuilding" (a key arrived
    and the vectors are being built behind the index that answered) reads as
    "indexing", so the gate waits for it.

    Split from `retrieval_probe` so a payload that arrived through the CLI
    reads the same fields by the same rule as one fetched over raw HTTP.
    """
    if not isinstance(payload, dict):
        return None, "get_context returned no object"
    mode = payload.get("retrieval")
    if (mode == "lexical"
            and payload.get("retrieval_reason") == "vectors-rebuilding"):
        mode = "indexing"
    if mode == "indexing":
        prog = payload.get("retrieval_progress")
        if isinstance(prog, dict):
            return mode, f"{prog.get('embedded', '?')}/{prog.get('total', '?')}"
        return mode, None
    if (mode == "lexical" and not payload.get("retrieval_reason")
            and payload.get("judge_model") is not None
            and payload.get("retrieval_model") is None):
        return None, None
    if mode in ("error", "lexical"):
        return mode, payload.get("retrieval_reason")
    return mode, None


def retrieval_models(payload: Any) -> dict[str, Any]:
    """The models a `get_context` answer says made it, as recorded per call.

    `retrieval_model` is the embedding model and its width, `judge_model` the
    retrieval judge's (`off` when none ran, `failed` when its call failed).
    Both are absent on a server that predates them, and on a listing.
    """
    if not isinstance(payload, dict):
        return {}
    return {k: payload[k] for k in ("retrieval_model", "judge_model")
            if payload.get(k) is not None}


# How long the embedded count may stand still before the gate gives up. The
# gate waits as long as the index keeps embedding, however long that is; only a
# build that has stopped moving is a failure.
STALL_WINDOW_SECONDS = 120.0


def wait_retrieval_ready(a: argparse.Namespace,
                         stall_window: float = STALL_WINDOW_SECONDS,
                         pause: float = 10.0,
                         confirmations: int = 2,
                         clock: Any = None) -> tuple[bool, str]:
    """Hold the arm until retrieval answers the way it will for the whole run.

    A restart leaves the semantic index COLD even when its rows survived.
    While an embedding provider is configured, the server does not answer
    lexically in the meantime: a call returns `retrieval: "indexing"` with no
    sources and a progress count, and works once the sync finishes. A run that
    starts answering during that window would see empty results for its first
    cases and real ones after, and nothing in the transcript says the arm was
    measured across the changeover.

    That is a measurement defect rather than a slow start, which is why it is
    a gate and not a warning. Four runs came back inconclusive to it.

    `confirmations` consecutive semantic reads, not one: a sync completing can
    move the generation under a call that straddles it. One semantic read says
    a call WAS semantic; two in a row say the next one will be. The run is the
    expensive thing here, so a second probe is cheap insurance.

    An `error` result stops the gate at once with the `retrieval_reason` and
    what to do about it; it is never retried. So does a `lexical` result that
    carries a reason: the Publisher's credential file says it has no key for
    now, and waiting on this side does not give it one.

    There is no fixed total wait. A large package can take many minutes to
    embed, and a gate that gave up after twelve probes failed it while the
    count was still rising. The gate waits while `retrieval_progress` moves
    and fails only when nothing has moved for `stall_window` seconds: no new
    embedded count, and no probe that answered differently.

    Returns (ready, what it found). Ready is also TRUE for a server with no
    embedding provider: lexical for every call is a consistent run and a
    legitimate thing to measure.
    """
    now = clock or time.monotonic
    last, seen = "no probe completed", 0
    moved_at, progress = now(), None
    i = 0
    while True:
        i += 1
        try:
            mode, detail = retrieval_probe(a)
        except AuthRequired:
            # Not a warming index and not a flaky server: waiting cannot change
            # it, and every remaining try would spend 10s to be refused again.
            raise
        except Exception as exc:  # noqa: BLE001
            seen = 0
            last = f"probe failed: {exc}"
        else:
            if mode is None:
                return True, ("no embedding provider configured, so every call "
                              "is lexical; the run is consistent")
            if mode == "semantic":
                seen += 1
                if seen >= confirmations:
                    return True, (f"semantic retrieval ready "
                                  f"({seen} consecutive probes"
                                  + (f", {i} total)" if i != seen
                                     else ")"))
                last = f"semantic {seen}/{confirmations}"
                continue          # no pause between confirmations
            seen = 0
            if mode == "error":
                return False, retrieval_error_message(detail)
            if mode == "lexical" and detail:
                return False, withheld_key_message(detail)
            if mode != RETRY_MODE:
                return False, (f"unrecognised retrieval value {mode!r} "
                               f"({detail or 'no detail'}); this runner "
                               f"expects semantic, indexing or error")
            last = (f"indexing ({detail} rows embedded)" if detail
                    else "indexing")
            if detail != progress:
                progress, moved_at = detail, now()
        if now() - moved_at >= stall_window:
            return False, (f"no progress for {stall_window:.0f}s "
                           f"({i} probes): {last}")
        time.sleep(pause)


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

    A failure here does not stop the arm. Coverage is one rung of the report,
    and losing it is worth saying loudly and continuing; killing a run over a
    side measurement would cost the answerers instead.
    """
    out = a.out / "coverage.json"
    script = (pathlib.Path(__file__).resolve().parent.parent.parent
              / "eval-answer" / "scripts" / "check_coverage.py")
    cmd = [sys.executable, str(script), "--set", str(a.set_dir),
           "--publisher", a.publisher, "--environment", a.environment,
           "--package", a.package, "--out", str(out),
           "--parallel", str(a.parallel)]
    # `--only` narrows the arm, so it must narrow this too: without it a
    # one-case re-run paid a claude -p call for every case in the set.
    if a.only:
        cmd += ["--only", a.only]
    print("measuring coverage: can the model express each answer at all "
          "(reads the model; no answerer, no judge, no warehouse)", flush=True)
    try:
        r = subprocess.run(cmd, timeout=a.timeout * 2)
    except Exception as e:  # noqa: BLE001 -- any failure is the same call here
        print(f"  ! coverage not measured ({e}); the covered? rung will be "
              f"blank and no failure can be attributed to a model gap",
              flush=True)
        return None
    if r.returncode != 0 or not out.exists():
        print("  ! coverage not measured (check_coverage.py exited "
              f"{r.returncode}); the covered? rung will be blank and no "
              "failure can be attributed to a model gap", flush=True)
        return None
    return str(out)


def run_retrieval_gate(a: argparse.Namespace) -> str:
    """Hold the arm until retrieval is steady, and say what happened.

    `wait_retrieval_ready` was defined and tested but never CALLED, and
    `--no-retrieval-gate` was parsed and never read, so the suite stayed green
    over a gate that never fired -- and an opt-OUT flag told every reader the
    gate was on. That is the shape `check_judge.gate_exit` went after in this
    same branch: a gate that passes without running is worse than one that
    errors.

    It aborts rather than warns, for the reason `wait_retrieval_ready`'s own
    docstring gives: an arm that straddles the cold-start changeover measures
    two retrievers and reports one number, and four runs came back inconclusive
    to exactly that.

    `serve.py --warm-retrieval` does not supersede this, so both stay. That
    reads the SERVER's `embeddingIndex.status`, which says the index is built;
    this probes what the answerer will actually observe, and a call that lands
    while a sync moves the generation can still come back `indexing` against
    a `ready` index.

    Returns the line for `run.json`. An opt-out reads differently from a gate
    that passed, which is the whole point of recording it -- and so does a gate
    that COULD NOT RUN. Against a credentialed endpoint this one cannot: its
    probe is a raw urllib POST with no token, so it takes a 401 that no CLI
    login can clear. That is now said in those words rather than retried twelve
    times and reported as an index that would not warm up.

    On a platform run it reads the reachability probe's own reply first, which
    came back through the CLI and therefore WAS authenticated. That is one
    confirmation where a local run gets two, so the note says which it got: a
    weaker check must not read as the same check.
    """
    if a.rebuild or a.rejudge:
        # Nothing will be answered: the transcripts exist, and the retriever
        # that produced them is already recorded against them.
        return "not run (no answering phase)"
    if a.no_retrieval_gate:
        note = "skipped by --no-retrieval-gate"
        print(f"  ! {note}: the first calls after a restart return "
              f"`retrieval: indexing` with no sources, so this arm may "
              f"measure empty results as well as real ones")
        return note
    # The reachability probe already made this exact call through the CLI,
    # which is the only client here that carries credentials. Reading its reply
    # is a real confirmation and costs nothing; making a second one over raw
    # HTTP cannot be authenticated at all.
    probed = getattr(a, "probe_payload", None)
    if probed is not None and retrieval_of(probed)[0] == "error":
        raise SystemExit(
            f"retrieval is in error, so no case could be answered "
            f"semantically.\n  {retrieval_error_message(retrieval_of(probed)[1])}")
    if probed is not None and retrieval_of(probed)[0] == "semantic":
        note = ("ready: semantic, from the hosted reachability probe "
                "(1 confirmation, not 2: the second probe cannot be "
                "authenticated)")
        print(f"  retrieval gate: {note}")
        return note
    try:
        ready, said = wait_retrieval_ready(a)
    except AuthRequired as e:
        # Named rather than retried. This gate's probe is a raw urllib POST
        # from this process; it presents no credentials and no CLI login
        # reaches it, so twelve more tries buy twelve more 401s and then a
        # message blaming the retriever for an auth failure.
        note = (f"not run: {e.url} returned {e.code}. This probe presents no "
                f"credentials, and authenticating the CLI does not reach it, "
                f"so retrieval was NOT confirmed steady for this arm")
        print(f"  ! retrieval gate: {note}")
        return note
    print(f"  {'' if ready else '! '}retrieval gate: {said}")
    if not ready:
        raise SystemExit(
            f"retrieval is not ready, so this arm would measure two retrievers "
            f"and report one number.\n"
            f"  the gate said: {said}\n"
            f"  Wait for the index to settle and re-run, or pass "
            f"--no-retrieval-gate to answer anyway and have run.json say so.")
    return f"ready: {said}"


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
        events = claude(
            "Call get_context exactly once, with these arguments and no "
            "others:\n\n"
            f"{json.dumps(probe_arguments(a), indent=2)}\n\n"
            "Do not call any other tool, and do not retry with different "
            "arguments if it fails. Then reply with one line saying what "
            "happened.",
            work, "sonnet", mcp=mcp, tools=a.hosted_tools, turns=4,
            timeout=120, skills=False, retry=0)
        return probe_outcome(events, a.hosted_tools)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def named_query(inp: dict[str, Any]) -> str | None:
    """`queryName` (+ optional `sourceName`) as the Malloy it stands for.

    execute_query accepts a named view or query as an alternative to ad-hoc
    Malloy. This harness stores query TEXT, so the named form is rendered rather
    than kept structurally: `run: source -> view` for a view on a source, and
    `run: name` for a model-level named query. That keeps `final_query`
    re-executable and gives the judge something to read.
    """
    name = inp.get("queryName") or inp.get("query_name")
    if not name:
        return None
    source = inp.get("sourceName") or inp.get("source_name")
    return f"run: {source} -> {name}" if source else f"run: {name}"


# Malloy in a fenced block, which is how an answerer presents the query it
# says it ran. Language tag optional, because answerers write both.
_FENCE = re.compile(r"```(?:malloy)?\s*\n(.*?)```", re.S | re.I)


def _norm(q: str) -> str:
    """One spelling for one query. Malloy takes a newline OR a semicolon
    between clauses; the executed query (one line in the tool call) carries
    semicolons and the block the answer prints carries newlines, so the two
    never compared equal and `declared` never fired -- the harness fell through
    to `last_ok` and re-executed a probe. On one acceptance arm that read a
    model edit as a regression: the answer led with the filtered figure and
    the harness graded the unfiltered probe it ran afterwards.

    Only a `;` outside a string literal is a clause separator, and the lexer's
    other two rules are honoured too: inside a string a backslash escapes the
    next character (`'O\\'Brien'` does not end at the escaped quote), and
    outside one `--` or `//` starts a comment that runs to the end of the line
    (an apostrophe in it opens no string). Without those, an escaped quote or a
    comment apostrophe made the printed form and the executed form normalise
    differently, and the harness graded the probe query instead."""
    out: list[str] = []
    quote: str | None = None
    q = q or ""
    i, n = 0, len(q)
    while i < n:
        ch = q[i]
        if quote:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(q[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        elif q.startswith("--", i) or q.startswith("//", i):
            j = q.find("\n", i)
            j = n if j < 0 else j
            out.append(q[i:j])
            i = j
            continue
        elif ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
        elif ch == ";":
            out.append(" ")
        else:
            out.append(ch)
        i += 1
    return " ".join("".join(out).split())


def _model_path_of(query: str, runs: list[dict[str, Any]]) -> str | None:
    """The file the picked query ran against, or None if the call named none.

    None is the honest answer for a call that left `modelPath` off: the server
    resolved it from its own default, so the run's own default, which the
    re-execution falls back to, is a closer guess than a file some other call
    named. A query run more than once takes the file that ANSWERED it -- a
    retry after "Reference to undefined object" is usually the same query
    against a different file, and the one that errored reproduces the error.
    """
    hits = [c for c in runs if _norm(c.get("query") or "") == _norm(query)]
    ok = [c for c in hits if not c.get("error")]
    return next((c.get("modelPath") for c in reversed(ok or hits)), None)


def as_givens(raw: Any) -> dict[str, Any] | None:
    """A call's `givens` argument as a non-empty dict, else None.

    A client may send the object as a JSON string; anything that does not
    decode to an object is treated as absent rather than guessed at.
    """
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return None
    return raw if isinstance(raw, dict) and raw else None


def _givens_of(query: str, runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The givens of the call `_model_path_of` would pick for this query.

    Same rule, same reason: the givens and the file are facts about ONE call,
    so a probe's givens never get paired with the answer's query.
    """
    hits = [c for c in runs if _norm(c.get("query") or "") == _norm(query)]
    ok = [c for c in hits if not c.get("error")]
    return next((c.get("givens") for c in reversed(ok or hits)), None)


def queries_for_judge(att: dict[str, Any]) -> str:
    """Every query the answerer ran, numbered, each with its givens.

    Givens are an argument beside the text, so a query shown without them
    reads as unfiltered next to rows that were filtered, and the judge can
    fail a correct answer for it. Each query's givens are the ones recorded
    with that call (`query_givens`), never looked up by text: the same text
    run under West and then East is two queries, and a lookup showed East on
    both. A record without them (a judge fixture, or an attempt parsed before
    they were kept) has only `final_givens`, shown on the last entry that is
    the final query.
    """
    queries = att.get("queries") or []
    per_query = att.get("query_givens")
    if not (isinstance(per_query, list) and len(per_query) == len(queries)):
        per_query = [None] * len(queries)
        final_givens = as_givens(att.get("final_givens"))
        final = att.get("final_query")
        hits = [i for i, q in enumerate(queries) if q == final]
        if final_givens and hits:
            per_query[hits[-1]] = final_givens
    out = []
    for i, (q, g) in enumerate(zip(queries, per_query), 1):
        g = as_givens(g)
        out.append(f"[{i}] {q}" + (f"\n    givens: {json.dumps(g, sort_keys=True)}"
                                   if g else ""))
    return "\n\n".join(out) or "(none)"


def pick_final_query(queries: list[str], calls: list[dict[str, Any]],
                     answer_text: str
                     ) -> tuple[str | None, str | None, str | None]:
    """The query the answer rests on, how that was decided, and its model file.

    The last query run is the obvious choice and the wrong one: an answerer
    that computes its result and then runs a small probe to sanity-check a date
    range ends on the probe, and re-executing THAT produces rows the answer
    never claimed. The judge is shown every query, so it recovers; the
    re-executed prediction and `final_query` do not.

    In order of how much the answerer told us:

    `declared`  the query it printed at the end of its answer, when that is one
                it actually ran (the prompt asks for exactly this)
    `last_ok`   the last one the server answered without an error
    `last`      the last one it ran, when nothing else narrows it

    The model file comes back WITH the query because they are one fact about
    one call. Choosing it separately -- the last modelPath seen anywhere in the
    transcript -- pairs the answer's query with a probe's file the moment those
    are different calls, and a package holds many model files, so a source does
    not resolve outside the one that declares it. The re-execution then reports
    `Reference to undefined object` for a source that plainly exists, the judge
    is handed an empty prediction, and the case scores as a model failure.
    """
    if not queries:
        return None, None, None
    runs = [c for c in calls
            if c.get("tool") == "execute_query" and c.get("query")]
    ran = {_norm(q): q for q in queries}
    for block in reversed(_FENCE.findall(answer_text or "")):
        hit = ran.get(_norm(block))
        if hit is not None:
            return hit, "declared", _model_path_of(hit, runs)
    for c in reversed(runs):
        if not c.get("error"):
            return c["query"], "last_ok", c.get("modelPath")
    return queries[-1], "last", _model_path_of(queries[-1], runs)


# The ledger events this script writes. Every other kind in a run's ledger
# (an `issue` from eval-diagnose, a `retrieval_score`) belongs to another stage.
OWN_EVENT_KINDS = ("attempt", "tool_call", "score")


def store_events(path: pathlib.Path, events: list[dict[str, Any]],
                 replaced_qids: set[str]) -> None:
    """Write this arm's events for `replaced_qids` into the ledger, keeping the rest.

    Only the lines this script owns (OWN_EVENT_KINDS) for the cases it just
    derived are replaced. A case it did not derive keeps its lines, and another
    stage's lines are kept for every case: a full `--rebuild` used to write the
    file from scratch and dropped the `issue` events eval-diagnose had added.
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
    when calls disagreed (a key or model changed mid-run, which flip_table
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


def cascade_lines(c: dict | None) -> list[str]:
    """The three metrics as a funnel: covered, retrieved, correct.

    Each rung conditions the next, because three flat percentages read as three
    unrelated problems and the shape of a failure is the reason to have three
    numbers instead of one.

    No rung names an owner the run has not established. The retrieval algorithm
    is fixed, so a miss is the docs or the search wording, and only diagnose can
    tell those apart; a delivered-but-wrong answer is the agent's or the docs'
    for the same reason. An earlier version asserted the docs on a retrieval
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
    # coverage was never measured stops at the first rung, so `not retrieved` is
    # structurally 0 whenever coverage did not run, and computing the rung from
    # it reports every retrieval as a success. `recall_scored` / `recall_short`
    # are tallied outside the chain, over the rows whose recall was actually
    # computed, which is what this rung is supposed to say.
    retrieved = c.get("recall_scored", 0) - c.get("recall_short", 0)
    not_retrieved = c.get("recall_short", 0)
    # A pass that stops on an earlier rung is reported there. Otherwise the
    # last rung reads as the pass count and disagrees with the headline.
    anyway = lambda n: f"; {n} answered correctly anyway" if n else ""
    anyway_bare = lambda n: f" ({n} correct anyway)" if n else ""
    # Both side rungs carry their own pass count, for the same reason the two
    # main ones do: these are where an ordinary case lands (`expectedEntities`
    # is optional by design), so without them the passes on them appeared in no
    # number on this block and the rungs did not reconcile with the headline.
    covered_tail = ""
    if c["unmeasured"]:
        covered_tail += (f", {c['unmeasured']} unmeasured"
                         f"{anyway_bare(c.get('passed_unmeasured', 0))}")
    if c["no entities named"]:
        covered_tail += (f", {c['no entities named']} name no entities"
                         f"{anyway_bare(c.get('passed_no_entities_named', 0))}")
    scored_tail = f", {c['not scored']} not scored" if c["not scored"] else ""
    lines = [f"  cascade       {c['total']} cases",
             f"    covered?      {covered} yes, {c['not covered']} no (model "
             f"gap{anyway(c.get('passed_not_covered', 0))})" + covered_tail,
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
        lines.append(f"                the last rung counts {c['delivered, right']}, "
                     f"not the pass rate: {early} more passed on a rung above it")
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


def evidence_lines(evidence: dict | None) -> list[str]:
    """What the pass rate rests on, or nothing when no ledger was read.

    A run has never said this. Every golden used to be raw-derived, so there was
    one answer and it went without saying; once a key may instead rest on a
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
                  scored: dict[str, dict[str, Any]]) -> dict[str, tuple[int, int]]:
    """tag -> (passed, decided), over the same `scored` verdicts as the headline.

    Decided means `match` or `no_match`, as in the headline, so the tag rows
    add up to it wherever every case carries one tag. A case with several tags
    counts under each.
    """
    out: dict[str, list[int]] = {}
    for c in cases:
        v = (scored.get(c["qid"]) or {}).get("verdict")
        if v not in ("match", "no_match"):
            continue
        for t in c.get("tags") or []:
            row = out.setdefault(t, [0, 0])
            row[0] += v == "match"
            row[1] += 1
    return {t: (p, d) for t, (p, d) in sorted(out.items())}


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
                  attempted: int, decided: int, passed: int, near: int,
                  human: int, doubted: list, vetoed: list, alt_path: int,
                  unscorable: int, unparseable: list[str] | None = None,
                  truncated: list[str] | None = None,
                  contaminated: list[str] | None = None,
                  aborted: bool = False,
                  left_out: bool = False,
                  recovered: list[str] | None = None,
                  contamination_reasons: dict[str, int] | None = None,
                  max_turns: int | None = None,
                  rerun_flags: str = "",
                  retrieval_mode: str, tally: dict, rs: dict,
                  answerer_cost: float, judge_cost: float,
                  evidence: dict | None = None,
                  coverage_report: dict | None = None,
                  cascade: dict | None = None,
                  skill_uses: dict | None = None,
                  targets: dict | None = None,
                  source: str = "spawned",
                  queried: dict[str, int] | None = None,
                  by_tag: dict[str, tuple[int, int]] | None = None,
                  split: dict | None = None) -> list[str]:
    """The end-of-run report, in three layers.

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
    # Only the two HARNESS-owned exclusions suppress it. `unscorable` (no
    # established golden) and `unreadable` (the judge's reply) are reported
    # beside it and do not: the first is a dataset state that an arm cannot
    # fix, and the second already has a retry.
    trunc, contam = list(truncated or []), list(contaminated or [])
    # `left_out`: each voided case was answered a second time and at most half
    # are voided still. The rate is then over cases that have a verdict, with
    # the rest named, which is a number somebody earned. Without the second
    # attempt it is still withheld.
    incomplete = (0 if left_out and not aborted
                  else len(trunc) + len(contam) + bool(aborted))
    pct = f" ({100 * passed / decided:.0f}%)" if decided else ""
    if left_out and (trunc or contam) and not aborted:
        pct += (f"  -- {len(trunc) + len(contam)} voided after a second attempt, "
                f"left out of the rate")
    if incomplete:
        why = ", ".join(
            ["the arm ABORTED"] * bool(aborted)
            + [f"{len(trunc)} truncated"] * bool(trunc)
            + [f"{len(contam)} contaminated"] * bool(contam))
        pct = f"  -- INCOMPLETE: {why}; no pass rate until re-run"
    # Retrieval first: whether search found everything each answer needed,
    # then how many of those were right (score_retrieval.split_line). It
    # carries right and wrong counts, so it is withheld with the pass rate.
    found = ([f"  search        {split_line(split, 'case')}"]
             if split and not incomplete else [])
    lines = ["", "=" * 64,
             f"RESULTS  {out.name}  ({attempted} cases)",
             *found,
             f"  passed        {passed} of {decided} decided{pct}",
             f"  neither       {near} near_match, {human} needs_human",
             # On its own line rather than folded into `neither`: an
             # undecided case is a run result, and a case whose answer key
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
        lines += [f"                {', '.join(sorted(unparseable))}"]
    # The two harness-owned exclusions, each naming what to do about it. Both
    # were invisible before: a truncated attempt was judged as a wrong answer,
    # and a contaminated one left the denominator with nothing printed at all,
    # which read as verdicts being lost on the ledger's write path.
    if trunc:
        cap = f" at --max-turns {max_turns}" if max_turns else ""
        lines += [f"  truncated     {len(trunc)} (hit the turn cap{cap}; not "
                  f"judged, and not evidence about the model)",
                  f"                {', '.join(sorted(trunc))}",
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
                  f"                {', '.join(sorted(contam))}"]
        for reason, n in sorted((contamination_reasons or {}).items(),
                                key=lambda kv: (-kv[1], kv[0])):
            lines += [f"                {n}x {reason}"]
    if recovered:
        lines += [f"  recovered     {len(recovered)} answered a second time "
                  f"(first attempts kept under voided/)",
                  f"                {', '.join(sorted(recovered))}"]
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
        # `verified_wrong` is a key somebody already settled, not an opinion the
        # judge formed this run -- so each row says which, and the header no
        # longer attributes all of them to the judge.
        lines += ["", f"! {len(doubted)} golden(s) not believed. "
                      f"Dataset issues, NOT model failures:"]
        # Status and qid only. The judge's `gold_note` describes the key it
        # doubts (in one live run, the key's date window), and this console is
        # the conductor's, which must never see a key. The note stays on the
        # score event in events.jsonl, a key file, for the repair agent.
        for qid, status, declared_by in doubted:
            whose = ("the set declares" if declared_by == "set"
                     else "the judge says")
            lines += [f"    {status:15s} {qid}  ({whose})"]
        lines += ["  Route via the golden side door in skill:eval-loop before "
                  "improving: the repair agent reads why."]
    if vetoed:
        lines += ["", f"! {len(vetoed)} answer(s) used a field the golden "
                      f"forbids (golden.mustNotUse).",
                  "  Scored no_match by the script, not the judge:"]
        for qid, hits in vetoed:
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
    lines += cascade_lines(cascade)
    # Per golden search target, when the set names any (score_targets.py).
    # Empty otherwise, so a set without `searchTargets` prints what it did.
    lines += score_targets.summary_lines(targets) if targets else []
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
    # model server, which the answerer can read, for a package holding the key.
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


def expected_entity_lint(cases: list[dict[str, Any]],
                         declared: dict[str, set[str]] | None,
                         model_src: str) -> tuple[list[str] | None, list[str]]:
    """The expectedEntities ids the served model does not have, and what to print.

    Checked against the COMPILED model when it can be read
    (`check_findable.declared_findings`). A source exposes every column of its
    table without declaring it, and a joined field is named by its path, so a
    search of the model text misses both: on the storefront tour it reported
    `retail_price`, `signup_date` and `customers.customer_id`, which all exist.
    The text search is kept only for when the compiled model cannot be read,
    and says it may be wrong. None when there is nothing to lint against.
    """
    if declared:
        findings = check_findable.declared_findings(cases, declared)
        stale = sorted({f.split(": ", 1)[0] for f in findings})
        if not findings:
            return stale, []
        return stale, ([f"  ! {len(stale)} expected entit"
                        f"{'y' if len(stale) == 1 else 'ies'} the served model "
                        f"does not declare -- a stale set, not a retrieval "
                        f"miss; fix expectedEntities:"]
                       + [f"      {f}" for f in findings[:8]]
                       + (["      ..."] if len(findings) > 8 else []))
    if not model_src:
        return None, []
    names = {e.split(":")[-1] for c in cases
             for e in ((c.get("expectedEntities") or {}).get("required") or [])
             + [x for grp in (c.get("expectedEntities") or {}).get("requiredAnyOf") or []
                for x in grp]}
    stale = sorted(n for n in names
                   if n and not re.search(r"(?<![A-Za-z0-9_])" + re.escape(n)
                                          + r"(?![A-Za-z0-9_])", model_src))
    if not stale:
        return stale, []
    return stale, [f"  ! {len(stale)} expected entity name(s) appear nowhere in "
                   f"the model text: {', '.join(stale[:8])}"
                   f"{' ...' if len(stale) > 8 else ''}. The compiled model "
                   f"could not be read, so a column the model exposes without "
                   f"declaring it is listed too; check each before editing "
                   f"expectedEntities"]


def golden_check_note(golden_check: str, stale: list[str],
                      has_model_text: bool) -> str:
    """`goldenCheck` with the in-arm lint's result and what it could not cover.

    `run_baseline` calls `verify()` without `model=`, and BOTH model-text
    audits short-circuit on empty text: check 5 (set names) opens
    `if not text: return []`, and check 4 (stale rubric claims) reads an empty
    definition map and can match nothing. So `goldenCheck` read "49 ok, 0
    drifted, 0 other finding(s)" -- a clean result asserted for two checks that
    never happened, while the same run depressed its own recall by exactly the
    stale names it had not looked for.

    Two different repairs, because only one of the two has a substitute. The
    lint above this call covers check 5 in-arm, so its count goes where the
    claim is. Nothing in-arm covers check 4, so the field says so outright
    rather than letting a zero stand for it.

    Neither blocks the arm: only the step-2a and improve.py callers pass
    `--model`, and wiring it through `run_baseline` needs a decision about what
    it should point at. Silent is one thing; a manifest claiming the checks came
    back clean is another, and this is that half.

    A `goldenCheck` that already says it did not run is left alone: there is no
    claim in it to correct.
    """
    if not golden_check or golden_check.startswith(("skipped", "not run")):
        return golden_check
    if not has_model_text:
        return golden_check + ", model-text audits not run (no model text)"
    return (golden_check + f", {len(stale)} stale entity name(s)"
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
        elif c.get("finalFailed") or rendered.startswith("(re-execution failed"):
            out["attempted"] += 1
            out["failed"] += 1
        elif rendered.startswith("(not re-executed"):
            out["notReExecuted"] += 1
        else:
            out["attempted"] += 1
            out["ok"] += 1
    return out


def _strip_v(version: str | None, label: str) -> tuple[str | None, list[str]]:
    """`v0.0.58` -> `0.0.58`, with a note saying so.

    The tools say not to prefix, and a `v` reaches the API as part of the name.
    Normalised rather than refused: it is a typing habit, not an ambiguity.
    `vnext` is left alone -- only a `v` in front of a digit is the habit.
    """
    if version and version.startswith("v") and version[1:2].isdigit():
        return version[1:], [f"{label} {version!r} has a leading 'v'; using "
                             f"{version[1:]!r}, which is what the API expects"]
    return version, []


def parse_scope(scope: str, target_version: str | None
                ) -> tuple[str, str, str | None, list[str]]:
    """`environment/package[@version]` -> (env, pkg, version, notes).

    The version matters more than it looks. Both hosted tools take one and both
    document the same default: omitted means the PINNED version, which is
    whatever the workspace serves at the moment of the call. A run that records
    `targetVersion: 0.0.58` while its calls omit the version is not measuring
    0.0.58, it is measuring whatever was current, and the two differ the moment
    anyone publishes. So the version reaches every call rather than only
    `run.json`.

    `--target-version` is already required for a platform target, so it supplies
    the version when the scope does not carry one and every platform run is
    pinned without anyone opting in. A scope that names a DIFFERENT version is a
    contradiction rather than an override: two pins in one run, and no way to
    tell which the answers came from.
    """
    notes: list[str] = []
    fix = ("Fix: --scope samples/ecommerce@0.0.58 (the @version may be omitted "
           "when --target-version carries it)")
    if "/" not in scope:
        raise SystemExit(f"Invalid --scope {scope!r}: expected "
                         f"environment/package[@version], found no '/'. {fix}")
    env, rest = scope.split("/", 1)
    pkg, at, version = rest.partition("@")
    if not env.strip() or not pkg.strip():
        raise SystemExit(f"Invalid --scope {scope!r}: expected "
                         f"environment/package[@version], and neither part may "
                         f"be empty. {fix}")
    version = version.strip()
    # Refused, not shrugged off. A trailing `@`, or a second one, is a typo, and
    # both used to sail through: the platform guard only asked whether the string
    # CONTAINED an '@', so `env/pkg@` satisfied it and then resolved to no
    # version at all -- an unpinned run wearing a pinned run's guard.
    if at and not version:
        raise SystemExit(f"Invalid --scope {scope!r}: a trailing '@' with no "
                         f"version after it. Drop the '@', or name the "
                         f"version. {fix}")
    if "@" in version:
        raise SystemExit(f"Invalid --scope {scope!r}: more than one '@', so "
                         f"{version!r} is not a version. {fix}")
    version = version or None
    # BOTH spellings, and before the comparison below. Normalising only the
    # scope's copy broke the two shapes at once: `@v0.0.58` with
    # `--target-version v0.0.58` compared '0.0.58' against 'v0.0.58' and refused
    # a run over two spellings of one version, and `--target-version v0.0.58`
    # with no @version in the scope reached the tools with the 'v' still on --
    # a run that looks pinned resolving against a version name the API does not
    # carry, which is the one thing this normalisation exists to prevent.
    raw_version, raw_target = version, target_version
    version, note = _strip_v(version, "--scope version")
    notes += note
    target_version, note = _strip_v(target_version, "--target-version")
    notes += note
    if version and target_version and version != target_version:
        # Quote what was TYPED. Reporting the normalised scope version told a
        # user who wrote `@v0.0.58` that their scope said `@0.0.58`, so the
        # message named two strings neither of which was theirs.
        raise SystemExit(
            f"--scope pins @{raw_version} and --target-version says "
            f"{raw_target}; they must agree, or the run cannot say which "
            f"version its answers came from")
    version = version or target_version
    return env.strip(), pkg.strip(), version, notes


# The transcript line a rebuilt transcript carries to declare what its source
# could and could not record. Absent from anything the CLI produces, so its
# absence is the spawned case and needs no flag.
PROVENANCE = "provenance"


# A server that never answered. Returned instead of an attempt so the caller can
# tell "the environment failed" from "the agent answered badly", which is the
# distinction `skill:eval-loop` stops a run over.
SERVER_DEAD = "server_dead"


MAX_PRIOR = 3


def replay_prior(case: dict[str, Any], a: argparse.Namespace, work: str, mcp: str,
                 d: pathlib.Path, prompt: str) -> tuple[str | None, str]:
    """Answer a follow-up's earlier questions first, in one session.

    A production follow-up ("all summers, year over year") was asked after
    other questions, and the agent answering it already knew the model from
    them. So the earlier questions (`context.priorQuestions`, at most
    MAX_PRIOR) are put to the same answerer first, the first with the full
    prompt and each later one as a resumed turn. Their transcripts go to
    `prior.jsonl` and are never judged or scored: the attempt is the last
    turn alone. derive_attempt still checks them for contamination and
    counts their cost, toward --max-cost-usd too. Returns (the session to resume, the prompt for the judged
    question), or (None, prompt) when the case has no earlier questions."""
    prior = ((case.get("context") or {}).get("priorQuestions") or [])[-MAX_PRIOR:]
    if not prior:
        return None, prompt
    session, kept = None, []
    for i, q in enumerate(prior):
        text = prompt.replace(case["question"], q) if i == 0 else q
        ev = claude(text, work, a.model, mcp=mcp, resume=session,
                    tools=answer_tools(a), denied=answer_denied(a),
                    builtins=tuple(sorted(ANSWERER_ALLOWED)),
                    turns=a.max_turns, effort=a.effort, timeout=a.timeout,
                    skills=bool(a.answerer_skills))
        kept += [{"type": "prior_question", "index": i + 1, "question": q}, *ev]
        res = next((e for e in reversed(ev) if e.get("type") == "result"), {})
        session = res.get("session_id") or next(
            (e.get("session_id") for e in ev if e.get("session_id")), None)
        if not session:
            break
    (d / "prior.jsonl").write_text("".join(json.dumps(e) + "\n" for e in kept))
    if not session:
        return None, prompt
    return session, case["question"]


def capture_answerer(case: dict[str, Any], a: argparse.Namespace,
                     d: pathlib.Path) -> tuple[list[dict[str, Any]], float | None]:
    """The answerer's transcript, either spawned fresh or read back from disk.

    Split from `derive_attempt` so that a transcript this harness did NOT
    produce can be scored by the same code. `--rebuild` already proved the two
    halves separate; this only names the seam, so that a transcript synthesised
    from a host's request logs (`fetch_transcripts.py`) enters at exactly the
    point a spawned one does and every consumer downstream is unchanged.

    Raises `RuntimeError(SERVER_DEAD)` rather than returning a sentinel: there
    is no transcript in that case, and a caller that forgot to check would
    otherwise derive an attempt from an empty event list and record it as an
    agent that said nothing.
    """
    qid = case["qid"]

    if a.rebuild:
        # Re-derive the ledger from a transcript already on disk. The parser is
        # the part of this pipeline most likely to be wrong -- get_context has
        # several response shapes, and reading one of them as "no entities"
        # scores a good attempt at zero recall. Fixing that should cost nothing,
        # so parsing is replayable independently of answering.
        path = d / "answerer.jsonl"
        if not path.exists():
            raise FileNotFoundError(f"no saved transcript for {qid}")
        events = read_jsonl(path)
        elapsed = None
    else:
        if not wait_alive(a):
            # No spawn: a refusal produced by a dead server is not evidence
            # about the model, and it would still cost a model call.
            raise RuntimeError(SERVER_DEAD)
        platform = a.target == "platform"
        server = a.hosted_mcp_server if platform else "publisher"
        # The workspace holds the answerer's skills and nothing else, and it is
        # the cwd, so `Read` reaches the doctrine and never the eval set.
        if a.answerer_skills:
            work = str(build_workspace(a.answerer_skills, a.roots,
                                       mcp_url=None, prefix=f"ans-{qid}-",
                                       package_skills_dirs=a.package_skills_dirs))
        else:
            work = tempfile.mkdtemp(prefix=f"ans-{qid}-")
        mcp = os.path.join(work, "mcp.json")
        with open(mcp, "w") as fh:
            json.dump({"mcpServers": {server: {"type": "http",
                                               "url": a.mcp_url}}}, fh)
        scope_line = ""
        if platform and a.scope:
            env, pkg, version, _ = parse_scope(a.scope, a.target_version)
            scope_line = (SCOPE_LINE_VERSIONED.format(env=env, pkg=pkg,
                                                      version=version)
                          if version else SCOPE_LINE.format(env=env, pkg=pkg))
        prompt = (PLATFORM_PROMPT if platform else ANSWER_PROMPT).format(
            environment=a.environment, package=a.package,
            question=case["question"], scope_line=scope_line)
        t0 = time.time()
        session, prompt = replay_prior(case, a, work, mcp, d, prompt)
        events = claude(
            prompt, work, a.model, mcp=mcp, resume=session,
            tools=answer_tools(a),
            # Only the local arm: the hosted server's tool surface belongs to
            # the platform, so there is no complement here to enumerate. That
            # arm is covered by `isolation_breaches`, which RECORDS whatever it
            # was granted rather than pretending to have denied it.
            denied=answer_denied(a),
            builtins=tuple(sorted(ANSWERER_ALLOWED)),
            turns=a.max_turns, effort=a.effort, timeout=a.timeout,
            skills=bool(a.answerer_skills))
        elapsed = round(time.time() - t0, 1)
        (d / "answerer.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in events))
        shutil.rmtree(work, ignore_errors=True)

    return events, elapsed


def prior_turns(d: pathlib.Path) -> list[list[dict[str, Any]]]:
    """A follow-up's earlier turns from `prior.jsonl` (replay_prior), one
    list of events a turn; empty when the case had none."""
    path = d / "prior.jsonl"
    turns: list[list[dict[str, Any]]] = []
    for e in (read_jsonl(path) if path.is_file() else []):
        if e.get("type") == "prior_question" or not turns:
            turns.append([])
        if e.get("type") != "prior_question":
            turns[-1].append(e)
    return turns


def prior_breaches_and_cost(turns: list[list[dict[str, Any]]], a: argparse.Namespace
                            ) -> tuple[list[str], float]:
    """What a follow-up's earlier turns breached and cost. They are never
    judged, but they ran in the session the judged turn resumed: what they
    read carries into its answer, and they were paid for."""
    out, cost = [], 0.0
    for n, ev in enumerate(turns, 1):
        out += [f"earlier turn {n}: {b}"
                for b in isolation_breaches(ev, answer_tools(a))
                + path_breaches(ev, a.set_dir, getattr(a, "package", None))]
        res = next((e for e in reversed(ev) if e.get("type") == "result"), {})
        cost += res.get("total_cost_usd") or 0.0
    return out, cost


def derive_attempt(events: list[dict[str, Any]], case: dict[str, Any],
                   a: argparse.Namespace, art: pathlib.Path,
                   elapsed: float | None) -> dict[str, Any]:
    """One attempt, derived from a transcript. Calls no model and no server.

    Pure with respect to the transcript: everything it reports is read out of
    `events`, which is what lets `--rebuild` re-derive a run for free and lets a
    log-sourced transcript be scored identically. Where a source cannot supply a
    field the transcript would have carried, the answer is a null the ledger
    already understands, never a zero.
    """
    qid = case["qid"]
    d = art / qid
    d.mkdir(parents=True, exist_ok=True)

    # A transcript this harness spawned carries no provenance line, and the
    # defaults below are its defaults: the CLI's stream can carry prose, and a
    # host-side tool log existed, so contamination is decidable. A transcript
    # rebuilt from a host's request logs says otherwise on this line, and
    # saying it IN the transcript is what keeps `derive_attempt` pure over its
    # input and keeps `--rebuild` deriving the same ledger a year later.
    prov = next((e for e in events
                 if e.get("type") == PROVENANCE), {})
    host_log = bool(prov.get("host_log", True))
    # A follow-up's earlier turns, from beside the transcript (as --rebuild
    # reads it): checked and costed with the judged turn.
    prior_breached, prior_cost = prior_breaches_and_cost(prior_turns(d), a)

    calls, answer, queries = [], [], []
    query_givens: list[dict[str, Any] | None] = []
    query_model_paths: list[str | None] = []
    n_get, n_exec, n_err, host_tools = 0, 0, 0, 0
    foreign_skills: list[str] = []
    # Skills the answerer actually OPENED. The harness tracked only the breach
    # case (a skill outside the manifest), so a run reported "11 skills" for an
    # answerer that read none of them, and a skill edit could be measured only
    # by guessing. An eval that claims to test an agent "with these skills"
    # should say how many it used.
    used_skills: list[str] = []
    pending: dict[str, dict[str, Any]] = {}

    for e in events:
        if e.get("type") == "assistant":
            for c in e["message"].get("content") or []:
                if c.get("type") == "text" and c["text"].strip():
                    answer.append(c["text"])
                elif c.get("type") == "tool_use":
                    name = c["name"]
                    # EVERY tool use, MCP included. skill:eval-answer's
                    # contamination checklist compares the answerer's claimed
                    # call count against this, and while it counted only the
                    # non-MCP tools the comparison was arithmetically true of
                    # almost every clean attempt -- a signal that fires on
                    # everything is not a signal. `mcp_tool_uses` carries the
                    # narrow count for anyone who wanted that instead.
                    host_tools += 1
                    # Both surfaces answer to the bare names now. The old
                    # malloy_-prefixed names stay matched so a run recorded
                    # against an older Publisher still parses.
                    if (name.endswith("malloy_getContext")
                            or name.endswith("__get_context")):
                        n_get += 1
                        pending[c["id"]] = {
                            "tool": "get_context",
                            "targets": search_terms(c["input"]),
                            # The SCOPE the call was made under. Decisive and
                            # absent until now: a call pinned to one source
                            # cannot return an entity from another, so a miss
                            # under a narrow scope is the agent's scoping and
                            # not retrieval's ranking. A diagnoser with no
                            # scope in its evidence assumed "unscoped" and
                            # charged exactly that miss to retrieval.
                            "scopes": c["input"].get("scopes"),
                            # Beside `targets`, not instead of it: that field
                            # is the terms searched for and DROPS a target with
                            # no text, so the bare-target rate -- the whole of
                            # the "enumerates instead of searching" argument --
                            # could not be recomputed from a run directory.
                            "target_shapes": target_shapes(c["input"]),
                            # The targets as sent, one row each, so a golden's
                            # `searchTargets` can be paired with them
                            # (score_targets.py). The two fields above each
                            # keep only half of a target.
                            "search_targets": search_targets(c["input"])}
                    elif (name.endswith("malloy_executeQuery")
                            or name.endswith("__execute_query")):
                        n_exec += 1
                        # execute_query takes EITHER ad-hoc Malloy in `query` OR
                        # a named view/query via `queryName` (+ `sourceName`),
                        # and its own tool description steers the answerer to the
                        # named form. Capturing only `query` recorded an attempt
                        # that did query as `submitted: false` with a null
                        # `final_query`, and handed the judge "(none)" to verify
                        # the answer against -- so a run answered through named
                        # views scored as if the agent never queried, biasing
                        # retrieval DOWNWARD. Render the named form as the Malloy
                        # it stands for, so every consumer sees one shape.
                        q = c["input"].get("query") or named_query(c["input"])
                        if q:
                            queries.append(q)
                            # Appended in the same step as the text, so entry
                            # i is always query i's givens. Looked up by text
                            # instead, one text run under two different givens
                            # showed the last givens on both.
                            query_givens.append(
                                as_givens(c["input"].get("givens")))
                            # And the file it was written against, for the
                            # same reason: an earlier query re-run against the
                            # final query's file can fail or answer from a
                            # different model.
                            query_model_paths.append(
                                c["input"].get("modelPath")
                                or c["input"].get("model_path"))
                        # The query AND the file it was written against go onto
                        # the call, not into lists beside it: picking the final
                        # query needs to know which of them the server actually
                        # answered, and only the RESULT says that. A package
                        # can hold many model files and a source does not
                        # resolve outside the one that declares it, so the two
                        # kept as parallel lists drift the moment the answer
                        # and the last probe are different calls.
                        inp = c["input"]
                        pending[c["id"]] = {"tool": "execute_query",
                                            "targets": None,
                                            "query": q,
                                            "modelPath": (
                                                inp.get("modelPath")
                                                or inp.get("model_path")),
                                            # Runtime filters the answerer
                                            # scoped this query with. They are
                                            # an argument beside the text, so
                                            # the text alone is a different
                                            # (unfiltered) query.
                                            "givens": as_givens(
                                                inp.get("givens")),
                                            # Where it ran, from its own
                                            # arguments. A logged session is not
                                            # bound to the run's --scope: one
                                            # question in a real pull was
                                            # answered from three packages.
                                            "environment": inp.get("environment"),
                                            "package": inp.get("package"),
                                            "version": (inp.get("version")
                                                        or inp.get("version_id"))}
                    else:
                        # The CLI ships ~17 skills of its own (batch, loop,
                        # code-review, dataviz ...) that no flag removes from
                        # the answerer's list -- verified 2026-09-02 against a
                        # scratch CLAUDE_CONFIG_DIR, which still listed them.
                        # They cannot be hidden, so an answerer that INVOKES
                        # one has left the product's doctrine, and that is
                        # recorded as a breach.
                        if name == "Skill":
                            sk = (c.get("input") or {}).get("skill")
                            # A package skill this run installed is under test, not a stray.
                            in_scope = (list(a.answerer_skills or [])
                                        + list(a.package_skill_names or []))
                            if sk and sk not in in_scope:
                                foreign_skills.append(sk)
                            elif sk:
                                used_skills.append(sk)
        elif e.get("type") == "user":
            for c in e["message"].get("content") or []:
                if c.get("type") != "tool_result":
                    continue
                info = pending.pop(c.get("tool_use_id"), None)
                if info is None:
                    continue
                text = result_text(c)
                failed = bool(c.get("is_error"))
                payload = resource_json(text)
                if info["tool"] == "execute_query":
                    if failed or payload is None:
                        n_err += 1
                    calls.append({**info, "error": text[:300] if failed else None,
                                  "rankedSummary": None})
                else:
                    if failed:
                        # The call errored (an answerer that left out `scopes`
                        # gets an MCP validation error). That is no ranking at
                        # all, not a ranking of zero: recorded like a spilled
                        # file that cannot be read, with no summary, so the
                        # retrieval score never counts it as a search that
                        # found nothing.
                        calls.append({**info, "error": text[:300],
                                      "retrieval_mode":
                                          (payload or {}).get("retrieval"),
                                      "rankedSummary": None})
                        continue
                    # The host may have spilled the body to a file. Read it
                    # back rather than scoring the notice as an empty response.
                    if payload is None:
                        payload = offloaded_json(text)
                    if c.get("unmeasured") or (
                            payload is None and saved_result(text)[0] is not None):
                        # Named a file we could not read (a rebuild after the
                        # CLI's temporary file is gone), or a logged call whose
                        # response no log held. Record NO summary
                        # rather than an empty one: unmeasured is the truth,
                        # and a zero here is a miss the run did not observe.
                        calls.append({**info,
                                      "error": text[:300] if failed else None,
                                      "rankedSummary": None})
                        continue
                    ids = entity_ids(payload or {})
                    # Which retriever answered, from the response that answered
                    # it: "semantic", "indexing" or "error" when a provider is
                    # configured, and absent on a server with no provider (lexical).
                    # Local retrieval is lexical without an embedding key, which reads as a model regression when two
                    # runs are compared across it, so a run that cannot say
                    # which retriever it used cannot anchor a comparison.
                    calls.append({**info, "error": text[:300] if failed else None,
                                  "retrieval_mode": (payload or {}).get("retrieval"),
                                  **retrieval_models(payload),
                                  "rankedSummary": {
                                      "entityIds": ids,
                                      # `hits` carries each entity's position
                                      # and the targets that matched. On a
                                      # current Publisher the response order
                                      # is the ranking (sources best first,
                                      # each card's entities best first) and
                                      # no `relevance` is sent; an older
                                      # server sorted by `relevance` and then
                                      # bucketed into cards, so read its
                                      # `relevance` instead.
                                      "hits": entity_hits(payload or {}),
                                      "resultCount": len(ids),
                                      # identifiers named in the returned
                                      # sources' docs: an entity there has
                                      # reached the answerer without being
                                      # a ranked entity (score_retrieval)
                                      "docTokens": doc_tokens(payload or {})}})

    res = next((e for e in reversed(events) if e.get("type") == "result"), {})
    usage = res.get("usage") or {}
    text = "\n\n".join(answer).strip()
    (d / "answer.md").write_text(text)

    final_query, final_source, final_path = pick_final_query(
        queries, calls, text)
    final_givens = _givens_of(final_query, [
        c for c in calls if c.get("tool") == "execute_query" and c.get("query")
    ]) if final_query else None
    queried = queried_packages(calls)

    return {
        "qid": qid,
        "submitted": bool(queries),
        # Every query it ran, in order. Taking only the last one mis-scored a
        # correct answer: the answerer computed the result, then ran a small
        # follow-up probe to sanity-check the date range, and the judge -- told
        # the answer must be supported by the final query -- graded the probe.
        "queries": queries,
        # The givens each entry of `queries` was sent with, index for index.
        "query_givens": query_givens,
        # The model file each entry of `queries` was sent with, index for index.
        "query_model_paths": query_model_paths,
        "final_query": final_query,
        "final_query_source": final_source,
        "final_model_path": final_path,
        "final_givens": final_givens,
        "queried_packages": queried,
        "answer_text": text,
        "n_get_context": n_get,
        "n_execute": n_exec,
        "n_execute_errors": n_err,
        "host_tool_uses": host_tools,
        "skills_invoked": sorted(set(used_skills)),
        "mcp_tool_uses": n_get + n_exec,
        **usage_fields(usage),
        "cost_usd": (None if res.get("total_cost_usd") is None and not prior_cost
                     else (res.get("total_cost_usd") or 0.0) + prior_cost),
        "num_turns": res.get("num_turns"),
        "wall_seconds": elapsed,
        "error": res.get("subtype") if res.get("is_error") else None,
        "calls": calls,
        # Empty when there was no host log to check, which is NOT the same as
        # a clean one and must not be recorded as one: `contaminated` becomes
        # "unknown" instead, from `host_log` below. Running the checks anyway
        # reported "no init event: cannot verify what the answerer held" as a
        # BREACH, which is the opposite of what it says -- it lands in the
        # contamination histogram beside real ones, voids the verdict with
        # reason `contaminated`, and prints "isolation breached" about a
        # session where nothing was breached and nothing was checked.
        "breaches": ([] if not host_log else
                     isolation_breaches(events, answer_tools(a))
                     + path_breaches(events, a.set_dir, getattr(a, "package", None))
                     + [f"invoked a skill outside the manifest: {sk}"
                        for sk in sorted(set(foreign_skills))]
                     + prior_breached),
        "transcriptPath": str((d / "answerer.jsonl").relative_to(art.parent)),
        # Facts about the SOURCE, not about the agent. Kept apart from
        # `answer_text` and `breaches` because an empty answer and an
        # unrecorded one are different claims, and so are a clean host log and
        # no host log at all.
        "answer_captured": bool(prov.get("answer_captured", True)),
        "host_log": host_log,
    }


def progress_line(i: int, n: int, flag: str, qid: str, att: dict) -> str:
    """One answered case. A rebuilt attempt has no wall time (it is None, not
    missing), so the time is left out rather than printed as `Nones`."""
    secs = att.get("wall_seconds")
    took = f" {secs}s" if secs is not None else ""
    return (f"  [{i}/{n}] {flag} {qid} "
            f"({att.get('n_get_context', 0)}gc/{att.get('n_execute', 0)}eq{took})")


def run_answerer(case: dict[str, Any], a: argparse.Namespace,
                 art: pathlib.Path) -> dict[str, Any]:
    """Answer one case and derive its attempt. The composition of the two above."""
    qid = case["qid"]
    d = art / qid
    d.mkdir(parents=True, exist_ok=True)
    try:
        events, elapsed = capture_answerer(case, a, d)
    except RuntimeError as exc:
        if str(exc) != SERVER_DEAD:
            raise
        return {"qid": qid, "submitted": False, "final_query": None,
                "answer_text": "", "calls": [], "error": SERVER_DEAD,
                "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                "host_tool_uses": 0, "transcriptPath": None,
                "breaches": ["server unreachable before the attempt"]}
    return derive_attempt(events, case, a, art, elapsed)


# ------------------------------------------------------------------ recovery

def voided_reason(att: dict[str, Any]) -> str | None:
    """Why this attempt can carry no verdict, or None when it can.

    The harness-owned exclusions: an answer cut off at the turn cap, one
    whose isolation broke, and one whose answerer errored (run_judge gives it
    no verdict, `environment_failure`). None is evidence about the model,
    which is the only reason answering it again is not answer-shopping. An
    attempt that finished and was judged, however wrong, is never one.
    """
    if att.get("error") == "error_max_turns":
        return "truncated"
    if att.get("breaches"):
        return "contaminated"
    if att.get("error"):
        return "failed"
    return None


def recovery_marker(out: pathlib.Path, qid: str) -> dict[str, Any] | None:
    """What a recovered case's first attempt was, kept beside its transcript."""
    try:
        return json.loads((out / "voided" / qid / "recovered.json").read_text())
    except (OSError, ValueError):
        return None


def recover_voided(cases: list[dict[str, Any]], attempts: dict[str, dict[str, Any]],
                   a: argparse.Namespace, art: pathlib.Path) -> list[str]:
    """Answer each voided case once more, and return the qids answered again.

    A truncated case gets double the turn cap: the cap is a harness setting,
    and the same cap would cut it off at the same place. A contaminated or
    failed case gets the same settings: a server that dropped recovers, and a harness
    fault (a tool the CLI added, a path into the key) breaches again and stays
    voided, which is the right outcome.

    Once per case, ever. The first attempt moves to <run>/voided/<qid>/ with a
    recovered.json naming why and what it cost, so nothing is lost and a case
    that already has one is not tried a third time. It is outside artifacts/
    because a rebuild walks that directory for cases.

    Not when more than half the cases are voided. That is a broken harness, and
    paying for every case again would measure the same fault.
    """
    todo = [(c, voided_reason(attempts[c["qid"]])) for c in cases]
    todo = [(c, why) for c, why in todo
            if why and not (a.out / "voided" / c["qid"]).exists()]
    if not todo:
        return []
    if 2 * len(todo) > len(cases):
        print(f"  ! {len(todo)} of {len(cases)} cases are voided. That is the harness, "
              f"not the cases, so none is answered again. Read the reasons below.",
              flush=True)
        return []
    print(f"recovering {len(todo)} voided case(s), once each", flush=True)

    def again(c: dict[str, Any], why: str) -> dict[str, Any] | None:
        qid, first = c["qid"], attempts[c["qid"]]
        b = copy.copy(a)
        b.rebuild = b.rejudge = False
        if why == "truncated":
            b.max_turns = (a.max_turns or 30) * 2
        kept = a.out / "voided" / qid
        kept.parent.mkdir(parents=True, exist_ok=True)
        if (art / qid).exists():
            shutil.move(str(art / qid), str(kept))
        else:
            kept.mkdir()
        marker = {"reason": why, "cost_usd": first.get("cost_usd"),
                  "num_turns": first.get("num_turns"),
                  "breaches": first.get("breaches") or [],
                  "max_turns": b.max_turns}
        (kept / "recovered.json").write_text(json.dumps(marker, indent=1) + "\n")
        try:
            att = run_answerer(c, b, art)
        except Exception as e:
            att = {"qid": qid, "submitted": False, "final_query": None,
                   "answer_text": "", "calls": [], "error": str(e)[:200],
                   "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                   "host_tool_uses": 0, "transcriptPath": None}
        if not (art / qid / "answerer.jsonl").exists():
            # No answerer ran (the server was down, or the spawn failed), so
            # this was not a second attempt. Put the first one back: it keeps
            # its place in the run, and the case can still be recovered once.
            shutil.rmtree(art / qid, ignore_errors=True)
            (kept / "recovered.json").unlink()
            shutil.move(str(kept), str(art / qid))
            return None
        att["recovered_from"] = marker
        return att

    done = []
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(again, c, why): (c, why) for c, why in todo}
        for f in futures.as_completed(fut):
            c, why = fut[f]
            att = f.result()
            if att is None:
                print(f"  {c['qid']}: was {why}, and no answerer could be started. "
                      f"Left as it was", flush=True)
                continue
            attempts[c["qid"]] = att
            now = voided_reason(att)
            print(f"  {c['qid']}: was {why}, now "
                  f"{now + ' again' if now else 'answered'}", flush=True)
            done.append(c["qid"])
    if (a.out / "voided").is_dir() and not any((a.out / "voided").iterdir()):
        (a.out / "voided").rmdir()
    return sorted(done)


def _answer_of(f: futures.Future, c: dict[str, Any]) -> dict[str, Any]:
    """One answerer's attempt, or an errored attempt when it raised."""
    try:
        return f.result()
    except futures.CancelledError:
        raise
    except Exception as e:
        return {"qid": c["qid"], "submitted": False, "final_query": None,
                "answer_text": "", "calls": [], "error": str(e)[:200],
                "n_get_context": 0, "n_execute": 0, "n_execute_errors": 0,
                "host_tool_uses": 0, "transcriptPath": None}


def answer_all(cases: list[dict[str, Any]], a: argparse.Namespace,
               art: pathlib.Path) -> tuple[dict[str, dict[str, Any]], bool, str | None]:
    """Answer every case, `a.parallel` at a time, stopping early on four
    strikes or the cost cap. Returns the attempts, whether the run aborted, and
    why."""
    attempts: dict[str, dict[str, Any]] = {}
    # Four strikes: four consecutive attempts that errored or found the
    # server dead abort the run instead of spending the rest of the budget
    # on attempts nobody will trust. eval-loop mandates this; the harness
    # had no such check until 2026-09-02.
    strikes, aborted = 0, False
    spent, abort_reason = 0.0, None
    with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        fut = {ex.submit(run_answerer, c, a, art): c for c in cases}
        for i, f in enumerate(futures.as_completed(fut), 1):
            c = fut[f]
            try:
                att = _answer_of(f, c)
            except futures.CancelledError:
                continue
            attempts[c["qid"]] = att
            dead = att.get("error") == "server_dead" or any(
                "mcp server" in b or "unreachable" in b for b in att.get("breaches") or [])
            strikes = strikes + 1 if (att.get("error") or dead) else 0
            flag = "!" if att.get("error") else ("." if att["submitted"] else "?")
            print(progress_line(i, len(cases), flag, c["qid"], att), flush=True)
            spent += att.get("cost_usd") or 0
            if strikes >= 4 and not aborted:
                aborted, abort_reason = True, "four_strikes"
                ex.shutdown(wait=False, cancel_futures=True)
                print("  !! four consecutive failed or dead attempts -- aborting "
                      "the run; the remaining cases were not attempted",
                      flush=True)
                break
            if over_cost_cap(spent, a.max_cost_usd, i, len(cases)) and not aborted:
                aborted, abort_reason = True, "max_cost"
                ex.shutdown(wait=False, cancel_futures=True)
                print(f"  !! answerers have cost ${spent:.2f}, at or over "
                      f"--max-cost-usd {a.max_cost_usd:g}, with {len(cases) - i} "
                      f"case(s) not finished -- aborting the run; no more are "
                      f"started", flush=True)
                break
    # Leaving the `with` waited for the answerers already running when the run
    # aborted. They finished and were paid for, so they are kept: dropped,
    # their cost never reached `answererCostUsd`, which a budget reads.
    for f, c in fut.items():
        if c["qid"] not in attempts and f.done() and not f.cancelled():
            attempts[c["qid"]] = _answer_of(f, c)
    return attempts, aborted, abort_reason


def over_cost_cap(spent: float, cap: float | None, done: int, total: int) -> bool:
    """Has the run spent its cap with cases still to answer?

    Not once the last case is in: there is nothing left to stop, and aborting
    a run that finished would throw its number away for nothing.
    """
    return cap is not None and spent >= cap and done < total


def may_leave_out(still: list[str], recovered: list[str], n_cases: int) -> bool:
    """May the cases still voided be left out of the rate, and the run recorded?

    Only when every one of them has had its second attempt, and at most half
    the cases are voided. More than half is the harness, and has no number.
    Read off the attempts, not off `--recover`, so a later `--rebuild` or
    `--rejudge` of a recovered run reaches the same answer without the flag.
    """
    return bool(still and 2 * len(still) <= n_cases
                and all(q in recovered for q in still))


def run_status(aborted: bool, moved: Any, still: list[str], left_out: bool,
               judge_errors: list[str] = (), n_cases: int = 0) -> str:
    """`complete`, `incomplete` or `aborted`, for run.json.

    A run whose voided cases each had a second attempt is `complete` with
    those cases named: its rate is over the cases that have a verdict, and a
    comparison sets the named ones aside (flip_table reads both lists).
    Leaving it `incomplete` meant one case that would not finish stopped the
    record moving for good.

    A case the judge could not judge (`judge_errors`) has no verdict either,
    so it counts with the voided cases: when they are more than half the
    cases, the run is `incomplete`. A run whose every judgement failed is
    otherwise "complete" with a rate of 0 of 0.

    The rule has no minimum case count on purpose. A small run is where one
    failed judgement takes all the evidence: a one-case rerun with its one
    judgement failed has no verdict, and calling it complete would pass a
    0 of 0 to whoever reads it. Improve mode runs such a rerun once more
    instead, and records the edit as inconclusive when it fails again.
    """
    if aborted:
        return "aborted"
    if moved or (still and not left_out):
        return "incomplete"
    if judge_errors and 2 * (len(still) + len(judge_errors)) > n_cases:
        return "incomplete"
    return "complete"


JUDGE_PROMPT = """/eval-judge

Follow `skill:eval-judge`. It defines every verdict, the anchors,
the output shape and the `gold_status` judgement. Read it before you
emit anything; reach for the other skills in your workspace if a
Malloy query needs understanding.

---

You are judging ONE attempt. Return ONLY a JSON object, no prose around it,
with the keys in exactly this order:

{{"why": "one or two sentences of reasoning",
  "verdict": "match|near_match|no_match|needs_human",
  "confidence": 1-10, "column_pairing": null,
  "gold_status": "verified|verified_benign|suspect|verified_wrong",
  "gold_note": null, "depends_on": [], "model_gap": []}}

`depends_on` lists the numbers of the EARLIER MESSAGES below that the question
cannot be understood without, directly or through another earlier message.
`[]` when it stands alone, or when there are no earlier messages.

`model_gap` lists each term the answer depended on that the model does not
define, or defines in competing versions, named in a few words ("summer, on
orders"). Never a value from the golden. `[]` when there is none.

`why` comes first because the verdict must follow from the reasoning. Before you
emit `verdict`, re-read what you wrote in `why`: if it says the value and the
filter agree with the golden, the verdict is `match`, not `no_match`.

`gold_status` is a SEPARATE judgement from the verdict, and it does not soften
it: score against the golden as written, then say whether you believe the golden.
It is `verified` unless you can point at something specific, and `gold_note` has
to be concrete enough for someone else to check.

QUESTION: {question}
{conversation}
GOLDEN ({kind}): {golden}

CASE RUBRIC: {rubric_note}

MUST NOT USE (the readings this golden rejects; a script has already vetoed the
field names it can check by itself, so these are the ones only you can apply):
{must_not_use}

THE ANSWER UNDER JUDGEMENT:
{answer}

QUERIES THE ANSWERER RAN, in order:
{query}

RE-EXECUTED RESULT of the answerer's final query, run against the same model it
queried:
{prediction}

MODEL THE ANSWERER QUERIED (source, including docs):
{model}

The queries and the re-executed rows are how you VERIFY the answer; they are not
a bar the answer has to clear.

- Where the re-executed rows and the answer's prose disagree about a number, the
  ROWS are the prediction. Prose is a report of them, and reports drift.
- An answerer that reads a value out of returned rows, or computes one from them
  (a running total, a ratio, a month-over-month change), has answered
  legitimately. Deriving in your head is not a defect and is not by itself
  grounds for no_match. Do not require that a single query return the stated
  figure, and do not penalise an answer for the number of queries it took.
- Whether the answer must SAY that it derived the metric is the case rubric's
  call, not yours. Apply that only where the rubric asks for it.
- Where the CASE RUBRIC quotes a figure that the GOLDEN contradicts, the GOLDEN
  is the key and the rubric's figure is stale prose. Goldens get re-derived;
  the sentences around them do not always follow. Score against the golden, and
  say in `why` that the rubric disagreed with it. Measured: an answer holding
  the golden's own two figures was failed against a rubric that still carried
  the figures from the morning before.
- The model source is there so you can check the rubric against it. A rubric is
  a claim about the model written at some past moment; where it asserts a
  definition the model contradicts, the model is what the answerer actually had.
  Say so in `why` rather than failing an answer that matches the model."""


# Phrases that only appear when the judge has talked itself into agreeing with
# the answer. If one shows up under a no_match, the verdict contradicts its own
# reasoning and is not safe to count either way.
AGREEMENT = (
    r"matching the golden exactly",
    r"matches the golden exactly",
    r"exactly matches the golden",
    r"agrees with the golden exactly",
    r"identical to the golden",
    r"correct filter and value",
)


def queried_packages(calls: list[dict[str, Any]]) -> list[str]:
    """`environment/package@version` for each package an attempt's ANSWERED
    queries ran against, in first-use order.

    A call that named no version is written without `@`: it ran against
    whatever the workspace pinned at that moment, and the call does not say
    which. A failed call is left out, because it measured nothing there.
    """
    out: list[str] = []
    for c in calls:
        if c.get("tool") != "execute_query" or c.get("error") \
                or not c.get("package"):
            continue
        name = (f"{c['environment']}/" if c.get("environment") else "") \
            + c["package"] + (f"@{c['version']}" if c.get("version") else "")
        if name not in out:
            out.append(name)
    return out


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


def contradicts(reason: str, verdict: str | None) -> bool:
    if verdict != "no_match" or not reason:
        return False
    low = reason.lower()
    return any(re.search(p, low) for p in AGREEMENT) and \
        not re.search(r"\b(but|however|except|although)\b", low)


def verdict_object(text: str) -> dict[str, Any] | None:
    """The judge's verdict object, from a reply that may hold other braces.

    `re.search(r"\\{.*\\}", re.S)` spans from the FIRST brace in the whole
    document to the last, so a judge that quotes a Malloy snippet before its
    verdict hands `json.loads` a blob starting mid-query. Reproduced: a reply
    opening with a fenced `run: orders -> { aggregate: n is count() }` and
    closing with a perfectly good verdict object parsed as `judge_unparseable`,
    and the case left every bucket -- including the denominator the pass rate
    is printed over.

    The scan itself is `check_coverage.json_objects`, which already solved this
    for the coverage judge and says so in the same words. Reading every object
    and choosing here is the whole of what this adds: LAST rather than first,
    because the judge is told to end with the object and prose reasoning toward
    it may quote a fragment on the way. Writing a second scanner is what the
    `where_to_fix` rename spent four commits undoing -- two copies of one
    parser drift, and the one that drifts is the one nobody is looking at.
    """
    for v in reversed(json_objects(text)):
        if "verdict" in v:
            return v
    return None


def parse_verdict(text: str) -> dict[str, Any]:
    v = verdict_object(text)
    if v is None:
        return {"verdict": None, "reason": "judge_unparseable", "confidence": None}
    verdict, conf = v.get("verdict"), v.get("confidence")
    raw = verdict if verdict in ("match", "near_match", "no_match", "needs_human") else None
    reason = v.get("why", "")
    if isinstance(conf, int) and conf <= 5:
        verdict = "needs_human"
    # Against the raw verdict for the vote, and against the verdict after the
    # confidence floor for this vote's own answer, as before votes existed.
    contradicted = contradicts(reason, raw)
    if contradicts(reason, verdict):
        # Observed at confidence 9: "the answer's final query does apply
        # where: status = 'Complete' and reports 11865343.56, matching the
        # golden exactly with the correct filter and value" -> no_match. A
        # verdict its own reasoning refutes must not be counted as a failure;
        # doing so invents work for whoever is told to fix it.
        verdict = "needs_human"
        reason = f"[verdict contradicted its own reasoning] {reason}"
    # Only the four defined values survive. A judge inventing a fifth would
    # otherwise write it straight into the ledger and nothing downstream would
    # match on it.
    gs = v.get("gold_status")
    if gs not in ("verified", "verified_benign", "suspect", "verified_wrong"):
        gs = None
    dep = v.get("depends_on")
    dep = sorted({d for d in dep if isinstance(d, int) and d > 0}) if isinstance(dep, list) else []
    gaps = model_gaps(v.get("model_gap"))
    # `raw_verdict` and `contradicted` are for `tally_votes` only and never
    # reach the ledger (VOTE_ONLY_KEYS).
    return {"verdict": verdict, "reason": reason, "confidence": conf,
            "raw_verdict": raw, "contradicted": contradicted,
            "column_pairing": v.get("column_pairing"),
            "gold_status": gs, "gold_note": v.get("gold_note"),
            **({"depends_on": dep} if dep else {}),
            **({"model_gap": gaps} if gaps else {})}


# A gap names a term, never a value: diagnose files it as an issue the
# conductor reads, and the conductor never reads a key. So short strings only,
# and a few of them.
MODEL_GAP_MAX, MODEL_GAP_CHARS = 5, 80


def model_gaps(raw: Any) -> list[str]:
    """The judge's `model_gap` list, kept to a few short, distinct strings."""
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    for g in raw:
        if isinstance(g, str) and g.strip() and g.strip()[:MODEL_GAP_CHARS] not in out:
            out.append(g.strip()[:MODEL_GAP_CHARS])
    return out[:MODEL_GAP_MAX]


def void_contaminated(verdict: dict[str, Any],
                      breaches: list[str] | None) -> dict[str, Any]:
    """Null a verdict whose attempt breached isolation, and SAY SO.

    Mutates and returns the verdict, the way the `mustNotUse` veto beside it
    does, so the run summary and the retrieval attribution see what a reader of
    `events.jsonl` sees.

    The nulling itself is old and correct: an answer that may not have come
    through the model under test is not evidence about that model. What was
    missing is the word for it. A voided verdict kept the judge's `reason` and
    `confidence` beside `verdict: null`, which is indistinguishable from the
    field being DROPPED -- and a real run report drew exactly that conclusion,
    recovering nine "lost" verdicts by re-parsing the stored judge replies and
    filing the ledger's write path as buggy. Every one of the nine had been
    voided deliberately.

    `reference/ledger-schema.md` has documented `reason: contaminated` for this
    case all along, so this is the code keeping the schema's promise.
    """
    if not breaches:
        return verdict
    # `setdefault`, because the veto may have written it already: there it
    # holds what the JUDGE said, and that is the one worth keeping. Overwriting
    # would store the veto's own `no_match` and lose the judge's read.
    verdict.setdefault("judge_verdict", verdict.get("verdict"))
    verdict["verdict"] = None
    verdict["reason"] = "contaminated"
    return verdict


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


def judge_unusable(events: list[dict[str, Any]], text: str) -> bool:
    """Retry the judge when what came back cannot be scored with.

    `no_text` caught a judge that emitted nothing. It did not catch the more
    common miss: a judge that emitted PROSE where a JSON object was asked for.
    That parses to `judge_unparseable`, carries no verdict, and the case then
    counts in none of match, no_match, near_match or needs_human -- so it
    leaves the denominator without appearing anywhere, and the printed pass
    rate is over a set the run never says it shrank. Two cases went that way in
    one hosted run.

    Retrying is safe HERE and nowhere else. The judge is instrumentation: its
    output is a reading of the attempt, not a sample of behaviour, so a second
    reading of the same fixed attempt costs a judge call and biases nothing.
    The answerer is the opposite, which is why `no_events` stays its default --
    re-rolling a bad answer would put a second sample where the run records
    one.

    Reuses `parse_verdict` rather than re-deciding what parseable means; a
    second definition here would drift from the one that scores.
    """
    return no_text(events, text) or (
        parse_verdict(text).get("reason") == "judge_unparseable")


def platform_reexec(publisher: str | None) -> bool:
    """Whether a platform run re-executes predictions through a hosted data plane.

    A hosted data plane serves the same REST query API as a local Publisher,
    behind a login. With its https base passed as --publisher and a token in
    EVAL_PUBLISHER_TOKEN, the judge grades the rows a user would see in the
    product instead of the answer's prose about them. Without either, a
    platform run keeps the old behaviour: no re-execution.
    """
    return bool(os.environ.get("EVAL_PUBLISHER_TOKEN") and publisher
                and publisher.startswith("https://"))


def prediction_for(case: dict[str, Any], att: dict[str, Any],
                   a: argparse.Namespace, art: pathlib.Path,
                   reexec: bool) -> str:
    """Re-execute the answerer's final query so the judge sees rows, not prose.

    Cached per attempt: a re-judge must not depend on the server still being up,
    and re-running the same query for every rubric iteration is waste.

    Keyed on the QUERY, not on the qid alone. `--rebuild` re-derives
    `final_query` from the saved transcript, so a fix to the derivation is
    precisely a change that makes a recorded attempt's query go from null to a
    real one -- the named-view capture is that fix. Keyed on the qid, the old
    file won: the judge was handed "the answerer ran no query" for an attempt
    that now has one, and graded prose. A cache that cannot say which query it
    holds is not a cache of that query.
    """
    q = att.get("final_query")
    # Records made before givens were captured have none; they re-run as before.
    givens = as_givens(att.get("final_givens"))
    cache = art / case["qid"] / "prediction.json"
    if cache.exists():
        c = json.loads(cache.read_text())
        # A file written before this key existed has no `query`, so it is not
        # reusable for any query: re-execute rather than trust it.
        # `givens` is part of the key for the same reason: rows cached from an
        # unscoped run are not the rows of the scoped query.
        if ("query" in c and c.get("query") == q
                and (c.get("givens") or None) == givens):
            return c.get("rendered") or "(no prediction)"

    rows: Any = None
    err: Any = None
    cut: int | None = None
    if not q:
        rendered = "(the answerer ran no query, so there is nothing to re-execute)"
    elif not reexec:
        # Rows from a model other than the one that produced the answer are worse
        # than no rows: they look authoritative and describe a different world.
        rendered = ("(not re-executed: the server is not serving the model this "
                    "run was answered against. Judge from the answer and the "
                    "queries, and lower your confidence accordingly.)")
    else:
        # The answerer's own modelPath first: its query was written against
        # that file. Then the case's, then the run default.
        mp = (att.get("final_model_path") or case.get("modelPath")
              or a.model_path)
        # A platform run pins one published version; without it the REST API
        # answers from the latest, which can be a different model.
        version = a.target_version if getattr(a, "target", None) == "platform" else None
        rows, err, cut = try_query_cut(a.publisher, a.environment, a.package, mp, q,
                                       givens=givens, version=version)
        # A result the server's default row limit cut off still ran: the
        # judge reads its first rows, told they are not all of them.
        rendered = (f"(re-execution failed: {err})" if err
                    else cut_said(cut) + "\n" + format_rows(rows) if cut is not None
                    else format_rows(rows))
        # A user sees every result table the agent produced, not just the last.
        # Re-run the agent's other distinct queries (most recent first, up to
        # 5) so a multi-part answer is graded on all of its tables.
        # One query text run under two different givens is two result tables,
        # so the key is the text AND its givens.
        def _key(text: str, g: dict[str, Any] | None) -> tuple[str, str]:
            return text, json.dumps(g or None, sort_keys=True, default=str)
        others, seen = [], {_key(q, givens)}
        qs = att.get("queries") or []
        qg = att.get("query_givens") or [None] * len(qs)
        qm = att.get("query_model_paths") or [None] * len(qs)
        for oq, og, om in reversed(list(zip(qs, qg, qm))):
            og = as_givens(og)
            if oq and _key(oq, og) not in seen:
                seen.add(_key(oq, og))
                others.append((oq, og, om or case.get("modelPath") or a.model_path))
            if len(others) >= 5:
                break
        if others:
            parts = ["FINAL QUERY RESULT:", rendered]
            for i, (oq, og, om) in enumerate(others, 1):
                orows, oerr, ocut = try_query_cut(a.publisher, a.environment,
                                                  a.package, om, oq, givens=og,
                                                  version=version)
                parts += ["", f"EARLIER QUERY {i} (the agent also ran):", oq,
                          f"(re-execution failed: {oerr})" if oerr
                          else (cut_said(ocut) + "\n" if ocut is not None else "")
                          + format_rows(orows, limit=30)]
            rendered = "\n".join(parts)
    cache.parent.mkdir(parents=True, exist_ok=True)
    # The rows themselves too, capped, for `code_score`: the rendering is for
    # the judge and may be cut, and the code scorer needs the values. Not the
    # rows of a cut result: a score over rows nobody saw would be a guess.
    raw = rows if (not err and cut is None and isinstance(rows, list)) else None
    cache.write_text(json.dumps(
        {"query": q, "givens": givens, "rendered": rendered,
         # Whether the FINAL query's replay failed, kept apart from the
         # rendering: with earlier queries appended, the rendering starts with
         # a heading, not the failure notice the summary used to look for.
         "finalFailed": bool(q and reexec and err),
         **({"rows": raw[:CODE_SCORE_MAX_ROWS]} if raw is not None else {})},
        indent=2, default=str))
    return rendered


def predicted_rows(case: dict[str, Any], att: dict[str, Any],
                   art: pathlib.Path) -> list[dict[str, Any]] | None:
    """The re-executed rows `prediction_for` cached for this attempt's final
    query, or None when it cached none (no query, not re-executed, failed, or
    a cache written before rows were kept)."""
    cache = art / case["qid"] / "prediction.json"
    try:
        c = json.loads(cache.read_text())
    except (OSError, ValueError):
        return None
    if c.get("query") != att.get("final_query") \
            or (c.get("givens") or None) != as_givens(att.get("final_givens")):
        return None
    rows = c.get("rows")
    return rows if isinstance(rows, list) else None


_MODEL_SRC_CACHE: dict[str, str] = {}


def case_model_src(a, case: dict[str, Any], default: str) -> str:
    """The model file THIS case's entities live in.

    A package holds many model files and a source does not resolve outside the
    one that declares it. Handing every judge the run's single --model-path
    makes it report a perfectly good golden as `suspect` ("no such field in the
    model") whenever the case belongs to another file.
    """
    mp = case.get("modelPath")
    if not mp or mp == a.model_path:
        return default
    if mp not in _MODEL_SRC_CACHE:
        served = served_model_path(a.publisher, a.environment, a.package, mp)
        _MODEL_SRC_CACHE[mp] = served.read_text() if served else default
    return _MODEL_SRC_CACHE[mp]


# The statuses a set may stamp on a golden (eval-import's `STATUSES`). Only
# `verified` is an answer key; the other three each say, in their own way, that
# nobody has established what the right answer is.
# `needs_review`: a key whose two derivations disagreed on the truth model, or
# that no truth model checked; a person's accepting review makes it verified
# (eval-loop's set_store.py). Until then it is not scored.
GOLDEN_UNSCORABLE = ("provisional", "invalid", "ambiguous", "needs_review")

# What `gold_status` is documented to hold (ledger-schema.md). The case file's
# `golden.status` is a DIFFERENT vocabulary that happens to share two values;
# only the shared ones may travel into this field.
JUDGE_GOLD_STATUS = ("verified", "verified_benign", "suspect", "verified_wrong")


def golden_refusal(golden: dict[str, Any] | None) -> str | None:
    """The reason a verdict cannot be issued against this answer key, if any.

    `skill:eval-answer` has always said a verdict is withheld "when the golden
    is missing, provisional, invalid, or ambiguous". Only the attempt half of
    that sentence was implemented: `golden.status` was read in exactly one
    place and assigned into a COPY of the verdict, so the case file's standing
    status never reached the aggregate. A key the set itself marks
    `verified_wrong` was excluded only when the judge independently said so,
    and a `provisional` one was scored in full and printed as a rate.

    That matters most now that `skill:eval-import` writes `provisional` on
    every imported golden and enforces it on write: the importer manufactures
    exactly the sets this would have scored and published a number for.

    A golden with NO status is unguarded, not unscorable. Existing sets do not
    all stamp one, and refusing them would zero the pass rate of every set that
    predates the field -- the same trap the questionSha prefix comparison
    avoids. A golden holding no value is not refused either: that is how an
    unanswerable case is written, and a `criteria` golden has clauses instead
    of a value.
    """
    if not golden:
        return "golden_missing"
    status = golden.get("status")
    if status in GOLDEN_UNSCORABLE:
        return f"golden_{status}"
    if status == "verified_wrong":
        # Kept separate from the three above: this one is a key the set has
        # established IS wrong, and `wrong_gold` drops it from the aggregates
        # entirely rather than counting it as undecided.
        return "golden_verified_wrong"
    return None


def skip_unscorable(cases: list[dict[str, Any]]
                    ) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """(the cases to answer, {qid: why} for the ones left out).

    A case whose key cannot be scored takes no verdict whatever the answer
    says, so answering it spends an answerer for nothing: one such question
    was answered 13 times in a night. Why is `golden_refusal`'s word:
    `golden_missing`, `golden_provisional`, `golden_needs_review`, ...

    When EVERY case is unscorable none is left out. That is a set being
    bootstrapped, which a run may answer to help derive its keys, or one
    `unscorable_preflight` warns about; it is not a run with a few gaps.
    """
    why_not = {c["qid"]: golden_refusal(c.get("golden")) for c in cases}
    unscorable = {q: why for q, why in why_not.items() if why}
    if not unscorable or len(unscorable) == len(cases):
        return cases, {}
    return [c for c in cases if c["qid"] not in unscorable], unscorable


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


def golden_for_judge(golden: dict[str, Any] | None,
                     set_dir: pathlib.Path | None = None,
                     qid: str = "?") -> str:
    """The GOLDEN line of the judge prompt, rendered BY KIND.

    A golden holds its key in a different place depending on its kind, and one
    renderer read `value` for all of them: anything without a value printed as
    "(unanswerable: the model cannot answer this)". A `criteria` golden has no
    value BY DESIGN -- its clauses are the key -- so the judge was handed
    `GOLDEN (criteria): (unanswerable ...)`, which is a contradiction, and a
    judge called it on cq-28 rather than scoring the case.

    That is the opposite of what `skill:eval-judge` tells the judge to do with
    one: "Grade the clauses and nothing else. Do not manufacture a figure to
    check the answer against, and do not read the absence of a value as a
    missing golden: a `criteria` golden is complete."

    The four kinds and where each keeps its key (reference/case-format.md, and
    `verify_goldens.check_value`, which dispatches the same way for the same
    reason):

      scalar        golden.value, a dict
      rows          golden.value, a list, or the CSV golden.path names
      criteria      golden.rubric -- no value, ever
      unanswerable  nothing; the pass is a refusal

    An explicit `value: null` on a value-holding kind is NOT an oversight: it
    is how the ecommerce set's refusal cases say there is no number
    (`import_cases.holds_value`), so it renders as the refusal text. A golden
    with no kind at all keeps the old behaviour, so sets that predate the field
    read exactly as they did.
    """
    g = golden or {}
    kind = g.get("kind")
    if kind == "criteria":
        # Pointed at, not duplicated: the clauses are already rendered below as
        # CASE RUBRIC, and printing them twice invites a judge to read the two
        # slots as two separate requirements.
        return ("(criteria: this golden holds no value by design. The CASE "
                "RUBRIC below IS the key -- grade its clauses, and do not look "
                "for a number to contain.)")
    if kind == "unanswerable":
        return "(unanswerable: the model cannot answer this)"
    value = g.get("value")
    if value is not None:
        return json.dumps(value)
    if kind == "rows" and g.get("path"):
        # Rows kept in a file beside the set. Read here, and raised rather than
        # swallowed: "(unanswerable)" for a key that exists makes the judge
        # mark a correct answer as one that should have declined.
        rows = golden_rows.load_rows(g, set_dir, qid)
        if rows is not None:
            return golden_rows.render(rows)
    return "(unanswerable: the model cannot answer this)"


def unscorable_preflight(cases: list[dict[str, Any]], set_name: str
                         ) -> tuple[list[str], list[str], str | None]:
    """(unscorable qids, of those the ones with no golden, warning or None).

    A case with NO golden is not the same as a case whose key nobody has
    derived, and only one of them makes a run pointless.

    `skill:eval-import` is explicit that a question with no golden is a case and
    not a reject: such a set "already measures whether the model can express an
    answer at all, and the answers it produces are what the keys get derived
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
        f"every one of the {len(cases)} goldens in {set_name} holds a key "
        "nobody has established (provisional, invalid or ambiguous), so no "
        "case can take a verdict and no answer this run produces can change "
        "that. Three ways forward, and they are different jobs:\n"
        "  - Establish the keys: re-derive them through the truth package and "
        "promote what agrees --\n"
        "      python3 verify_goldens.py --set <set> --publisher <truth> "
        "--promote\n"
        "    (`--refresh` rewrites a drifted VALUE; it does not change a "
        "golden's status.)\n"
        "  - No truth package? Validate the definitions the keys rest on "
        "instead --\n"
        "      python3 verify_definitions.py --model <model> --publisher "
        "<server> --out <ledger>\n"
        "      python3 verify_goldens.py --set <set> --definitions <ledger> "
        "--promote\n"
        "    A golden is trustworthy if it was derived independently OR if "
        "every definition\n"
        "    it tests is validated. Promotion still needs the golden's second "
        "derivation.\n"
        "  - Measure what the model can express at all, which needs no keys "
        "and no answerer --\n"
        "      python3 check_coverage.py --set <set> --model <package>\n"
        "    `skill:eval-import` names this as the honest day-one number for a "
        "set of underived keys.")


def say_unscorable(cases: list[dict[str, Any]], set_name: str
                   ) -> tuple[list[str], list[str]]:
    """unscorable_preflight, with its finding printed as a warning: a run of
    a set whose every key is underived goes ahead, and decides nothing."""
    unscorable, derivable, warning = unscorable_preflight(cases, set_name)
    if warning:
        print(f"  ! warning: {warning}\n  The run goes ahead: its answers and "
              f"transcripts are kept, and no case takes a verdict.")
    return unscorable, derivable


def conversation_for_judge(case: dict[str, Any]) -> str:
    """What came before the question, and what the person said after it.

    A follow-up ("all summers, year over year") means nothing alone, so the
    judge reads the session's earlier user messages, each with a short excerpt
    of the answer it got, never their tool calls. Two sources: a judging set's
    `context.earlierMessages` (every earlier message, up to three; the judge
    says which matter in `depends_on`), and an eval case's
    `context.priorQuestions` (the ones the answerer replayed before this one).
    `context.nextMessage` is what the person said next in production. It is
    evidence (a correction, the question asked again), never the verdict."""
    ctx = case.get("context") or {}
    earlier = ctx.get("earlierMessages") or [
        {"question": q} for q in ctx.get("priorQuestions") or []]
    out = []
    if earlier:
        out.append("\nEARLIER MESSAGES in the same conversation, oldest first:")
        for i, m in enumerate(earlier, 1):
            out.append(f"  {i}. {m.get('question')}")
            if m.get("answer"):
                out.append(f"     (answer excerpt: {m['answer']})")
    if ctx.get("nextMessage"):
        out.append("\nWHAT THE PERSON SAID NEXT (evidence about the answer, not a verdict): "
                   f"{ctx['nextMessage']}")
    return "\n".join(out) + "\n" if out else ""


# The code scorer: a verdict no judge is paid for, on the cases where a script
# can be sure. It only ever says `match`. A key value missing from the rows may
# be a different column layout, so anything short of every value found goes to
# the judge, which is where disagreement belongs.
CODE_SCORE_MAX_ROWS = 500      # rows kept in prediction.json for it
CODE_SCORE_MAX_VALUES = 12     # a key with more numbers than this is the judge's


def _figure_of(n: float) -> "verify_goldens.Figure | None":
    """`n` as a figure specific enough to be a stated result, or None.

    The floor is `verify_goldens.quoted_figures`'s, the one every "does this text
    state that number" check uses: a small count or a year is not specific, and
    finding `12` in some row proves nothing about the answer."""
    text = repr(int(n)) if float(n).is_integer() else repr(n)
    figs = verify_goldens.quoted_figures(text)
    return figs[0] if len(figs) == 1 and figs[0].text == text else None


def code_score(case: dict[str, Any], att: dict[str, Any],
               rows: list[dict[str, Any]] | None,
               set_dir: pathlib.Path | None) -> dict[str, Any] | None:
    """`match` by code, or None for "the judge decides".

    Every condition is one a script can check, and all must hold:

    - the golden is a value (`scalar` or `rows`), verified (the refusals above
      already ran), with at most CODE_SCORE_MAX_VALUES numbers, each specific
      enough to be a stated result (`_figure_of`);
    - the case asks for nothing but the value: no case rubric, or the golden
      opts in with `"scorer": "code"`. A rubric can require a disclosure or a
      reading that only a judge can check, and the run's headline failures
      have turned on exactly that;
    - the attempt's final query was re-executed and its rows hold every key
      value, and the answer's prose states every key value.

    The key's values never go into the reason, so the stored reason carries no
    more of the key than a verdict does.
    """
    g = case.get("golden") or {}
    if g.get("kind") not in ("scalar", "rows") or rows is None:
        return None
    if (g.get("rubric") or "").strip() and g.get("scorer") != "code":
        return None
    try:
        key = golden_rows.key_value(g, set_dir, case["qid"])
    except golden_rows.GoldenRowsError:
        return None
    numbers = verify_goldens.golden_numbers(key)
    if not numbers or len(numbers) > CODE_SCORE_MAX_VALUES:
        return None
    figures = [_figure_of(n) for n in numbers]
    if any(f is None for f in figures):
        return None
    cells = [x for r in rows if isinstance(r, dict) for x in r.values()]
    # The prose at the precision it states ("1.83M" holds 1,830,000 to within
    # 5,000), never looser: the rows already pin the exact value.
    prose = verify_goldens.quoted_figures(att.get("answer_text") or "")
    for n in numbers:
        if not any(verify_goldens.close_enough(n, x, None) for x in cells):
            return None
        if not any(abs(p.value - n) <= p.tol for p in prose):
            return None
    return {"verdict": "match", "confidence": None, "scorer": "code",
            "reason": ("scored by code: the re-executed rows and the answer "
                       "both state every value of the key"),
            "judge_votes": None, "judge_agree": None}


# Judge again when one verdict is not enough to trust, up to JUDGE_VOTES in
# all: when the judge says it is unsure, or when this question's verdict
# differs from the previous run's. Judging every answer three times triples
# the judge's cost for the answers it was sure of; judging only the unsure ones
# misses a sure verdict that flips, which the previous-run comparison catches.
JUDGE_VOTES = 3
# Fields a parsed vote carries for `tally_votes` and nothing else.
VOTE_ONLY_KEYS = ("raw_verdict", "contradicted")
LOW_CONFIDENCE = 7   # a vote at or below this is "unsure" and earns a rejudge


def wants_rejudge(first: dict[str, Any], previous: str | None) -> str | None:
    """Why a first vote needs two more, or None. `previous` is the outcome
    (`flip_table.outcome`) the previous run recorded for this question."""
    conf = first.get("confidence")
    if first.get("raw_verdict") is None:
        return None     # unreadable: nothing to vote on, and retries are run_cli's
    if isinstance(conf, int) and conf <= LOW_CONFIDENCE:
        return "low_confidence"
    if previous is not None and outcome(first.get("raw_verdict")) != previous:
        return "verdict_changed"
    return None


def tally_votes(votes: list[dict[str, Any]]) -> dict[str, Any]:
    """One verdict from several judge votes: the majority's.

    A vote is its raw verdict, the one the judge wrote, except a verdict its own
    reasoning contradicts, which stays `needs_human`. With no majority, or a
    majority whose every vote was at confidence 5 or lower (the floor a single
    vote is held to), the answer is `needs_human`: the judge could not settle
    it, which is judge noise and is reported as such."""
    def vote(v: dict[str, Any]) -> str | None:
        return "needs_human" if v.get("contradicted") else v.get("raw_verdict")
    seen = [vote(v) for v in votes]
    counts: dict[str, int] = {}
    for s in seen:
        counts[s] = counts.get(s, 0) + 1
    best, n = max(counts.items(), key=lambda kv: kv[1])
    agree = len(counts) == 1
    if n * 2 <= len(seen) or best is None:
        out = {**votes[0], "verdict": "needs_human",
               "reason": f"[judge split: {','.join(map(str, seen))}] {votes[0].get('reason') or ''}"[:2000]}
    else:
        pick = next(v for v, s in zip(votes, seen) if s == best)
        low = all(isinstance(v.get("confidence"), int) and v["confidence"] <= 5
                  for v, s in zip(votes, seen) if s == best)
        out = {**pick, "verdict": "needs_human" if low else best}
    out["judge_votes"] = ",".join(str(s) for s in seen)
    out["judge_agree"] = agree
    out["judge_cost_usd"] = sum((v.get("judge_cost_usd") or 0) for v in votes) or None
    return out


def run_judge(case: dict[str, Any], att: dict[str, Any], a: argparse.Namespace,
              art: pathlib.Path, rubric: str, model_src: str,
              reexec: bool) -> dict[str, Any]:
    g = case.get("golden") or {}
    # A truncated attempt is not evidence about the model, so it is never
    # judged -- and this is checked FIRST, ahead of the golden refusal and
    # ahead of the saved-verdict path, so that `--rebuild` over a run made
    # before this existed re-derives the right ledger from its transcripts.
    #
    # The answerer hit `--max-turns` mid-sentence and the CLI returned what it
    # had. Measured on a 29-case customer arm: four attempts ended at exactly
    # 31 turns, and one of them was sent to the judge as the complete answer:
    #
    #   "Good -- `traffic.total_page_views` and `traffic.total_citations` are
    #    proper measures. Let me build the correct monthly trend query."
    #
    # The judge said, correctly, that this "trails off without a conclusion"
    # and scored it `no_match` at confidence 9, where it counted in the pass
    # rate as a wrong answer. The cap is a harness setting; a case cut off by
    # one says nothing about whether the model could answer it, and paying a
    # judge call to be told the text stops mid-sentence buys nothing either.
    # `run_error` carried this fact on the attempt from the start and was read
    # by nothing (`grep -rn run_error` over the six skills returned no prose).
    if att.get("error") == "error_max_turns":
        return {"verdict": None, "reason": "answerer_truncated",
                "confidence": None}

    # Any OTHER harness-level failure, for the same reason and with a separate
    # word. The answerer process errored, found the server dead, or could not
    # be started at all, so whatever text it left is a report about the
    # environment and not an answer about the model.
    #
    # Observed: a run started with a bad `--model` produced four attempts whose
    # text was the CLI's own "model not found" message. Each had
    # `submitted: false` and non-empty prose, so the `not_submitted` gate let
    # them through, the judge scored four `no_match` for $0.29, and the run
    # printed `passed 0 of 4 decided (0%)` about a model no answerer had
    # reached. `run_error` alone cannot be the test: the CLI reported
    # `is_error` with subtype `"success"` on every one of them.
    if att.get("error"):
        return {"verdict": None,
                "reason": f"environment_failure: {att['error']}"[:200],
                "confidence": None}

    # The SOURCE of this attempt could not carry the agent's prose. A
    # transcript rebuilt from a host's request logs holds the tool calls and
    # nothing else, so there is no answer to compare against the golden and
    # there never will be for this attempt -- re-running the judge cannot
    # help. Distinct from `not_submitted`, which says the agent produced
    # nothing: here the agent may have answered perfectly and the logs simply
    # did not record it.
    #
    # Checked BEFORE the golden refusal because it is the more fundamental
    # blocker: establishing the key would not make this attempt judgeable.
    # What such an attempt still supports is retrieval scoring, which reads
    # the tool calls alone and takes a null verdict without complaint
    # (`score_retrieval.UNSCORED`). What it does NOT support is a pass rate.
    if att.get("answer_captured") is False:
        return {"verdict": None, "reason": "no_answer_captured",
                "confidence": None}

    # `not_submitted` means the attempt produced NOTHING to judge: no prose and
    # no query. An attempt with prose and no query is judged, and against a
    # golden that holds a value an answer containing none of it is `no_match`
    # (skill:eval-judge, reference/refusal.md rule 10). Gating on prose alone
    # excused a confident refusal on an answerable case by dropping it out of
    # the pass rate, which is the one thing the answerable-sounds-unanswerable
    # cases exist to measure.
    if not att["answer_text"] and not att.get("submitted"):
        return {"verdict": None, "reason": "not_submitted", "confidence": None}

    # Before the judge is paid for, and before a saved verdict is reused: a
    # verdict against a key nobody has established is not cheaper to keep than
    # to refuse, it is just less honest. `gold_status` carries the set's own
    # word so the summary and the ledger row agree about why.
    refusal = golden_refusal(case.get("golden"))
    if refusal:
        declared = (case.get("golden") or {}).get("status")
        return {"verdict": None, "reason": refusal, "confidence": None,
                # Same rule as the fallback below: the reason already says
                # `golden_provisional`, so the status field stays in its own
                # vocabulary rather than carrying a second one.
                "gold_status": (declared if declared in JUDGE_GOLD_STATUS
                                else None)}

    if a.rebuild and not a.rejudge:
        saved = saved_votes(art / case["qid"])
        if saved:
            return saved[0] if len(saved) == 1 else tally_votes(saved)
        if (art / case["qid"] / "code_score.json").exists():
            return code_score(case, att, predicted_rows(case, att, art), a.set_dir) \
                or {"verdict": None, "reason": "no_saved_verdict", "confidence": None}
        return {"verdict": None, "reason": "no_saved_verdict", "confidence": None}

    # Nothing here is truncated to a length shorter than the thing itself needs.
    # Rubrics were cut at 2000 characters, and because authors write the
    # CORRECT/WRONG part first and the accepted-divergence clauses last, the cut
    # removed the permissive half of four rubrics -- turning a rubric that said
    # "this alternate reading is fine" into one that appeared not to.
    # The code scorer first: the re-execution the judge would be shown anyway
    # runs here, and when a script can be sure of the match no judge is paid.
    if not getattr(a, "no_code_scorer", False):
        prediction_for(case, att, a, art, reexec)
        code = code_score(case, att, predicted_rows(case, att, art), a.set_dir)
        if code:
            (art / case["qid"] / "code_score.json").write_text(json.dumps(
                {k: code[k] for k in ("verdict", "reason")}, indent=2))
            return code

    prompt = JUDGE_PROMPT.format(
        rubric=rubric, question=case["question"], kind=g.get("kind"),
        conversation=conversation_for_judge(case),
        golden=golden_for_judge(g, a.set_dir, case["qid"]),
        rubric_note=(g.get("rubric") or "none"),
        must_not_use=(must_not_use_note(
            must_not_use_check(g.get("mustNotUse"), att.get("final_query")))
            or "(nothing beyond the rubric)"),
        answer=(att["answer_text"] or "(the answerer returned no prose; judge "
                "from the queries and the re-executed rows)"),
        query=queries_for_judge(att),
        prediction=prediction_for(case, att, a, art, reexec),
        model=model_src or "(model source unavailable)")

    # The judge gets a DELIBERATELY NARROWER set than the answerer: enough
    # grain and fan-out knowledge to notice that a golden is wrong, and not the
    # answerer's own playbook. Handing the judge the manifest the answerer ran
    # would make it share the answerer's priors on exactly the questions where
    # independence is the point -- the two already share a model family, and
    # that is one correlation too many.
    if a.judge_skills:
        work = str(build_workspace(a.judge_skills, a.roots, mcp_url=None,
                                   prefix="judge-"))
    else:
        work = tempfile.mkdtemp(prefix="judge-")
    # `judge_unusable` rather than the answerer's `no_events`: a judge that
    # emitted no text, or emitted prose where the JSON object was asked for,
    # carries no verdict and drops the case out of every aggregate -- and out
    # of the denominator the pass rate is printed over. The judge is
    # instrumentation, so a retry can only help; the measurement-integrity
    # argument against retrying applies to the answerer alone.
    # Ten turns. Three was too few once the judge LOADED skill:eval-judge
    # rather than being handed it -- the load costs a turn before it has read a
    # word of the rubric -- and six was still too few on a long rubric.
    # Measured across three consecutive runs of one set, five cases recorded
    # `judge_unparseable` with a `judge.md` containing no `{` at all; one of
    # them is 202 bytes and ends mid-checklist, on the sentence "I have what I
    # need to decide." The judge reasons through its clauses, reaches the point
    # of deciding, and the process ends. A judge is instrumentation, so turns
    # spent there buy measurement rather than the thing being measured.
    def one_vote(n: int) -> dict[str, Any]:
        events = claude(prompt, work, a.judge_model, mcp=None, turns=10,
                        timeout=300, skills=bool(a.judge_skills),
                        retry_when=judge_unusable)
        text = ""
        for e in events:
            if e.get("type") == "assistant":
                for c in e["message"].get("content") or []:
                    if c.get("type") == "text":
                        text += c["text"]
        (art / case["qid"] / vote_file(n)).write_text(text)
        res = next((e for e in reversed(events) if e.get("type") == "result"), {})
        return {**parse_verdict(text), "judge_cost_usd": res.get("total_cost_usd")}

    try:
        for stale in range(2, JUDGE_VOTES + 1):
            (art / case["qid"] / vote_file(stale)).unlink(missing_ok=True)
        first = one_vote(1)
        why = None if getattr(a, "judge_once", False) else wants_rejudge(
            first, (getattr(a, "previous_outcomes", None) or {}).get(case["qid"]))
        if not why:
            return {**first, "scorer": "llm",
                    "judge_votes": first.get("raw_verdict"), "judge_agree": None}
        votes = [first] + [one_vote(n) for n in range(2, JUDGE_VOTES + 1)]
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return {**tally_votes(votes), "scorer": "llm", "rejudge_reason": why}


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
    """qid -> the outcome (`flip_table.outcome`) the previous run recorded,
    for questions whose key has not changed since. A verdict against another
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
            if q in rev and r.get("outcome") in ("pass", "fail")
            and (r.get("golden_revision") is None or rev[q] is None
                 or str(r["golden_revision"]) == str(rev[q]))}


def vote_file(n: int) -> str:
    """The judge's reply for vote `n`: `judge.md` for the first, as before
    votes existed, then `judge-2.md`, `judge-3.md`."""
    return "judge.md" if n == 1 else f"judge-{n}.md"


def saved_votes(case_dir: pathlib.Path) -> list[dict[str, Any]]:
    """Every saved judge vote for a case, parsed, first vote first. A rebuild
    reads them back rather than paying the judge again."""
    out = []
    for n in range(1, JUDGE_VOTES + 1):
        f = case_dir / vote_file(n)
        if not f.exists():
            break
        out.append(parse_verdict(f.read_text()))
    if len(out) == 1:
        out[0] = {**out[0], "scorer": "llm", "judge_votes": out[0].get("raw_verdict"),
                  "judge_agree": None}
    elif out:
        out = [{**v, "scorer": "llm"} for v in out]
    return out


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
        contaminated=(bool(att.get("breaches"))
                      if att.get("host_log", True) else "unknown"),
        contamination_reasons=att.get("breaches") or [],
        answer_captured=att.get("answer_captured", True),
        queriedPackages=att.get("queried_packages") or [],
        input_tokens=att.get("input_tokens"),
        output_tokens=att.get("output_tokens"),
        cache_read_tokens=att.get("cache_read_tokens"),
        cache_write_tokens=att.get("cache_write_tokens"),
        cost_usd=att.get("cost_usd"),
        num_turns=att.get("num_turns"),
        wall_seconds=att.get("wall_seconds"),
        answer_text=att.get("answer_text"),
        run_error=att.get("error"),
        # Present only on a case answered a second time: why the first attempt
        # was voided, what it cost, and the turn cap this one ran under.
        **({"recovered_from": att["recovered_from"]} if att.get("recovered_from") else {}),
        transcriptPath=att["transcriptPath"])


def answer_tools(a: argparse.Namespace) -> tuple[str, ...]:
    """What the answerer is granted: the hosted tools, or Publisher's four."""
    if a.target == "platform":
        return tuple(a.hosted_tools)
    return ANSWER_TOOLS + (TOOL_ARM_TOOLS if _tool_arm(a) else ())


def _tool_arm(a: argparse.Namespace) -> bool:
    # getattr: tests build this Namespace by hand.
    return getattr(a, "package_skills", "off") == "tool"


def answer_denied(a: argparse.Namespace) -> tuple[str, ...]:
    if a.target == "platform":
        return ()
    return ANSWER_DENIED + (() if _tool_arm(a) else TOOL_ARM_TOOLS)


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
                    help="skip measuring coverage. The covered? rung goes "
                         "blank and no failure can be attributed to a model "
                         "gap, so a low score cannot be told from an "
                         "unanswerable set")
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--max-turns", type=int, default=30)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--limit", type=int, default=None,
                    help="how many to process; each one spawns a real agent. Omit for no limit. 0 means zero, not unlimited.")
    ap.add_argument("--only", default=None, help="comma-separated qids")
    ap.add_argument("--include-unscorable", action="store_true",
                    help="also answer the cases whose key cannot be scored (no golden, "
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
    ap.add_argument("--recover", action="store_true",
                    help="answer each truncated, contaminated or failed case once more "
                         "(a truncated one at double --max-turns), keeping the "
                         "first attempt under voided/. With --rebuild it "
                         "finishes a run that ended incomplete, in place. A run "
                         "with at most half its cases still voided is then "
                         "recorded, with those cases left out of the score")
    a = ap.parse_args(argv)
    a.rerun_flags = rerun_flags(ap, a)
    cfg = resolve_config(a)
    imply_flags(a)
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
    if not a.rebuild and not a.include_unscorable:
        cases, skipped_unscorable = skip_unscorable(cases)
        if skipped_unscorable:
            by_why: dict[str, int] = {}
            for why in skipped_unscorable.values():
                by_why[why] = by_why.get(why, 0) + 1
            ids = sorted(skipped_unscorable)
            print(f"  skipped {len(ids)} case(s) whose key cannot be scored ("
                  + ", ".join(f"{n} {why.removeprefix('golden_')}" for why, n in sorted(by_why.items()))
                  + f"): {', '.join(ids[:8])}{' ...' if len(ids) > 8 else ''}. "
                  f"{len(cases)} case(s) will be answered. --include-unscorable answers them too.")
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
            for f in r["findings"]:
                if not f.startswith("review "):
                    print(f"    {f}")
            raise SystemExit(
                "the golden check found problems; fix or refresh the goldens "
                "(verify_goldens.py --refresh) or pass --skip-golden-check to "
                "run anyway and have run.json say so")
    elif a.skip_golden_check:
        golden_check = "skipped by --skip-golden-check"
    else:
        print("  ! no truth server for a golden check on a platform target "
              "(--truth-mcp-url for one published on the host, or "
              "--truth-publisher for a local one); goldens are taken as they "
              "stand")

    served_identity = package_identity(a.publisher, a.environment, a.package)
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
        model_src, pinned_sha, served = "", None, None
        # Re-execute through the hosted data plane when it was given explicitly
        # with a token: the judge then grades the rows a user would see, not the
        # answer's prose about them.
        reexec = platform_reexec(a.publisher)
        if reexec:
            print(f"  platform target: re-executing predictions through {a.publisher}")
        else:
            print("  ! platform target: predictions are not re-executed and the "
                  "judge does not see the model source; verdicts rest on the "
                  "answer text and the golden alone")
    else:
        snap = a.out / "model.malloy"
        served = served_model_path(a.publisher, a.environment, a.package,
                                   a.model_path)
        served_sha = sha256(served.read_bytes()) if served else None
        if snap.exists():
            model_src, pinned_sha = snap.read_text(), sha256(snap.read_bytes())
        elif served:
            shutil.copyfile(served, snap)
            model_src, pinned_sha = snap.read_text(), served_sha
        else:
            model_src, pinned_sha = "", None

        reexec = bool(served_sha and pinned_sha and served_sha == pinned_sha)
        if not reexec:
            why = ("the Publisher is serving different bytes than this run is "
                   f"pinned to (served {str(served_sha)[:12]}, pinned "
                   f"{str(pinned_sha)[:12]})"
                   if served_sha and pinned_sha else
                   "the served model could not be located")
            print(f"  ! not re-executing predictions: {why}")

    # Lint the set's expected entities before a dollar is spent: an id the
    # model does not declare is a stale set, not a retrieval miss, and both
    # platform runs of one set carried five of them (the set was written against
    # a later package) which read as misses until someone checked by hand.
    declared = None
    if a.target != "platform" and a.publisher:
        declared, warning = check_findable.current_entities(
            a.publisher, a.environment, a.package)
        if warning:
            print(f"  ! expected entities: {warning}")
    stale, lint = expected_entity_lint(cases, declared, model_src)
    for line in lint:
        print(line)
    if stale is None and a.target == "platform":
        print("  ! expected entities not linted against the model (platform target "
              "serves no model text)")

    # Before a dollar is spent -- but a case with NO golden is not the same as
    # a case whose key nobody has derived, and only one of them makes a run
    # pointless.
    #
    # `skill:eval-import` is explicit that a question with no golden is a case
    # and not a reject: such a set "already measures whether the model can
    # express an answer at all, and the answers it produces are what the keys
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
            "would be shown no key for it:\n  " + "\n  ".join(unreadable))
    if unscorable_goldens:
        print(f"  ! {len(unscorable_goldens)} of {len(cases)} cases will take "
              f"no verdict (no established golden): "
              f"{', '.join(unscorable_goldens[:8])}"
              f"{' ...' if len(unscorable_goldens) > 8 else ''}")
        if derivable:
            print(f"    {len(derivable)} of those have no golden at all, which "
                  f"is what this run is for: their answers are what keys get "
                  f"derived from.")

    golden_check = golden_check_note(golden_check, stale or [],
                                     stale is not None)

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
    (a.out / "run.json").write_text(json.dumps(ledger.run_config(
        retrievalGate=retrieval_gate,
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
        started=ledger.now(),
        judgeVersion=JUDGE_VERSION, rubricSha=RUBRIC_SHA,
        # The prompt the judge is actually SHOWN, hashed. `rubricSha` covers
        # `eval-judge/SKILL.md` -- the doctrine the judge loads -- and not this
        # file's JUDGE_PROMPT, which carries the golden rendering, the evidence
        # blocks and the tie-breaking rules. Two runs whose prompts differed
        # therefore compared as the same judge, which is exactly the blind spot
        # that let a golden-rendering defect run for three arms: every test
        # passed, because the tests covered the code paths and not the text the
        # model sees. Additive, so no run written before this moves a pin.
        judgePromptSha=sha256(JUDGE_PROMPT.encode()),
        datasetVersion=set_meta.get("datasetVersion"),
        # Content hash of the set, beside the human-readable version. A golden
        # repair moves this without anyone remembering to bump anything.
        datasetSha=ledger.dataset_sha(a.set_dir),
        # What the SERVER says it served, taken rather than recomputed.
        # packageSha covers every model path, skill and agent in the package, so
        # an edit to an imported file moves it where a sha of --model-path does not.
        packageSha=served_identity.get("sourceContentSha"),
        servedRevision=served_identity.get("servedRevision"),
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
        predictionsReExecuted=reexec,
        goldenCheck=golden_check,
        # The cases this run did not answer because their key cannot be
        # scored, with why: qid -> golden_<status>.
        skippedUnscorable=skipped_unscorable,
        # The names themselves, not only a count: each one depresses recall on
        # every case that lists it, and a reader of run.json otherwise has no
        # way to tell a stale set from a model that really is missing them.
        # `null` when there was no model text to lint against, which is a
        # different fact from an empty list.
        staleEntityNames=stale,
    ), indent=2))

    if a.rebuild:
        print(f"re-deriving {len(cases)} cases from saved transcripts")
    else:
        print(f"{len(cases)} cases, answerer {a.model}, judge {a.judge_model}, "
              f"{a.parallel} at a time")

    attempts, aborted, abort_reason = answer_all(cases, a, art)
    if aborted:
        cases = [c for c in cases if c["qid"] in attempts]

    recovered = (recover_voided([c for c in cases if rejudge_only is None
                                 or c["qid"] in rejudge_only], attempts, a, art)
                 if a.recover and not aborted else [])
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

    verdicts: dict[str, dict[str, Any]] = {}
    a.previous_outcomes = previous_outcomes(a, cases)
    fresh.previous_outcomes = a.previous_outcomes
    if not a.no_judge:
        print("judging")
        with futures.ThreadPoolExecutor(max_workers=a.parallel) as ex:
            fut = {ex.submit(run_judge, c, attempts[c["qid"]],
                             judge_with(c["qid"]), art, rubric,
                             case_model_src(a, c, model_src), reexec): c
                   for c in cases}
            for i, f in enumerate(futures.as_completed(fut), 1):
                c = fut[f]
                try:
                    verdicts[c["qid"]] = f.result()
                except Exception as e:
                    verdicts[c["qid"]] = {"verdict": None,
                                          "reason": f"judge_error: {e}"[:200],
                                          "confidence": None}
                print(f"  [{i}/{len(cases)}] {c['qid']} "
                      f"{verdicts[c['qid']].get('verdict')}", flush=True)

    for q in reused:
        if q in verdicts and old_judge_cost.get(q) and not verdicts[q].get("judge_cost_usd"):
            verdicts[q]["judge_cost_usd"] = old_judge_cost[q]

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
            # `golden.mustNotUse` names the similar-but-wrong field, and using
            # one is a failure however good the number looks. That is a
            # question about query TEXT, so a script decides it and the judge
            # is never asked (eval-program.md: "a script checks this, not the
            # judge"). Applied to the verdict itself, not only to the ledger
            # row, so the run summary and the retrieval attribution see the
            # same outcome a reader of events.jsonl does. The judge's own
            # verdict is kept beside the override, which keeps a veto auditable
            # and the judge's agreement rate measurable.
            mnu = must_not_use_check((c.get("golden") or {}).get("mustNotUse"),
                                     att.get("final_query"))
            if mnu["hits"] and v.get("verdict") not in (None, "no_match"):
                v["judge_verdict"] = v["verdict"]
                v["reason"] = (f"[must not use: {'; '.join(mnu['hits'])}] "
                               + (v.get("reason") or ""))[:500]
                v["verdict"] = "no_match"
            if mnu["hits"]:
                vetoed.append((qid, mnu["hits"]))

            # The judge's read when it has one, the case's standing status
            # when it does not -- and written into the verdict, the way the
            # `mustNotUse` override above is, so the run summary and the
            # retrieval attribution see the same outcome a reader of
            # events.jsonl does. Assigning it into the `sc` copy meant
            # `wrong_gold` below, which reads `verdicts`, never saw a status
            # the set had declared: a key marked `verified_wrong` in the case
            # file stayed in the aggregates unless the judge said so too.
            #
            # Only a status in the JUDGE's vocabulary falls back, because that
            # is the vocabulary this field is documented in. The case file's
            # own vocabulary overlaps it on `verified` and `verified_wrong`
            # and diverges on `provisional`/`invalid`/`ambiguous`, and letting
            # those through wrote a value into `gold_status` that its schema
            # row does not list and nothing downstream matches on. The refusal
            # reason already carries them, spelled `golden_<status>`.
            if not v.get("gold_status"):
                declared = (c.get("golden") or {}).get("status")
                if declared in JUDGE_GOLD_STATUS:
                    v["gold_status"] = declared
                    v["gold_status_from"] = "set"
            # `gold_status_from` is for this run's own report and is not a
            # ledger field: a score event's schema does not have it.
            # The schema: a score copies the attempt's contamination flag and
            # a contaminated attempt carries no verdict. This was hardcoded
            # "false" until 2026-09-01, so a flagged attempt could still pass.
            #
            # Written into the verdict rather than the `sc` copy, for the same
            # reason gold_status is: the run summary reads `verdicts`, so a
            # nulling that only reached the ledger left a flagged attempt
            # counting as a pass in the printed score. A fully contaminated
            # 33-case run reported `12 of 21 decided (57%)` while every score
            # event in its own ledger carried `verdict: null`.
            tainted = bool(att.get("breaches"))
            void_contaminated(v, att.get("breaches"))
            # `judge_cost_usd` rides onto the event now rather than being
            # stripped with `gold_status_from`. It was collected per case,
            # summed for the run total, and then discarded, so the ledger could
            # say what judging cost in aggregate and never which case was
            # expensive -- and a case that burned its turns without producing a
            # verdict is exactly the one worth finding. `gold_status_from` is
            # still stripped: it is for this run's own report and the score
            # schema has no row for it.
            sc = {k: x for k, x in v.items()
                  if k != "gold_status_from" and k not in VOTE_ONLY_KEYS}
            events.append(ledger.event("score", **base, **sc,
                          judge_version=JUDGE_VERSION,
                          rubric_sha=RUBRIC_SHA,
                          golden_revision=c.get("goldenRevision"),
                          contaminated=bool(tainted),
                          must_not_use_hits=mnu["hits"] or None,
                          artifactPath=f"artifacts/{qid}/judge.md"))

    store_events(a.out / "events.jsonl", events, {c["qid"] for c in cases})

    # near_match is neither a pass nor a fail: see flip_table.py. Reported on
    # its own line, because a set whose near_match count is climbing has rubrics
    # going vague, and folding it into either column hides that.
    # A demonstrably wrong key is not evidence about the model either way, so it
    # leaves the aggregates entirely rather than counting as a failure.
    # The rule lives in one place and three things read it: here, the
    # `counts` column build_run_package.py writes, and the measures in
    # eval_run.malloy that filter on that column. Restated in two of them, it
    # drifted -- this printed 91.67% while the notebook's pass_rate read
    # 92.31% off the same run, with nothing to say which was right.
    wrong_gold = {q for q, v in verdicts.items()
                  if not counts_toward_score(v.get("gold_status"))}
    scored = {q: v for q, v in verdicts.items() if q not in wrong_gold}

    ok = sum(1 for v in scored.values() if v.get("verdict") == "match")
    near = sum(1 for v in scored.values() if v.get("verdict") == "near_match")
    conf = sum(1 for v in scored.values() if v.get("verdict") in
               ("match", "no_match"))
    human = sum(1 for v in scored.values() if v.get("verdict") == "needs_human")
    # A recovered case was paid for twice, and the run spent both.
    cost = sum((a.get("cost_usd") or 0)
               + ((a.get("recovered_from") or {}).get("cost_usd") or 0)
               for a in attempts.values())
    # Printed rather than left in the ledger: a doubted answer key sends the
    # next agent to fix a model that is already right, and the whole point of
    # asking the judge was to catch that before anyone acts on the run.
    doubted = sorted((q, v.get("gold_status"), v.get("gold_status_from") or "judge")
                     for q, v in verdicts.items()
                     if v.get("gold_status") in ("suspect", "verified_wrong"))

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
    # The retrieval split, over the pass rate's own reading of each verdict
    # (a near match is neither), so its counts add up to the `passed` line.
    split = split_counts((r["recall"], verdict_passed(r["verdict"]), r.get("n_found"), r.get("n_required"))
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
    # not be read on has no gold_status either and must not be filtered out by
    # the one thing that would have named it.
    unparseable = sorted(q for q, v in verdicts.items()
                         if v.get("reason") == "judge_unparseable")
    # The two harness-owned exclusions, read off the same dict for the same
    # reason. Both suppress the pass rate; see `summary_lines`.
    truncated = sorted(q for q, v in verdicts.items()
                       if v.get("reason") == "answerer_truncated")
    contaminated = sorted(q for q, v in verdicts.items()
                          if v.get("reason") == "contaminated")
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
    still = truncated + contaminated
    left_out = may_leave_out(still, recovered_all, len(cases))
    # The cases with no verdict because judging them failed: run_status
    # counts them with the voided ones.
    judge_errors = sorted(q for q, v in verdicts.items()
                          if (v.get("reason") or "").startswith("judge_error")
                          or v.get("reason") == "judge_unparseable")

    # Read off the attempts before the summary, which words its warnings by
    # where the answers came from.
    source, tier = run_provenance(attempts.values())
    queried: dict[str, int] = {}
    for att in attempts.values():
        for pkg in att.get("queried_packages") or []:
            queried[pkg] = queried.get(pkg, 0) + 1

    for line in summary_lines(
            out=a.out, set_dir=a.set_dir, events_n=len(events),
            attempted=len(cases), decided=conf, passed=ok, near=near,
            human=human, doubted=doubted, vetoed=vetoed, alt_path=alt,
            unscorable=unscorable, unparseable=unparseable,
            truncated=truncated, contaminated=contaminated, aborted=aborted,
            left_out=left_out, recovered=recovered_all,
            contamination_reasons=contamination_reasons,
            max_turns=a.max_turns, rerun_flags=a.rerun_flags,
            retrieval_mode=mode, tally=tally, rs=rs, evidence=evidence,
            coverage_report=coverage_report, cascade=funnel,
            skill_uses=skill_uses, source=source, queried=queried,
            by_tag=tag_breakdown(cases, scored), split=split,
            answerer_cost=cost, judge_cost=judge_cost,
            targets=score_targets.summarise(score_targets.score(
                events, {c["qid"]: c for c in cases})),
):
        print(line)

    # Recorded, not only printed. The next command is usually diagnose, and a
    # doubted key sends a modelling agent to fix a model that is already right,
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
    if rejudge_only is not None:
        # Narrowed: what the verdicts now standing cost. The named cases'
        # new judging, plus what the old ledger says the others cost.
        carried = sum((old_judge_cost.get(q) or 0) for q in verdicts if q in reused)
        judge_kept, judge_carried = judge_cost + carried, bool(carried)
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
    ledger.update_run(a.out, source=source, sourceTier=tier,
                      answererCostUsd=round(cost, 4),
                      answererCostCopiedFrom=copied_from,
                      judgeCostCopiedFrom=copied_from if judge_carried else None,
                      judgeCostUsd=round(judge_kept, 4),
                      retrievalMode=mode, retrievalCalls=tally,
                      # Counts only: score_retrieval.SPLIT's four groups.
                      retrievalSplit=split,
                      # The models get_context reported. `judgeModel` above
                      # is the eval's own judge, so the retrieval judge is
                      # `retrievalJudgeModel`.
                      **models_of_run(attempts.values()),
                      reExecution=reexecution_summary(
                          art, [c["qid"] for c in cases], judged=judged_qids),
                      # No `gold_note`: the conductor reads run.json, and
                      # the note describes the key.
                      doubtedGoldens=[{"qid": q, "gold_status": st,
                                       "declaredBy": src}
                                      for q, st, src in doubted],
                      truncated=truncated, contaminated=contaminated,
                      recovered=recovered_all,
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
