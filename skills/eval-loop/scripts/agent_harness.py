#!/usr/bin/env python3
"""Spawn one Claude CLI holding real skills and MCP tools. Stdlib only.

Shared by the eval scripts, following the cross-skill import pattern already in
`run_baseline.py` (which imports `mcp_payload` by `sys.path` insert).

WHY SKILLS ARE INSTALLED, NOT PASTED

`skill:eval-judge` is the judge, and it is INSTALLED like any other skill
rather than pasted into the prompt. `eval-diagnose` and `eval-improve` are skills:
they live in `skills/`, they are listed in the manifests, and they refer to each
other as `skill:eval-improve`, `skill:eval-diagnose`. Those references are
meant to RESOLVE. Pasting a skill's text into a prompt leaves every one of
them dangling, and it duplicates doctrine that then drifts from the file
everybody else reads.

So the workspace gets a real `.claude/skills/` and the CLI is told to load it.
Verified 2026-08-30: with `--setting-sources project` an agent asked for the
diagnosis returns all six components in order and answers a
buried-entity question with `LOW-RANK|model`; without the flag the same agent
replies that no skill named eval-diagnose is available. The flag is what does
it, and `--restricted` is its opposite -- it "ignores user, project and local
settings files", so it cannot be combined with skill loading. That is why the
answerer in `run_baseline.py` keeps `--restricted` (it is isolated on purpose,
and it holds no skills) while diagnose and improve do not.

THE CLOSURE

Installing only the named skill is not enough: `eval-improve` says "the issue
this requires" is `skill:eval-diagnose`, and if that is absent the instruction
is a dead end the agent cannot act on. So references are followed transitively.
The graph is cyclic -- eval-diagnose and eval-improve name each other -- hence
the seen-set.

A group's skills only `skill:`-reference inside their own group (enforced by
`packages/skills/src/manifest.spec.ts`), so this closure never leaves the group.
Doctrine from another role -- `malloy-gotchas-modeling` for an improver,
`malloy-analysis` for an answerer -- is supplied by passing that manifest
group's skills in `names`, not by reference-following.

A skill named but not present on disk is reported rather than skipped. Silently
omitting it reproduces the exact failure this module exists to remove.
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
from json_scan import json_objects  # noqa: E402

SKILL_REF = re.compile(r"skill:([a-z0-9][a-z0-9-]*)")

# Never available to a spawned agent, whatever its role. The network tools
# because an eval agent that can reach the network can reach the question's
# answer. Everything after them because a tool the agent has no use for is
# still a turn it can spend reaching for one: `ReportFindings` cost the
# coverage judge its only turn and came back as `error_max_turns` with no text,
# indistinguishable from a rate limit. `Task` is here because a sub-agent it
# spawns is confined by nothing at all.
#
# This list, not a two-name one, is what every spawned agent gets. It used to
# hold only the network pair while `BLOCKED_TOOLS` (below) held the real
# fence, so the answerer was confined and the judge, the clustering agent and
# the improver were not: measured 2026-09-08, the clustering agent was offered
# `Bash`, `Task` and `ReportFindings` among 25 built-ins, which made its own
# `blocked=NO_EDITS` decorative -- `bash -c` edits whatever Edit cannot.
ALWAYS_BLOCKED = (
    "WebFetch", "WebSearch",
    "Task", "ToolSearch", "Monitor", "SendMessage", "ListAgents",
    "CronCreate", "CronDelete", "CronList", "RemoteTrigger",
    "PushNotification", "ScheduleWakeup", "Workflow", "DesignSync",
    "EnterWorktree", "ExitWorktree", "TaskOutput", "TaskStop",
    "ShareOnboardingGuide", "ReportFindings",
    # Granted whenever an MCP server advertises resources (the hosted server
    # does); seen 2026-09-01 on the first platform smoke, where they alone
    # flagged the attempt contaminated.
    "ListMcpResourcesTool", "ReadMcpResourceDirTool", "ReadMcpResourceTool",
    # The same shape, one host surface later: granted when the runner is
    # launched detached, and they alone flagged every attempt in a 37-case run.
    # `Task` was blocked; the newer task-management tools were not.
    "TaskCreate", "TaskGet", "TaskList", "TaskUpdate",
    # Granted to every headless session by the current CLI. Measured
    # 2026-09-22 on the first smoke against a real model: it alone flagged the attempt
    # contaminated on an answer that made two MCP calls and nothing else, and
    # a judged arm would have voided all 24 verdicts.
    "Artifact",
)

# The role-dependent half, and the reason it cannot join ALWAYS_BLOCKED:
# `--disallowedTools` beats `--allowedTools`, and `skill:eval-improve` is the
# one role that must edit the model and run its reload script, so naming `Bash`
# globally would make its `Bash(bash ./sync_and_reload.sh)` unusable. Every
# other role adds both groups.
NO_EDITS = ("Edit", "Write", "NotebookEdit")
NO_SHELL = ("Bash",)


def set_denied(set_dir: pathlib.Path | None) -> tuple[str, ...]:
    """Permission rules that keep an agent out of the set's folder, where
    every case's key is. A set usually sits under the model package, the
    diagnosing agent's working directory, so Read over the model would
    otherwise reach them. `//` marks an absolute path in a Claude Code
    permission rule, and the CLI applies a Read rule to Grep and Glob too, and
    to the shell commands it knows to read files. A program the shell may
    run is not held by it."""
    if set_dir is None:
        return ()
    return (f"Read(/{pathlib.Path(set_dir).resolve()}/**)",)


HERE_SKILLS = pathlib.Path(__file__).resolve().parent.parent.parent
HERE_REPO = HERE_SKILLS.parent

# Each spawned role's workspace: the files reference/roles.md says it reads,
# and nothing else. An entry is a whole skill (`malloy-queries`) or one file of
# one (`eval-diagnose/reference/output-contract.md`); a `skill:` name inside a
# file listed here installs nothing more. The `malloy-*` skills are the
# modeling doctrine the role works with, taken from the modeling group the
# diagnoser and the improver held before (a diagnoser needs a good model's
# vocabulary to call a doc ambiguous or a measure missing). `optimize.py`'s
# roles also read workflow files by path, through SKILLS_DIR. The judge's list
# is run_baseline.JUDGE_SKILLS.
ROLE_FILES: dict[str, tuple[str, ...]] = {
    "diagnoser": ("eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md",
                  "eval-loop/reference/query-performance.md",
                  "malloy-model", "malloy-gotchas-modeling", "malloy-queries", "malloy-analysis"),
    "cluster": ("eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md"),
    "improver": ("eval-improve/SKILL.md", "eval-improve/reference/output-contract.md",
                 "eval-loop/reference/latency-concepts.md", "eval-loop/reference/query-performance.md",
                 "malloy-model", "malloy-document", "malloy-gotchas-modeling", "malloy-queries",
                 "malloy-materialization"),
    "deriver": ("eval-import/reference/deriving-a-golden.md", "eval-loop/reference/framework.md", "malloy-queries"),
    "confirmer": ("malloy-analysis", "malloy-queries"),
    "reviewer": ("eval-transcript-review/SKILL.md", "malloy-analysis"),
    "model_reader": ("malloy-review", "eval-loop/reference/framework.md", "malloy-queries"),
    "conductor-edit": ("eval-loop/workflows/improve-quality.md", "eval-loop/workflows/concepts.md",
                       "eval-improve/SKILL.md", "eval-loop/reference/latency-concepts.md",
                       "malloy-modeling/reference/same-answer-every-time.md",
                       "malloy-gotchas-modeling", "malloy-queries"),
    "conductor-explain": ("eval-loop/reference/keep-rule.md", "eval-loop/workflows/concepts.md"),
    "conductor-define": ("eval-improve/SKILL.md", "eval-loop/workflows/concepts.md",
                         "malloy-document", "malloy-gotchas-modeling", "malloy-queries"),
    "repair": ("eval-loop/reference/repair-agent.md", "eval-loop/workflows/concepts.md",
               "eval-loop/reference/set-states.md", "eval-loop/reference/auditing-a-golden.md",
               "eval-import/reference/deriving-a-golden.md", "malloy-queries"),
}
# The CLI's tool for starting a sub-agent, under its old and new names.
SUBAGENT_TOOLS = ("Task", "Agent")
# Where a prompt names an installed file: `spawn_agent` puts the workspace's
# `.claude/skills` path in its place.
SKILLS_DIR = "{skills_dir}"


def role_files(role: str, extra: Iterable[str] = (), eval_only: bool = False) -> tuple[str, ...]:
    """ROLE_FILES[role], with `extra` whole skills after it (a manifest group a
    person named), or only its eval-* entries (`--no-role-skills`). A KeyError
    names the roles there are."""
    if role not in ROLE_FILES:
        raise KeyError(f"no files listed for role {role!r}; roles: {', '.join(ROLE_FILES)}")
    base = [e for e in ROLE_FILES[role] if not eval_only or e.startswith("eval-")]
    return tuple(dict.fromkeys([*base, *extra]))


def skills_roots(external: str | pathlib.Path | None = None) -> list[pathlib.Path]:
    """Where skills are looked up, in order.

    The doctrine the agents load can come from a checkout other than this one
    -- Publisher ships the malloy-* skills and, since publisher#1088, the same
    manifest shape -- so `--skills-root` (or EVAL_SKILLS_ROOT) names it and it
    is searched FIRST. This checkout is always searched too, because the
    eval-* skills themselves live only here. A run records which root the
    doctrine came from (skillsRoot / skillsVersion) beside the harness's own
    version, so a Publisher-skills run and an agent-skills run never share a
    pin by accident.
    """
    ext = external or os.environ.get("EVAL_SKILLS_ROOT")
    roots: list[pathlib.Path] = []
    if ext:
        e = pathlib.Path(ext).expanduser().resolve()
        # Accept either the repo root (holding skills/ and manifests/) or the
        # skills directory itself.
        e = e / "skills" if (e / "skills").is_dir() and not (e / "SKILL.md").exists() \
            and not any((e / n / "SKILL.md").exists() for n in ("malloy-analysis",)) else e
        if not e.is_dir():
            raise FileNotFoundError(f"--skills-root {ext}: {e} is not a directory")
        roots.append(e)
    roots.append(HERE_SKILLS)
    # A package can keep its copy of the malloy-* skills beside skills/, in
    # publisher-skills/, so the skill set it declares over skills/ holds only
    # the eval-* skills and fits Publisher's per-set budgets.
    beside = HERE_SKILLS.parent / "publisher-skills"
    if beside.is_dir() and beside.resolve() not in {r.resolve() for r in roots}:
        roots.append(beside)
    return roots


def find_skill(name: str, roots: Iterable[pathlib.Path]) -> pathlib.Path | None:
    # The eval-* skills are the harness's own doctrine, versioned with these
    # scripts, and always come from this checkout -- an external root may carry
    # an older port of them (publisher#1032 does) that would otherwise shadow
    # the version the scripts were written against.
    if name.startswith("eval-") and (HERE_SKILLS / name / "SKILL.md").exists():
        return HERE_SKILLS / name
    for r in roots:
        if (r / name / "SKILL.md").exists():
            return r / name
    return None


# The same role under the two manifest layouts: a private skills repo may ship
# one manifest per surface; Publisher ships one manifest with a group per role.
ROLE_MANIFESTS = {
    "analysis": ("analysis-app", "publisher-local#analysis"),
    "modeling": ("modeling-app", "publisher-local#modeling"),
}


# Each role's skills as Publisher's manifest groups name them, shipped beside
# these scripts. A tool that installs only skill folders (no manifests/ beside
# them) still resolves a role from it. role_skills_test.py fails when it
# differs from manifests/publisher-local.json; `python3 agent_harness.py
# --write-role-skills` writes it again from that file.
ROLE_SKILLS_FILE = pathlib.Path(__file__).resolve().parent / "role_skills.json"
ROLE_SKILLS_SOURCE = "publisher-local"


def shipped_role_skills() -> dict[str, list[str]]:
    """`{"publisher-local#<group>": [skills]}`, from role_skills.json."""
    try:
        return json.loads(ROLE_SKILLS_FILE.read_text())
    except (OSError, ValueError):
        return {}


def role_skills_from_manifest(repo_root: pathlib.Path) -> dict[str, list[str]]:
    """What role_skills.json should hold: every group of the manifest."""
    data = json.loads((repo_root / "manifests" / f"{ROLE_SKILLS_SOURCE}.json").read_text())
    return {f"{ROLE_SKILLS_SOURCE}#{g}": list(v) for g, v in sorted((data.get("groups") or {}).items())}


def default_manifest(role: str, repo_root: pathlib.Path) -> str:
    """The first manifest for `role` that exists under repo_root/manifests.

    Lets the same scripts run unchanged from either checkout: in agent-skills
    the answerer defaults to analysis-app, in a Publisher checkout to
    publisher-local#analysis. With no manifests/ at all (skills installed as
    folders only), the shipped role list's name. A caller who passes
    --answerer-manifest explicitly bypasses this.
    """
    for cand in ROLE_MANIFESTS[role]:
        if (repo_root / "manifests" / f"{cand.split('#')[0]}.json").exists():
            return cand
    shipped = shipped_role_skills()
    for cand in ROLE_MANIFESTS[role]:
        if cand in shipped:
            return cand
    return ROLE_MANIFESTS[role][0]


def manifest_skills(manifest: str, repo_root: pathlib.Path) -> list[str]:
    """The skills a shipped manifest loads, read from the manifest itself.

    The answerer has to hold the same skills the product loads, or the run
    measures a different system than the one we ship. The only honest source
    for "the same" is the manifest the product ships: a list hardcoded here
    would drift the day someone adds a skill to the manifest, and the run would
    go on reporting a manifest name it no longer matches.
    """
    # `name#group` takes one named group of the manifest instead of the whole
    # set: Publisher ships one manifest for everything it has (publisher-local)
    # with `analysis` and `modeling` groups naming what each role loads, where
    # a private repo's manifests may be one per role.
    full = manifest
    manifest, _, group = manifest.partition("#")
    path = repo_root / "manifests" / f"{manifest}.json"
    shipped = shipped_role_skills()
    if not path.exists() and full in shipped:
        # Skills installed as folders only: the role list shipped with these
        # scripts, which a test keeps equal to the manifest it came from.
        return list(shipped[full])
    if not path.exists():
        available = sorted(p.stem for p in
                           (repo_root / "manifests").glob("*.json"))
        raise FileNotFoundError(
            f"no manifest {manifest!r} in {repo_root / 'manifests'}. "
            f"Available: {', '.join(available) or 'none'}; shipped role lists: "
            f"{', '.join(sorted(shipped)) or 'none'}")
    data = json.loads(path.read_text())
    if group:
        groups = data.get("groups") or {}
        if group not in groups:
            raise FileNotFoundError(
                f"manifest {manifest!r} has no group {group!r}. "
                f"Available: {', '.join(sorted(groups)) or 'none'}")
        return list(groups[group])
    return (list(data.get("auto_discovered") or [])
            + list(data.get("supporting") or []))


# --- One `claude -p` invocation, retried ------------------------------------
#
# Both spawners in this tree run the same command shape and parse the same
# stream-json lines. They differ only in what counts as a reply worth keeping,
# so that is the parameter and everything else is shared. Two copies of the
# subprocess-and-parse dance is how one of them silently loses the retry.


def no_events(events: list[dict[str, Any]], text: str) -> bool:
    """Nothing came back at all: a dead process, a rate limit, a killed CLI.

    The predicate for an agent whose output IS the measurement. An agent that
    emitted events but no text produced a real (bad) attempt, and re-running it
    would replace a datum with a second roll of the dice.
    """
    return not events


def no_text(events: list[dict[str, Any]], text: str) -> bool:
    """No usable reply, however many events arrived.

    The predicate for an agent that is instrumentation rather than subject -- a
    judge, a clusterer. There is nothing to salvage from a run with no text, so
    a retry can only help.
    """
    return not text.strip()


# Every fence and setting the loop's commands use. A CLI without `--restricted`
# or `--tools` starts an answerer holding file tools it must not have.
# `--max-turns` is left out: the CLI takes it and its help does not list it.
NEEDED_FLAGS = ("--model", "--output-format", "--restricted", "--setting-sources", "--strict-mcp-config",
                "--mcp-config", "--tools", "--allowedTools", "--disallowedTools", "--add-dir",
                "--effort", "--resume")
_CLI_CHECKED: dict[str, str | None] = {}   # path -> why it is refused, or None
_CLI_LOCK = threading.Lock()


def cli_problem(path: str) -> str | None:
    """Why the `claude` at `path` cannot run the loop, or None. `--help` and
    `--version` call no model, so this is free."""
    def ask(flag: str) -> str:
        p = subprocess.run([path, flag], capture_output=True, text=True, timeout=60)
        return p.stdout + p.stderr
    try:
        shown, version = ask("--help"), ask("--version").strip().split("\n")[0]
    except (OSError, subprocess.SubprocessError) as exc:
        return f"{path} did not answer --help and --version ({exc}). Fix: reinstall Claude Code, or run `claude update`"
    missing = [f for f in NEEDED_FLAGS if not re.search(re.escape(f) + r"(?![\w-])", shown)]
    if not missing:
        return None
    return (f"the claude CLI at {path} (version {version or 'unknown'}) has no {', '.join(missing)}, so an agent "
            f"would run without the limits this loop sets. No model was called. Fix: run `claude update`, or put a "
            f"newer claude first on PATH (`which -a claude` lists every one)")


def check_cli(name: str) -> None:
    """Refuse a `claude` that lacks a flag the loop needs, once per process.
    One not on PATH is left to run_cli, which reports it on the call."""
    path = shutil.which(name)
    if path is None:
        return
    with _CLI_LOCK:
        if path not in _CLI_CHECKED:
            _CLI_CHECKED[path] = cli_problem(path)
    if _CLI_CHECKED[path]:
        raise SystemExit(_CLI_CHECKED[path])


def model_reported(events: Iterable[dict[str, Any]]) -> str | None:
    """The model the CLI says the session ran on, from its init event."""
    for e in events:
        if isinstance(e, dict) and e.get("type") == "system" and e.get("subtype") == "init" and e.get("model"):
            return str(e["model"])
    return None


MODEL_FAMILY = re.compile(r"opus|sonnet|haiku|fable")


def model_differs(asked: str | None, used: str | None) -> bool:
    """Whether the model used is another family or version than the one asked
    for. An alias (`opus`) names a family and no version, so only the family
    is compared; a name with no known family is not compared at all."""
    def read(name: str | None) -> tuple[str | None, list[str]]:
        n = re.sub(r"\[.*?\]|\d{8}|@.*|-v\d+(:\d+)?$", "", (name or "").lower())
        fam = MODEL_FAMILY.search(n)
        return (fam.group() if fam else None), re.findall(r"(?<![a-z0-9])\d+", n)
    (a_fam, a_ver), (u_fam, u_ver) = read(asked), read(used)
    if not a_fam or not u_fam:
        return False
    return a_fam != u_fam or bool(a_ver and u_ver and a_ver != u_ver)


_MODEL_WARNED: set[tuple[str, str]] = set()


def warn_model(asked: str | None, used: str | None) -> None:
    """Say once per pair that a call ran on another model than it asked for."""
    if asked and used and model_differs(asked, used) and (asked, used) not in _MODEL_WARNED:
        _MODEL_WARNED.add((asked, used))
        print(f"! asked claude for the model {asked} and it ran on {used}, so results are {used}'s. Fix: check "
              f"`claude --version` and the model setting, or ask for {used}", file=sys.stderr, flush=True)


# What one agent call is counted at when it reported no cost, for a caller that names no estimate of its own.
CUT_OFF_USD = 0.25
# A line beside a call's events (cost_of): what it spent that no `result` event of its reply says.
OTHER_COST = "other_cost"


def result_of(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """The last `result` event, which says what the call cost and how it ended; {} with none."""
    return next((e for e in reversed(list(events)) if e.get("type") == "result"), {})


def cost_of(events: Iterable[dict[str, Any]]) -> tuple[float | None, float]:
    """(what the call cost, how much of that is an estimate): its `result` event's cost and its OTHER_COST
    lines. None when nothing says."""
    events = list(events)
    known = result_of(events).get("total_cost_usd")
    more = [e for e in events if e.get("type") == OTHER_COST]
    if known is None and not more:
        return None, 0.0
    return (float(known or 0) + sum(e["usd"] for e in more),
            sum(e["usd"] for e in more if e.get("estimated")))


def run_cli(cmd: list[str], *, cwd: str, timeout: int,
            retry_when: Any = no_events, retries: int = 2,
            backoff: float = 20.0,
            env: dict[str, str] | None = None,
            estimate_usd: float = CUT_OFF_USD,
            bill: list[dict[str, Any]] | None = None) -> tuple[list[dict[str, Any]],
                                                        str, str, int, float]:
    """Run one stream-json `claude -p` command; retry while `retry_when` holds.

    An empty result is nearly always transient overnight -- a rate limit or a
    killed process -- and recording it as the agent's considered reply turns a
    retryable blip into a permanent hole in the run.

    Returns (events, assistant_text, stderr, attempts, wall_seconds). A timeout
    or a crash comes back as empty events with the reason in stderr; naming the
    failure is the caller's job, because the two callers put it in different
    places in their own records.

    Every agent the scripts start goes through here, so this is where the CLI
    itself is checked (`check_cli`, before the first call) and where a model
    other than the one asked for is said.

    What was paid is never lost with the reply. `bill` gets an OTHER_COST line for each attempt that was
    retried, and for one that reported no cost although it ran: a call cut off by the timeout, or killed
    partway, may have been billed, so `estimate_usd` is counted for it, marked `estimated`, and said on
    stderr. An attempt that printed nothing and was not cut off is taken as never billed. A call whose
    `result` event had arrived when the time ran out is read as the finished call it is.
    """
    if cmd[0] == "claude":
        check_cli(cmd[0])
    events: list[dict[str, Any]] = []
    text, stderr, attempt, wall = "", "", 1, 0.0
    for attempt in range(1, retries + 2):
        t0 = time.time()
        cut = False
        try:
            p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True,
                               timeout=timeout, env=env)
            stdout, stderr = p.stdout, p.stderr
        except subprocess.TimeoutExpired as exc:
            # What it had printed comes back as bytes, whatever `text` says.
            stdout = (exc.stdout or b"").decode("utf-8", "replace") if not isinstance(exc.stdout, str) else exc.stdout
            cut = not re.search(r'^\s*\{"type":\s*"result"', stdout, re.M)
            stdout, stderr = "" if cut else stdout, f"timeout after {timeout}s"
        except OSError as exc:                      # claude not on PATH, etc.
            stdout, stderr = "", str(exc)
        wall = round(time.time() - t0, 1)

        events, text = [], ""
        for line in stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            events.append(e)
            if e.get("type") == "assistant":
                for c in e["message"].get("content") or []:
                    if c.get("type") == "text":
                        text += c["text"]

        again = retry_when(events, text)
        paid = result_of(events).get("total_cost_usd")
        line = None
        if paid is None and (cut or events):
            line = {"type": OTHER_COST, "usd": estimate_usd, "estimated": True, "why": stderr[-200:] if cut else
                    "the call ended with no cost reported"}
            print(f"# an agent call {'was cut off (' + stderr + ')' if cut else 'ended partway'} and reported no "
                  f"cost. It may have been billed, so ${estimate_usd:.2f} is counted for it, as an estimate.",
                  file=sys.stderr)
        elif paid and again and attempt <= retries:
            line = {"type": OTHER_COST, "usd": float(paid), "estimated": False, "why": "an attempt made again"}
        if line and bill is not None:
            bill.append(line)
        if not again:
            break
        if attempt <= retries:
            time.sleep(backoff * attempt)

    if "--model" in cmd:
        warn_model(cmd[cmd.index("--model") + 1], model_reported(events))
    return events, text, stderr, attempt, wall


@dataclass
class AgentResult:
    text: str = ""
    json: dict[str, Any] | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    # What every attempt of the call cost, and how much of it is an estimate (cost_of).
    cost_usd: float | None = None
    cost_estimated_usd: float = 0.0
    num_turns: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    wall_seconds: float | None = None
    attempts: int = 1
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and bool(self.text)


def resolve_closure(names: Iterable[str],
                    skills_root: pathlib.Path | Iterable[pathlib.Path],
                    depth: int = 1) -> tuple[list[str], list[str]]:
    """Skills reachable from `names` by `skill:` reference, to `depth` hops.

    Returns (present, missing). The graph is cyclic -- eval-diagnose and
    eval-improve name each other -- so `seen` is the guard.

    Depth defaults to 1 because the full transitive closure is not what anyone
    wants: the role skills handed in from a manifest group cite each other
    freely, so following one of them reaches the whole library. Claude Code
    puts every installed skill's name and description in the prompt, so that
    is both noise and a real hazard -- an agent told to diagnose should not be
    choosing between eval-diagnose and malloy-notebooks.
    One hop covers what the named skill actually instructs the agent to follow,
    which is the reason to install anything beyond the skill itself.
    """
    roots = ([skills_root] if isinstance(skills_root, pathlib.Path)
             else list(skills_root))
    missing: list[str] = []
    seen: set[str] = set()
    frontier = list(dict.fromkeys(names))
    for hop in range(depth + 1):
        nxt: list[str] = []
        for name in frontier:
            if name in seen or name in missing:
                continue
            found = find_skill(name, roots)
            if found is None:
                missing.append(name)
                continue
            seen.add(name)
            if hop < depth:
                nxt.extend(SKILL_REF.findall((found / "SKILL.md").read_text()))
        frontier = nxt
    return sorted(seen), sorted(missing)


def package_skill_dirs(sets: Iterable[pathlib.Path]) -> dict[str, pathlib.Path]:
    """The package skills a run installs, by name: each skill set's skill folders.

    `sets` are the skill-set folders to install, in order (the eval loop passes
    the package's `default` skill set); a name two sets hold is taken from the
    first, as the server serves it. Only a skill folder (a real directory holding a real SKILL.md) is
    taken, never the package: an eval set lives at `<package>/evals/`, so a copy
    that reached one directory too wide would hand the answerer the goldens.
    This does not apply the server's rules for which skills it serves (a nested
    `publisher.json` in any case or above the set, a skill set aside); the
    caller checks the names against what the server reports.
    """
    found: dict[str, pathlib.Path] = {}
    for root in sets:
        if not root.is_dir():
            raise FileNotFoundError(
                f"--package-skills=install was asked for but {root} is not a "
                f"directory. Installing nothing would silently measure the "
                f"'off' arm under the 'install' label, so this is fatal.")
        # A link can point anywhere, `evals/` included, and still look right.
        if root.is_symlink() or (root / "publisher.json").exists():
            raise ValueError(
                f"refusing to install {root}: expected a real skill-set "
                f"directory, not a link or a package root. Anything wider "
                f"risks copying the eval set into the answerer's workspace.")
        for child in sorted(root.iterdir()):
            skill_md = child / "SKILL.md"
            if (child.is_dir() and not child.is_symlink()
                    and not child.name.startswith(".")
                    and skill_md.is_file() and not skill_md.is_symlink()):
                found.setdefault(child.name, child)
    return found


def package_skills_sha(skills: dict[str, pathlib.Path]) -> str:
    """A content hash of the files `build_workspace` installs for `skills`."""
    files: list[tuple[str, pathlib.Path]] = []
    for name, src in skills.items():
        # os.walk does not enter a linked directory, and a linked file is not
        # installed, so neither is hashed.
        for here, _dirs, names in os.walk(src):
            for n in names:
                f = pathlib.Path(here) / n
                if not f.is_symlink():
                    files.append((f"{name}/{f.relative_to(src)}", f))
    h = hashlib.sha256()
    for rel, f in sorted(files):
        h.update(rel.encode())
        h.update(b"\0")
        h.update(f.read_bytes())
        h.update(b"\0")
    return h.hexdigest()


def build_workspace(skills: Iterable[str],
                    skills_root: pathlib.Path | Iterable[pathlib.Path],
                    mcp_url: str | None, prefix: str = "agent-",
                    depth: int = 1,
                    mcp_server: str = "publisher",
                    package_skills_dirs: Sequence[pathlib.Path] = (),
                    files: Iterable[str] | None = None
                    ) -> pathlib.Path:
    """A scratch cwd holding `.claude/skills/` and an MCP config.

    COPIED, not symlinked. A symlink loads SKILL.md fine -- the skills mechanism
    follows it -- but the agent cannot Read anything BESIDE it: the link
    resolves outside the session's allowed directory and every read of
    `reference/*.md` comes back "permission not granted". A clustering agent
    said so itself and refused to guess a shape it could not see, and the run
    recorded zero clusters.

    That kills progressive disclosure, which is the whole point of bundling
    references with a skill, so the copy wins. It costs the property the
    symlink bought -- an edit mid-run no longer takes effect on the next spawn
    -- and for an eval that is the better default anyway: the doctrine a run
    reports applying should be the doctrine it started with, and
    `skillsVersion` already pins it.

    With `files` (a ROLE_FILES list) exactly those entries are installed, and
    `skills` and the closure are not used.
    """
    work = pathlib.Path(tempfile.mkdtemp(prefix=prefix))
    dest = work / ".claude" / "skills"
    dest.mkdir(parents=True)
    if files is not None:
        install_files(files, skills_root, dest)
        skills = ()
    present, missing = resolve_closure(skills, skills_root, depth)
    if missing:
        raise FileNotFoundError(
            f"skills named but not found under {skills_root}: "
            f"{', '.join(missing)}. A dangling skill: reference is an "
            f"instruction the agent cannot follow, so this is fatal rather "
            f"than a warning.")
    roots = ([skills_root] if isinstance(skills_root, pathlib.Path)
             else list(skills_root))
    for name in present:
        shutil.copytree(find_skill(name, roots), dest / name, symlinks=False)
    # A package's own skills, installed last so one whose name matches a
    # manifest skill REPLACES it -- the same shadowing the server does when it
    # serves them, so the installed path and the tool path agree about which
    # guide is in force.
    for name, src in package_skill_dirs(package_skills_dirs).items():
        target = dest / name
        if target.exists():
            shutil.rmtree(target)
        # A link inside a skill could point at the eval set; copy none.
        shutil.copytree(src, target, symlinks=True,
                        ignore=lambda d, names: [
                            n for n in names
                            if (pathlib.Path(d) / n).is_symlink()])
    if mcp_url:
        (work / "mcp.json").write_text(json.dumps(
            {"mcpServers": {mcp_server: {"type": "http", "url": mcp_url}}}))
    return work


def install_files(entries: Iterable[str], skills_root: pathlib.Path | Iterable[pathlib.Path],
                  dest: pathlib.Path) -> None:
    """Copy each ROLE_FILES entry under `dest`: a whole skill folder, or one
    file at its path inside its skill. A missing entry is fatal, as a dangling
    skill reference is."""
    roots = ([skills_root] if isinstance(skills_root, pathlib.Path) else list(skills_root))
    for entry in entries:
        name, _, rel = entry.partition("/")
        src = find_skill(name, roots)
        if src is not None and rel:
            src = src / rel
        if src is None or not src.exists():
            raise FileNotFoundError(f"a role's file {entry!r} is not under {', '.join(map(str, roots))}. "
                                    f"Fix: correct agent_harness.ROLE_FILES")
        target = dest / name / rel if rel else dest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if src.is_dir():
            shutil.copytree(src, target, symlinks=False, dirs_exist_ok=True,
                            ignore=shutil.ignore_patterns("__pycache__"))
        else:
            shutil.copy2(src, target)


def last_json_object(text: str) -> dict[str, Any] | None:
    """The last JSON object in the text; agents narrate before the payload.

    Delegates to `json_scan`, the one scanner in this harness, rather than
    counting braces here. Depth counting cannot see that a brace is inside a
    string or a comment, so one stray `{` in a quoted Malloy snippet -- which
    is what `eval-diagnose` asks an agent to read and reason over -- left the
    depth permanently above zero and made a perfectly good trailing verdict
    read as no object at all. The diagnosis then came back `unparseable` and
    the case left the denominator.
    """
    objs = json_objects(text)
    return objs[-1] if objs else None


# Said to every agent the harness gives compile_model. A source imported from
# another file, whose base has a `where:`, can make compile at `append` scope
# answer 403 INHERITED_FILTER_UNVERIFIED while /query serves the same query (a
# Publisher bug being fixed). The check is then done at `file` scope.
COMPILE_403_NOTE = (
    "If compile_model at scope `append` answers 403 INHERITED_FILTER_UNVERIFIED, "
    "that is a known Publisher bug, not a fault in your text: compile again at scope "
    "`file`, sending the model file's whole text with your query appended, and say "
    "in your reply that you fell back to `file` scope and why.")


def held_tools(events: Iterable[dict[str, Any]]) -> list[str]:
    """The tools a session held, as its stream's init event lists them; empty
    when the stream has none. What a role was given is the command line; what
    it held is this."""
    for e in events:
        if isinstance(e, dict) and e.get("type") == "system" and e.get("subtype") == "init":
            return [str(t) for t in e.get("tools") or []]
    return []


def mcp_tool_names(url: str | None, timeout: int = 10) -> tuple[str, ...]:
    """The bare names of the tools an MCP server offers now (`tools/list`), or
    () when it does not say: a caller adds them to the list it already knows,
    so a tool the server gained since is removed too. Best effort, and free."""
    if not url:
        return ()
    import urllib.request
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    req = urllib.request.Request(url, data=body.encode(), method="POST",
                                 headers={"Content-Type": "application/json",
                                          "Accept": "application/json, text/event-stream"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode()
        frames = [line[6:] for line in raw.splitlines() if line.startswith("data: ")]
        tools = (json.loads(frames[-1] if frames else raw).get("result") or {}).get("tools") or []
        return tuple(str(t["name"]) for t in tools if isinstance(t, dict) and t.get("name"))
    except Exception:  # noqa: BLE001 -- a server that does not list its tools adds nothing
        return ()


def mcp_denied(held: Iterable[str], every: Iterable[str], server: str = "publisher") -> tuple[str, ...]:
    """The names that leave a session only `held` of an MCP server's tools:
    every other tool in `every` (bare names), as `mcp__<server>__<tool>`, for
    `blocked` (`--disallowedTools`). This is the only way to take an MCP tool
    out of a session. `--allowedTools` grants permission and removes nothing,
    `--tools` names built-ins only, and denying the server by name removes the
    wanted tools too, because deny beats allow. So the others are named one by
    one: a tool the list does not know is still offered, and the caller's
    check of what the session held (`held_tools`) is what says so."""
    keep = {str(t).split("__")[-1] for t in held}
    return tuple(f"mcp__{server}__{t}" for t in dict.fromkeys(str(t) for t in every) if t not in keep)


def with_tool_notes(prompt: str, tools: Iterable[str]) -> str:
    """The prompt, with the notes its tools need (COMPILE_403_NOTE when the
    agent can call compile_model)."""
    if any(str(t).endswith("compile_model") for t in tools):
        return prompt.rstrip() + "\n\n" + COMPILE_403_NOTE
    return prompt


def spawn_agent(prompt: str, *, skills: Iterable[str],
                skills_root: pathlib.Path, model: str,
                mcp_url: str | None = None,
                tools: Iterable[str] = (),
                blocked: Iterable[str] = (),
                add_dirs: Iterable[pathlib.Path] = (),
                cwd: pathlib.Path | None = None,
                turns: int = 40, timeout: int = 900,
                retries: int = 2, backoff: float = 20.0,
                depth: int = 1,
                save_transcript: pathlib.Path | None = None,
                mcp_server: str = "publisher",
                files: Iterable[str] | None = None,
                subagents: bool = False,
                builtins: Iterable[str] | None = None,
                estimate_usd: float = CUT_OFF_USD,
                max_usd: float | None = None) -> AgentResult:
    """Run one agent to completion, retrying while it returns no usable text.

    The retry and its reasoning live in `run_cli`, which the answerer in
    `run_baseline.py` shares; this adds the workspace, the skills and the
    accounting. `no_text` is the right predicate here because everything
    spawned this way is instrumentation rather than the thing being measured.

    `files` is the role's ROLE_FILES list; with it, SKILLS_DIR in the prompt
    becomes the workspace's skills folder. `subagents` lets the agent start a
    sub-agent (`Task`, which ALWAYS_BLOCKED otherwise holds back): only the
    repair agent, whose second derivation is its own sub-agent.

    `tools` (`--allowedTools`) only names the tools that need no permission:
    it removes none, so a role that passes `tools` alone still holds Bash,
    Edit and every other built-in, and a command that only reads runs
    unasked. `blocked` removes tools by name. `builtins` (`--tools`) names
    the CLI's own tools that exist in the session, and no other does, which
    does not go stale when the CLI gains a tool; MCP tools are not built-ins
    and stay with `tools`. None leaves the built-ins as they were. An MCP
    server's tools all exist in the session unless `blocked` names them: a
    role that holds only some passes `mcp_denied(...)` there.

    `estimate_usd` is what a call that reports no cost is counted at (run_cli).
    `max_usd` is where the CLI stops a call for its cost (`--max-budget-usd`).
    """
    # The MCP server's NAME is part of the OAuth cache key and of every tool
    # name (mcp__<server>__<tool>), so a hosted target has to say what it is.
    work = build_workspace(skills, skills_root, mcp_url, depth=depth,
                           mcp_server=mcp_server, files=files)
    prompt = prompt.replace(SKILLS_DIR, str(work / ".claude" / "skills"))
    run_cwd = str(cwd) if cwd else str(work)
    # When cwd is elsewhere (e.g. the model repo) the skills still have to be
    # found, so point the CLI's project settings at the scratch workspace.
    env = {**os.environ, "CLAUDE_PROJECT_DIR": str(work)}

    tools = list(tools)
    prompt = with_tool_notes(prompt, tools)
    cmd = ["claude", "-p", prompt, "--model", model,
           "--output-format", "stream-json", "--verbose",
           "--max-turns", str(turns),
           "--setting-sources", "project"]
    blocked_all = tuple(b for b in dict.fromkeys((*ALWAYS_BLOCKED, *blocked))
                        if not (subagents and b in SUBAGENT_TOOLS))
    if subagents:
        tools = [*tools, *SUBAGENT_TOOLS]
    if blocked_all:
        cmd += ["--disallowedTools", *blocked_all]
    # `--strict-mcp-config` unconditionally, because it is what confines the
    # agent to the servers named here. Gating it on there BEING a config meant
    # `mcp_url=None` -- the clustering agent, and the judge on the sibling
    # helper -- inherited the OPERATOR's own account-level MCP connectors
    # instead of getting nothing. Measured 2026-09-08: 72 tools, among them a
    # live `execute_query` against the user's real workspaces, which is an
    # oracle no eval agent may hold, plus Gmail send and Drive share. With the
    # flag and no config, zero.
    cmd += ["--strict-mcp-config"]
    if mcp_url:
        cmd += ["--mcp-config", str(work / "mcp.json")]
    if max_usd:
        cmd += ["--max-budget-usd", str(max_usd)]
    if builtins is not None:
        cmd += ["--tools", *(list(builtins) or [""])]
    if tools:
        cmd += ["--allowedTools", *tools]
    for d in add_dirs:
        cmd += ["--add-dir", str(d)]
    # The skills live in the scratch dir, so it must be readable even when the
    # agent is working somewhere else.
    if cwd:
        cmd += ["--add-dir", str(work)]

    res = AgentResult()
    bill: list[dict[str, Any]] = []
    events, text, stderr, res.attempts, res.wall_seconds = run_cli(
        cmd, cwd=run_cwd, timeout=timeout, retry_when=no_text,
        retries=retries, backoff=backoff, env=env, estimate_usd=estimate_usd, bill=bill)
    res.events = events
    res.cost_usd, res.cost_estimated_usd = cost_of([*events, *bill])
    if res.cost_usd is None and not events and not text:
        res.cost_usd = 0.0  # nothing ran: run_cli bills a call that was cut off
    if text.strip():
        result = result_of(events)
        usage = result.get("usage") or {}
        res.text = text
        res.json = last_json_object(text)
        res.num_turns = result.get("num_turns")
        res.input_tokens = usage.get("input_tokens")
        res.output_tokens = usage.get("output_tokens")
        res.error = None
    else:
        res.error = (stderr or "empty reply")[-300:]

    if save_transcript is not None:
        save_transcript.parent.mkdir(parents=True, exist_ok=True)
        save_transcript.write_text(
            "".join(json.dumps(e) + "\n" for e in [*res.events, *bill]))
    shutil.rmtree(work, ignore_errors=True)
    return res


if __name__ == "__main__":
    if sys.argv[1:] == ["--write-role-skills"]:
        ROLE_SKILLS_FILE.write_text(json.dumps(role_skills_from_manifest(HERE_REPO), indent=2) + "\n")
        print(f"wrote {ROLE_SKILLS_FILE}")
    else:
        raise SystemExit("usage: python3 agent_harness.py --write-role-skills")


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
# than retyped: this list and the one above were two hand-kept enumerations,
# 28 names and 2, and every agent spawned through `spawn_agent` got the short
# one.
BLOCKED_TOOLS = (*ALWAYS_BLOCKED, *NO_EDITS, *NO_SHELL)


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
    the answerer is confined once `--restricted` is off. What an attempt cost beyond the reply returned
    follows the events as OTHER_COST lines: read the cost with `cost_of`."""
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
    bill: list[dict[str, Any]] = []
    events, _text, stderr, _attempts, _wall = run_cli(
        cmd, cwd=cwd, timeout=timeout, retry_when=retry_when,
        retries=retry, backoff=backoff, bill=bill)
    if not events:
        subtype = "timeout" if "timeout after" in (stderr or "") else "no_output"
        events = [{"type": "result", "subtype": subtype, "is_error": True,
                   "stderr": (stderr or "")[-500:]}]
    return [*events, *bill]
