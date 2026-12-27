#!/usr/bin/env python3
"""Is this set ready to run? Every gap at once, before anything starts. Stdlib only.

  python3 eval.py check --set <set-dir>

Reads the set and its eval.toml, and asks nothing of a model. Each gap it
finds would otherwise surface on its own, from a different script, after a
server was already started: no cases.jsonl, a case the importer refuses, no
[truth] section, a truth package the model server would serve, a table path
that resolves to nothing once Publisher serves its copy, a port another
process holds.

Exit 0 when nothing blocks a run (notes may remain), 1 when something does,
2 on a usage error.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import os
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
for d in ("eval-answer", "eval-import", "eval-loop"):
    sys.path.insert(0, str(HERE.parent.parent / d / "scripts"))

import config  # noqa: E402
import import_cases  # noqa: E402
import init_truth_package  # noqa: E402
import serve  # noqa: E402
from boxes.collect_rules import RECORDED_ONLY, gap_line  # noqa: E402
from boxes import pin_rules  # noqa: E402

GUIDE = "skills/eval-loop/reference/setting-up-a-set.md"


def ours(cfg: config.Config, role: str, port: int) -> bool:
    """The process on `port` is the one `eval.py serve <role>` recorded."""
    pidfile = cfg.server_root(role) / "publisher.pid"
    try:
        info = json.loads(pidfile.read_text())
        os.kill(info["pid"], 0)
    except (OSError, ValueError, KeyError):
        return False
    return port in (info.get("port"), info.get("mcpPort"))


def times_a_workload(set_dir: pathlib.Path) -> bool:
    """Whether the set is a latency set: it holds no question, and says it is for timing queries. It holds a
    workload (workload.jsonl, or a file in workloads/), set.json has a `workloadNote`, or eval.toml sets
    `[performance] objective = "latency"`. A set with a question is checked as one that asks it."""
    cases = set_dir / "cases.jsonl"
    if cases.is_file() and cases.read_text().strip():
        return False
    if any(f.is_file() and f.stat().st_size for f in (set_dir / "workload.jsonl",
                                                     *(set_dir / "workloads").glob("*.jsonl"))):
        return True
    try:
        cfg = config.load(set_dir)
    except (config.ConfigError, ValueError):
        return False  # report says what is wrong with it
    return bool(cfg.set_meta.get("workloadNote")) or cfg.data.get("performance", {}).get("objective") == "latency"


def check_cases(cfg: config.Config, workload_only: bool = False) -> tuple[list[str], list[str]]:
    path = cfg.set_dir / "cases.jsonl"
    if workload_only and (not path.exists() or not path.read_text().strip()):
        # A speed routine timing a logged workload asks no questions.
        return [], ["no cases: fine, this run times a query workload. A quality run needs questions "
                    "(skill:eval-import)"]
    if not path.exists():
        return [f"no cases.jsonl in {cfg.set_dir}. Fix: import the questions "
                f"(skill:eval-import, then `import_cases.py --set "
                f"{cfg.set_dir} --stamp`)"], []
    if not path.read_text().strip():
        # A set filled from the logs starts empty and is filled by a later
        # step (the sample-logs workflow), so a check before that step must pass.
        return [], ["no cases yet: add questions first (skill:eval-import, or the "
                    "sample-logs workflow); measuring an empty set scores nothing"]
    cases, problems = import_cases.read_cases(path)
    # set.json's conventions, which a golden's attested definitions name: the
    # importer checks each case against them, so this check does too.
    conventions = cfg.set_meta.get("conventions")
    for n, case in enumerate(cases, start=1):
        found, _ = import_cases.check_case(case, f"cases.jsonl:{n}", conventions)
        problems += found
    lines = sum(1 for l in path.read_text().splitlines() if l.strip())
    return problems, import_cases.summarize(cases, lines)[:4]


def check_model(cfg: config.Config) -> tuple[list[str], list[str]]:
    problems, notes = [], []
    # eval.toml wins over set.json, so a disagreement runs a package the set
    # does not say it measures, with nothing to show a choice was made.
    here, there = cfg.data.get("model", {}).get("package"), cfg.set_meta.get("targetPackage")
    if here and there and here != there:
        problems.append(f"{cfg.file_hint} [model] package is {here!r} but "
                        f"set.json targetPackage is {there!r}; eval.toml wins, "
                        f"so runs would measure {here!r}. Fix: make them agree")
    for key in ("environment", "package"):
        if cfg.get("model", key) is None:
            problems.append(f"no [model] {key}. Fix: add `{key} = \"<value>\"` "
                            f"under [model] in {cfg.file_hint}")
    repo = cfg.get("model", "repo")
    if repo is None and cfg.get("model", "publisher"):
        # Someone else serves the model, so a run needs no files of it.
        notes.append("no [model] repo: runs record no model git sha. Add "
                     f"`repo = \"<path>\"` under [model] in {cfg.file_hint} to have it")
    elif repo is None:
        problems.append(f"no [model] repo, the model package directory. Fix: "
                        f"add `repo = \"<path>\"` under [model] in {cfg.file_hint}")
    elif not (repo / "publisher.json").exists():
        problems.append(f"[model] repo {repo} has no publisher.json, so it is "
                        f"not a package. Fix: point it at the package root")
    else:
        model = cfg.set_meta.get("targetModelPath")
        if model and not (repo / model).exists():
            problems.append(f"set.json targetModelPath {model} is not in {repo}")
    return problems, notes


def check_truth(cfg: config.Config) -> tuple[list[str], list[str]]:
    name = cfg.set_meta.get("truthPackage")
    if not name:
        return [], ["set.json names no truthPackage, so no golden holding a "
                    "value can be re-derived and verify exits 3. Fine for a "
                    "set of criteria or bare questions; otherwise see "
                    f"init_truth_package.py in {GUIDE}"]
    problems = []
    if not cfg.has_truth and cfg.get("model", "publisher"):
        # A run scores against the goldens already in cases.jsonl; the truth
        # package only re-derives them, which `verify` does and a run does not.
        return [], [f"set.json names truthPackage {name!r} but {cfg.file_hint} "
                    "has no [truth] section: runs score against the goldens as "
                    "stored, `verify` exits 3, and the routine records "
                    "keysVerified false"]
    if not cfg.has_truth:
        problems.append(f"set.json names truthPackage {name!r} but "
                        f"{cfg.file_hint} has no [truth] section. Fix: add "
                        f"`[truth]` and `package_dir = \"<path>\"` under it")
        return problems, []
    served_at = cfg.get("truth", "publisher")
    if served_at and cfg.get("truth", "package_dir") is None:
        # Served by someone else, over REST: the history package's truth/<target>/ on a
        # host's Publisher. Goldens are derived and verified there, so
        # there is no local truth package to check.
        version = cfg.get("truth", "version")
        return [], [f"truth: {name} at {served_at} ({'version ' + str(version) if version else 'latest'}), "
                    f"model {cfg.set_meta.get('truthModel') or 'truth.malloy'}; keys are derived and "
                    f"verified there, over REST"]
    leak = serve.truth_inside_model(cfg)
    if leak:
        problems.append(leak)
    where = cfg.truth_package_dir()
    if not (where / "publisher.json").exists():
        problems.append(f"no truth package at {where} (no publisher.json). "
                        f"Fix: init_truth_package.py, or set [truth] "
                        f"package_dir in {cfg.file_hint}")
        return problems, []
    for conn, ref, src in init_truth_package.table_refs(where):
        if "://" in ref or pathlib.Path(ref).is_absolute():
            continue
        if "/" not in ref and not init_truth_package.DATA_EXT.search(ref):
            continue
        # By path, not by resolved target: init_truth_package links the model's
        # data directory in, and a link whose target is outside the package is
        # what makes the ref resolve once served.
        # A glob (DuckDB reads `data/trips-*.parquet` as every match) exists
        # when anything matches it, not when a file of that literal name does.
        found = (any(src.parent.glob(ref)) if any(c in ref for c in "*?[")
                 else (src.parent / ref).exists())
        if ".." in pathlib.PurePath(ref).parts or not found:
            problems.append(
                f"{src.name}: {conn}.table('{ref}') resolves to nothing once "
                f"served: Publisher serves a copy of the package, so a "
                f"relative path must stay inside it and exist there. Fix: "
                f"link or copy the data into {where}, or use an absolute path")
    return problems, []


def check_ports(cfg: config.Config) -> tuple[list[str], list[str]]:
    problems, notes = [], []
    roles = ["model"] + (["truth"] if cfg.has_truth else [])
    if cfg.has_truth:
        clash = serve.port_clash(cfg, "truth", cfg.get("truth", "port"),
                                 cfg.get("truth", "mcp_port"))
        if clash:
            problems.append(clash)
    for role in roles:
        named = cfg.get(role, "publisher")
        if named:
            # Somebody else's server (a host's dev server, a shared host): eval.py
            # serve does not bind this role's ports, so who holds them is not
            # this set's business.
            notes.append(f"{role}: {named}, named in {cfg.file_hint} and not "
                         f"started by `eval.py serve {role}`")
            continue
        for key in ("port", "mcp_port"):
            port = cfg.get(role, key)
            if not serve.listening(port):
                continue
            if ours(cfg, role, port):
                notes.append(f"{role} {key} {port}: served by `eval.py serve {role}`")
            else:
                problems.append(f"{role} {key} {port} is in use by another "
                                f"process. Fix: change `{key}` under [{role}] "
                                f"in {cfg.file_hint}")
    return problems, notes


def report(set_dir: pathlib.Path, workload_only: bool = False) -> tuple[list[str], list[str]]:
    """(problems, notes) for the set."""
    try:
        cfg = config.load(set_dir)
    except config.ConfigError as e:
        return [str(e)], []
    except json.JSONDecodeError as e:
        return [f"{set_dir / 'set.json'} is not valid JSON: {e}"], []
    problems, notes = [], []
    if not (set_dir / "set.json").exists() and not workload_only:
        problems.append(f"no set.json in {set_dir}. Fix: see {GUIDE}")
    if cfg.path is None:
        problems.append(f"no eval.toml in {set_dir}, so every command needs its "
                        f"server flags. Fix: write one (template in {GUIDE})")
    p, n = check_cases(cfg, workload_only)
    problems += p
    notes += n
    notes += audit_notes(cfg.set_dir, workload_only)
    p, n = check_model(cfg)
    problems += p
    notes += n
    p, n = check_truth(cfg)
    problems += p
    notes += n
    p, n = check_ports(cfg)
    problems += p
    notes += n
    store = cfg.get("store", "path")
    repo = cfg.get("model", "repo")
    if store and repo:
        top = git_toplevel(pathlib.Path(repo))
        if top and config.within(pathlib.Path(store), top):
            problems.append(f"[store] path {store} is inside the model's git repository "
                            f"{top}. Runs hold the golden and grow with every run, so "
                            f"they never go in git. Fix: a folder outside {top}")
    old = cfg.set_dir / "runs"
    if old.is_dir() and any(old.iterdir()):
        notes.append(f"{old} holds runs from before runs moved to the workdir; "
                     f"nothing reads them now. Move them to "
                     f"{cfg.workdir() / 'runs'} to compare against them")
    if cfg.publisher_dir() is None:
        version = cfg.get("paths", "publisher_version")
        pin = ("" if version else ". Pin it with [paths] publisher_version, so "
               "every run of this set is answered by the same server")
        notes.append(f"no built Publisher clone: `serve` runs the published "
                     f"server, npx @malloy-publisher/server@{version or 'latest'}{pin}")
    return problems, notes


def recorded_run_gaps(set_dir: pathlib.Path, workload_only: bool) -> list[dict]:
    """The set audit's gaps R begin refuses a recorded quality run on
    (pin_rules.set_audit): the same function R begin asks. It reads the set
    only; R begin also compares with a stored baseline, which can add one."""
    if workload_only or not (set_dir / "cases.jsonl").is_file():
        return []
    try:
        return pin_rules.set_audit(set_dir)[1]
    except (OSError, ValueError):
        return []


def audit_notes(set_dir: pathlib.Path, workload_only: bool) -> list[str]:
    """The set audit (set_audit.py), as notes: `R begin` is what refuses a
    quality run on a gap, so here it says what that refusal would be."""
    if workload_only or not (set_dir / "cases.jsonl").is_file():
        return []
    try:
        r, stop = pin_rules.set_audit(set_dir)
    except (OSError, ValueError):
        return []
    head = [f"set audit: {r['label']}"]
    if r["ok"]:
        return head + ["set audit: no gaps"]
    return head + [f"set audit gap, which R begin refuses a quality run on: {gap_line(g)}" for g in stop]


def git_toplevel(path: pathlib.Path) -> pathlib.Path | None:
    import subprocess
    try:
        out = subprocess.run(["git", "-C", str(path), "rev-parse", "--show-toplevel"],
                             capture_output=True, text=True, check=True).stdout.strip()
        return pathlib.Path(out) if out else None
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", required=True, type=pathlib.Path)
    ap.add_argument("--workload-only", action="store_true",
                    help="the run times a query workload, so the set needs no cases. A set with no question that "
                         "holds a workload is taken as one without this flag")
    a = ap.parse_args(argv)
    set_dir = a.set_dir.resolve()
    workload_only = a.workload_only or times_a_workload(set_dir)
    problems, notes = report(set_dir, workload_only)
    for line in notes:
        print(f"  {line}")
    for line in problems:
        print(f"! {line}")
    gaps = recorded_run_gaps(set_dir, workload_only)
    if problems:
        # A problem blocks a run and exits 1. A line with no `!` is a note: it blocks nothing.
        print(f"\n{len(problems)} problem(s), each marked `!`: not ready (exit 1)")
    elif gaps:
        print(f"\nready for a direct run (eval.py run): nothing blocks it. Refused by R begin: a recorded quality "
              f"run, for the {len(gaps)} set audit gap{'s' if len(gaps) != 1 else ''} above ({RECORDED_ONLY}). "
              f"Fix: close each gap, or R begin ... --skip-set-audit \"<why this run goes ahead>\"")
    else:
        print("\nready: nothing blocks a run")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
