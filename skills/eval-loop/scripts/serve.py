#!/usr/bin/env python3
"""Start a Publisher that outlives the shell that started it. Stdlib only.

  python3 serve.py --publisher-dir <publisher>/packages/server \\
      --server-root <scratch>/evalroot --port 4811 --mcp-port 4812 \\
      [--allow-proxy] [--trace-retrieval] [--reinit] [--wait 60] \\
      [--warm-retrieval --environment <env> --package <pkg>]

  python3 serve.py --stop --server-root <scratch>/evalroot

  python3 serve.py --role model|truth --set <set-dir> [--reinit] [--stop]

WITH --role

The set's eval.toml (skills/eval-answer/scripts/config.py) supplies the ports,
the server root (under the set's workdir) and this clone's packages/server.
The script writes the server's publisher.config.json itself: for `model`, the
[model] environment serving the package at [model] repo; for `truth`, the
[truth] environment serving set.json's truthPackage from truth-package/. It
refuses a role whose ports collide with the other role's, because the truth
server exists so the answerer cannot reach it.

WHY THIS EXISTS

The doctrine has always said "serve the model persistently, not `&` from a
shell that exits", and gave no recipe. A server launched from a shell wrapper
is SIGTERM'd with the wrapper's session when it exits; both servers of a past run
were lost that way once, and the answerer read the dead server's empty body as
a bad answer. This starts the server in its OWN session (setsid semantics via
start_new_session), redirects its output to a log in the server root, writes a
pidfile beside it, and waits until the REST root answers -- so the command
returns only when the server can actually take a query, and the failure mode
where both ports bind before the database initialises (Publisher's own
friction log, item 7) is caught here rather than 25 hours later.

A restart PRESERVES the server root. `--init` is passed only to seed a fresh
one, when `--reinit` asks for a wipe, or, with --role, when the config this
script writes differs from the one on disk, because it drops every table
including the retrieval index (on servers before 0.12.0) and a restart that re-embeds makes every call
during the sync answer `retrieval: "indexing"` instead of ranking. Reading
`publisher.config.json` is the flag's other job, so without --role `--reinit`
is how a hand edit to it takes effect. With --role, an eval.toml edit to the
role's environment, package name, or package directory re-embeds on the next
start; a port edit does not. The start line says which mode it
chose.

`--warm-retrieval` closes the gap between "the server answers" and "the server
answers SEMANTICALLY". With an embedding provider configured, the server
indexes a package after it loads, and get_context does not rank during that
sync: it returns `retrieval: "indexing"` (with `retrieval_progress`) and no
sources, or `retrieval: "error"` with a `retrieval_reason` after a failure. A
run that starts the moment the REST root replies would record those empty
answers as retrieval misses.

It drives one ranking call (older servers only started the sync on the first
one), then reads `GET …/packages/{package}/embedding-index` (the package
resource's `embeddingIndex` on a server from before that route) through Pin's
one readiness check (boxes/pin_rules.ready): two `ready` reads in a row, and
a stop when the build stops moving. `indexing` is waited on; `error`, and a
`lexical` that carries a reason (a key withheld or failing), stop it and exit
3, with the `reason` and `lastError.message` printed. A `lexical` with no
reason, or no `embeddingIndex` at all, is a server with no embedding provider:
ready, as lexical, with a line that says a run measures the lexical matcher.

The status field is the readiness signal to poll; an earlier version of this
script scraped the log for a "Synced entity embeddings" line instead and
documented that Publisher exposed nothing pollable. That was wrong twice over:
the field exists, and the scrape could never work anyway, because a server
whose cache is already current logs no sync line at all.

Caveat worth knowing: before publisher#1131, `status` could report `ready`
while the next question was still ranked lexically, because readiness was
derived from cached rows covering the current entity NAMES and rows outlive a
reload. On such a build, `ready` here is necessary but not sufficient.

--allow-proxy sets PUBLISHER_ALLOW_PROXY_CONNECTIONS=true: a `publisher`-type
connection is refused without it, and the server still reports `serving` with
load_errors=1. --trace-retrieval sets PUBLISHER_MCP_TRACE=retrieval, which
Publisher reads: each ranked get_context call writes one "Retrieval trace" line
to publisher.log with the count and timing of every pipeline stage. It adds
nothing to a response, so the answering agent sees what it would without the
flag. The line has no per-target ranked results; attribution reads each call's
rankedSummary, copied at capture, and does not read this line yet.

A server started without PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY has no provider (`lexical`): it
ranks get_context with the lexical matcher, and the start line says so. A retrieval number from it is not comparable with a
semantic run.
"""
from __future__ import annotations
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Mapping

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import config  # noqa: E402


def gone(pid: int, seconds: float) -> bool:
    """Whether process `pid` has exited, waiting up to `seconds`."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        time.sleep(0.2)
    return False


def alive(port: int) -> bool:
    try:
        with urllib.request.urlopen(f"http://localhost:{port}/api/v0/projects",
                                    timeout=3) as r:
            return r.status == 200
    except Exception:  # noqa: BLE001
        return False


def listening(port: int) -> bool:
    """Something accepts connections on the port, HTTP or not: on 127.0.0.1, on
    ::1, or on an address of this server's own (`bind_hosts`).

    Not `alive`: that asks for a Publisher REST route, and the MCP port answers
    no such route. A second process can also bind 127.0.0.1 beside another's
    0.0.0.0 on the same port, so a bind would succeed and the answerer's URL
    would reach whichever the OS picks. A connect sees both.
    """
    for host in dict.fromkeys(("127.0.0.1", "::1", *bind_hosts(os.environ))):
        try:
            with socket.create_connection((host, port), timeout=1):
                return True
        except OSError:
            continue
    return False


def bind_hosts(env: Mapping[str, str]) -> list[str]:
    """The addresses the server would bind that are neither loopback nor every address: what the shell sets
    in the host settings, which `server_env` passes on (the old name too, on an older release)."""
    named = (env.get(k, "").strip() for k in ("PUBLISHER_HOST", "PUBLISHER_MCP_HOST", "MCP_HOST"))
    return [h for h in named if h not in ("", "0.0.0.0", "::", "localhost")]


# `--init` only when there is no store to preserve, or when asked for.
#
# It sets `force=true` on `initializeSchema`, which calls `dropAllTables`, and
# on servers before 0.12.0 that list included the semantic retrieval index.
# Passed on every start, as it was, each restart wiped the embedded facets and
# the next `get_context` re-embedded all of them. The cost is real money and
# ~180 log lines, but the reason this is a correctness bug rather than a slow
# one is that the sync is NON-BLOCKING: calls arriving in that window get
# `retrieval: "indexing"` and no sources (older servers answered lexically and
# said nothing). A run measured across it reads as a mix of real answers and
# empty ones with no recorded cause, which
# is how four runs came back inconclusive. Publisher's own incremental sync is
# content-addressed by `content_hash` and re-embeds only documents that
# changed; the drop is what defeats it.
#
# It cannot simply be removed, which is why it was unconditional. `--init` is
# also what makes the server read `publisher.config.json`: with it the
# environments come from the manifest, without it from the database
# (`environment_store.ts`, `reInit`). So a config edit -- a new environment, a
# changed connection -- does not take on a preserved root. Hence a fresh root
# is seeded, an existing one is kept, and the choice is RETURNED so the caller
# can print it: "I edited the config and nothing happened" is otherwise a
# silent failure with no line anywhere that names the cause.
DB_NAME = "publisher.db"


def init_decision(root: pathlib.Path, reinit: bool,
                  config_changed: bool = False) -> tuple[bool, str]:
    """Whether to pass `--init`, and the line that says why."""
    db = root / DB_NAME
    if config_changed and db.exists():
        # The server reads publisher.config.json only under --init, so a
        # config this script just rewrote would otherwise be ignored.
        return True, ("publisher.config.json changed: re-reading it with "
                      "--init; the semantic index re-embeds on the first "
                      "get_context")
    if reinit and db.exists():
        return True, (f"--reinit: dropping {DB_NAME} and re-reading "
                      f"publisher.config.json; the semantic index re-embeds "
                      f"on the first get_context")
    if not db.exists():
        return True, ("fresh server root: seeding the store from "
                      "publisher.config.json")
    return False, (f"preserving {DB_NAME} (and its embeddings); pass --reinit "
                   f"to drop it, which is also what re-reads "
                   f"publisher.config.json")


def mounted_in_place(root: pathlib.Path | None, watch_env: str) -> bool:
    """Whether the server root already mounts the environment's packages in
    place: each is a link to its folder, which is how a release before
    0.28.0 leaves a package it first loaded under --watch-env. A root with a
    copied package, or with none yet, is not."""
    if root is None:
        return False
    d = pathlib.Path(root) / "publisher_data" / watch_env
    try:
        packages = [p for p in d.iterdir() if not p.name.startswith(".")]
    except OSError:
        return False
    return bool(packages) and all(p.is_symlink() for p in packages)


# The release from which --watch-env serves a package from its source
# directory on any boot, with no --init and no link under publisher_data.
WATCH_BY_LOCATION_FROM = (0, 28, 0)


def watches_by_location(version: str | None) -> bool:
    """Whether the server started takes --watch-env on any boot: a clone, the
    latest release, or a pinned release from WATCH_BY_LOCATION_FROM on."""
    m = re.match(r"^(\d+)\.(\d+)\.(\d+)", version or "")
    return not m or tuple(int(x) for x in m.groups()) >= WATCH_BY_LOCATION_FROM


def watch_note(watch_env: str | None, seed: bool, root: pathlib.Path | None = None,
               version: str | None = None) -> str | None:
    """The warning for --watch-env on a start that does not seed, or None.

    From 0.28.0 (`watches_by_location`) the flag takes effect on any boot, so
    there is nothing to warn about. On an older pinned release an environment
    is mounted in place only when it is first loaded from the config, so on a
    preserved root a package already published stays a version: the flag
    changes nothing an edit reaches. A root that was first served watching
    already mounts its packages in place (`mounted_in_place`).
    """
    if (not watch_env or seed or watches_by_location(version)
            or mounted_in_place(root, watch_env)):
        return None
    return (f"  ! --watch-env {watch_env} on a preserved server root: a package "
            f"this root already published stays an immutable version, so an "
            f"edit never reaches it. Pass --reinit too, unless the root was "
            f"first served with --watch-env")


# One ranking call, unscoped, is what kicks the embedding sync.
#
# RANKING, because the marker and the sync both hang off the ranking path: a
# target with no `search_text` enumerates instead, which returns rows without
# embedding anything, so a warm-up built from one would report success having
# done nothing.
#
# UNSCOPED, because `scopes` narrowing (`source`, `model_path`, `entity_name`)
# is what the sync used to be handed as its desired row set, and it obliged by
# deleting everything outside it -- publisher#1028 fixed that, but a warm-up
# whose whole job is "make the cache whole" should not be the call that tests
# the fix.
WARM_SEARCH_TEXT = "what data is in this package"


def warm_arguments(environment: str, package: str) -> dict:
    """The get_context arguments for the warm-up call."""
    return {
        "search_targets": [{"target_type": "source",
                            "search_text": WARM_SEARCH_TEXT}],
        "scopes": [{"environment": environment, "package": package}],
    }


def read_index(port: int, environment: str, package: str) -> dict | None:
    """The package's embedding-index object, or None when the server has none.

    Read from `GET …/embedding-index`; a server from before that route carries
    the object on the package resource as `embeddingIndex`, so a 404 there
    falls back to it. A transport failure raises, for the caller's retry.
    """
    package_url = (f"http://localhost:{port}/api/v0/environments/"
                   f"{environment}/packages/{package}")
    try:
        with urllib.request.urlopen(f"{package_url}/embedding-index",
                                    timeout=10) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    with urllib.request.urlopen(package_url, timeout=10) as r:
        index = json.loads(r.read().decode()).get("embeddingIndex")
    return index if isinstance(index, dict) else None


def _mcp_call(mcp_port: int, name: str, arguments: dict, timeout: int) -> None:
    """One MCP tools/call, response ignored -- the point is the side effect."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": name, "arguments": arguments}})
    req = urllib.request.Request(
        f"http://localhost:{mcp_port}/mcp", data=body.encode(),
        headers={"Content-Type": "application/json",
                 "Accept": "application/json, text/event-stream"})
    urllib.request.urlopen(req, timeout=timeout).read()


def warm_retrieval(port: int, mcp_port: int, environment: str, package: str,
                   wait: int | None = None) -> tuple[str | None, str]:
    """Kick the sync, then wait until the server is ready to measure. Returns
    (status, line).

    The wait is Pin's one readiness check (boxes/pin_rules.ready) over the
    index's status (`pin_rules.index_reading`): two `ready` reads in a row, no
    fixed total wait, and a stop when the build stops moving. `wait` is not
    read: it stays in the signature for callers written before. A server with
    no embedding provider is ready, as `lexical`: every call ranks lexically,
    which is a consistent run of the lexical matcher.
    """
    try:
        _mcp_call(mcp_port, "get_context",
                  warm_arguments(environment, package), timeout=60)
    except Exception as e:  # noqa: BLE001
        return None, f"warm-up call failed: {e}"

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    from boxes import pin_rules

    url = (f"http://localhost:{port}/api/v0/environments/{environment}"
           f"/packages/{package}/embedding-index")
    seen: dict = {}

    def probe() -> tuple[str | None, str | None]:
        index = read_index(port, environment, package)
        seen["index"] = index
        return pin_rules.index_reading(index)

    ok, said, mode = pin_rules.ready(probe)
    index = seen.get("index")
    status = index.get("status") if isinstance(index, dict) else None
    if ok and mode == "semantic":
        return "ready", "retrieval index ready: rankings are semantic"
    if ok:
        if status is None:
            return "lexical", ("no embeddingIndex on the package resource; this "
                               "server has no embedding provider or predates the "
                               "status field, so every run against it is LEXICAL "
                               "-- do not report discoverability findings from it")
        return "lexical", lexical_line(index)
    if "index" not in seen:
        return None, (f"could not read the package resource at {url} ({said}). "
                      f"The warm-up did not run, which is not a finding about the "
                      f"server's embedding provider -- check the environment and "
                      f"package names first")
    if status == "lexical":
        return status, lexical_line(index)
    if status == "error":
        last = index.get("lastError")
        message = last.get("message") if isinstance(last, dict) else None
        return status, (f"retrieval index error (reason: "
                        f"{index.get('reason') or 'unknown'}): "
                        f"{message or 'no message given'}. get_context "
                        f"returns an error, not an answer -- do not report "
                        f"discoverability findings")
    return status, (f"retrieval index still {status}: {said}; get_context "
                    f"returns 'indexing', not an answer, until it settles, so "
                    f"nothing measured now is semantic")


NPX_PACKAGE = "@malloy-publisher/server"


def old_node(log: str) -> str | None:
    """What to say when the server exited because Node is too old, or None.

    Publisher's own check prints `PUBLISHER_UNSUPPORTED_NODE required=<range>
    detected=<version>` and exits 1 before binding a port. Without reading it
    here, all this script said was "server exited with 1"."""
    m = re.search(r"PUBLISHER_UNSUPPORTED_NODE required=(\S+) detected=(\S+)", log)
    if not m:
        return None
    return (f"the server needs Node {m[1]}, and the `node` it ran is {m[2]}. Fix: put a newer "
            f"Node first on PATH (nvm use 24), then start it again as a separate command")


def lexical_line(index: dict | None) -> str:
    """What a `lexical` index means, by its `reason`.

    Only a `lexical` with no reason means the server has no embedding
    provider. With a reason the server has one, and the key is the problem.
    """
    index = index or {}
    reason = index.get("reason")
    last = index.get("lastError")
    last = last if isinstance(last, dict) else {}
    if reason == "credential-withheld":
        return ("retrieval index lexical: the embedding credential file holds "
                "no key for now, so get_context ranks lexically until the key "
                "is back -- re-run then, and do not report discoverability "
                "findings from this run")
    if reason == "cooldown":
        when = last.get("retryAt")
        return ("retrieval index lexical: building the vectors with the new "
                f"embedding key failed ({last.get('message') or 'no message given'}), "
                "so get_context ranks lexically until the build is tried again"
                + (f" at {when}" if when else "")
                + " -- re-run after that, and do not report discoverability "
                "findings from this run")
    return ("retrieval index lexical: no embedding provider is configured, so "
            "a run measures the lexical matcher -- do not report "
            "discoverability findings")


# The release whose settings registry derived every flag and variable name
# from its key (--root, --mcp-port, PUBLISHER_ROOT, PUBLISHER_WATCH_ENVIRONMENTS).
# Every release reads the older names too, with a deprecation warning, so an
# older pinned release is started with those.
DERIVED_NAMES_FROM = (0, 12, 3)


def derived_names(version: str | None) -> bool:
    """Whether the server started takes the derived names: a clone, the
    latest release, or a pinned release from DERIVED_NAMES_FROM on."""
    m = re.match(r"^(\d+)\.(\d+)\.(\d+)", version or "")
    return not m or tuple(int(x) for x in m.groups()) >= DERIVED_NAMES_FROM


# The row limit of a model query that sets none of its own
# (`query.defaultRowLimit`, 1000 by default). A replay hashes a query's rows
# and the judge reads them, so the harness's servers raise it to the row cap
# `query.maxRows`, whose default this is: past that cap the server refuses the
# query with a 413, so a higher default would cut nothing more. A result that
# still reaches it says so (`queryRowLimitSource`), and is read as cut.
HARNESS_ROW_LIMIT = 100_000
# The variable every release reads, for a release older than the derived names.
ROW_LIMIT_ENV = "PUBLISHER_DEFAULT_QUERY_ROW_LIMIT"


# The chat model that picks the fields of a get_context answer (the server's `retrieval.llm`), by the
# variables that set it, and the Google credentials a vertex model reads. Only the provider and the model
# are ever printed: the others are a secret, a project, a region or a path.
LLM_PREFIX = "PUBLISHER_RETRIEVAL_LLM_"
LLM_PROVIDER, LLM_MODEL = LLM_PREFIX + "PROVIDER", LLM_PREFIX + "MODEL"
OLD_LLM_KEY = "LLM_API_KEY"   # deprecated alias of the model's key, still read by the server
PICKER_SETTINGS = (LLM_PROVIDER, LLM_MODEL, LLM_PREFIX + "PROJECT_ID", LLM_PREFIX + "LOCATION", LLM_PREFIX + "API_KEY",
                   LLM_PREFIX + "BASE_URL", LLM_PREFIX + "CREDENTIAL_FILE", "GOOGLE_APPLICATION_CREDENTIALS")


# The server's logs store holds every earlier query and tool call on that
# server, and its built-in `logs` environment serves them, so an answerer could
# look up how an earlier attempt answered. The environment also changes what a
# bare get_context lists. Off on every harness server, even when the caller's
# shell or a release's default turns it on: no harness step reads the store of
# a server the harness started. A variable, not a flag: a release without the
# logs store ignores it.
LOGS_ENV = "PUBLISHER_LOGS_ENABLED"


def server_env(base: dict[str, str], root: pathlib.Path, derived: bool, picker: bool = True) -> dict[str, str]:
    """The environment every harness server starts with. The settings of the chat model that picks the
    fields of a get_context answer (PICKER_SETTINGS) go to the server when they are set, so a model server
    the harness starts picks with the model by default. `picker` False keeps the model's own settings from
    a server no answerer searches (the truth server): a model there would be paid for at every index
    build. The Google credentials stay, since a package may read a warehouse with them."""
    env = {**base, ("PUBLISHER_ROOT" if derived else "SERVER_ROOT"): str(root),
           LOGS_ENV: "false"}
    for name in PICKER_SETTINGS:
        if (base.get(name) or "").strip():
            env[name] = base[name]
    if not picker:
        for name in [k for k in env if k.startswith(LLM_PREFIX) or k == OLD_LLM_KEY]:
            del env[name]
    if not derived:
        env[ROW_LIMIT_ENV] = str(HARNESS_ROW_LIMIT)
    return env


def server_cmd(server: pathlib.Path | list[str], root: pathlib.Path, port: int,
               mcp_port: int, seed: bool, derived: bool = True,
               simulate: bool = False) -> list[str]:
    """The argv for one Publisher, with `--init` only when seeding.

    `server` is a clone's dist/server.mjs, run with node, or an argv that
    starts one (the npx form `npx_launch` builds). An older release gets the
    row limit from ROW_LIMIT_ENV instead of the flag. `simulate` adds
    `--materialize-simulate`: a flag or variable only, never the config file.
    """
    launch = ["node", str(server)] if isinstance(server, pathlib.Path) else list(server)
    cmd = [*launch, "--root" if derived else "--server_root", str(root),
           "--port", str(port), "--mcp-port" if derived else "--mcp_port", str(mcp_port)]
    if derived:
        cmd += ["--query-default-row-limit", str(HARNESS_ROW_LIMIT)]
    if simulate:
        cmd += ["--materialize-simulate"]
    return [*cmd, "--init"] if seed else cmd


def npx_launch(version: str | None) -> list[str]:
    """The published server through npx, for a machine with no built clone.

    No .mcp.json: the server would otherwise write one into its working
    directory, the server root, which no session reads.
    """
    return ["npx", "-y", f"{NPX_PACKAGE}@{version or 'latest'}",
            "--no-mcp-config-file-enabled" if derived_names(version) else "--no-mcp-config"]


def truth_inside_model(cfg: config.Config) -> str | None:
    """Why the set's truth package leaks through the model server, or None.

    Publisher serves every .malloy under a package directory. A truth package
    inside the model package, or AT it, is served by the MODEL server as one of
    the model's own files, so both roles refuse to start over that layout. A
    set with a truth package but no [model] repo is refused too: the check
    cannot run, and passing it unchecked would let the leak through.
    """
    if not cfg.set_meta.get("truthPackage"):
        return None
    repo, truth = cfg.get("model", "repo"), cfg.truth_package_dir()
    if not repo:
        return (f"cannot tell whether the model server would serve the truth "
                f"package: {cfg.file_hint} names no model package directory. "
                f"Fix: add `repo = \"<model package dir>\"` under [model]")
    if config.within(truth, repo):
        return (f"the truth package {truth} is inside the model package {repo}, "
                f"so the model server serves it to the answerer as one of the "
                f"model's own files. Fix: move it outside {repo} and set "
                f"[truth] package_dir in {cfg.file_hint}")
    return None


def role_config(cfg: config.Config, role: str) -> dict:
    """The publisher.config.json a role's server serves: one environment, one package."""
    leak = truth_inside_model(cfg)
    if leak:
        raise SystemExit(leak)
    if role == "model":
        env = cfg.need(None, "model", "environment")
        name = cfg.need(None, "model", "package")
        location = cfg.need(None, "model", "repo")
    else:
        env = cfg.get("truth", "environment")
        name = cfg.set_meta.get("truthPackage")
        if not name:
            raise SystemExit(f"{cfg.set_dir / 'set.json'} names no truthPackage, "
                             f"so there is nothing to serve as truth. "
                             f"init_truth_package.py scaffolds one.")
        location = cfg.truth_package_dir()
        if not location.is_dir():
            raise SystemExit(f"no truth package at {location}. Fix: set "
                             f"[truth] package_dir in {cfg.file_hint}")
    extra = environment_file(cfg) if role == "model" else {}
    return {"frozenConfig": False, "environments": [
        {"name": env, "connections": extra.get("connections", []),
         **({"storageDestinations": extra["storageDestinations"]} if "storageDestinations" in extra else {}),
         "packages": [{"name": name, "location": str(location)}]}]}


def lay_record(cfg: config.Config) -> str | None:
    """When the truth package is the history package (it holds history.malloy),
    put the record.malloy the set's [storage] kind reads in place
    (history_model.place_record), and say which. None when there is nothing to
    do: another truth package, no [storage] kind, or the right file is there."""
    home = cfg.truth_package_dir()
    if not (home / "history.malloy").is_file():
        return None
    import history_model
    form = history_model.form_of(cfg.set_dir)
    if not form:
        return None
    import record_schema
    have = home / "record.malloy"
    if have.is_file() and have.read_text() == record_schema.RECORD_FILES[form].read_text():
        return None
    return history_model.place_record(home, form)


ENVIRONMENT_KEYS = ("connections", "storageDestinations")


def environment_file(cfg: config.Config) -> dict:
    """The model environment's `connections` and `storageDestinations`, from
    the JSON file `[model] environment_file` names, or {} when it names none.
    A local #(extract) needs both: a managed DuckLake connection named as its
    `into=`, and a destination over the same catalog
    (reference/optimizing-locally.md). Any other key is refused, not dropped:
    a misspelled key would otherwise start a server with no destination."""
    path = cfg.get("model", "environment_file")
    if not path:
        return {}
    try:
        data = json.loads(pathlib.Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise SystemExit(f"Invalid [model] environment_file in {cfg.file_hint}: cannot read "
                         f"{path} as JSON ({exc}). Fix: a JSON object such as "
                         f'{{"connections": [...], "storageDestinations": [...]}}')
    if not isinstance(data, dict) or set(data) - set(ENVIRONMENT_KEYS) or not all(
            isinstance(data[k], list) for k in data):
        got = sorted(data) if isinstance(data, dict) else type(data).__name__
        raise SystemExit(f"Invalid [model] environment_file {path}: expected an object whose keys "
                         f"are among {', '.join(ENVIRONMENT_KEYS)}, each a list, got {got}. "
                         f'Fix: {{"connections": [...], "storageDestinations": [...]}}')
    return data


def port_clash(cfg: config.Config, role: str, port: int, mcp_port: int) -> str | None:
    """Why this role may not bind these ports, or None."""
    other = "truth" if role == "model" else "model"
    theirs = {cfg.get(other, "port"), cfg.get(other, "mcp_port")} - {None}
    if theirs & {port, mcp_port}:
        return (f"--role {role} would bind {port}/{mcp_port}, which the {other} "
                f"server uses. The truth server must be a separate server the "
                f"answerer cannot reach. Fix: give [model] and [truth] "
                f"different ports in {cfg.file_hint}")
    return None


def write_config(root: pathlib.Path, wanted: dict) -> tuple[bool, str | None]:
    """Write publisher.config.json. Returns whether it differs from what was
    there, and the text that was there, for `restore_config`.

    A missing or unreadable file counts as different: a store seeded from some
    other config (a start without --role, a deleted file) must be re-read too.
    `init_decision` passes --init for it only when a store exists.
    """
    path = root / "publisher.config.json"
    try:
        previous = path.read_text()
    except OSError:
        previous = None
    try:
        before = json.loads(previous) if previous is not None else None
    except json.JSONDecodeError:
        before = None
    path.write_text(json.dumps(wanted, indent=2) + "\n")
    return before != wanted, previous


def restore_config(root: pathlib.Path, previous: str | None) -> None:
    """Put back the config a failed start replaced.

    The file is written before the server starts, and --init is what makes the
    server read it. A start that dies before that point would otherwise leave
    the new file beside the old store, and the next start would see no change
    and skip --init.
    """
    path = root / "publisher.config.json"
    if previous is None:
        path.unlink(missing_ok=True)
    else:
        path.write_text(previous)


EMBEDDING_KEY = "PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY"
OLD_EMBEDDING_KEY = "EMBEDDING_API_KEY"   # deprecated alias, still read by the server


def has_embedding_key(env: dict[str, str]) -> bool:
    """Whether the server will find an embedding key: its own name, or the
    deprecated one every release still reads."""
    return any((env.get(k) or "").strip() for k in (EMBEDDING_KEY, OLD_EMBEDDING_KEY))


def picker_note(env: dict[str, str], config: dict | None) -> str | None:
    """The line for a server with no chat model to pick the fields of a get_context answer
    (`retrieval.llm`, by the environment or the config file), or None. With none the server serves each
    target's top hits only, which gives other answers to the same search. A flag, never a refusal."""
    llm = ((config or {}).get("retrieval") or {}).get("llm") if isinstance(config, dict) else None
    if (env.get(LLM_PROVIDER) or "").strip() or (isinstance(llm, dict) and llm.get("provider")):
        return None
    return ("  ! get_context is serving each target's top 3 measures and top 5 dimensions: no model picks. "
            "Set PUBLISHER_RETRIEVAL_LLM_PROVIDER, _MODEL and _API_KEY to turn the picker on.")


def picker_line(env: dict[str, str], config: dict | None) -> str:
    """What a start says about who picks the fields: the provider and the model when a chat model is
    configured, with the NAMES of the model's other settings that are set, else `picker_note`. No value of a
    key, a project, a region or a path is ever in it."""
    if picker_note(env, config):
        return picker_note(env, config)
    said = "  the server's model picks the fields of get_context answers: "
    if (env.get(LLM_PROVIDER) or "").strip():
        also = [k for k in PICKER_SETTINGS if k not in (LLM_PROVIDER, LLM_MODEL) and (env.get(k) or "").strip()]
        model = (env.get(LLM_MODEL) or "").strip() or f"no {LLM_MODEL} (the server needs one with a provider)"
        return said + f"{env[LLM_PROVIDER].strip()}, {model}" + (f" (also set: {', '.join(also)})" if also else "")
    llm = (config or {}).get("retrieval", {}).get("llm") or {}
    return said + f"{llm.get('provider')}, {llm.get('model') or 'no model named'} (from publisher.config.json)"


# How many times, and how far apart, a start asks the server which mode it ended up in. A server whose
# index is still building answers `indexing`; the wait for the index itself is `--warm-retrieval`'s.
MODE_TRIES, MODE_PAUSE_S = 10, 1.0


def search_mode_line(mcp_port: int, environment: str, package: str, env: dict[str, str], config: dict | None,
                     call=None, pause: float = MODE_PAUSE_S, tries: int = MODE_TRIES) -> tuple[str, str]:
    """(mode, line): the search mode the server ended up in, read off one get_context answer and never off a
    setting. The mode is the one a search check stores (measure_rules.search_mode_said): how the search was
    ranked, with `+model` when the server's model picked the fields. When the model's settings are set and
    the answer was not picked by a model, the line says so: a flag, never a refusal. ("", line) when the
    server ranked no search in `tries` asks."""
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    from boxes import measure_rules
    if call is None:
        import run_baseline
        call = run_baseline.mcp_call
    payload, why = None, "it sent no answer"
    for n in range(tries):
        try:
            got = call(f"http://localhost:{mcp_port}/mcp", "get_context", warm_arguments(environment, package), timeout=120)
        except Exception as e:  # noqa: BLE001
            got, why = None, f"the call failed ({str(e)[:120]})"
        if isinstance(got, dict) and got.get("retrieval") in measure_rules.RANKED_WORDS:
            payload = got
            break
        if isinstance(got, dict):
            why = f"it answered retrieval: {got.get('retrieval')!r}"
        if n + 1 < tries:
            time.sleep(pause)
    if payload is None:
        return "", (f"  ! search mode not read: the server ranked no search in {tries} asks ({why}). Each "
                    f"measurement reads it from its own answers")
    picked = measure_rules.picked(payload)
    mode = measure_rules.search_mode_said([(payload["retrieval"], picked)])
    ranked = f"ranked by {measure_rules.RANKED_WORDS[payload['retrieval']]}"
    wanted = picker_note(env, config) is None
    if picked == "model":
        return mode, f"  search mode: {mode} ({ranked}, fields picked by the server's model {payload.get('judge_model')})"
    if picked == "degraded":
        return mode, (f"  ! search mode: {mode} ({ranked}): the model's settings are set and its picking step did not "
                      f"answer for this search, so its fields were top hits. Fix: check its key and the server's "
                      f"log, then start it again")
    if not picked:
        # The warm search returned no field, so there was nothing to pick from, and a server set to pick
        # names no model for such an answer either.
        return mode, (f"  ! search mode: {mode} ({ranked}): this search returned no field, so its answer does not say "
                      f"whether the server's model picks. Each measurement reads it from its own answers")
    if wanted:
        return mode, (f"  ! search mode: {mode} ({ranked}, top hits only): the model's settings are set and the answer "
                      f"names no model, so the server did not take them. Fix: read the server's log, then start it again")
    return mode, f"  search mode: {mode} ({ranked}, top hits only: no model picks)"


def retrieval_note(env: dict[str, str]) -> str | None:
    """The warning for a server that will rank lexically, or None."""
    if has_embedding_key(env):
        return None
    return (f"  ! no {EMBEDDING_KEY}: this server ranks get_context lexically, "
            "so a run against it measures the lexical matcher. Its retrieval "
            "numbers are not comparable with a semantic run")


def warm_by_default(role: str, opted_out: bool, env: dict[str, str]) -> bool:
    """Whether `--role` warms retrieval without being asked.

    With a key, the model server indexes its package after it loads, and
    calls during that answer `retrieval: "indexing"` with no sources. A run
    started right after `serve` would record those as misses in its first
    cases. Without a key there is nothing to warm: the status is `lexical`,
    every call ranks lexically, and
    `retrieval_note` says so.
    """
    return (role == "model" and not opted_out
            and has_embedding_key(env))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--role", choices=("model", "truth"),
                    help="serve this role for --set, configured from its eval.toml")
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path,
                    help="the eval set (with --role)")
    ap.add_argument("--server-root", type=pathlib.Path,
                    help="required without --role")
    ap.add_argument("--publisher-dir", type=pathlib.Path,
                    help="Publisher's packages/server directory (holds "
                         "dist/server.mjs). With --role, defaults to this clone's")
    ap.add_argument("--port", type=int, default=None, help="default 4811. With "
                    "--role it is the role's port in eval.toml, and a different "
                    "value is refused: later steps read the file")
    ap.add_argument("--mcp-port", type=int, default=None, help="default 4812. "
                    "With --role, the role's mcp_port in eval.toml, as --port")
    ap.add_argument("--allow-proxy", action="store_true")
    ap.add_argument("--trace-retrieval", action="store_true")
    ap.add_argument("--watch-env", metavar="ENV",
                    help="serve ENV in watch mode (PUBLISHER_WATCH_ENVIRONMENTS): its local "
                         "packages are served from their source directories, so "
                         "an edit is read on reload, which eval-improve needs. "
                         "Without it each package is a published version, which "
                         "no edit reaches. From 0.28.0 it takes effect on any "
                         "boot; on an older pinned release the mount is decided "
                         "when the environment is first loaded, so add --reinit "
                         "to switch a server root that is already serving")
    ap.add_argument("--materialize-simulate", action="store_true",
                    help="serve with simulated materialization: every materialized "
                         "source, view and rollup is planned and routed by the real "
                         "router over tables that are never built, rows come back "
                         "live, and every build is refused (409 SIMULATION_ACTIVE). "
                         "A replay on it says which table answers each query, and "
                         "which the router refuses, before anything is built "
                         "(improve-latency step 3.5). Needs --watch-env. Restart "
                         "without it to build")
    ap.add_argument("--reinit", action="store_true",
                    help="drop the store and re-read publisher.config.json. "
                         "Needed after a config edit -- a new environment or a "
                         "changed connection does not take otherwise -- and it "
                         "costs a full re-embed of the semantic index. Without "
                         "it an existing server root is preserved")
    ap.add_argument("--wait", type=int, default=90,
                    help="seconds to wait for the REST root before giving up")
    ap.add_argument("--warm-retrieval", action="store_true",
                    help="after the server answers, drive one ranking call and "
                         "poll embeddingIndex.status until it settles. Requires "
                         "--environment and --package")
    ap.add_argument("--no-warm-retrieval", action="store_true",
                    help="with --role model: skip the warm-up that is on by "
                         "default when PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY is set")
    ap.add_argument("--environment", help="environment to warm (--warm-retrieval)")
    ap.add_argument("--package", help="package to warm (--warm-retrieval)")
    ap.add_argument("--stop", action="store_true",
                    help="stop the server recorded in <server-root>/publisher.pid")
    a = ap.parse_args(argv)

    cfg = None
    if a.role:
        if not a.set_dir:
            ap.error("--role needs --set")
        cfg = config.load(a.set_dir)
        if a.role == "truth" and not cfg.has_truth and not a.stop:
            raise SystemExit(
                f"{cfg.file_hint} has no [truth] section, so no later step would "
                f"find a truth server started here. Fix: add `[truth]` to it "
                f"(an empty section takes ports 4881/4882).")
        a.server_root = a.server_root or cfg.server_root(a.role)
        a.publisher_dir = a.publisher_dir or cfg.publisher_dir()
        # Every later step reads this role's ports from eval.toml, so a server
        # started on others is one they cannot find, or one they find in its
        # place: another Publisher left on the file's port.
        for flag, key, given in (("--port", "port", a.port),
                                 ("--mcp-port", "mcp_port", a.mcp_port)):
            want = cfg.get(a.role, key)
            if given is not None and given != want:
                raise SystemExit(
                    f"{flag} {given}: every later step reads [{a.role}] {key} = "
                    f"{want} from {cfg.file_hint}, so it would not find this "
                    f"server. Fix: set `{key} = {given}` under [{a.role}] there "
                    f"and drop the flag.")
        a.port = a.port or cfg.get(a.role, "port")
        a.mcp_port = a.mcp_port or cfg.get(a.role, "mcp_port")
        a.warm_retrieval = a.warm_retrieval or warm_by_default(
            a.role, a.no_warm_retrieval, os.environ)
        if a.role == "model":
            # Named for the warm-up, and for the line that says which search mode the server ended up in.
            a.environment = a.environment or cfg.get("model", "environment")
            a.package = a.package or cfg.get("model", "package")
    elif not a.server_root:
        ap.error("--server-root is required without --role")
    a.port = a.port or config.BUILTIN[("model", "port")]
    a.mcp_port = a.mcp_port or config.BUILTIN[("model", "mcp_port")]

    root = a.server_root.resolve()
    pidfile = root / "publisher.pid"

    if a.stop:
        if not pidfile.exists():
            print(f"no pidfile at {pidfile}")
            return 1
        info = json.loads(pidfile.read_text())
        try:
            os.killpg(info["pid"], signal.SIGTERM)
            # Wait for it to go. A start right after a stop that returned early
            # met the old server still holding publisher.db's lock, and the new
            # one failed to initialise while its port answered.
            if not gone(info["pid"], 20):
                os.killpg(info["pid"], signal.SIGKILL)
                gone(info["pid"], 5)
            print(f"stopped pid {info['pid']} (port {info['port']})")
        except ProcessLookupError:
            print(f"pid {info['pid']} was not running")
        pidfile.unlink()
        return 0

    if a.materialize_simulate and not a.watch_env:
        raise SystemExit("--materialize-simulate needs --watch-env: Publisher simulates "
                         "only the packages watch mode serves from source, and refuses to "
                         "start without one")
    if a.warm_retrieval and not (a.environment and a.package):
        raise SystemExit("--warm-retrieval needs --environment and --package")
    if a.publisher_dir:
        # Resolved: it is also the child's cwd, so a relative path would be read
        # twice over, once from here and once from inside itself.
        a.publisher_dir = a.publisher_dir.resolve()
        server: pathlib.Path | list[str] = a.publisher_dir / "dist" / "server.mjs"
        derived = True
        if not server.exists():
            raise SystemExit(f"{server} not found; build Publisher first")
        cwd = a.publisher_dir
    elif cfg is not None:
        version = cfg.get("paths", "publisher_version")
        server = npx_launch(version)
        derived = derived_names(version)
        cwd = a.server_root.resolve()
        print(f"no built Publisher clone: running {NPX_PACKAGE}@{version or 'latest'}"
              + ("" if version else f". Pin it with [paths] publisher_version in "
                 f"{cfg.file_hint}, so every run is answered by the same server"))
    else:
        raise SystemExit("--publisher-dir is required to start without --role. "
                         "Build Publisher (bun run build), or pass --role and "
                         "--set to run the published server through npx")
    for key, port in (("port", a.port), ("mcp_port", a.mcp_port)):
        if listening(port):
            fix = (f"change `{key}` under [{a.role}] in {cfg.file_hint}; every "
                   f"later step reads the port from there"
                   if cfg is not None else f"pass another --{key.replace('_', '-')}")
            raise SystemExit(f"port {port} is already in use. If it is this "
                             f"server from an earlier start, --stop it first; "
                             f"otherwise {fix}.")

    if cfg is not None:
        clash = port_clash(cfg, a.role, a.port, a.mcp_port)
        if clash:
            raise SystemExit(clash)

    root.mkdir(parents=True, exist_ok=True)
    if cfg is not None and a.role == "truth":
        laid = lay_record(cfg)
        if laid:
            print(f"history package: {laid}")
    changed, previous = (write_config(root, role_config(cfg, a.role))
                         if cfg is not None else (False, None))
    env = server_env(os.environ, root, derived, picker=a.role != "truth")
    if cfg is not None and a.role == "model" and cfg.get("model", "versioning") is not None:
        # Unset leaves the server's default (on, from 0.13).
        env["PUBLISHER_PACKAGE_VERSIONING"] = "on" if cfg.versioned() else "off"
    if a.allow_proxy:
        env["PUBLISHER_ALLOW_PROXY_CONNECTIONS"] = "true"
    if a.trace_retrieval:
        env["PUBLISHER_MCP_TRACE"] = "retrieval"
    if a.watch_env:
        env["PUBLISHER_WATCH_ENVIRONMENTS" if derived else "PUBLISHER_WATCH"] = a.watch_env
    seed, why = init_decision(root, a.reinit, changed)
    print(why)
    stale_watch = watch_note(a.watch_env, seed, root,
                             None if a.publisher_dir else version)
    if stale_watch:
        print(stale_watch)
    note = retrieval_note(env) if a.role != "truth" else None
    if note:
        print(note)
    if a.role != "truth":
        try:
            served_config = json.loads((root / "publisher.config.json").read_text())
        except (OSError, ValueError):
            served_config = None
        print(picker_line(env, served_config))
    cmd = server_cmd(server, root, a.port, a.mcp_port, seed, derived,
                     simulate=a.materialize_simulate)
    if a.materialize_simulate:
        print("simulated materialization: tables are planned and routed, never built; "
              "restart without --materialize-simulate to build")
    logfile = root / "publisher.log"
    log_start = logfile.stat().st_size if logfile.exists() else 0   # this start's lines follow
    log = logfile.open("a")
    p = subprocess.Popen(
        cmd, cwd=str(cwd), stdout=log, stderr=log, env=env,
        start_new_session=True)   # its own session: the shell's exit cannot reach it
    pidfile.write_text(json.dumps({"pid": p.pid, "port": a.port, "mcpPort": a.mcp_port,
                                   "startedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                              time.gmtime())}))

    deadline = time.time() + a.wait
    while time.time() < deadline:
        if p.poll() is not None:
            if changed:
                restore_config(root, previous)
            mine = logfile.read_bytes()[log_start:].decode(errors="replace")
            print(old_node(mine) or
                  f"server exited with {p.returncode}; see {root / 'publisher.log'}")
            return 1
        mine = logfile.read_bytes()[log_start:].decode(errors="replace")
        failed = [l for l in mine.splitlines() if "PUBLISHER_INIT_FAILED" in l]
        if failed:
            # The REST port answers before storage initialises, so a server that
            # failed to start can still look alive. Its own signal says otherwise.
            os.killpg(p.pid, signal.SIGTERM)
            if changed:
                restore_config(root, previous)
            print(f"the server failed to initialise: {failed[-1].strip()[:400]}")
            return 1
        # PUBLISHER_READY is the server's own word that it serves; the REST port
        # alone answers before storage has initialised.
        if alive(a.port) and "PUBLISHER_READY" in mine:
            errs = [l for l in mine.splitlines() if "load_errors=" in l]
            print(f"serving: http://localhost:{a.port}  mcp: http://localhost:{a.mcp_port}"
                  f"  pid {p.pid}  log {root / 'publisher.log'}")
            if errs and "load_errors=0" not in errs[-1]:
                print(f"  ! {errs[-1].strip()} -- a package failed to load; it will "
                      f"answer HTTP and serve nothing (check the log)")
                return 2
            if a.warm_retrieval:
                status, line = warm_retrieval(a.port, a.mcp_port, a.environment,
                                              a.package)
                print(f"  {line}")
                # Not a server failure: it started and serves. 3 means it is
                # not ready to measure (pin_rules.ready); a server with no
                # embedding provider is ready, as lexical, and the line says so.
                if status not in ("ready", "lexical"):
                    return 3
            if a.role != "truth" and a.environment and a.package:
                # The mode it ended up in, from an answer: what R pins and every search number names.
                print(search_mode_line(a.mcp_port, a.environment, a.package, env, served_config)[1])
            return 0
        time.sleep(1)
    # Stopped, not left running. A server still starting may or may not have
    # read the new config yet, and restoring the file under a live one would
    # leave a store nobody can name. Stopped with the old file back, the next
    # start sees the change and passes --init again.
    try:
        os.killpg(p.pid, signal.SIGTERM)
        p.wait(timeout=15)
    except (ProcessLookupError, subprocess.TimeoutExpired):
        pass
    pidfile.unlink(missing_ok=True)
    if changed:
        restore_config(root, previous)
    print(f"no answer on port {a.port} after {a.wait}s, so the server was "
          f"stopped; see {root / 'publisher.log'}. Fix: pass a longer --wait")
    return 1


if __name__ == "__main__":
    sys.exit(main())
