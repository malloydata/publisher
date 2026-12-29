#!/usr/bin/env python3
"""A set's run configuration, resolved in one place. Stdlib only.

A set directory may carry `eval.toml`, or `eval.json` of the same shape, naming
the servers and paths every step of a run needs:

    [model]                    # the Publisher the answerer queries
    environment = "examples"
    package     = "storefront"
    repo        = "../.."      # the model package directory
    port        = 4811         # publisher / mcp_url derive from the ports
    mcp_port    = 4812

    [truth]                    # the second server, serving the truth package
    environment = "truth"
    port        = 4881
    mcp_port    = 4882

    [paths]
    workdir = "~/.malloy-eval/storefront-tour"   # runs, packages, server roots

    [performance]              # query_replay.py; all optional
    budget_ms    = 2000        # a query slower than this is marked slow
    repeats      = 3           # timed calls per query, after one warm-up
    latency_band = 0.2         # a change under 20% is noise, not faster or slower
    min_delta_ms = 30          # and so is a change under 30 ms, whatever its share
    serving = "warehouse"      # where a stored table may live: warehouse, lake, either

A value is taken from a flag first, then this file, then `set.json`, then a
built-in. Relative paths in the file resolve against the file's own directory,
so a command reads the same from any working directory.

No built-in names an example. Every script once defaulted to `--environment
samples --package ecommerce`, a set that happened to be first; on any other set
the default queried a package nobody chose and every case 404'd. A missing
environment or package is now an error that names the key to set.

Built-ins exist only for what has one right answer on a laptop: ports, the
clone this file lives in, and a work directory outside the repository. The truth
server's built-ins apply only when the file HAS a [truth] section (an empty one
will do), because only then does `serve.py --role truth` start that server from
the same values. Without one the set has no truth server, and no script guesses
a port for it: a guessed address that answers nothing reads as a drifted
golden, not as a check that could not run.

Guard bypasses (`--skip-golden-check`, `--no-retrieval-gate`, ...) are never read
from here. A bypass written into a file is on for every run that follows.
"""
from __future__ import annotations

import hashlib
import json
import pathlib
import sys
from typing import Any

try:
    import tomllib  # Python 3.11+
except ImportError:  # pragma: no cover - exercised by patching in the tests
    tomllib = None  # type: ignore[assignment]

CLONE = pathlib.Path(__file__).resolve().parents[3]

# The one definition of what the file may hold. "path" values resolve against
# the file's directory.
SCHEMA: dict[str, dict[str, Any]] = {
    "model": {"environment": str, "package": str, "repo": "path",
              "port": int, "mcp_port": int, "publisher": str, "mcp_url": str,
              # A JSON file of the model environment's `connections` and
              # `storageDestinations`, which `eval.py serve model` writes into
              # the server's config: a managed DuckLake connection and its
              # destination, to dry-run or build an #(extract) locally. Kept
              # out of this file because it holds credentials.
              "environment_file": "path"},
    # `version`: the published version of the truth package to read (on a
    # published server, the history package). Unset, `latest`. Name it when the newest
    # version is not latest: a version whose search index failed to build is
    # served but never made latest. Every read of the history package takes it:
    # the truth model, its queries, the set and the stored answers.
    "truth": {"environment": str, "port": int, "mcp_port": int,
              "publisher": str, "package_dir": "path", "version": str},
    # `publisher_version`: the npm release `eval.py serve` runs through npx
    # when there is no built clone. Pin it: a run records which server answered.
    "paths": {"publisher_dir": "path", "skills_root": "path", "workdir": "path",
              "publisher_version": str},
    # `manifest`: the manifest (or `name#group`) whose skills the answerer
    # loads, read from [paths] skills_root's manifests/ (else this checkout's).
    # Unset, eval-loop's agent_harness.default_manifest picks. The
    # --answerer-manifest flag wins over it; run.json records the one used.
    "answerer": {"manifest": str},
    # Where finished runs are shared (eval-loop's run_store.py): a folder, or
    # commands for anything else. Unset, runs stay in the workdir.
    "store": {"path": "path", "push": str, "pull": str, "list": str},
    # How a query replay times queries (eval-loop's query_replay.py), and the
    # speed objective a simulation scores options against (simulate.py).
    # `budget_ms` marks a query slow; unset, a replay only reports times.
    # `objective` is what to aim for: `targets` (the default: the cheapest
    # option that meets every domain's freshness and tail targets,
    # domains.py), `latency` (the share of queries over `slow_query_ms`,
    # then the p95, then the p50, each query counted as often as it runs),
    # `weighted_ms` (each query's time by how often it ran) or `p95_ms`. The `max_*` keys are limits an option must
    # meet; the `usd_*` keys are prices, which turn build time and bytes into
    # money; `table_read_ms` is the time assumed for a query a small table
    # answers before one is built and measured.
    #
    # Build time is a limit, never netted against query time: tables refresh
    # every `max_staleness_hours` (24, daily, by default; 1 is hourly) and all
    # the builds of a day must fit `max_build_ms_per_day` (one hour of
    # warehouse time by default).
    # Three "slow" numbers, each read only by what it names:
    #   budget_ms      one query in one replay: its median over this is marked slow (SLOW-QUERY)
    #   slow_query_ms  the simulator's objective: the share of a day's runs over this
    #   tail_ms        a domain's target for the slowest 5% of its runs (domains.py)
    "performance": {"budget_ms": "count", "repeats": "count", "latency_band": "fraction",
                    "min_delta_ms": "positive",
                    "objective": str, "max_staleness_hours": "positive",
                    "max_build_ms_per_day": "positive", "max_usd_per_day": "positive",
                    "usd_per_compute_hour": "positive", "usd_per_tb_scanned": "positive",
                    # BigQuery's own unit: dollars per TiB (2^40 bytes) scanned.
                    # usd_per_tb_scanned is per 10^12 bytes; set one of the two.
                    "usd_per_tib_scanned": "positive",
                    "usd_per_gb_month": "positive", "table_read_ms": "positive",
                    # What the managed lake charges to read a table it stores, and to
                    # store it: a table read is priced here, a live query and
                    # a build at the warehouse's price.
                    "lake_usd_per_compute_hour": "positive",
                    "lake_usd_per_gb_month": "positive",
                    "max_query_ms": "positive",
                    # A query slower than this is one a person waits for: the
                    # default objective lowers the share of them first.
                    "slow_query_ms": "positive",
                    # How fast a stored copy of a source is read, in rows a
                    # second, for a table too large to assume small and not
                    # yet measured: a plain aggregate, and a distinct count.
                    # The defaults are what a hosted deployment measured (costmodel.py).
                    "stored_scan_rows_per_second": "positive",
                    "stored_distinct_rows_per_second": "positive",
                    # Each source's table size in bytes, from the warehouse
                    # (`bq show --format=json` numBytes on BigQuery). A stored
                    # copy's build reads all of it, and stores about as much.
                    "source_bytes": "sizes",
                    # How the source warehouse bills (simulate.py's costmodel):
                    # "bytes" (BigQuery on demand), "time" (the slots or compute
                    # units a query uses: BigQuery editions, MotherDuck Pulse;
                    # no dollars are predicted), "uptime" (per second the warehouse runs:
                    # Snowflake, Databricks SQL) or "fixed" (Postgres and the
                    # like: no cost a query). The rest shape that bill.
                    "warehouse_billing": str, "min_bytes_per_query": "positive",
                    "auto_suspend_seconds": "positive", "min_resume_seconds": "positive",
                    "active_hours_per_day": "positive",
                    # The share of each tag's runs a result cache answers, such
                    # as { dashboard = 0.2 }, and how long a cached run takes.
                    "cache_hit_rate": "fractions", "cache_ms": "positive",
                    # A budget as a share of today's cost: 1.1 is 110%.
                    "max_cost_vs_baseline": "positive",
                    # A budget in bytes the warehouse is billed for a day,
                    # for a person who does not know their price.
                    "max_bytes_per_day": "positive",
                    # What the billing account scans free each month
                    # (BigQuery on demand: 1 TiB). Set it only when this
                    # workload is all the account runs.
                    "free_tib_per_month": "positive",
                    "lake_free_compute_hours_per_month": "positive",
                    "lake_free_storage_gb": "positive",
                    # A table this many rows or fewer is read in about
                    # table_read_ms; a larger one must be measured.
                    "small_table_rows": "positive",
                    # Whether the simulator may pick a table that changes the
                    # model (a new source queries are rewritten to read).
                    # Default no: it can change what the agent finds.
                    "allow_model_changes": bool,
                    # Whether a rollup may hold a distinct count whose field
                    # is in its grain (Publisher #2140). Default yes; false
                    # for a server older than that.
                    "rollup_distinct_counts": bool,
                    # Whether the simulator proposes an exact stored result
                    # (`#(materialize)` on a view or named query) for each
                    # slow live query no rollup or copy serves. Default yes.
                    "stored_results": bool,
                    # A table in the simulator's fastest set must earn its
                    # place: save this much query time a day (default
                    # 10000), or move the objective by more than this share
                    # (default latency_band), or a run under slow_query_ms.
                    "min_table_saved_ms_per_day": "count", "min_table_gain": "fraction",
                    # The person said yes to replaying the workload against
                    # this warehouse (eval-loop's optimizing-locally.md): the
                    # conductor asks once and records it here. Read by no script.
                    "replay_approved": bool,
                    # Where a materialized table may live: "warehouse" (the
                    # source's own), "lake" (an `#(extract)` in the
                    # managed lake), or "either". The older name of `serving`. An option that puts one anywhere
                    # else is dropped (`R reject --reason serving_rule`).
                    "table_storage": str,
                    # The targets a person sets (eval-loop's domains.py):
                    # how old each domain's data may be, and how slow its
                    # slowest 5% of runs, each tile and each report's load
                    # may be. `domain` overrides them for one domain, as
                    # [performance.domain.<source>]. `serving` is where
                    # stored tables live: "lake" (the default),
                    # "warehouse" or "either". The slots are how many of a report's
                    # tiles run at once in each place.
                    "freshness_hours": "positive", "tail_ms": "positive",
                    "domain": "domains", "serving": str,
                    "lake_slots": "count", "warehouse_slots": "count"},
    # The server that holds the target's published version: its address
    # and environment. With it, record.py checks before a baseline that the
    # served model is the published version (a host may hand a run an open
    # draft), and pull_set.py can read the set from the history package there.
    "published": {"publisher": str, "environment": str},
    # Where record.py's rows go (eval-loop's record.py, "storage"): `local`
    # files in `dir` (default <[truth] package_dir>/rows), a `command`
    # loader your host gives you (`append`, `create`, `database`), or
    # `manual` (your host loads what R prints). Unset, R push refuses and
    # the conductor asks the person which they want.
    "storage": {"kind": str, "dir": "path", "database": str, "append": str, "create": str, "exists": str,
                "rebuild": str},
    # Who signs off a change to a golden's fixed part (eval-loop's
    # boxes/golden_rules.signoff): `by` a person (the default) or
    # `review_agent`, which only a person turns on and names in
    # `turned_on_by`. Read through golden_rules.signoff, which falls back to a
    # person, and says so, for anything it cannot use.
    "signoff": {"by": str, "turned_on_by": str},
    # The command `R decide` runs to serve each model for its reruns
    # (eval-loop reference/keep-rule.md): `{side}` is `candidate` or
    # `baseline`, `{candidate}` the candidate's id. $R_SERVE overrides it.
    "optimize": {"serve": str},
}

BUILTIN: dict[tuple[str, str], Any] = {
    ("model", "port"): 4811,
    ("model", "mcp_port"): 4812,
    ("truth", "port"): 4881,
    ("truth", "mcp_port"): 4882,
    ("truth", "environment"): "truth",
    # Timed calls per query after one warm-up. Three: every latency decision
    # recorded so far was made at three cold repeats (R measure passed 3), and
    # the keep rule's band was read off those runs; five has no run behind it.
    # Each cold repeat is billed by bytes on a warehouse.
    ("performance", "repeats"): 3,
    # The latency keep rule's band and floor (eval-loop's boxes/decide_rules.py
    # reads them here): a query moved only when its time changed by more than
    # 20% AND by more than 30 ms. 20%: one unchanged package replayed twice
    # on a loaded machine measured 11 to 24% apart. 30 ms: the three timed
    # runs of one fast query on FeederWatch usually differed by 3 to 4 ms and
    # by 25 ms in the worst tenth, so 30 ms is just above that noise. A
    # warehouse is noisier: 100 ms suits one. Set both from the environment's
    # own noise.
    ("performance", "latency_band"): 0.2,
    ("performance", "min_delta_ms"): 30.0,
    # The share a table's gain must clear to earn its place in a simulated
    # option (eval-loop's simulate.py gain_band). Its own number: widening
    # latency_band for a noisy machine must not drop useful tables.
    ("performance", "min_table_gain"): 0.2,
    # The cheapest option that meets every domain's targets (eval-loop's
    # domains.py): fast first, then cheap.
    ("performance", "objective"): "targets",
    # The simulator's slow run: one a person waits for. Not budget_ms (a
    # replay's mark, unset by default) and not tail_ms (a domain's p95 target).
    ("performance", "slow_query_ms"): 1000.0,
    # Daily refresh, and an hour of warehouse time a day to build in.
    ("performance", "max_staleness_hours"): 24.0,
    ("performance", "max_build_ms_per_day"): 3_600_000.0,
    # A warm read of a stored table: 33 to 78 ms measured on a hosted stored
    # copy (FeederWatch, 302,560 rows, 2026-12-03; eval-loop's costmodel.py).
    ("performance", "table_read_ms"): 40.0,
    ("performance", "serving"): "lake",
    # A domain's target for its slowest 5% of runs (domains.py), not one query's.
    ("performance", "tail_ms"): 1000.0,
}


TABLE_STORAGE = ("warehouse", "lake", "either")

# The two targets a domain may set for itself (eval-loop's domains.py).
DOMAIN_KEYS = ("freshness_hours", "tail_ms")


def read_jsonl(p: pathlib.Path) -> list[dict[str, Any]]:
    return [json.loads(l) for l in p.read_text().splitlines() if l.strip()]


def table_storage(cfg: Any) -> str:
    """Where a stored table may live: `[performance] serving` ("lake",
    the default, "warehouse" or "either"). `table_storage` is the older key,
    read when the file sets it. The two set to different places is refused."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    serving = cfg.get("performance", "serving") or "lake"
    v = cfg.get("performance", "table_storage")
    if v is None:
        if serving not in TABLE_STORAGE:
            raise SystemExit(f"Invalid eval.toml on 'performance.serving': expected one of "
                             f"{', '.join(TABLE_STORAGE)}, got {serving!r}. Fix: serving = \"lake\"")
        return serving
    if v not in TABLE_STORAGE:
        raise SystemExit(f"Invalid eval.toml on 'performance.table_storage': expected one of "
                         f"{', '.join(TABLE_STORAGE)}, got {v!r}. Fix: table_storage = \"warehouse\"")
    if "serving" in given and v != serving:
        raise SystemExit(f"Invalid eval.toml on 'performance': serving is {serving!r} and table_storage "
                         f"is {v!r}. Fix: keep serving = \"{serving}\" and delete table_storage, "
                         f"its older name")
    return v


def table_storage_set(cfg: Any) -> bool:
    """Whether the set's eval.toml says where a stored table may live, or
    table_storage() returns its default."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    return "serving" in given or "table_storage" in given


def freshness_set(cfg: Any) -> bool:
    """Whether the set's eval.toml says how old stored data may be, or domains.settings fills in its default."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    return "freshness_hours" in given or "max_staleness_hours" in given


# Folders of a package that hold no model file, beside any whose name starts with ".".
NOT_MODEL_FOLDERS = ("node_modules", "evals", "publisher_data")


def is_model_file(root: pathlib.Path, path: str) -> bool:
    """Whether the file at `path`, under the package folder `root`, is one of the model's own: the one rule for
    it. What tests the model is not, nor is a copy of it: a file in an `evals` folder, an eval set
    (`cases.jsonl`), another package's folder (`publisher.json`: a truth package), `node_modules`,
    `publisher_data`, or a dot folder (a host's dev command keeps its server root, with a copy of every package,
    in `.<host>/`)."""
    p = pathlib.PurePath(path)
    if any(x in NOT_MODEL_FOLDERS or x.startswith(".") for x in p.parts):
        return False
    folders = [root / d for d in p.parents if d.parts]
    return not any((d / f).is_file() for d in folders for f in ("publisher.json", "cases.jsonl"))


def malloy_files(root: pathlib.Path, recursive: bool = True) -> list[pathlib.Path]:
    """The model files of a package folder (is_model_file)."""
    found = root.rglob("*.malloy") if recursive else root.glob("*.malloy")
    return sorted(f for f in found if is_model_file(root, f.relative_to(root).as_posix()))


def within(path: pathlib.Path, directory: pathlib.Path) -> bool:
    """`path` is `directory` itself or anywhere under it, both resolved first.

    Compared by file identity where both exist, not only by spelling. macOS
    volumes are case-insensitive by default and `resolve()` keeps the case it
    was given, so `../PKG` and `../pkg/t` named one directory and compared as
    unrelated, which let the model server serve a truth package. `normcase`
    does not help: it only folds case on Windows.
    """
    path, directory = pathlib.Path(path).resolve(), pathlib.Path(directory).resolve()
    if path == directory or directory in path.parents:
        return True
    try:
        target = directory.stat()
    except OSError:
        return False
    for p in (path, *path.parents):
        try:
            st = p.stat()
        except OSError:
            continue    # not created yet, e.g. an --out about to be written
        if (st.st_dev, st.st_ino) == (target.st_dev, target.st_ino):
            return True
    return False


def enclosing_package(out: pathlib.Path) -> pathlib.Path | None:
    """The Malloy package `out` would sit inside, if any.

    A run directory holds a `model.malloy` snapshot and a built report is a
    Malloy package. Nested in another package, either one puts that package
    into loadErrors, and it serves nothing. That happened to `storefront` once.
    """
    for parent in pathlib.Path(out).resolve().parents:
        if (parent / "publisher.json").exists():
            return parent
    return None


class ConfigError(SystemExit):
    """A config that cannot be used. A SystemExit so a CLI prints just the text.

    Uncaught, it exits 1, because Python prints a SystemExit's text only when
    its code is not an int. `eval.py` catches it and exits 3.
    """


class Config:
    def __init__(self, set_dir: pathlib.Path, path: pathlib.Path | None,
                 data: dict[str, dict[str, Any]], set_meta: dict[str, Any]):
        self.set_dir = set_dir
        self.path = path
        self.data = data
        self.set_meta = set_meta

    @property
    def set_name(self) -> str:
        return self.set_meta.get("name") or self.set_dir.name

    @property
    def has_truth(self) -> bool:
        """The file declares a truth server, with a [truth] section."""
        return "truth" in self.data

    @property
    def file_hint(self) -> str:
        return str(self.path or self.set_dir / "eval.toml")

    def get(self, section: str, key: str) -> Any:
        """The file's value, else set.json's, else the built-in, else None."""
        if (section, key) not in {(s, k) for s in SCHEMA for k in SCHEMA[s]}:
            raise KeyError(f"{section}.{key} is not a config key")
        if key in self.data.get(section, {}):
            return self.data[section][key]
        if (section, key) == ("model", "package") and self.set_meta.get("targetPackage"):
            return self.set_meta["targetPackage"]
        if section == "truth" and not self.has_truth:
            return None
        return BUILTIN.get((section, key))

    def need(self, value: Any, section: str, key: str,
             flag: str | None = None) -> Any:
        """`value` if given, else the config's, else an error that says what to set.

        An empty value is refused, not taken: `--environment ""` once started a
        whole arm against `/environments//`.
        """
        if value == "":
            raise ConfigError(
                f"Invalid {flag or key}: expected a {section} {key}, got an "
                f"empty value. Fix: pass a name, or omit it to use "
                f"{self.file_hint}.")
        if value is not None:
            return value
        got = self.get(section, key)
        if got is not None:
            return got
        what = {"model": "model", "truth": "truth-server"}.get(section, section)
        raise ConfigError(
            f"No {what} {key.replace('_', ' ')} for set '{self.set_name}'. "
            f"Fix: add `{key} = \"<value>\"` under [{section}] in "
            f"{self.file_hint}" + (f", or pass {flag}." if flag else "."))

    # Derived values. A URL is derived from its port unless the file names one,
    # so a port is written once and every script that needs it agrees.
    def model_publisher(self) -> str:
        return (self.get("model", "publisher")
                or f"http://localhost:{self.get('model', 'port')}")

    def model_mcp_url(self) -> str:
        return (self.get("model", "mcp_url")
                or f"http://localhost:{self.get('model', 'mcp_port')}/mcp")

    def truth_publisher(self) -> str | None:
        if not self.has_truth:
            return None
        return (self.get("truth", "publisher")
                or f"http://localhost:{self.get('truth', 'port')}")

    def truth_package_dir(self) -> pathlib.Path:
        return self.get("truth", "package_dir") or (self.set_dir / "truth-package")

    def workdir(self) -> pathlib.Path:
        """Where runs, built packages and server roots go: never the repository.

        A run's directory holds a `model.malloy` snapshot and a built report
        package is a Malloy package; nested inside the package under test,
        either can put that package into `loadErrors`.

        The default carries a hash of the set's path as well as its name. Two
        sets called `tour` in different projects otherwise shared one `runs/`,
        where run labels number from their siblings, so the second set's first
        run came out as `-03` and a comparison of `-02` against `-03` compared
        two different sets as if they were two arms.
        """
        given = self.get("paths", "workdir")
        if given:
            return given
        tag = hashlib.sha256(str(self.set_dir).encode()).hexdigest()[:8]
        return pathlib.Path.home() / ".malloy-eval" / f"{self.set_name}-{tag}"

    def server_root(self, role: str) -> pathlib.Path:
        """The SERVER_ROOT `serve.py --role <role>` uses, so later steps find it."""
        return self.workdir() / "servers" / role

    def publisher_dir(self) -> pathlib.Path | None:
        given = self.get("paths", "publisher_dir")
        if given:
            return given
        here = CLONE / "packages" / "server"
        return here if (here / "dist" / "server.mjs").exists() else None

    def summary(self) -> dict[str, Any]:
        """What run.json records: the file read, and what it said."""
        return {"path": str(self.path) if self.path else None,
                "values": {s: {k: str(v) if isinstance(v, pathlib.Path) else v
                               for k, v in keys.items()}
                           for s, keys in self.data.items()}}


def _read(set_dir: pathlib.Path) -> tuple[pathlib.Path | None, dict[str, Any]]:
    toml_path, json_path = set_dir / "eval.toml", set_dir / "eval.json"
    if toml_path.exists() and json_path.exists():
        raise ConfigError(
            f"{set_dir} has both eval.toml and eval.json. Keep one; two copies "
            f"of the same settings drift apart.")
    if toml_path.exists():
        if tomllib is None:
            raise ConfigError(
                f"{toml_path} needs Python 3.11 or newer to read (this is "
                f"{sys.version.split()[0]}). Fix: run with python3.11+, or "
                f"replace it with eval.json of the same shape.")
        try:
            return toml_path, tomllib.loads(toml_path.read_text())
        except tomllib.TOMLDecodeError as e:
            raise ConfigError(f"{toml_path} is not valid TOML: {e}") from e
    if json_path.exists():
        return json_path, _json_object(json_path)
    return None, {}


def _json_object(path: pathlib.Path) -> dict[str, Any]:
    """A JSON file whose top level is an object, or a ConfigError that says why."""
    try:
        value = json.loads(path.read_text())
    except json.JSONDecodeError as e:
        raise ConfigError(f"{path} is not valid JSON: {e}") from e
    if not isinstance(value, dict):
        raise ConfigError(f"Invalid {path}: expected a JSON object at the top "
                          f"level, got {type(value).__name__}.")
    return value


def _check(path: pathlib.Path, raw: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Validate against SCHEMA and resolve paths against the file's directory."""
    out: dict[str, dict[str, Any]] = {}
    for section, keys in raw.items():
        if section not in SCHEMA:
            raise ConfigError(
                f"Invalid {path} section [{section}]: expected one of "
                f"{', '.join(f'[{s}]' for s in SCHEMA)}.")
        if not isinstance(keys, dict):
            raise ConfigError(f"Invalid {path} on [{section}]: expected a table "
                              f"of keys, got {keys!r}.")
        out[section] = {}
        for key, value in keys.items():
            kind = SCHEMA[section].get(key)
            if kind is None:
                raise ConfigError(
                    f"Invalid {path} key '{key}' under [{section}]: expected "
                    f"one of {', '.join(SCHEMA[section])}.")
            if kind == "path":
                if not isinstance(value, str) or not value:
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a path string, got {value!r}.")
                p = pathlib.Path(value).expanduser()
                out[section][key] = (p if p.is_absolute()
                                     else path.parent / p).resolve()
            elif kind == "count":
                if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a whole number of at least 1, got {value!r}.")
                out[section][key] = value
            elif kind == "fraction":
                if (isinstance(value, bool) or not isinstance(value, (int, float))
                        or not 0 < value < 1):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a fraction between 0 and 1, such as 0.2, "
                                      f"got {value!r}.")
                out[section][key] = float(value)
            elif kind == "positive":
                if (isinstance(value, bool) or not isinstance(value, (int, float))
                        or not value > 0):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a number above 0, such as 24, got {value!r}.")
                out[section][key] = float(value)
            elif kind == "names":
                if (not isinstance(value, list) or not value
                        or not all(isinstance(v, str) and v for v in value)):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a list of names, such as [\"evals\"], "
                                      f"got {value!r}.")
                out[section][key] = list(value)
            elif kind == "sizes":
                if (not isinstance(value, dict) or not value or not all(
                        isinstance(k, str) and k and not isinstance(v, bool)
                        and isinstance(v, (int, float)) and v > 0 for k, v in value.items())):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a table of source names to sizes in bytes, "
                                      f"such as {{ orders = 9.2e9 }}, got {value!r}.")
                out[section][key] = {k: float(v) for k, v in value.items()}
            elif kind == "fractions":
                if (not isinstance(value, dict) or not value or not all(
                        isinstance(k, str) and k and not isinstance(v, bool)
                        and isinstance(v, (int, float)) and 0 <= v <= 1 for k, v in value.items())):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a table of tags to fractions from 0 to 1, "
                                      f"such as {{ dashboard = 0.2 }}, got {value!r}.")
                out[section][key] = {k: float(v) for k, v in value.items()}
            elif kind == "domains":
                bad = (not isinstance(value, dict) or not value or not all(
                    isinstance(k, str) and k and isinstance(v, dict) and v
                    and all(dk in DOMAIN_KEYS and not isinstance(dv, bool)
                            and isinstance(dv, (int, float)) and dv > 0 for dk, dv in v.items())
                    for k, v in value.items()))
                if bad:
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': expected a table per "
                                      f"domain of {' and '.join(DOMAIN_KEYS)}, each above 0, such as "
                                      f"[performance.domain.orders] tail_ms = 800, got {value!r}.")
                out[section][key] = {k: {dk: float(dv) for dk, dv in v.items()} for k, v in value.items()}
            elif kind is bool:
                if not isinstance(value, bool):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected true or false, got {value!r}.")
                out[section][key] = value
            elif kind is int:
                if isinstance(value, bool) or not isinstance(value, int):
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected an integer, got {value!r}.")
                if not 1 <= value <= 65535:
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a port from 1 to 65535, got "
                                      f"{value}.")
                out[section][key] = value
            else:
                if not isinstance(value, str) or not value:
                    raise ConfigError(f"Invalid {path} on '{section}.{key}': "
                                      f"expected a non-empty string, got {value!r}.")
                out[section][key] = value
    return out


def load(set_dir: pathlib.Path) -> Config:
    set_dir = pathlib.Path(set_dir).resolve()
    path, raw = _read(set_dir)
    data = _check(path, raw) if path else {}
    meta_path = set_dir / "set.json"
    meta = _json_object(meta_path) if meta_path.exists() else {}
    return Config(set_dir, path, data, meta)
