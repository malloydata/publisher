# Optimizing a model locally

Run the optimize workflows (`workflows/`) on a laptop: Claude Code, two
local Publishers, and plain files for storage. No host is needed. This file
is the "host's setup" the workflows refer to, for that case.

**A local speed loop forecasts to choose, and builds to measure, on a direct
connection.** The simulator's forecast picks a candidate. On a direct
connection (local DuckDB files, or your own warehouse credentials), the
local model server then builds its tables for real (`malloy-pub
materialize`), and a confirm replay (`R measure --confirm`) measures them:
`improve-latency.md`, step 3.7. Over a proxy to a host, the tables are the
host's: the candidate stays `predicted`, and the measured check comes only
after a person publishes, from a confirm replay on the host. `eval.py publish`,
`experiment start` and `experiment sync` refuse when the model server reaches
its data through a proxy to a host (`type: "publisher"`), since a publish
would build through the host. They refuse too when the server's connection
list cannot be read. `--allow-proxy-connections` overrides both. A quality loop is not
affected: it reloads the watched package.

## The commands, start to finish

`E` is `python3 skills/eval-loop/scripts/eval.py`. `R <verb>` is
`skills/eval-loop/scripts/R <verb>`, a small sh script that runs
`python3 skills/eval-loop/scripts/record.py <verb> --set "$R_SET" --out "$R_OUT"`
and then your flags: the verb comes first. Both run from a clone of this
repository. Set the two variables before you start Claude Code, so every
command it runs has them:

    export R_SET=<set> R_OUT=<work>/opt
    claude

Calling `python3 skills/eval-loop/scripts/record.py <verb> --set <set> --out
<work>/opt` yourself does the same.

Do not keep a command or several flags in one shell variable (`R="python3
…"`, then `$R measure`). zsh does not split an unquoted variable into words,
so the command reaches the shell as one word and fails. Type flags out, or
use an array: `flags=(--count-rows --label s1); skills/eval-loop/scripts/R
exec -- EVAL simulate --set <set> "${flags[@]}"`.

    # 1. a truth package for the target, outside the target's folder
    python3 skills/eval-answer/scripts/init_truth_package.py \
      --package <repo>/<target> --out <work>/optimization --name optimization

    # 2. eval.toml in <set> (below), then two Publishers, both watching
    E serve model --set <set> --watch-env <model env> --reinit
    E serve truth --set <set> --watch-env <truth env> --reinit

    # 3. store the set once, from a set folder you have
    R set-rows --from <a set folder>
    R push

A set that arrives with keys needs each `rows` or `scalar` key's value in
`golden.value` (the truth query's result), and both of its queries written
against the truth package, before `verify_goldens.py --promote` can verify
it: `skill:eval-import`, `reference/case-format.md`, "A set that arrives with
keys".

    # 4. the history app, once
    python3 skills/eval-loop/scripts/history_model.py --target <target> \
      --local <work>/optimization/rows --package <work>/optimization \
      --set <set> --new-package

Then start Claude Code in the clone and say, for example:

> Read skills/eval-loop/workflows/concepts.md and
> skills/eval-loop/reference/optimizing-locally.md, then run
> skills/eval-loop/workflows/measure-quality.md on `<target>`. The set is
> `<set>`. `R <verb>` is `skills/eval-loop/scripts/R <verb>` (the verb
> first, then the flags); R_SET and R_OUT are set.

Use `improve-quality.md` to improve the model; `measure-latency.md` to time
the queries, which proposes nothing, and `improve-latency.md` to propose a
change that makes them faster; `review-set.md` to accept or reject keys.
`sample-logs.md` and `optimize-quality.md` need a host's question logs: run
them on a host.

`--reinit` is for the first start only. Leave it out after that.

## What you need

- Node.js 24 or newer for Publisher, and Python 3.11 or newer.
- Claude Code, with `claude` on your PATH: the scripts start the answerer,
  the judge and the other agents with it. They cost money: `R measure` caps
  each quality run at $15 (`--max-cost-usd`).
- Publisher: a built clone (`bun install`, then `bun run build`), or none,
  in which case `serve` runs the published server through npx. Pin its
  version with `[paths] publisher_version` so every run uses the same one.
- The target package in a git repository. Improve loops edit its files.

## eval.toml

Put it in `<set>`, the folder a run works on. Paths resolve from the file.

    [model]                     # the server the answerer queries
    environment = "local"
    package     = "<target>"
    repo        = "<repo>/<target>"
    port        = 4811
    mcp_port    = 4812

    [truth]                     # the server only the scripts reach
    environment = "opt"
    package_dir = "<work>/optimization"
    port        = 4881
    mcp_port    = 4882

    [paths]
    workdir = "<work>/runs-root"

    [storage]
    kind = "local"              # rows go to <work>/optimization/rows/

`set.json` names the truth package: `"truthPackage": "optimization"`.

**The history package's name.** Locally it is the truth package: the truth
server serves `[truth] package_dir` under the name in set.json's
`truthPackage`, whatever the folder is called. Step 1 names it
`optimization`, the name a host uses. A set made when each target had a
history package of its own names it `<target>-opt`, and then every address
below takes `<target>-opt` where it says `optimization`, and `pull_set.py`
takes `--package <target>-opt`. To see the name the running server uses,
list its packages: `curl -s http://localhost:4881/api/v0/environments/opt/packages`
(`[truth] port` and `environment` from eval.toml).

Leave `[storage]` out and the conductor asks you whether you want local files or a
loader command, and writes your answer here.

Leave `[published]` out on a local run: it names a host that holds the
target's published version, and a laptop has none. Each measurement then
prints "no [published] in eval.toml: the served model is not compared with
the published version". That line is expected. Do not add `[published]` to
silence it.

**Run improve from a different session than the one that wrote the set.**
An agent that authored or derived the keys has seen the holdout and test
keys too, and the improve loop's conductor must never see one ("Who reads
which key" in `workflows/concepts.md`). Write or import the set in one
Claude Code session, then start a new one to run `improve-quality`.

## Which skills the answerer holds

The answerer holds the skills of one manifest group, so a run measures the
model as an agent with those skills meets it. By default that is this
checkout's `publisher-local#analysis`. To measure the skills a host ships
instead, point `[paths] skills_root` at that host's skills checkout and name
its manifest:

    [paths]
    skills_root = "<the host's skills checkout>"

    [answerer]
    manifest = "analysis-app"     # or another manifest that checkout ships

A host's skills checkout may ship one manifest per surface, for example one
for its in-app chat (`analysis-app`) and one for what its IDE install adds
(`modeling-ide`); its own README says which is which. A skill is taken from
the skills root when it holds one, else from this checkout: so the host's
own skills come from the skills root, and the malloy-* skills from this
checkout unless the root carries its own copies. The eval-* skills always
come from this checkout.
`--answerer-manifest` on `eval.py run` wins over the file. Each run records
what the answerer held in its `run.json`: `answererManifest` and
`answererSkills`.

## Why two servers, and why both watch

- **The model server** serves only the target. An answerer can reach
  anything it serves, so the history package, which holds every answer key, is
  never served there. `R measure` refuses a server that serves it.
- **The truth server** serves the history package: the truth model the keys are
  derived on, the history model, the app, and the rows under `rows/`.
- **The model server must watch the target.** The improve loops edit the
  target's files and reload them. A published version never changes, so a
  reload answers it unchanged and every candidate would measure the base.
  `R begin` checks before an improve loop starts (`GET
  /api/v0/watch-mode/status` on the model server) and refuses with the fix.
  You can also look for the package as a symlink under the server root's
  `publisher_data/<env>/`.
  The fix: stop the server, then `E serve model --set <set> --watch-env <env>`,
  with `--reinit` once if the package was first loaded without watching.
- **The truth server watches the history package** so the app reads new rows as
  soon as `R push` writes them, with no rebuild.

## How each "host's setup" step is done locally

| The workflow says | Locally |
|---|---|
| pull the set into `<set>` | `python3 skills/eval-loop/scripts/pull_set.py --target <target> --out <set> --publisher http://localhost:4881 --environment opt --local <work>/opt` (eval.toml in `<set>` is kept) |
| load the rows | `R push` |
| an editable copy of the target | the watched package in your repository. Work on a branch. |
| serve the base while a candidate is open (`R measure --rerun` on the base) | check out the base's commit in the watched package (for the first candidate, the branch point; after a kept one, its commit), rerun, then check the candidate's commit out again |
| open a pull request | yours to open from that branch. Run `R pr --url <url>` only once one exists. |
| an editable copy of the history package | `[truth] package_dir` itself (`<work>/optimization` above). There is no pull request. |
| the logs query | none locally. For a latency workload, write `workload.jsonl`. For history, read a Publisher's logs store with `E local-history --set <set> --publisher http://localhost:<port> --out <dir>`, or its log with `--log <server root>/publisher.log` when it has no store. A model server serve.py started has the store's package off, so read its log. |
| a token | none: a local Publisher takes no token. |
| check a data claim with a query | ask the model server: a source of the target, or a bare `connection.table()` source. Ask the model server, not the truth server: the truth server answers from the frozen truth model the keys were derived on, not from the target you are editing. When this session has the `malloy` MCP tools connected to the model server, use `execute_query`. Otherwise use its REST query endpoint, with `[model] port` and `environment` from eval.toml: `curl -s -X POST http://localhost:<port>/api/v0/environments/<env>/packages/<target>/models/<model path>/query -H 'content-type: application/json' -d '{"query":"run: <source> -> { ... }","compactJson":true}' \| jq -r .result`. There is no `E` verb for it, and no script to write. |

## Where results land

| What | Where |
|---|---|
| each run (answers, transcripts, verdicts) | `[paths] workdir`/`runs/<label>/` |
| the rows `R` stores | `<work>/optimization/rows/<table>/`, one file per batch |
| `R`'s state, and CSVs not yet pushed | `<work>/opt/` |
| the app | `http://localhost:4881/environments/opt/packages/<history package>/index.html?target=<target>`, where `<history package>` is set.json's `truthPackage`: `optimization`, or `<target>-opt` for an older set |

Rebuild the app (step 4) only when `eval-loop` changes. Add `?check=1` to
its address to see a banner that says whether any section failed.

## Latency, measured locally

**A table's time is measured only over the built table.** Until it is
built, its effect is predicted (`simulate`), and no skill quotes a simulated
latency or cost as the table's: the rule in
[the materialization design](../../../docs/materialization-dev-experience-design.md).
How simulation works: [Simulated materialization](../../../docs/materialization.md#simulated-materialization).

**On a direct connection, build it here.** A local Publisher started without
`--materialize-simulate` builds `#(materialize)` and `#(rollup)` tables into
the source's own connection: `malloy-pub materialize --url <model server>
--environment <env> --package <target> --wait`. Each replayed query's
`servedFrom` and path then say whether a table answered it, and `R measure
--confirm <candidate>` records the measured effect. On a package's own
`duckdb` connection the tables live in the server's memory: a restart, or a reload of the watched
package (any edit), unbinds them until the next build. A build on a direct
warehouse connection writes tables into that warehouse: ask first.

**Over a proxy to a host, never.** Its tables are the host's. A local build
would write through the host's warehouse, and `R measure --confirm` refuses
there. The candidate stays `predicted` until a person publishes and a
confirm replay on the host measures it.

**Compare times from one session.** The same model, replayed on the same
laptop overnight and again in the afternoon, measured 2.5 times apart. The
same-answers verdict holds across sessions; a speed-up does not. Replay the
base on the same server right after the candidate, and quote the times
against that replay.

Say which connection produced the timing:

- **A direct connection** to the warehouse: the time is from this laptop to
  the warehouse.
- **A proxy connection to a host** (`type: "publisher"`, which a host's dev
  command writes): each query runs on the host's warehouse through the
  proxy, so the time includes that extra hop.

**A replay costs warehouse time.** It runs every workload query 3 times,
cold, against the real warehouse, and `simulate --count-rows` adds one count
per source. Before replaying against a production warehouse, tell the person
how many queries will run and ask. Do not ask again when the set's
`eval.toml` records their yes (`[performance] replay_approved = true`). To
run fewer, replay a smaller written workload (`R measure --workload <file>`),
or pass `query-replay`'s own `--only <qid>` after `--`. Keep the 3
repeats: a replay is compared only with one replayed the same way.

## An extract, dry-run locally

A local server with no managed DuckLake destination cannot load a package
that declares `#(extract)`. The dry run fails with `extract-into-invalid` (no
managed DuckLake connection by the `into=` name) or
`extract-destination-unconfigured` (one, but no storage destination over its
catalog). Both are declaration findings: they fail the whole load, before
any origin is described. `simulate` says so on its "dry run:" line.

To check an extract locally, give the environment both halves over one
DuckLake catalog. The catalog must be a Postgres database: Publisher matches
a destination to its connection by the catalog's host, port, database and
`metadataSchema` (docs/ducklake.md).

- A `connections` entry named as `into=` names it (`lake`, say), with
  `"type": "ducklake"`, `"managed": true`, and `ducklakeConnection.catalog`
  and `storage.bucketUrl` (a local directory works).
- A `storageDestinations` entry with the same catalog and data path, and a
  `destinationSchema` that is not `main` and not one the connection reads.
  No build creates that schema: create it in the catalog first.

Put both lists in a JSON file beside eval.toml, `{"connections": [...],
"storageDestinations": [...]}`, and name it under `[model]` as
`environment_file = "environment.json"`. `E serve model` writes them into
the model server's environment. The file holds the catalog's password, so
keep it out of eval.toml and out of git. Restart with `--reinit` after
changing it.

A package whose only tables are extracts comes back from Publisher's dry run
with no build plan: Publisher sends one only when the package also declares a
persist source. The package loaded, so every declaration bound, but the dry
run did not say whether each extract is planned or refused. simulate reports
that as not checkable here. On the model server, which watches the package,
`GET …/packages/<target>/build-plan` lists each extract, and `GET
/api/v0/status` gives its state.

A dry run builds nothing. A real build needs a server started without
`--materialize-simulate`, which refuses every build, and a person's yes:
it runs the extract's query on the origin. Over a `publisher` proxy, a dry run asks the host to
describe the extract's origin; when the host cannot, the extract is refused
alone as `extract-origin-unreachable`, and simulate reports the dry run as
not checkable here.

A local build binds until the package next reloads. Publisher does not
restore a watched package's tables from its own builds when the server was
started with `--init`, which a fresh or `--reinit` start is. After any edit
the extract is `awaiting_build` again, and its queries fail with
`SOURCE_REFUSED` (`finding.code` `load-table-unbuilt`, with an `extract` object), until it is built again.

## What a local run cannot do

- Read a host's question logs, so `sample-logs` does not run here.
- Build a table through a proxy to a host, so such a table's time is never
  measured here.
- Publish. A person publishes the target, and the host serves the result.
