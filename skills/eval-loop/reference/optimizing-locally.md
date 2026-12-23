# Optimizing a model locally

Run the optimize workflows (`workflows/`) on a laptop: Claude Code, two local
Publishers, and plain files for storage. This file is the "host's setup" the
workflows refer to.

**A local latency loop forecasts to choose, and builds to measure, on a direct
connection.** The simulator's forecast picks a candidate. On a direct
connection (local DuckDB files, or your own warehouse credentials) the model
server builds its tables (`malloy-pub materialize`) and a confirm replay
(`R measure --confirm`) measures them (`improve-latency.md`, step 3.7). Over a
proxy to a host the tables are the host's: the candidate stays `predicted`
until a person publishes and a confirm replay runs on the host.
`eval.py publish`, `experiment start` and `experiment sync` refuse when the
model server reaches its data through a proxy to a host (`type: "publisher"`)
or its connection list cannot be read; `--allow-proxy-connections` overrides
both. A quality loop is not affected.

## The commands, start to finish

`E` is `python3 skills/eval-loop/scripts/eval.py`. `R <verb>` is
`skills/eval-loop/scripts/R <verb>`, which runs
`python3 skills/eval-loop/scripts/record.py <verb> --set "$R_SET" --out "$R_OUT"`
and then your flags: the verb comes first. Set the two variables before you
start Claude Code:

    export R_SET=<set> R_OUT=<work>/opt
    claude

Do not keep a command or several flags in one shell variable (`$R measure`):
zsh does not split it into words. Type flags out, or use an array:
`flags=(--count-rows --label s1); skills/eval-loop/scripts/R exec -- EVAL simulate --set <set> "${flags[@]}"`.

    # 1. a truth package for the target, outside the target's folder
    python3 skills/eval-answer/scripts/init_truth_package.py \
      --package <repo>/<target> --out <work>/optimization --name optimization

    # 2. eval.toml in <set> (below), then two Publishers, both watching
    #    (add --reinit to each on a release before 0.28.0)
    E serve model --set <set> --watch-env <model env>
    E serve truth --set <set> --watch-env <truth env>

Steps 1 and 2 are all a run needs before `R begin`. `--watch-env` is not
optional for an improve run: `R begin` refuses a model server that does not
watch the target. The run stores the set it measures, `R push` at the end
makes the local store, and `R publish-recording` builds the history app.
Two more steps are for other needs, and a run does not wait for them:

    # 3. only to store a set before any run measured it (to pull or review it)
    R set-rows --from <a set folder>
    R push

A set that arrives with goldens needs each `rows` or `scalar` value in
`golden.value` and both its queries written against the truth package before
`verify_goldens.py --promote` can verify it (`skill:eval-import`,
`reference/case-format.md`, "A set that arrives with keys").

    # 4. only to see the history app before the first run (no --target: one
    #    model reads every target). R publish-recording builds it after a run
    python3 skills/eval-loop/scripts/history_model.py \
      --package <work>/optimization --set <set> --new-package

Then start Claude Code in the clone and say, for example:

> Read skills/eval-loop/workflows/concepts.md and
> skills/eval-loop/reference/optimizing-locally.md, then run
> skills/eval-loop/workflows/measure-quality.md on `<target>`. The set is
> `<set>`. `R <verb>` is `skills/eval-loop/scripts/R <verb>` (the verb
> first, then the flags); R_SET and R_OUT are set.

`improve-quality.md` improves the model; `measure-latency.md` times the
queries; `improve-latency.md` proposes a faster change; `review-set.md`
accepts or rejects goldens. `sample-logs.md` and `optimize-quality.md` need a
host's question logs.

`--reinit` is for the first start only.

A paid step runs for minutes: an answer run of 88 questions took about four.
Give its command a timeout longer than that. Some hosts move a foreground
command to the background after a few minutes, or cut it. There, start the
step so it does not depend on the shell that started it (`nohup <the R
command> > step.log 2>&1 &`), and read its log in short commands until it
ends. Do not start it a second time while the first is alive. `R show` says
what a step that was cut left behind.

## What you need

- Node.js 24 or newer for Publisher, and Python 3.11 or newer (any 3.11: the
  scripts use nothing added after 3.11.0).
- Claude Code, with `claude` on your PATH: the scripts start the agents with
  it. `R measure` caps each quality run's cost (`--max-cost-usd`).
- Publisher: a built clone (`bun install`, `bun run build`), or none, and
  `serve` runs the published server through npx. Pin its version with
  `[paths] publisher_version`.
- The target package in a git repository. Improve loops edit its files.

## eval.toml

Put it in `<set>`. Paths resolve from the file.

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

**The history package's name** is the truth package's: the truth server
serves `[truth] package_dir` under set.json's `truthPackage`. An older set
names it `<target>-opt`; then every address below takes `<target>-opt`, and
`pull_set.py` takes `--package <target>-opt`. To see the name, list the truth
server's packages: `curl -s http://localhost:4881/api/v0/environments/opt/packages`.

Leave `[storage]` out and the conductor asks whether you want local files or
a loader command, and writes the answer here.

**A set whose truth package is in a repository** (the bundled examples, such
as `examples/storefront-evals/storefront-tour`): the default rows folder,
`<[truth] package_dir>/rows`, would be inside that repository. Copy the truth
package outside it and point `[truth] package_dir` at the copy, so the truth
server serves it. The copy is the history package: the rows go to
`<copy>/rows`, and `R publish-recording` builds the app into the package that
holds `[storage] dir`, or the one `--package` names. Pointing only
`[storage] dir` at a copy builds the app where no server serves it.
Copy the set beside it, and set `[paths] workdir` in the copy (`"../work"`
puts it beside both): left unset, the runs, simulations and server roots go
to `~/.malloy-eval/<set>-<hash>/`, away from the copy.

Leave `[published]` out on a local run. Each measurement then prints "no
[published] in eval.toml: the served model is not compared with the published
version"; that is expected.

**Run improve from a different session than the one that wrote the set.** An
agent that authored the goldens has seen the holdout and test goldens ("Who
reads which golden" in `workflows/concepts.md`).

## Which skills the answerer holds

By default the answerer holds this checkout's `publisher-local#analysis`
manifest group. To measure the skills a host ships, point `[paths]
skills_root` at that host's skills checkout and name its manifest:

    [paths]
    skills_root = "<the host's skills checkout>"

    [answerer]
    manifest = "analysis-app"     # or another manifest that checkout ships

A skill comes from the skills root when it holds one, else from this
checkout. The eval-* skills always come from this checkout.
`--answerer-manifest` on `eval.py run` wins over the file. Each run records
`answererManifest` and `answererSkills` in its `run.json`.

## Why two servers, and why both watch

The model server serves only the target, because the answerer can reach
anything it serves; `R measure` refuses a model server that serves the history
package. The truth server serves the history package (truth model, history
model, app, rows). Pins and readiness are in `reference/pinning-a-run.md`.

The model server must watch the target, or every reload answers the published
version unchanged and every candidate measures the base. `R begin` checks
(`watchedEnvironment` on `GET /api/v0/status`) and refuses with the fix: stop the server,
then `E serve model --set <set> --watch-env <env>`. From 0.28.0 the flag
takes effect on any boot and the server reads the package from its source
directory; on an older pinned release add `--reinit` once if the package was
first loaded without watching. The truth server
watches the history package so the app reads new rows after `R push`.

**One rebuild an edit, and a whole index.** A server that watches recompiles a
saved file by itself and builds its search index again. Do not reload it as
well: the second build starts over the first, and a check can then meet an
index with fields missing. `R measure` may follow an edit at once: before it
pays for an answer it waits until the server serves the files on disk and
holds that load: up to a minute, and up to ten more while the server is
loading, which a large package needs. For files it has not seen served, it
asks the server for one reload, because only the reply says which files were
read, and then waits for the index. A reload that has not answered yet is not
sent again. It refuses, with nothing paid, when the files do not compile, the
server goes on loading, or the server, watching or not, serves other files
than the ones in `[model] repo`. A model file the server does not show (an
`index.malloy` hides it) cannot be compared: `R` says "cannot tell", names it
and goes on. Save nothing while a
measurement runs: when the model changes, no further answer or verdict is paid
for, the run is set aside, and you measure again. Before every measurement `R`
also waits for the index build to finish, reads the
build's report (`GET .../packages/<package>/embedding-index`), and refuses an
index that is not whole: a step that failed or was capped, a field with no
question written, rows with no vector, or no vectors in a run that ranks by
embeddings. A step the build skipped for want of a model, on a server that
has one, needs your reason (`R measure --index-as-is "<the reason>"`). Each
measurement keeps the report as the server gave it, and `R show` says its
line.

## How each "host's setup" step is done locally

| The workflow says | Locally |
|---|---|
| pull the set into `<set>` | `python3 skills/eval-loop/scripts/pull_set.py --target <target> --out <set> --publisher http://localhost:4881 --environment opt --local <work>/opt` (eval.toml in `<set>` is kept) |
| load the rows | `R push` |
| an editable copy of the target | the watched package in your repository, on a branch |
| serve the base while a candidate is open (`R measure --rerun` on the base) | check out the base's commit (the branch point, or a kept candidate's commit), rerun, then check the candidate's commit out again |
| open a pull request | yours to open from that branch, or from the one `R definitions` names; run `R pr --url <url>` once it exists |
| an editable copy of the history package | `[truth] package_dir` itself; no pull request |
| the logs query | none locally. For latency, write `workload.jsonl`. For history, `E local-history --set <set> --publisher http://localhost:<port> --out <dir>`, or `--log <server root>/publisher.log` for a server with no logs store (a serve.py model server has none) |
| a token | none |
| check a data claim with a query | ask the model server, not the truth server (which answers from the frozen truth model). Use `execute_query` if the `malloy` MCP tools reach the model server, else `curl -s -X POST http://localhost:<port>/api/v0/environments/<env>/packages/<target>/models/<model path>/query -H 'content-type: application/json' -d '{"query":"run: <source> -> { ... }","compactJson":true}' \| jq -r .result` |

## Where results land

| What | Where |
|---|---|
| each run (answers, transcripts, verdicts) | `[paths] workdir`/`runs/<label>/` |
| the rows `R` stores | `<work>/optimization/rows/<table>.parquet`, one typed file per table |
| `R`'s state, and CSVs not yet pushed | `<work>/opt/` |
| the app | `http://localhost:4881/environments/opt/packages/<history package>/index.html?target=<target>` |

Rebuild the app (step 4) only when `eval-loop` changes. Add `?check=1` to its
address for a banner that says whether any section failed.

## Latency, measured locally

**A table's time is measured only over the built table.** Until then its
effect is predicted (`simulate`), and no skill quotes a simulated time or cost
as the table's ([the materialization design](../../../docs/materialization-dev-experience-design.md);
[Simulated materialization](../../../docs/materialization.md#simulated-materialization)).

**On a direct connection, build it here.** A server started without
`--materialize-simulate` builds `#(materialize)` and `#(rollup)` tables into
the source's connection: `malloy-pub materialize --url <model server>
--environment <env> --package <target> --wait`. Each replayed query's
`servedFrom` says whether a table answered it, and `R measure --confirm
<candidate>` records the measured effect. On a package's own `duckdb`
connection the tables live in memory: a restart or any reload unbinds them.
A build on a warehouse connection writes into that warehouse: ask first.

**Over a proxy to a host, never build.** `R measure --confirm` refuses there.

**Compare times from one session.** The same model replayed overnight and in
the afternoon measured 2.5 times apart. Replay the base on the same server
right after the candidate, and quote times against that replay. Say which
connection produced the timing: direct (laptop to warehouse) or a proxy to a
host (`type: "publisher"`, one more hop).

**A replay costs warehouse time.** It runs every workload query several times,
cold, and `simulate --count-rows` adds one count per source. Before replaying
against a production warehouse, tell the person how many queries will run and
ask, unless `eval.toml` records `[performance] replay_approved = true`. To run
fewer, replay a smaller workload (`R measure --workload <file>`) or pass
`query-replay`'s `--only <qid>` after `--`. Keep the repeat count: a replay is
compared only with one replayed the same way.

## An extract, dry-run locally

A local server with no managed DuckLake destination cannot load a package that
declares `#(extract)`: the dry run fails the whole load with
`extract-into-invalid` (no managed DuckLake connection by the `into=` name) or
`extract-destination-unconfigured` (no storage destination over its catalog).
`simulate` says so on its "dry run:" line.

To check one locally, give the environment both halves over one DuckLake
catalog, which must be Postgres (docs/ducklake.md):

- A `connections` entry named as `into=` names it, with `"type": "ducklake"`,
  `"managed": true`, `ducklakeConnection.catalog` and `storage.bucketUrl` (a
  local directory works).
- A `storageDestinations` entry with the same catalog and data path, and a
  `destinationSchema` that is not `main` and not one the connection reads.
  Create that schema in the catalog first.

Put both lists in a JSON file beside eval.toml, `{"connections": [...],
"storageDestinations": [...]}`, and name it under `[model]` as
`environment_file = "environment.json"`. `E serve model` writes them into the
model server's environment. Keep the file out of git (it holds the catalog's
password). Restart with `--reinit` after changing it.

A package whose only tables are extracts gets no build plan from the dry run,
and simulate reports it as not checkable here. On the model server,
`GET …/packages/<target>/build-plan` lists each extract and `GET
/api/v0/status` gives its state. Over a `publisher` proxy, an origin the host
cannot describe is refused as `extract-origin-unreachable`.

A dry run builds nothing. A real build needs a server started without
`--materialize-simulate` and a person's yes. A local build binds until the
package next reloads: a server started with `--init` (any fresh or `--reinit`
start) does not restore it, and after any edit the extract is
`awaiting_build` and its queries fail with `SOURCE_REFUSED`
(`finding.code` `load-table-unbuilt`, with an `extract` object) until it is
built again.

## What a local run cannot do

- Read a host's question logs, so `sample-logs` does not run here.
- Build a table through a proxy to a host.
- Publish. A person publishes the target.
