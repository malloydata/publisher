# Optimizing a model locally

Run the optimize workflows (`workflows/`) on a laptop: Claude Code, two
local Publishers, and plain files for storage. No host is needed. This file
is the "host's setup" the workflows refer to, for that case.

**A local speed loop predicts and proposes. It never accepts.** It cannot
build a table, so it measures live times and forecasts what a table would
do. The measured check comes only after a person publishes the change: the
host builds the tables, and a confirm replay there (`measure-latency
--confirm`) says whether the forecast held. `eval.py publish` and
`experiment start` refuse when the model server reaches its data through a
proxy to a host (`type: "publisher"`), since a publish would build through
the host; `--allow-proxy-connections` overrides that. A quality loop is not
affected: it reloads the watched package.

## The commands, start to finish

`E` is `python3 skills/eval-loop/scripts/eval.py`. `R <verb>` is
`python3 skills/eval-loop/scripts/record.py <verb> --set <set> --out <work>/opt`:
the verb comes first, then the flags. Both run from a clone of this
repository. In zsh, a variable holding several flags reaches the command as
one word (zsh does not split it), so pass `R exec -- EVAL …` flags literally,
or from an array: `flags=(--count-rows --label s1); R exec -- EVAL simulate --set <set> "${flags[@]}"`.

    # 1. a truth package for the target, outside the target's folder
    python3 skills/eval-answer/scripts/init_truth_package.py \
      --package <repo>/<target> --out <work>/<target>-opt --name <target>-opt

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
      --local <work>/<target>-opt/rows --package <work>/<target>-opt \
      --set <set> --new-package

Then start Claude Code in the clone and say, for example:

> Read skills/eval-loop/workflows/concepts.md and
> skills/eval-loop/reference/optimizing-locally.md, then run
> skills/eval-loop/workflows/measure-quality.md on `<target>`. The set is
> `<set>`. `R <verb>` is `python3 skills/eval-loop/scripts/record.py <verb> --set <set> --out <work>/opt`
> (the verb first, then the flags).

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
    package_dir = "<work>/<target>-opt"
    port        = 4881
    mcp_port    = 4882

    [paths]
    workdir = "<work>/runs-root"

    [storage]
    kind = "local"              # rows go to <work>/<target>-opt/rows/

`set.json` names the truth package: `"truthPackage": "<target>-opt"`. Leave
`[storage]` out and the conductor asks you whether you want local files or a
loader command, and writes your answer here.

Leave `[published]` out on a local run: it names a host that holds the
target's published version, and a laptop has none. Each measurement then
prints "no [published] in eval.toml: the served model is not compared with
the published version". That line is expected. Do not add `[published]` to
silence it.

**Run improve from a different session than the one that wrote the set.**
An agent that authored or derived the keys has seen them, and the improve
loop's conductor must never see a golden (the blind rule in
`workflows/concepts.md`). Write or import the set in one Claude Code
session, then start a new one to run `improve-quality`.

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
  anything it serves, so `<target>-opt`, which holds every answer key, is
  never served there. `R measure` refuses a server that serves it.
- **The truth server** serves `<target>-opt`: the truth model the keys are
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
- **The truth server watches `<target>-opt`** so the app reads new rows as
  soon as `R push` writes them, with no rebuild.

## How each "host's setup" step is done locally

| The workflow says | Locally |
|---|---|
| pull the set into `<set>` | `python3 skills/eval-loop/scripts/pull_set.py --target <target> --out <set> --publisher http://localhost:4881 --environment opt --local <work>/opt` (eval.toml in `<set>` is kept) |
| load the rows | `R push` |
| an editable copy of the target | the watched package in your repository. Work on a branch. |
| open a pull request | yours to open from that branch. Run `R pr --url <url>` only once one exists. |
| an editable copy of `<target>-opt` | `<work>/<target>-opt` itself. There is no pull request. |
| the logs query | none locally. For a latency workload, write `workload.jsonl`, or read the model server's log with `E local-history --set <set> --log <server root>/publisher.log --out <dir>`. |
| a token | none: a local Publisher takes no token. |

## Where results land

| What | Where |
|---|---|
| each run (answers, transcripts, verdicts) | `[paths] workdir`/`runs/<label>/` |
| the rows `R` stores | `<work>/<target>-opt/rows/<table>/`, one file per batch |
| `R`'s state, and CSVs not yet pushed | `<work>/opt/` |
| the app | `http://localhost:4881/environments/opt/packages/<target>-opt/index.html` |

Rebuild the app (step 4) only when `eval-loop` changes. Add `?check=1` to
its address to see a banner that says whether any section failed.

## Latency, measured locally

**A local latency number is the live warehouse time, never a stored table's
time.** A local server cannot build tables. A table's effect is only
predicted here (`simulate`). It is measured only after a person publishes
the change and the host builds the table, by a confirm replay there
(`measure-latency --confirm`). Label every local latency `live`, and never
quote it as what a table would serve. This is the rule in
[the materialization design](../../../docs/materialization-dev-experience-design.md):
no skill quotes a simulated latency or cost as the table's. How simulation
works: [Simulated materialization](../../../docs/materialization.md#simulated-materialization).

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

## What a local run cannot do

- Read a host's question logs, so `sample-logs` does not run here.
- Build a table, so no latency is ever a table's measured time.
- Publish. A person publishes the target, and the host serves the result.
