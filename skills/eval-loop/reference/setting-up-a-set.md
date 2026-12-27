<!-- The first run of your own set, in order. Read it when a set does not exist yet. -->

# Setting up a set on your own model

`examples/storefront-evals/storefront-tour` is a finished set. This page is the
path to your own: which files a set needs, what writes each, and in what order.
Every command is `python3 skills/eval-loop/scripts/eval.py`, run from the
Publisher clone, unless it names another script.

`eval.py check --set <set>` names every gap at once, without starting a server
or calling a model. Run it after each step; the set is ready when it prints
`ready: nothing blocks a run`.

**Reuse a set before you author one.** Look for an existing set for the same
package first: two people deriving goldens for the same questions get
different goldens, and the work is a day.

## Before launch: questions, and maybe answers, but no logs

- **Questions only.** Import them with no golden (step 2). A run already
  reports how many the agent answered with a query that ran. To score them,
  derive each golden (`skill:eval-import`, `reference/deriving-a-golden.md`),
  then step 6 promotes them.
- **Answers a person checked.** Import each number as a `provisional` value
  with the person's rubric, write the query over the truth package that
  reproduces it, and promote with `--attest` (step 6). A number no query
  reproduces stays provisional until the person settles it. A written
  criterion with no number is verified on arrival.

Then the improve workflow (`workflows/improve-quality.md`) climbs on the set.

## What you need first

- A Malloy package with a `publisher.json`, in a git repository (git pins the
  measured model and rolls back a dropped edit).
- Python 3.11+ and Node.js 24 or newer. With no built Publisher clone, `serve`
  runs the published server through npx at the release `[paths]
  publisher_version` pins; pin it. A built clone (`bun install && bun run
  build`) is used when there is one.
- `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` exported, for semantic retrieval.
  Without it the model server ranks lexically and says so on start.
- The chat model that picks the fields of a `get_context` answer, exported
  the same way. `serve` passes these to the model server whenever they are
  set, so the model picks by default. With none set the server returns each
  target's top 3 measures and top 5 dimensions, `serve` says so, and the
  run goes on. For a Vertex model:

      export PUBLISHER_RETRIEVAL_LLM_PROVIDER=vertex
      export PUBLISHER_RETRIEVAL_LLM_MODEL=<chat model name>
      export PUBLISHER_RETRIEVAL_LLM_PROJECT_ID=<your Google Cloud project>
      export PUBLISHER_RETRIEVAL_LLM_LOCATION=<its region>
      export GOOGLE_APPLICATION_CREDENTIALS=<path to a credentials file>

  Another provider takes `PUBLISHER_RETRIEVAL_LLM_API_KEY`, and
  `_BASE_URL` when it is OpenAI-compatible; `_CREDENTIAL_FILE` names a
  file that holds the key. `serve` prints the provider and the model and
  only the names of the rest. When the server is ready it prints the
  search mode it ended up in, read from an answer: `semantic+model`, say,
  or `lexical`. The run pins that mode. A server started in another mode
  later in the run is refused, and a check measured in one mode is never
  compared with a check measured in another. With a model picking, a
  search check costs the server's model calls, a few for each search, and still no answer run.
  The truth server is never given the model.

## 1. Make the set directory

One directory per set, in the same repository as the model package
(`skill:eval-import` "Where the set goes" says how close it may sit).

| File | What it is | Written by |
|---|---|---|
| `set.json` | the set's name, the package and model under test, the truth package | you |
| `cases.jsonl` | one case per question: text, split, golden | `skill:eval-import` |
| `as-received/` | the questions exactly as they arrived | you, untouched |
| `eval.toml` | where each step finds its servers | you |
| `gold/<qid>.json` | the rows a golden's queries gave, and what the agent that checked it found | `verify_goldens.py --promote` |

`set.json`, at minimum (`reference/ledger-schema.md` in `skill:eval-answer`
has every field):

```json
{"name": "<set>", "description": "<what it measures>", "datasetVersion": 1,
 "targetPackage": "<package name>", "targetModelPath": "<model>.malloy"}
```

## 2. Import the questions

`skill:eval-import` turns questions in any shape into `cases.jsonl`. With no
questions yet, write the ones a person would ask into `as-received/` and
import them; do not write cases by hand. Then stamp and validate:

```bash
python3 skills/eval-import/scripts/import_cases.py --set <set> --stamp
```

Tag each case with `patterns` and a `family`, and split the set as
`reference/sizing-a-set.md` says. `python3 skills/eval-loop/scripts/set_audit.py
--set <set>` names any gap in the split; `R begin` refuses a quality run until
each is fixed or a reason is given.

The importer refuses, with the fix: no `split`, a value claiming `verified` on
arrival, a `scalar` value that is a bare number rather than `{"<column>":
<value>}`. A set of bare questions is valid; each is counted as not scorable
until it has a golden.

## 3. Build the truth package, where raw data exists

Goldens can be verified without one: their queries then run on the model, and
the score says they rest on it. With one, raw data checks the model too, and a
golden holding a value is re-derived from it before every run. It is
the raw tables your model reads, with no modelling, served on a second server
the answerer cannot reach. Scaffold it OUTSIDE the model package (Publisher
serves every `.malloy` under a package directory):

```bash
python3 skills/eval-answer/scripts/init_truth_package.py \
    --package <model package> --out <outside it>/<set>-truth --name <set>-truth --set <set>
```

It writes one source per raw table and copies (hard-links where it can, never
symlinks) the model's data directory in. Copy it again when the data changes.
Add the package's scope filters by hand, as its header says, and nothing else.
Set `"truthPackage": "<set>-truth"` in `set.json` and `[truth] package_dir` in
`eval.toml` to the path it prints.

It lists what it could not carry:

- **A `sql()` source** that does more than `select * from <table>`. When it
  reads exactly one table, that table is added whole beside it ("raw table
  behind a not-carried source"); with two or more, add its tables by hand.
- **A JSON parse.** The truth server refuses JSON functions in an ad-hoc
  query, so each column the model parses as JSON is listed with a dimension
  to add per path, and `derive_keys.py` refuses to start until the truth model
  parses it too. It detects the JSON functions of BigQuery, Postgres,
  Snowflake and DuckDB (raw `name!(...)` or in SQL), the `->`, `->>`, `#>`
  and `#>>` operators in a `sql()` source, and Snowflake's `col:path` when
  `publisher.config.json` says the connection is Snowflake. A parse written
  another way is not seen.

A set of criteria goldens or bare questions gains nothing from a truth package.

On a hosted target, the truth model goes into the environment's history
package (`optimization`, `workflows/concepts.md`) as `truth/<target>/`, and
the target goes on the target list (`R target --add <target> --environment
<env>`). An older set naming its own `<target>-opt` package is read by
`pull_set.py` as `optimization` and `truth/<target>/<file>`. Verify with
`--truth-mcp-url` (`reference/replaying-a-logged-session.md`, "Number goldens
against a hosted truth package").

## 4. Write eval.toml

```toml
[model]                  # the Publisher the answerer queries
environment = "<env>"
package     = "<package name>"
repo        = "<path to the model package>"   # relative to this file
port        = 4811
mcp_port    = 4812

[truth]                  # only with a truth package; an empty [truth] takes 4881/4882
environment = "truth"
package_dir = "<path to the truth package>"
port        = 4881
mcp_port    = 4882

[paths]
publisher_version = "0.29.2"   # the server npx runs when there is no built clone
publisher_dir = "<clone>/packages/server"  # optional: a built server (dist/server.mjs) to run
                                           # instead; default this clone's, when it is built

[store]                  # optional: where a team shares finished runs
path = "<a shared folder outside the repository>"
```

Started without `--watch-env`, the server answers from a published version, and
an edit reaches it by a version bump and `eval.py publish` (`team-workflow.md`,
"A record"). Started with it, the server reads your files: saving is enough,
publishing is refused, and runs record the version as "unpublished".
`eval.py versions` lines runs up by version. `[store]` is in
`sharing-runs.md`.

`package` here and `targetPackage` in `set.json` must agree; `check` refuses
the set until they do.

Pick ports nothing else holds; `check` names any that are taken. Change them
here rather than passing `--port`, which `serve` refuses when it disagrees with
the file.

### A model on a hosted platform, served locally

A local Publisher can serve a hosted package with its connections proxied
through the host (the host's CLI usually starts it). The harness does not
start that server, so name its address:

```toml
[model]
environment = "<env the local server names>"
package     = "<package name>"
repo        = "<path to the package>"
publisher   = "http://localhost:4900"
mcp_url     = "http://127.0.0.1:4940/mcp"

[truth]
environment = "<env>"
package_dir = "<path to the truth package>"
publisher   = "http://localhost:4950"      # a second local server, for the truth package alone
```

Start both servers before a run; there is no `eval.py serve` for a role named
by address. Where no second server can run, leave `[truth]` out: the routine
scores against the stored goldens and says `keysVerified: false`, so a golden
that drifted goes uncaught.

## 5. Check, serve, verify

```bash
eval.py check --set <set>                  # until: ready
eval.py serve model --set <set> --warm-retrieval
eval.py serve truth --set <set>            # with a truth package
eval.py verify --set <set>                 # free: re-derives every golden
```

`verify` exits 0 when every golden re-derives, 1 when one drifted, and 3 when
it could not check. Read 3 as "not run", never as a pass. With `--promote` it exits 3
when it held back a golden it tried, and says which kind. With no truth package it exits 0 when it promoted
them all, and says how many rest on the published model alone.

## 6. Turn provisional goldens into scorable ones

A provisional golden takes no verdict. One command verifies it:

```bash
eval.py verify --set <set> --promote       # paid: one agent call for each golden with a value
```

It runs the golden's queries, and an agent that did not write the golden checks
the value. `skill:eval-import`, `reference/deriving-a-golden.md`, says each
step and what each kind of golden needs. It prints why it left each golden
alone, and `check` shows the scorable count. `--minutes` stops it in time; run
it again and it goes on with the rest. For a value a person checked by hand,
`--promote --attest "<who checked, when, how>"` promotes it and records that
text on the golden.

## 7. The first run

```bash
eval.py run --set <set> --label smoke --only <qid>[,<qid>...] --max-turns 40   # a case or two first
eval.py routine --kind quality --set <set> --label baseline-01   # run, diagnose, package
eval.py routine --kind speed --set <set> --label baseline-01-perf   # time its passing queries
```

That first full run is the set's first record. From here, `team-workflow.md`
is the day-to-day loop, `reference/running-a-run.md` says how to read a run,
and `skill:eval-report` writes it up.

Measured on the tour's local DuckDB data with sonnet: about $0.35 a case to
run, and $0.60 and three minutes to diagnose one failed case. A warehouse over
a proxy costs several times more.

## 8. Two workflows to run it every night

A package can declare skill sets and workflows in its `publisher.json` (the
`malloy-define-workflow` skill has the format). `examples/storefront` ships two
optimizers, each a skill set of one skill and two workflows:

| Optimizer | `*-nightly-run` | `*-nightly-improve` |
|---|---|---|
| `quality-optimizer` | `routine --kind quality`: the pass rate | `workflows/improve-quality.md`, by its one command `eval.py optimize`: edits decided by the keep rule, the kept ones in one pull request |
| `latency-cost-optimizer` | `routine --kind speed`: the queries' time and the build cost | `workflows/improve-latency.md`: one materialization, in one pull request if a replay over the built table shows it faster |

Copy `skill_sets/quality-optimizer/`, `skill_sets/latency-cost-optimizer/`,
the four `workflows/quality-nightly-*/` and `workflows/latency-cost-nightly-*/`
folders and their `publisher.json` entries into your package, and change the
set's path in each optimizer's `SKILL.md`. A workflow adds instructions and
skills to a session and grants no tool: the session needs a shell, Python, the
skills' scripts on disk and the `claude` CLI. Publisher runs no workflow and
has no schedule: your own scheduler fetches the workflow each night.
