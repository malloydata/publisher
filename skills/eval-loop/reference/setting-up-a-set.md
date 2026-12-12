<!-- The first run of your own set, in order. Read it when a set does not exist yet. -->

# Setting up a set on your own model

`examples/storefront-evals/storefront-tour` is a finished set. This is the path
to one of your own: which files a set needs, what writes each one, and the
order they go in. Every command is `python3 skills/eval-loop/scripts/eval.py`,
run from the Publisher clone, unless it names another script.

`eval.py check --set <set>` reads everything below and names every gap at once,
without starting a server or calling a model. Run it after each step; the set is
ready when it prints `ready: nothing blocks a run`.

## Before launch: questions, and maybe answers, but no logs

Nothing here needs production. Two starting points, and where each goes:

- **Questions only** ("these 20 questions, nothing launched"). Import them with
  no golden (step 2). A run already says something: the routine reports how
  many the agent answered with a query that ran. To score them, derive each golden
  from the raw tables, twice by different routes (`skill:eval-import`,
  "Deriving a golden yourself"), then step 6 promotes them.
- **Answers a person checked** ("hill climb on these"). Import each number as a
  `provisional` value with the person's rubric. Then write the query over the
  truth package that reproduces each number, and promote with `--attest` naming
  who checked them (step 6). A number no query can reproduce stays
  provisional: either the number or the reading of the question is wrong, and
  the person settles which. A written criterion, with no number, is verified on
  arrival.

Either way, from there `eval.py routine --kind quality --mode improve` climbs
on the set. Such a set has no `control` or `holdout` cases, so improve mode
re-asks every case after each edit: an edit that breaks an unrelated question
is caught there, not in production.

## What you need first

- A Malloy package with a `publisher.json`, in a git repository. Git is how a
  run pins the model it measured and how an improve step is rolled back.
- Python 3.11+ and Node.js 20+. With no built Publisher clone, `serve` runs
  the published server through npx, at the release `[paths] publisher_version`
  pins (pin it, so every run of the set is answered by the same server). A
  built clone (`bun install && bun run build`) is used when there is one.
- `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` exported, for semantic retrieval. Without it the model
  server ranks lexically and says so on start.

## 1. Make the set directory

One directory per set, in the same repository as the model package.
`skill:eval-import` "Where the set goes" has the rule about how close to the
package it may sit. It holds:

| File | What it is | Written by |
|---|---|---|
| `set.json` | the set's name, the package and model under test, the truth package | you |
| `cases.jsonl` | one case per question: text, split, key | `skill:eval-import` |
| `as-received/` | the questions exactly as they arrived | you, untouched |
| `eval.toml` | where each step finds its servers | you |
| `gold/<qid>.json` | a golden's second derivation | you, when you derive one |

`set.json`, at minimum (`reference/ledger-schema.md` in `skill:eval-answer`
has every field):

```json
{"name": "<set>", "description": "<what it measures>", "datasetVersion": 1,
 "targetPackage": "<package name>", "targetModelPath": "<model>.malloy"}
```

## 2. Import the questions

`skill:eval-import` turns questions in any shape into `cases.jsonl` and says what
each one is worth. A set with no questions yet has nothing to import: write the
questions a person would actually ask into `as-received/` first, then import
them, rather than writing cases by hand. Then stamp and validate:

```bash
python3 skills/eval-import/scripts/import_cases.py --set <set> --stamp
```

Tag each case with `patterns` and a `family`. Under about 100 questions, put
every case in one working group (`split: dev`), or split off a holdout of
about 30%, at least 20 questions, to show that edits carry over; from about
100, split by family into working and holdout, about 70/30
(`reference/sizing-a-set.md`,
which also says how to grow the set). Then
`python3 skills/eval-loop/scripts/set_audit.py --set <set>` names any gap in
the split; `R begin` refuses a quality run until each is fixed or a reason is
given.

It refuses what later steps would fail on, with the fix: no `split`, a value
claiming `verified` on arrival, a `scalar` value that is a bare number rather
than `{"<column>": <value>}`. A set of bare questions is valid, and a run
answers none of them until keys exist: each is counted as not scorable.

## 3. Build the truth package, if any case holds a value

A golden holding a value is re-derived before every run from a truth package:
the raw tables your model reads, with no modelling, served on a second server
the answerer cannot reach. Scaffold it OUTSIDE the model package, because
Publisher serves every `.malloy` under a package directory:

```bash
python3 skills/eval-answer/scripts/init_truth_package.py \
    --package <model package> --out <outside it>/<set>-truth --name <set>-truth --set <set>
```

It writes one source per raw table and copies the model's data directory in
(each file hard-linked where the disk allows), so file paths still resolve once
Publisher serves its copy of the package. It is never a symlink: Publisher's
DuckDB sandbox refuses a file reached through a link that leads outside the
package. Copy it again when the model's data changes. Add the package's scope
filters by hand, as its header says, and nothing else. Then set
`"truthPackage": "<set>-truth"` in `set.json`, and `[truth] package_dir` in
`eval.toml` to the path it prints. That path is relative to the set, so the
file works on every clone.

It also says what it could not carry:

- **A `sql()` source** is carried as it is only when it reads one table whole
  (`select * from <table>`). One that does more is listed as not carried.
  When it reads exactly one table (a wildcard table included), that table is
  added whole beside it, marked "raw table behind a not-carried source"; one
  that reads two or more tables gets nothing, so add its tables by hand.
- **A JSON parse.** The truth server refuses JSON functions in an ad-hoc
  query, so every column the model parses as JSON is listed, with a
  dimension to add per path, and `derive_keys.py` refuses to start until the
  truth model parses it too. Detected: anywhere, the functions BigQuery
  (`json_value`, `json_query`, `json_extract`, `json_extract_scalar`,
  `json_extract_array`, `json_value_array`, `json_query_array`,
  `parse_json`, `to_json_string`), Postgres (`jsonb_extract_path_text`,
  `jsonb_extract_path`, `json_extract_path_text`, `json_extract_path`,
  `jsonb_path_query`, `jsonb_array_elements` and the like), Snowflake
  (`parse_json`, `try_parse_json`, `get_path`, `flatten`) and DuckDB
  (`json_extract`, `json_extract_string`, `json_value`, `json_keys`,
  `json_transform`) use, called raw (`name!(...)`) or in SQL; inside a
  `sql()` source's SQL, the operators `->`, `->>`, `#>` and `#>>`; and
  Snowflake's `col:path` syntax, when `publisher.config.json` (beside the
  package or above it) says the connection is Snowflake. A parse written
  any other way is not seen.

A set of criteria keys or bare questions needs no truth package; `check`
notes its absence and moves on.

On a hosted target, the truth model goes into the environment's history
package (`optimization`, `workflows/concepts.md`) as `truth/<target>/`, one
folder per quality target, and the target goes on the target list (`R target
--add <target> --environment <env>`). A set stored when each target had its
own `<target>-opt` package still names that package: `pull_set.py` reads
`truthPackage` `<target>-opt` and `truthModel` `truth/<file>` as
`optimization` and `truth/<target>/<file>`. The truth model stays outside the
answerer's workspace; verify with `--truth-mcp-url`
(`reference/replaying-a-logged-session.md`, "Number goldens against a hosted truth
package").

## 4. Write eval.toml

```toml
[model]                  # the Publisher the answerer queries
environment = "<env>"
package     = "<package name>"
repo        = "<path to the model package>"   # relative to this file
port        = 4811
mcp_port    = 4812

versioning  = true     # the server's default; false installs edits in place

[truth]                  # only with a truth package; an empty [truth] takes 4881/4882
environment = "truth"
package_dir = "<path to the truth package>"
port        = 4881
mcp_port    = 4882

[paths]
publisher_version = "0.12.6"   # the server npx runs when there is no built clone

[store]                  # optional: where a team shares finished runs
path = "<a shared folder outside the repository>"
```

With versioning on (the server's default) the package is published as the
immutable version its `publisher.json` names, so every run records the real
version it measured and `eval.py versions` lines runs up by it. An edit is
then a version bump and `eval.py publish`, or an experiment
(`eval.py experiment start`), which needs no bump. `versioning = false`
installs each publish in place, and runs record the `publisher.json` version
as "unpublished". `[store]` is in `sharing-runs.md`.

`package` here and `targetPackage` in `set.json` must name the same package.
Where both are set, `eval.toml` wins, and `check` refuses the set until they
agree.

### A model on a hosted platform, served locally

When the package and its connections live on a hosted platform, a local
Publisher can serve it with the connections proxied through the host. The
host's CLI usually does this. The harness does not start that server, so name its
address instead of its ports:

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

Where no second server can run, leave `[truth]` out. A quality routine then
scores against the goldens as stored and says in its result that they were not
re-derived (`keysVerified: false`), so a golden that drifted with the data goes
uncaught until a run that has a truth server.

Start both servers before a run. `check` notes a role named by address and does
not ask who holds its ports, and there is no `eval.py serve` for that role. The
truth package's sources read the same warehouse tables through the same proxy,
so it needs no data of its own.

Pick ports nothing else on the machine holds; `check` names any that are taken.
Every later step reads them from this file, so change them here rather than
passing `--port`, which `serve` refuses when it disagrees with the file.

## 5. Check, serve, verify

```bash
eval.py check --set <set>                  # until: ready
eval.py serve model --set <set> --warm-retrieval
eval.py serve truth --set <set>            # with a truth package
eval.py verify --set <set>                 # free: re-derives every golden
```

`verify` exits 0 when every golden re-derives, 1 when one drifted, and 3 when it
could not check (no truth package, or no truth server). Read 3 as "not run",
never as a pass.

## 6. Turn provisional goldens into scorable ones

An imported value is `provisional`, and a provisional golden takes no verdict.
`--promote` marks one `verified` only when it re-derived cleanly through the
truth package AND a second, differently shaped derivation agrees with it.

Write the second derivation into the case, and `--promote` does the rest:

```json
"verification": {"primaryAxis": "group by zone name through the join",
                 "variesAxis": "group by raw location id, no join",
                 "verifyQuery": "run: t_trips -> { group_by: PULocationID; aggregate: revenue is total_amount.sum(); ... }"}
```

It runs `verifyQuery` on the truth server, writes both queries and their rows
to `gold/<qid>.json`, and promotes only when the two agree on every column they
share, row by row (numbers within a millionth). Name the checked column the
same in both; give each query its own route to it (`reference/ledger-schema.md`,
the `golden` row, says what the second one must vary). A `golden.verification`
block with no query, or a `gold/<qid>.json` written by hand, still counts, as
it did before.

```bash
eval.py verify --set <set> --promote
```

It prints why it left each golden alone. `check` shows the scorable count.
Where a person has checked a value by hand instead of deriving it a second way,
`--promote --attest "<who checked, when, how>"` promotes it and writes that text
on the golden, so a reader sees a person stood behind it rather than a query.

## 7. The first run

```bash
eval.py run --set <set> --label smoke --only <qid>[,<qid>...] --max-turns 40   # a case or two first
eval.py routine --kind quality --set <set> --label baseline-01   # run, diagnose, package, history
eval.py routine --kind speed --set <set> --label baseline-01-perf   # time its passing queries
```

That first full run is the set's first record. From here, `team-workflow.md`
is the day-to-day loop.

## 8. Two workflows to run it every night

A package can declare skill sets and workflows in its `publisher.json` (the
`malloy-define-workflow` skill has the format). `examples/storefront` ships
two optimizers that run this loop, each a skill set of one skill (the rules
for every task) and two workflows that list it:

| Optimizer | `*-nightly-run` | `*-nightly-improve` |
|---|---|---|
| `quality-optimizer` | `routine --kind quality`: the pass rate | `--mode improve`: one edit for the largest cluster, re-asked and rerun as the acceptance check asks, left on a branch if accepted |
| `latency-cost-optimizer` | `routine --kind speed`: the queries' time and the build cost | `--mode improve`: one materialization for the costliest source, left on a branch if both replays show it faster |

Copy `skill_sets/quality-optimizer/`, `skill_sets/latency-cost-optimizer/`,
the four `workflows/quality-nightly-*/` and `workflows/latency-cost-nightly-*/`
folders and their entries in `publisher.json` into your package, and change
the set's path in each optimizer's `SKILL.md`. They are briefs, not machinery:
a workflow adds instructions and skills to a session and grants no tool, so a
session that adopts one needs a shell, Python, the skills' scripts on disk and
the `claude` CLI already. They carry no copy of the eval skills, which every
Publisher serves. Publisher runs no workflow and has no schedule: a scheduler
of your own fetches the workflow each night. Each workflow says what to do
when the host has a skill of its own for fetching the day's logs or saving a
run, and what to do when it has none.

Then `reference/running-a-run.md` for what the run prints and how to read it,
and `skill:eval-report` for the write-up.

Measured on the tour's local DuckDB data, with sonnet answering and judging:
about $0.35 a case to run, and $0.60 and three minutes to diagnose one failed
case. A warehouse over a proxy costs several times more per case.

## Reuse a set before you author one

Two sessions fourteen minutes apart built the
same 29-case key from scratch, because the first had committed
nothing before it was deleted and the second had no way to know it existed.
Roughly a working day was spent twice, and three specific things were
rediscovered at cost: the MCP login flow, the retrieval gate's 401, and a
judge-rendering bug that had already cost $17 of arm once. The two goldens,
independently authored from the same questions, differ by about ten points
on comparable answers -- which is the available measure of how much a golden
depends on its author, and a reason to reuse one rather than rebuild it.
