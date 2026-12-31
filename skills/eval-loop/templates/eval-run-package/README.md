# Eval-run package

A finished run as a Malloy package: the model in `eval_run.malloy`, a report in
`run_report.malloy`, an HTML data app in `public/`, and CSV under `data/`
written by `../../scripts/build_run_package.py`.

```bash
python3 skills/eval-loop/scripts/eval.py package --set <set-dir> --label <label>
# an A/B: name each run
python3 skills/eval-loop/scripts/build_run_package.py --set <set-dir> \
  --run <workdir>/runs/sonnet-01 --run <workdir>/runs/opus-01
```

Two `--run` flags build both arms into one package, so an A/B is a `group_by`.
The package's own README (written by the builder) holds the `curl` that
registers it, and on which server.

## What it holds

**`run_report.malloy`**, a linear report of the analytical tables: pass rate,
cost, effort, where the failures are, retrieval, the backlog. It opens in the
Console's builder like any report.

**`public/index.html`** leads with the score and where every question landed,
then the diagnosis backlog (failures grouped by cause), an effort strip (one
dot per question), and the case list: a verdict pill and a row of dots per arm
for the entities the golden depends on (ranked, sibling-source alias, in a
returned source's docs, or missing). Clicking a row opens the case. Its
**Summary** tab gives the judge's reason, the golden beside the rows the
agent's final query returns when re-run, the agent's final message, which
required entities search delivered, and the cost. Its **Step by step** tab
lists every `get_context` and `execute_query` and the prose between them,
each opening to its full query and result: it shows whether a wrong number came
from a wrong query or a right query read wrongly. Data comes from `steps.csv`,
`required.csv` and the `prediction` column on attempts.

Both read the same model.

## The tables

| Table | Grain |
|---|---|
| `runs` | one per arm |
| `cases` | one per question in the set |
| `attempts` | one per (run, case, sample) |
| `scores` | the judge's verdict, one-to-one with attempts |
| `retrieval` | recall, precision and where-to-fix, one-to-one with attempts |
| `calls` | **many** per attempt: one per MCP call, with the search terms sent |
| `entities` | **many** per attempt: one per (attempt, entity, role) |
| `clusters` / `cluster_members` | failures grouped by root cause |
| `issues` | what diagnosis recorded |

The four attempt-grain tables share an `attempt_key` (`run|qid|sample|phase`),
declared as a primary key. Join on it, not on its parts: a case sampled twice
fans out on the parts. `entities` and `calls` are long, so joining and summing
through them fans out a total.

## Recall and outcomes

`retrieval_as_used` is recall over the search terms the answerer chose. It
moves when the answerer changes, so use it within one arm, never in an A/B.
What each recall number credits is in `skill:eval-answer` SKILL.md, Step 4.
What counts as pass, fail or neither is "What counts as scored" in
`workflows/concepts.md`.

## Every failure is placed

`where_to_fix` is one of *model coverage*, *never asked*, *not retrieved*,
*delivered, wrong*, *refusal behaviour* or *coverage not measured*, and every
scored failure has exactly one:

- *never asked*: no search asked for the missing entity's kind. The agent's.
- *model coverage*: the model's.
- *not retrieved*: the entity exists and a search of its kind ran, and it did
  not come back. eval-diagnose separates NOT-RETURNED from QUESTION-VOCAB.
- *delivered, wrong*: everything arrived and the answer is still wrong.
- *coverage not measured*: a miss whose case has no measured coverage label.

Only *never asked* and *model coverage* name an owner; the owner is
eval-diagnose's to decide. The counts in `failures_by_where_to_fix` sum to the
failure count in `run_summary`; if they do not, attribution has a hole.

## Serving it

`eval.py package` registers this package on the set's truth server and writes
the `curl` into the README.md it builds. To serve it on a Publisher of its own:

```bash
publisher --root <parent-of-package> --mcp-port 4049
# app      http://localhost:4000/environments/evals/packages/eval-run/index.html
# report   http://localhost:4000/evals/eval-run/run_report
```

`public/` files are served under `/environments/<env>/packages/<pkg>/<file>`
(`<file>` relative to `public/`). Reports and models open in the web UI at
`/<env>/<pkg>/<file>`. `/<env>/<pkg>/public/index.html` is a 302 to the
canonical form.

To check the package is really served:

```bash
curl -s .../api/v0/environments/<env>/packages/<pkg>/models      # compiles the model
curl -s .../api/v0/environments/<env>/packages/<pkg>/reports     # lists the report
```

`models` returns a 424 with the compiler error when the Malloy is broken.
`reports` lists every `.malloy` file with an `## artifact` tag; a linear report
is not in the `models` list, but `models/run_report.malloy` shows its compile
errors. To verify every tile, run each tile's query through the query route.

Pass `--mcp-port`: the default 4040 is often taken, and the server then runs
with no MCP endpoint and only logs `Port 4040 in use`. Read the port it took
from the `PUBLISHER_READY` line.

Unless its environment is watched, Publisher serves an immutable published
version under `publisher_data/<env>/<pkg>/<version>/`: `reload_package` answers
`mode: unchanged`, and a restart does not reread your files. Never copy files
into `publisher_data/`. To iterate, start with `--watch-env <env>` and watch
`sourceContentSha` across a reload. To ship an edit, bump `version` in
`publisher.json` and publish again (`POST …/environments/<env>/packages` with
its `location`); `eval.py package` does this for each build.

A package must be declared in `publisher.config.json` with an `environments`
block; a bare `{"frozenConfig": false}` serves nothing (`packages=0`). Start the
server as a persistent process, not backgrounded in a shell that exits.

## Editing the model

- Top-level named queries are `query:`, not `view:`.
- `!= null` must be `is not null`.
- A passthrough column cannot be redefined as `dimension: x is x`. Document it
  with `#(doc)` above `public: x` in the `include {}` block.
- A source must be defined before any source that joins it (`retrieval` sits
  above `scores` for that reason).

## Querying it from JavaScript

`Publisher.query(modelPath, malloyQuery, opts)` takes positional arguments and
returns plain row objects, nesting included. Passing an options object first
puts `[object Object]` in the URL and 404s.
