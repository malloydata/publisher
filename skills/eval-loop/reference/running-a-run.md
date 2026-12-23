<!-- The worked command sequence. Read it when you are about to run one. -->

# Running a run, concretely

## Which run to reach for

From cheapest to dearest:

1. **Retrieval replay** (`eval.py replay`, `reference/retrieval-replay.md`).
   No answerer and no judge: each case's `searchTargets` go to `get_context`
   and the fields that come back are scored. Use it when diagnosis says a
   field never came back (`get_context/retrieval` in `skill:eval-diagnose`).
   It says nothing about the answer, so it never accepts an edit alone.
2. **Targeted run** on a slice (`--slice <name>` or `--tag <t>` on
   `run_baseline.py`, `diagnose.py` and `flip_table.py`): ten to twenty cases
   that share the failure, plus a few passing cases with the same tags. Watch
   them fail, fix, watch them pass. Serve the fix as an experiment
   (`eval.py experiment start <name>`, then `--experiment <name>` on the run)
   so the main package and its record stay as they are, and run
   `eval.py accept` (`reference/acceptance-check.md`).
3. **Full run**: the whole set, nightly or when a package version is
   published. It is the stored baseline a targeted run is compared against
   (`--baseline record`). Batch several fixes into one full run.
   `eval.py routine --kind quality` runs check, verify, run, diagnose, package
   and history, stopping at the first step that fails; `--kind speed` does the
   same for a query replay. `reference/team-workflow.md` is the day-to-day
   version.

**Query replay** (`eval.py query-replay --from <run>`,
`reference/query-performance.md`) re-runs and times the queries behind a run's
passing answers and hashes their rows. Use it to time the model, to accept a
materialization edit, and for acceptance step 3 on any edit.

A slice is a name in the set's `slices.json` (`scripts/slices.py` in
`skill:eval-answer` lists them). Editing `slices.json` never moves
`datasetSha`. A run records the qids its slice resolved to in `run.json` as
`slice`. To compare a targeted run with the same cases of a full run:

```bash
python3 skills/eval-loop/scripts/flip_table.py --a <full-run> --b <targeted-run> \
  --set <set> --slice <name>
```

Without `--slice`, two runs over different cases are refused.

`eval.py runs --set <set>` lists every run with its kind, package version and
score. `eval.py versions --set <set>` gives one row per package version: latest
or archived, its latest full run, what it fixed and broke against the previous
version, and its latest query replay.

## Running one, concretely

`scripts/run_baseline.py` answers each case with a fresh answerer holding only
the Publisher MCP tools, checks contamination, judges, and writes
`events.jsonl`.

Every step reads the set's `eval.toml`, beside `set.json` (relative paths
resolve against it). A new set starts at `setting-up-a-set.md`.

```toml
[model]                  # the Publisher the answerer queries
environment = "<env>"
package     = "<pkg>"
repo        = "<path to the model package>"
port        = 4811
mcp_port    = 4812

[truth]                  # a second Publisher, serving only the truth package
environment = "truth"
port        = 4881
mcp_port    = 4882
```

No script defaults an environment or package; a missing one stops with the key
to add. Runs, built packages and server roots go under
`~/.malloy-eval/<set>-<hash>/` unless `[paths] workdir` says otherwise, never
inside the repository (a nested run or built package puts the package under
test into `loadErrors`). Each command is
`python3 skills/eval-loop/scripts/eval.py`; any flag the underlying script takes
passes through.

```bash
# 0. every gap in the set at once (files, refused cases, ports). Free; exits 1 until nothing blocks.
eval.py check --set <set>

# 1. serve the model, and the truth package on a second server the answerer cannot reach.
#    --warm-retrieval waits for the embedding index and exits 3 if it is not ready.
#    Readiness and the retrieval reasons (indexing, lexical, no-credential, credential-withheld,
#    vectors-rebuilding, vectors-rebuild-failed, cooldown) are in reference/pinning-a-run.md.
#    Semantic retrieval needs PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY in the server's
#    environment; the Publisher does not read OPENAI_API_KEY. The chat model that picks
#    the fields is on when its settings are exported (reference/setting-up-a-set.md).
eval.py serve model --set <set> --warm-retrieval \
  [--allow-proxy]   # required for a `publisher`-type (proxied) connection
eval.py serve truth --set <set> [--allow-proxy]

# 2a. audit the set against the package it will be scored on. Free. A wrong entity id scores
#     as a retrieval miss on every run. --model adds the entity-id audit (it greps the model
#     text; pass it on a platform target too, from a checkout of the served version).
#     Exits 3 when set.json names no truthPackage. With --definitions <ledger>
#     (verify_definitions.py), a set whose values all rest on validated definitions exits 0.
eval.py verify --set <set> [--model <package>]

# 2b. only on a set whose goldens are still provisional: an agent that did not
#     write each one checks it (the eval-import skill's deriving-a-golden.md). Paid. `--refresh`
#     rewrites a drifted value; a golden it rewrote is provisional again until --promote.
eval.py verify --set <set> --promote

# 2. smoke one case, then the arm. Goldens are re-derived first; a drifted set refuses.
#    [model] repo is the model PACKAGE directory; its commit is recorded as modelGitSha,
#    with -dirty decided over that directory only.
eval.py run --set <set> --label smoke --only <qid> --no-judge
eval.py run --set <set> --parallel 4
#    the run names itself <set>-<phase>-<nn>; pass --label only when a person needs the name.

# 3. compare two arms. Exits 2 when the arms used different retrievers.
python3 skills/eval-loop/scripts/flip_table.py --a <run a> --b <run b>

# 3a. on an A/A, write the band into the set's calibration record (reference/measurement.md).
python3 skills/eval-loop/scripts/flip_table.py \
  --a <aa-1 run> --b <aa-2 run> --calibration >> <set>/CALIBRATION.md

# 3b. check the judge after any change to the judge skill, a rubric, or what the judge is shown
#     (reference/checking-the-judge.md).
python3 skills/eval-loop/scripts/check_judge.py --set <set> --repeat 3

# 4. first settle any doubted golden (`jq .doubtedGoldens <run>/run.json`) through
#    reference/golden-side-door.md, then diagnose. It probes the server the run recorded.
eval.py diagnose --set <set> --label <label>
#    (cluster_failures.py writes clusters-mechanical.jsonl, a grouping by retrieval
#     outcome; it is not a diagnosis)

# 5. build the browsable package. Refused until every run has a diagnosis
#    (--without-diagnosis overrides). Pass --run twice for an A/B.
eval.py package --set <set> --label <label>
```

### What the run prints at the end

1. **RESULTS.** One `score` line, the same words `R check` and the history app
   use ("8 of 12 right; the rate is 8 of 10 (80%); left out of the rate: 2
   unsure"), then cost.
2. **Alarms.** A golden the judge does not believe, or an answer that used a
   forbidden field. Both are dataset problems, not model failures.
3. **COVERAGE & RETRIEVAL.** Which retriever answered, entity recall, and where
   failures attribute. Coverage is not computed by the run; the summary prints
   its command.
4. **DEEP DIVE.** The commands that build the run package
   (`build_run_package.py`, `templates/eval-run-package/README.md`).
   `eval.py package` builds it, registers it on the truth server (the package
   holds the golden) and prints both URLs; `--no-register` builds without
   registering.

Cost, for planning: on local DuckDB a Sonnet arm over a few dozen cases costs
single-digit dollars, about a dime per case. A proxied warehouse runs about
$0.33 per case on Sonnet and $0.57 to 0.71 on Opus, about 100 s per case:
budget 4x when the data is not local. A defensible claim takes five arms (a
baseline, two for the A/A, two after the edit) plus diagnose and improve.
Record measured figures in the set's `CALIBRATION.md`.

`--rebuild` re-derives the ledger from saved transcripts without calling a
model; `--rebuild --rejudge` re-scores existing answers in place. A re-derived
`final_query` that differs is re-executed, which needs the server up. Narrowing
a rebuild (`--only`, a slice or tag, `--limit`) names the cases to re-judge;
the rest keep their verdicts. Other stages' events and `findings.jsonl` are
kept. `--from <run> --out <new>` does the same into a new run directory, which
is what a golden repair or rubric change calls for. Do not re-run the
answerers for a scoring change.

Run the scripts in place from the skills checkout: they import each other by
path (`ledger`, `mcp_payload` and `score_retrieval` live in
`eval-answer/scripts`).

Before an arm:

- **Pre-approve the tools.** A headless answerer that must ask permission for
  `get_context` stalls until the timeout.
- **Check the served revision is the one you edited.** Query the changed
  measure once before spending an arm.

## Tracing on open-source Publisher

`serve.py` sets `PUBLISHER_MCP_TRACE=retrieval`, which logs one "Retrieval
trace" line per ranked call. Nothing reads it, so `traceId` is null locally.
Do not refuse a local run for that: attribution reads `rankedSummary` on the
`tool_call` event. Refuse a run whose `tool_call` events carry no
`rankedSummary`.
