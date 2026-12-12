<!-- The worked command sequence. Read it when you are about to run one. -->

# Running a run, concretely

## Which run to reach for

Running the whole set for every idea is the slow, expensive habit this section
replaces. Three sizes of run, from cheapest to most expensive, and a query
replay beside them for speed:

1. **Retrieval replay** (`eval.py replay`, `reference/retrieval-replay.md`).
   No answering agent and no judge: each case's `searchTargets` go to
   `get_context` and the fields that come back are scored. Minutes, almost no
   cost. Reach for it when diagnosis says the field never came back
   (`get_context/retrieval` in `skill:eval-diagnose`). A replay says nothing
   about the answer, so it never accepts an edit on its own.
2. **Targeted run** on a slice (`--slice <name>` or `--tag <t>` on
   `run_baseline.py`, `diagnose.py` and `flip_table.py`). Ten to twenty cases
   that share the failure being fixed, plus a few passing cases with the same
   tags. Work it like a unit test: watch the targeted cases fail first, make
   the fix, watch them pass. This is how the acceptance check
   (`reference/acceptance-check.md`) picks its cases, under its existing rules.
   Serve the fix as an experiment (`eval.py experiment start <name>`, then
   `--experiment <name>` on the run) so the main package and its record stay
   as they are, and `eval.py accept` checks the rules.
3. **Full run**: the whole set. Nightly, or when a package version is
   published. It is the record of how that version scored, and the stored
   baseline a targeted run is compared against (`--baseline record`). Batch
   several targeted fixes into one full run rather than running the set after
   each. `eval.py routine --kind quality` is the full run with everything
   around it: check, verify, run, diagnose, package and history, stopping at
   the first step that fails. `--kind speed` is the same for a query replay. `reference/team-workflow.md` is the day-to-day
   version of this section.

**Query replay** (`eval.py query-replay --from <run>`,
`reference/query-performance.md`). No agent and no judge: the queries behind a
run's passing answers are re-run and timed, and their rows hashed. Reach for it
to time the model, to accept a materialization edit, and for acceptance step 3
on any edit (stored queries still run and return the same rows).

A slice is a name in the set's `slices.json` (`scripts/slices.py` in
`skill:eval-answer` lists them). Editing `slices.json` never moves `datasetSha`,
so it voids no stored run and no calibrated band. A run that used one records
the qids it resolved to in `run.json` as `slice`.

To compare a targeted run with the same cases of a stored full run:

```bash
python3 skills/eval-loop/scripts/flip_table.py --a <full-run> --b <targeted-run> \
  --set <set> --slice <name>
```

Without `--slice`, two runs over different cases are refused.

`eval.py runs --set <set>` lists every run of the set with its kind, package
version and score. `eval.py versions --set <set>` gives one row per package
version: whether it is `latest` or archived, its most recent full run, and what
that run fixed and broke against the previous version's, and under it the
version's most recent query replay.

## Running one, concretely

`scripts/run_baseline.py` does steps 3 and 7 and the whole of **Per question**:
one fresh answerer per case with only the Publisher MCP tools, a contamination
check, a judge, and a conformant `events.jsonl`.

Every step reads the set's `eval.toml`: the model server's environment,
package, repo and ports, and the truth server's. Write it once per set, beside
`set.json`. Relative paths resolve against the file. A set that does not exist
yet starts at `setting-up-a-set.md`, beside this file.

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

No script defaults to any particular set's environment or package. A missing
one stops with the key to add. Runs, built packages and server roots go under
`~/.malloy-eval/<set>-<hash>/` unless `[paths] workdir` says otherwise, never inside
the repository: a run holds a `model.malloy` snapshot and a built package is a
Malloy package, and nested in the package under test either can put that
package into `loadErrors`. The hash is of the set's path, so two sets with one
name never share a `runs/`. Each command below is `python3 skills/eval-loop/scripts/eval.py`,
and any flag the underlying script takes passes through.

```bash
# 0. every gap in the set at once, before anything starts: missing files, a
#    case the importer refuses, a truth package the model server would serve,
#    a table path that resolves to nothing once served, a port already held.
#    Free, and it starts nothing. Exits 1 until nothing blocks a run.
eval.py check --set <set>

# 1. serve the model under test, and the TRUTH package on a second server the
#    answerer has no route to. Each runs in its own session, so the shell's
#    exit cannot take it down, and returns only once it answers a query. The
#    script writes each server's publisher.config.json from eval.toml, and
#    refuses a truth server on the model server's ports.
#    --warm-retrieval also waits for the embedding index to settle and exits 3
#    if it does not reach `ready`: while the index builds, get_context returns
#    `retrieval: "indexing"` with no sources, so without the wait the first
#    cases would record empty answers as retrieval misses. run_baseline.py's
#    own gate waits too, for as long as `retrieval_progress.embedded` rises,
#    and fails only after two minutes with no progress. It stops at once on
#    `retrieval_reason: "no-credential"` (the Publisher has no key) and on a
#    `lexical` answer with a reason: `credential-withheld` (its credential
#    file has no key for now) or `vectors-rebuild-failed` (building the
#    vectors with a new key failed). A `lexical` answer with
#    `vectors-rebuilding` is waited on, as `indexing` is.
#    Semantic retrieval needs PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY in the server's environment
#    (the Publisher does not read OPENAI_API_KEY). The script warns when it is
#    unset; without it the status is `lexical` with no `reason`, and every
#    ranking is lexical. A `lexical` with a `reason` is not that: the
#    server has a provider and the key is the problem. `credential-withheld`
#    means its credential file holds no key for now. `cooldown` means
#    building the vectors with a new key failed, and is tried again at
#    `lastError.retryAt`. A key the provider rejects on a first build shows
#    as status `error`. The warm-up prints the `reason` and
#    `lastError.message` in every case.
eval.py serve model --set <set> --warm-retrieval \
  [--allow-proxy]   # required for a `publisher`-type (proxied) connection
eval.py serve truth --set <set> [--allow-proxy]

# 2a. audit the set against the package it is about to be scored on. Free, and
#     it catches the failure that reads as a model regression: an entity id
#     naming a field this package does not have scores as a retrieval miss on
#     every run. Pass --model on a platform target too, from a checkout of the
#     served version, since the harness cannot see the model text there.
#     Exits 3 when set.json names no truthPackage: the audits ran, no
#     golden was re-derived, and 0 would have claimed otherwise. With
#     --definitions <ledger> (verify_definitions.py), a set whose every
#     value-bearing case rests on validated definitions exits 0 instead:
#     the composition rule, values not re-derived but their definitions
#     checked. --model adds the entity-id audit; it greps the model text, so a
#     column a source exposes implicitly reads as missing.
eval.py verify --set <set> [--model <package>]

# 2b. ONLY on a set whose keys are still provisional -- an imported one is,
#     throughout, by design. Nothing else in this toolchain writes
#     golden.status, so without this the set scores 0 of 0 forever (run_baseline
#     warns, and runs). It promotes only what re-derived cleanly
#     AND carries a second derivation, and prints the reason for every golden
#     it left alone. `--refresh` is NOT this: it rewrites a drifted value and
#     never touches a status.
eval.py verify --set <set> --promote

# 2. smoke one case first ($0.13), then the arm. Goldens are re-derived from
#    the truth server before either starts; a drifted set refuses to run.
#    [model] repo is the model PACKAGE directory. The run records the commit
#    of the checkout it sits in as modelGitSha, and decides the -dirty marker
#    over that package directory only, so an untracked file elsewhere in the
#    repository does not mark the model dirty. It cannot be inferred:
#    Publisher serves a copy under publisher_data/, whose surrounding tree is
#    the server's storage, not the model's history.
eval.py run --set <set> --label smoke --only <qid> --no-judge
eval.py run --set <set> --parallel 4
#    the run names itself <set>-<phase>-<nn> (ecommerce-baseline-01, then -02
#    for the second arm of the A/A) and prints its directory. Pass --label
#    only for a run that needs a human name; hand-typed arm names stop being
#    readable within an afternoon.

# 3. compare two arms, or two runs of one arm. It exits 2 when the arms used
#    different retrievers, because those flips measure the retriever.
python3 skills/eval-loop/scripts/flip_table.py --a <run a> --b <run b>

# 3a. on an A/A, write the band into the set's calibration record. Nothing
#     else may quote a band, and a band only covers runs whose pins match.
python3 skills/eval-loop/scripts/flip_table.py \
  --a <aa-1 run> --b <aa-2 run> --calibration >> <set>/CALIBRATION.md

# 3b. check the JUDGE, not the model, after any change to the judge skill, a
#     rubric, or what the judge is shown. It also reports which fixtures are
#     unpinned and which decision classes nothing covers.
python3 skills/eval-loop/scripts/check_judge.py --set <set> --repeat 3

# 4. FIRST: any golden in doubt, from the judge or the set. `jq .doubtedGoldens
#    <run>/run.json` -- non-empty means settle those through the golden side
#    door before diagnosing, or you send a modelling agent at a model that is
#    already right. It probes the server the run recorded.
eval.py diagnose --set <set> --label <label>
#    (cluster_failures.py gives a free mechanical first look, as
#     clusters-mechanical.jsonl; it groups by retrieval outcome and is not a
#     diagnosis)

# 5. build the browsable package. Refused until every run has a diagnosis
#    (--without-diagnosis overrides); a run where everything passed records an
#    empty one. Pass --run twice for an A/B.
eval.py package --set <set> --label <label>
```

### What the run prints at the end

Three layers, in this order, and the order is what makes it readable:

1. **RESULTS.** Passed of decided, the near_match/needs_human remainder, cost.
2. **Alarms, if any.** A golden the judge does not believe, or an answer that
   used a forbidden field. Both are DATASET problems: acting on them as model
   failures sends a modelling agent at a model that is already right.
3. **COVERAGE & RETRIEVAL.** Which retriever answered, entity recall, and where
   failures attribute to. Coverage is named here but not computed by the run:
   it reads the MODEL rather than the answers, asking whether a correct answer
   is expressible at all, so it is the first question a low score raises and
   the summary prints the command for it.
4. **DEEP DIVE.** A run directory is JSONL, which is a record and not a
   report, so this layer is the two commands that turn it into something you
   read: `build_run_package.py` (a Malloy model over the run's CSVs,
   `run_report.malloy` for the aggregate tables, and an in-package HTML app for
   the case matrix and its per-case drawer), registered on a Publisher that
   is already running, with no restart. `eval.py package` builds it,
   registers it on the TRUTH server, and prints both URLs; the package holds
   the answer key, and that is the server the answerer has no route to. The
   registration command is also written into the package's README.md, for
   serving it again later; `--no-register` builds without registering.

Order of magnitude for planning, **calibrated on ecommerce over local duckdb**:
a Sonnet arm over a few dozen cases costs single-digit dollars and finishes in
minutes, at roughly a dime and a handful of turns per case. A proxied warehouse
is a different regime: a proxied-warehouse set ran at $0.33 per case on Sonnet and
$0.57–0.71 on Opus, ~100 s per case, driven by warehouse latency and query
errors -- budget 4x when the data is not local. Budget **five** such arms for a
defensible claim -- a baseline, two for the A/A, and two post-edit -- plus the
diagnose and improve agents, which are far cheaper per case but use a larger
model. Measured per-arm figures for a given set belong in that set's
`CALIBRATION.md`.

`--rebuild` re-derives the ledger from saved transcripts without calling a model,
and `--rebuild --rejudge` re-scores existing answers in place. Re-deriving can
CHANGE an attempt's `final_query` -- a fix to the query capture is exactly such
a change -- so the re-executed prediction is keyed on the query and is re-run
whenever the derived query differs from the cached one. That needs the server
up; without it the judge is told the prediction was not re-executed rather than
being handed rows from the previous query.

The judge is shown the final query's rows first, then the rows of up to five of
the answerer's other distinct queries, most recent first. A user sees every
result table an answer produced, and an answer to a multi-part question often
spends one query per part: re-executing only the last graded a fully correct
four-grain answer `near_match`. Narrowing a rebuild in place
(`--only`, a slice or tag, `--limit`) names the cases to re-judge: every case
with a transcript is still re-derived, the others keep their saved verdicts,
and run.json's status, voided lists and costs still describe the whole run.
Another stage's events in the ledger, such as eval-diagnose's `issue` events,
are kept. `--from <run>
--out <new>` does the same into a NEW run directory -- the answers copied, the
judge fresh, the old verdicts untouched -- which is what a golden repair or a
rubric change calls for. Use them after a scoring or schema change; re-running
the answerers would confound the change you are measuring with fresh answerer
variance.

The scripts import each other by path (`ledger`, `mcp_payload`,
`score_retrieval` live in `eval-answer/scripts`; the loop scripts insert that
path). Run them **in place** from the skills checkout; a copy patched elsewhere
chases `ModuleNotFoundError` three times.

Two failure modes worth pre-empting, because both produce a clean-looking run:

- **Pre-approve the tools.** A headless answerer that has to ask permission for
  `get_context` stalls until the timeout and lands as a harness error.
- **Check the served revision is the one you edited.** Publisher serves a
  snapshot copy, so a model fix can be absent from the run that is supposed to
  measure it. Query the changed measure once before spending an arm on it.

## Tracing on open-source Publisher

Open-source Publisher has no trace lookup. `PUBLISHER_MCP_TRACE=retrieval`
is set by `serve.py` and makes Publisher write one "Retrieval trace" line per
ranked call to its log (stage counts and timings, not the ranked results).
Nothing reads that line yet: there is no trace store and no trace tool, so
`traceId` is null on every local attempt. This
does not block a scored run, because attribution never depended on it:
`rankedSummary` is copied onto the `tool_call` event at capture, precisely so
the evidence survives without a store. So do not refuse a local run for want
of tracing -- an earlier version of this rule did, and it refused every local
run there has ever been. Refuse one whose `tool_call` events carry no
`rankedSummary`, which is what attribution actually reads.
