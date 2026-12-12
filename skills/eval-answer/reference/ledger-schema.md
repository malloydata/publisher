# The eval ledger: files and events

The ledger is plain files in the model package's git repository. There is no
eval API and no eval database. The conductor (`skill:eval-loop`) reads and
writes these files directly; the stages share them as their contract.
`eval-answer` writes `attempt`, `tool_call`, and `score`. An engine-side
`eval-retrieval` skill, which does not ship here, writes `retrieval_score` and
`probe`; both stay in this contract so one validator covers every run
directory.
`eval-improve` writes `candidate`. `eval-loop` writes `acceptance_check` and
`checkpoint`.

Diagnose's output is not in `events.jsonl`. `eval-diagnose`, `perf_findings.py`
and transcript review write `issue`, `issue_status` and one `diagnoser` event
(the model, its skills and what the pass cost) to the run's own
`findings.jsonl`, through `ledger.read_findings`, `append_findings` and
`replace_findings`. `run.json` holds nothing Diagnose wrote. `ledger.py
validate` refuses an `issue` event found in `events.jsonl`.

**The contract is code: `eval-answer/scripts/ledger.py`.** Every script that
writes `run.json` or `events.jsonl` builds its lines through that module, so a
field rename that reaches only one writer fails at write time. This document
is the human-readable rendering; where the two disagree, the module is right
and this file is the bug. Check any run directory with:

```
python3 skills/eval-answer/scripts/ledger.py validate <runDir>
```

Errors are broken identity (missing `run.json`, a missing required field, two
scores for one attempt); warnings are missing comparison pins (a run without
`skillsVersion` still measures, but cannot anchor an A/B on that pin) and
grandfathered unknown fields on old runs.

## Layout

```
evals/<set>/                # the set, in the model's repository
  set.json                  # set metadata (below)
  eval.toml                 # servers and paths for eval.py (config.py)
  cases.jsonl               # one case per line
  slices.json               # named groups of cases, optional (slices.py); not in datasetSha
  judge-regressions.jsonl   # judge verdicts a human overruled

<workdir>/                  # [paths] workdir, default ~/.malloy-eval/<set>-<hash>/
  runs/<runId>/
    run.json                # run config, the attribution pins
    events.jsonl            # append-only event lines
    artifacts/              # prediction CSVs, judge outputs, transcripts
  packages/                 # built report packages
  servers/<role>/           # server roots for eval.py serve
```

The set directory lives in the SAME git repository as the model it evaluates,
beside the package rather than inside it, so a checkpoint (a git commit) pins
the model and the golden together. The workdir is never inside the model
package (a run holds a `model.malloy` snapshot and a report is a Malloy
package, and either one nested there puts the package into `loadErrors`), and
never in git: a checkpoint commit names the run's `runId`, and the run is
shared by export (`eval.py export`), not by commit.

Rules that make the ledger trustworthy:

- `events.jsonl` is append-only. Never edit a line. To void one, append a new
  event whose payload marks the old one `voided`. One sanctioned exception: a
  re-runnable stage (improve) replaces ITS OWN prior events, keyed by issue id,
  through `ledger.replace_events()` -- so a crash-and-rerun does not duplicate
  candidates. Diagnose does the same in `findings.jsonl`
  (`ledger.replace_findings()`). A stage never touches another stage's lines.
- A stage never rewrites another stage's fields.
- One artifact directory per attempt (`qid` plus `sample`). Never overwrite a
  previous attempt's prediction CSV.
- End-of-run numbers come from counting event lines (`jq` over
  `events.jsonl`), never from arithmetic recalled in prose.

## `set.json`

| Field | Notes |
|---|---|
| `name` | Set name; also the directory name. |
| `description` | |
| `datasetVersion` | Integer. Bump on any golden repair or case change. Runs record the version they scored against. |
| `targetModelPath` | Model path within the package. |
| `truthPackage` | Name of the package holding the semantics-free sources every golden is re-derived from -- a package NAME, not an object. Without it `verify_goldens.py` re-derives nothing: it reports "nothing to re-derive against" and **exits 3**, which a caller must read as unverified rather than as a pass. The checks that need no truth server -- rubric figures, verification axis, stale rubric claims, set names -- still run and still report. `init_truth_package.py` scaffolds the package. |
| `truthModel` | Model file inside that package. Default `truth.malloy`. |
| `targetPackage` | Name of the package UNDER TEST. `verify_goldens.py` refuses a "truth" server that also serves it, because an answerer on that server can retrieve the raw truth sources beside the model and quietly change what is under test. `run_baseline.py` and `improve.py` pass the package they were given, so this field is the fallback for a direct call; without either the guard cannot fire. |
| `truthTableRewrite` | Boolean, default false. Rewrites `duckdb.table('data/x.parquet')` refs to bare `x` in canonical queries, for a truth package whose tables are registered rather than read from files. |

## `cases.jsonl`

One JSON object per line:

| Field | Notes |
|---|---|
| `qid` | Stable case id. |
| `question` | Exact text the answerer will see. |
| `split` | `dev`, `holdout` or `test`. A `test` case is never diagnosed and is left out of every acceptance rule; its pass rate is the number to quote. Frozen at import. Diagnose and improve read `dev` only; the acceptance check runs both. |
| `tags` | list Free-form, owned by the set. A slice in `slices.json` selects cases by tag, and `run_baseline.py` prints pass counts per tag. The tag `critical` marks a question that must stay right: `eval.py accept` asks for judgement before keeping an edit that loses it. |
| `state` | `candidate` / `selected` / `excluded`. |
| `source` | Where the case came from. |
| `golden` | `status` (`verified` / `provisional` / `invalid` / `ambiguous` / `verified_wrong`, the last being a golden a person has established is wrong, which `run_baseline.py` drops from every aggregate), `kind`, `value` or `path` (a `scalar` value is an object naming the canonical query's column, `{"net_sales": 834216}`, never a bare number; a `rows` golden's `path` is relative to the set directory and names either a CSV with a header row or a JSON array of row objects, and `value` wins when both are present -- `gold/<qid>.json`, the derivation record below, is neither and is refused; a file with no header or no data rows is an error, so a golden that really is no rows is written `value: []`), `canonicalQuery` (runs against the **truth** package, never the model under test), `verifiedBy`, and `verification` -- `{primaryAxis, variesAxis, note}` naming what the second derivation varied. **A golden is written only after two differently shaped derivations agree** (the truth query and a second one that varies a different axis -- group by something else, sum a different way, take a different route through the raw tables); `gold/<qid>.json` holds both (`truthRows`, `verifyRows`, `agreement`); with `verification.verifyQuery` set, `verify_goldens.py --promote` runs that second query itself, writes the file, and promotes only when the two agree on every column they share. Two derivations that vary the same axis share every other blind spot: that is how a golden that summed three overlapping time slices, 3x too high, passed its check. `verify_goldens.py` re-derives the value, reads the accepting clause of the rubric against the rows, and flags a second derivation that names no axis. **The question asks for data, never for an interpretation of it**, and either fixes the grain or the rubric accepts a correct figure at any stated grain (`skill:eval-judge` rules 10 and 11). |
| `golden.kind` | What the golden IS. A value (`scalar`, rows), `unanswerable`, or `criteria`: prose with no value, where the author's criteria are the whole key. `criteria` and `unanswerable` are the kinds that may arrive `verified`, because there is no derivation to perform and nothing that can be numerically wrong; one that arrives `provisional` is promoted on its rubric (`verifiedBy: authored_criteria`). An imported key holding a VALUE is `provisional` until re-derived (`skill:eval-import`). **`verify_goldens.py --promote` is the only thing that promotes a `provisional` key to `verified`**: when its value re-derived cleanly from the truth package AND a second derivation has been run and agrees (both derivations' rows in `gold/<qid>.json`), or with `--attest`, which records who vouched. `--refresh` rewrites a drifted VALUE and never changes a status; `invalid` and `ambiguous` are settled by a person through the golden side door. |
| `golden.rubric` | **On the golden, not on the case.** The prose the judge is shown as `CASE RUBRIC`, naming what counts as correct and what does not. `run_baseline.py` reads `golden.rubric`; a rubric written at the case's top level is silently not passed, the judge is told `CASE RUBRIC: none`, and it then scores from the golden value and the answer alone -- which reads as a judge that ignores its instructions. |
| `golden.mustState` | **On the golden, not on the case.** What the answer has to say out loud. Read from `golden.mustState` by the run-package builder. |
| `goldenRevision` | Integer. Bump on every golden change; `score` events stamp the revision they compared against. A golden belongs to the DATA, not to a package version: it is re-derived from the raw tables by `verify_goldens.py`, so it does not change when the model does. What ties a score to a golden is this number on the `score` event, beside the run's `packageVersion`. |
| `expectedEntities` | `required`: entity ids (`kind:source:name`) the answer cannot be produced without. `requiredAnyOf`: a list of **groups**, each a list of ids of which any one suffices -- for a case the model can answer through more than one route. Naming only one route scores the other as a retrieval miss and steers the fix to the docs for an entity whose docs were never the problem. `acceptable`: ids that are not noise if returned. An entity counts as delivered when returned under its exact id, under the same type and name on a sibling source, or by name in a returned source's documentation; `score_retrieval.py` records the route per entity as `delivery`. |
| `searchTargets` | Optional. The `get_context` search targets a good agent sends for this question, one object per concept, in the request's own field names: `target_type` (any `get_context` target type), `search_text` (absent for a target that enumerates its type), `example_values` (a list, where a value matters to the question; carried for hosts whose `get_context` accepts it, and absent from Publisher's request), and `expectedEntities`, the entities THAT target should return, in the case-level shape above. `score_targets.py` pairs them with the agent's own targets and scores each. A case without it is skipped there and scores exactly as before. It does not replace the case-level `expectedEntities`, which says what the ANSWER needs and is what `score_retrieval.py` reads. A golden the target's own type cannot return is refused by `import_cases.py`; `check_findable.py` sends each target as written and checks its golden comes back. Two scripts read it: `score_targets.py` scores an answer run's own searches against it, and `retrieval_replay.py` in `skill:eval-loop` sends it as one `get_context` call with no agent, scoring what comes back against the case's `expectedEntities` plus every target's. A target's `expectedEntities` may instead say `"absent": true`: nothing in the model answers it, so the right result is nothing, or one of the near misses listed in `closest`. It then names no required id. A target may carry its own `tags`. The replay scores both per target (`target_outcomes.py`); `score_targets.py` reads an absent target as one with no golden. |
| `scope` | Optional, replay only. A `get_context` scope object (`environment`, `package`, `model_path`, `source`) sent for this case in place of the set's scope, so a set built from real requests can span packages and pinned sources. |

## Term files (`eval-retrieval` only)

A customer set has no term file. The engine-side `eval-retrieval` skill keeps
`intents.jsonl` fixtures -- search term, entity type, a description of what the
searcher meant, a validity flag -- beside its own scripts, for evaluating the
engine against fixed inputs. Their shape and the `retrieval_score` events they
produce are documented there and validated here.

## `run.json`

Every field of a run's `run.json` is in `reference/ledger-schema-run.md`.
