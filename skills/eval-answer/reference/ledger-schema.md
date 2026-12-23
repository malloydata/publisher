# The eval ledger: files and events

The ledger is plain files in the model package's git repository; there is no
eval API or database. Who writes what:

- `eval-answer` writes `attempt`, `tool_call` and `score`.
- `eval-improve` writes `candidate`; `eval-loop` writes `acceptance_check` and
  `checkpoint`.
- An engine-side `eval-retrieval` skill, which does not ship here, writes
  `retrieval_score` and `probe`; they stay in this contract so one validator
  covers every run directory.
- `eval-diagnose`, `perf_findings.py` and transcript review write `issue`,
  `issue_status` and one `diagnoser` event to the run's own `findings.jsonl`
  (through `ledger.read_findings`, `append_findings`, `replace_findings`), never
  to `events.jsonl`: `ledger.py validate` refuses an `issue` event there.

**The contract is code: `eval-answer/scripts/ledger.py`.** Every writer builds
its lines through it; where this file and the module disagree, the module is
right. Check any run directory with:

```
python3 skills/eval-answer/scripts/ledger.py validate <runDir>
```

Errors are broken identity (missing `run.json`, a missing required field, two
scores for one attempt). Warnings are missing comparison pins (a run without
`skillsVersion` cannot anchor an A/B on that pin) and unknown fields on old
runs.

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

The set directory lives in the same git repository as the model, beside the
package rather than inside it, so a checkpoint (a git commit) pins the model
and the golden together. The workdir is never inside the model package (a run
snapshot or report package there lands in `loadErrors`) and never in git: a
run is shared by `eval.py export`, not by commit.

Rules:

- `events.jsonl` is append-only. To void a line, append an event that marks it
  `voided`. One exception: a re-runnable stage (improve) replaces its own prior
  events, keyed by issue id, through `ledger.replace_events()`; diagnose does
  the same in `findings.jsonl` (`ledger.replace_findings()`).
- A stage never rewrites another stage's lines or fields.
- One artifact directory per attempt (`qid` plus `sample`). Never overwrite a
  previous attempt's prediction CSV.
- End-of-run numbers come from counting event lines, never from prose.

## `set.json`

| Field | Notes |
|---|---|
| `name` | Set name; also the directory name. |
| `description` | |
| `datasetVersion` | Integer. Bump on any golden repair or case change. Runs record the version they scored against. |
| `targetModelPath` | Model path within the package. |
| `truthPackage` | Name of the package holding the semantics-free sources every golden is re-derived from: a package name, not an object. Without it `verify_goldens.py` re-derives nothing and **exits 3** (unverified, not a pass); the checks that need no truth server still run. `init_truth_package.py` scaffolds the package. |
| `truthModel` | Model file inside that package. Default `truth.malloy`. |
| `targetPackage` | Name of the package UNDER TEST. `verify_goldens.py` refuses a "truth" server that also serves it. `run_baseline.py` and `improve.py` pass the package they were given; this field is the fallback for a direct call. |
| `truthTableRewrite` | Boolean, default false. Rewrites `duckdb.table('data/x.parquet')` refs to bare `x` in canonical queries, for a truth package whose tables are registered rather than read from files. |
| `conventions` | A list of objects, each a term the business defines: `id`, `term`, `means`, `source` (`by` a person or `document`, and `when`) and `questions`, the questions whose goldens rest on it, which `import_cases.py --stamp` writes from their `definitions`. eval-import `reference/case-format.md`. |
| `unclearPolicy` | What a right answer does with an unclear question: `answer_and_state` (the default), `every_reading` or `ask` (eval-loop `boxes/golden_rules.UNCLEAR_POLICIES`). A golden's own `unclearPolicy` wins. |

## `cases.jsonl`

One JSON object per line:

| Field | Notes |
|---|---|
| `qid` | Stable case id. |
| `question` | Exact text the answerer will see. |
| `split` | `dev` (working), `holdout` or `test`. Frozen at import. What each group is for and its sizes: eval-loop `reference/sizing-a-set.md`. |
| `tags` | list Free-form, owned by the set. A slice in `slices.json` selects cases by tag, and `run_baseline.py` prints pass counts per tag. The tag `critical` marks a question that must stay right: `eval.py accept` asks for judgement before keeping an edit that loses it. |
| `state` | `candidate` / `selected` / `excluded`. |
| `source` | Where the case came from. |
| `golden` | `status` (the statuses and which are scored: eval-loop `reference/set-states.md`; `verified_wrong` is dropped from every total), `kind`, `value` or `path`, `canonicalQuery` (runs against the **truth** package, never the model under test), `verifiedBy`, and `verification` (`{primaryAxis, variesAxis, note}`, naming what the second derivation varied). A `scalar` value is an object naming the canonical query's column, `{"net_sales": 834216}`, never a bare number. A `rows` golden's `path` is relative to the set directory and names a CSV with a header row or a JSON array of row objects; `value` wins when both are present; `gold/<qid>.json` (the derivation record) is refused as a path; a golden that is no rows is written `value: []`. `gold/<qid>.json` holds both derivations (`truthRows`, `verifyRows`, `agreement`) and the `truthQuery` behind `truthRows`; it is evidence only while that is the golden's current `canonicalQuery` and its rows give every column the golden states. What a second derivation must vary, and what `verified` takes: eval-import `reference/deriving-a-golden.md`. |
| `golden.kind` | A value (`scalar`, rows), `unanswerable`, or `criteria` (prose with no value, where the criteria are the whole golden). `criteria` and `unanswerable` may arrive `verified`; one that arrives `provisional` is promoted on its rubric (`verifiedBy: authored_criteria`). **`verify_goldens.py --promote` is the only thing that promotes a value-bearing golden to `verified`**: when it re-derived cleanly AND a second derivation agrees, or with `--attest`, which records who vouched. `--refresh` rewrites a drifted value; a golden that was scored then reads `provisional` until `--promote` checks the new value. |
| `golden.rubric` | **On the golden, not on the case.** An object of parts: `readings` (the first is the golden's value), `traps`, `tolerance` and `notes` (eval-loop `boxes/golden_rules.RUBRIC_PARTS`). The judge is shown them as one text, `CASE RUBRIC` (`golden_rules.rubric_text`). A rubric at the case's top level is not passed, and the judge is told `CASE RUBRIC: none`. How to write one: eval-judge `reference/writing-rubrics.md`. |
| `golden.authority` | Who has the authority over the answer: `data`, `model_definition`, `business_definition`, `attested_value` or `nobody` (`golden_rules.AUTHORITIES`). It decides what verified takes (eval-import `reference/deriving-a-golden.md`). |
| `golden.definitions` | Each term the value rests on: `term`, `source` (`model` with a `field`, `attested` with the `convention` it names, or `nobody`). |
| `golden.unclearPolicy` | This question's policy for an unclear question, over the set's. |
| `golden.toSupply` | What `convert_set.py` could not state without a judgement (`authority`, `definitions`, `rubric`): for the golden agent or a person. A golden that states no authority is never promoted. |
| `golden.disagreement` | Set when the model's route and the raw derivation give different values: `rawValue`, `modelValue`, `modelRoute`, and `resolved` (`side`, `by`, `why`, `at`) once someone settles it (`golden_routes.py resolve`). The golden is `needs_review` because `disagreed` until then. |
| `golden.mustState` | **On the golden, not on the case.** What the answer has to say out loud. Read from `golden.mustState` by the run-package builder. |
| `goldenRevision` | Integer. Bump on every golden change; `score` events stamp the revision they compared against. A golden belongs to the data, not to a package version. |
| `expectedEntities` | `required`: entity ids (`kind:source:name`) the answer cannot be produced without. `requiredAnyOf`: a list of groups, each a list of ids of which any one suffices, for a case the model answers by more than one route (naming only one scores the other as a miss). `acceptable`: ids that are not noise if returned. How delivery is credited: `eval-answer` SKILL.md Step 4; `score_retrieval.py` records the route as `delivery`. |
| `searchTargets` | Optional. The `get_context` search targets a good agent sends for this question, one per concept, in the request's own field names: `target_type`, `search_text` (absent for a target that enumerates its type), `example_values` (values the user named, on a `dimension` target only), and `expectedEntities`, the entities that target should return. It does not replace the case-level `expectedEntities`. A golden the target's type cannot return is refused by `import_cases.py`; `check_findable.py` sends each target and checks its golden comes back. `score_targets.py` scores an answer run's searches against it; `retrieval_replay.py` (eval-loop) sends it as one `get_context` call with no agent. A target's `expectedEntities` may say `"absent": true` (nothing in the model answers it; the right result is nothing, or a near miss in `closest`). A target may carry `tags`; the replay scores per target (`target_outcomes.py`). |
| `scope` | Optional, replay only. A `get_context` scope object (`environment`, `package`, `model_path`, `source`) sent for this case in place of the set's scope, so a set built from real requests can span packages and pinned sources. |
| `givens` | Optional. The givens this question is asked with, `{"REGION": "West"}`: what the caller the question stands for would carry. A model behind an `#(authorize)` or `#(access_filter)` gate refuses a question without them. Every query and search a script sends for the case carries them, and the answerer is told them. A truth package is sent the ones it declares. They are part of the golden's fixed part: other givens, another value. |

## `routes.jsonl`

A golden's routes and needs, outside its fixed part (eval-loop `scripts/golden_routes.py`): one line per
question and model version. `qid`; `model`, the served package's content hash; `goldenSha`, the hash of
the fixed part they were checked against; `routes`, each with its `query`, `reading`, `source`, `view`,
`joins`, `fields` and `needs` (as the served model reported the query reads them), `state`
(`reproduces`, `runs`, `differs`, `fails`; a copy may also be `unchecked`) and `origin`; `missing`, what
the question lacks (`term`, `why`, and `lacks`: `definition` for one the model could have, `data` for a
thing no table holds); `dataHolds`, a sentence, on a question the data does not cover in full, whose
route `runs` with no value to reproduce; and `state`, the best state of the routes the golden agent wrote,
`nothing_to_find` or `none`; and `stillUndefined`, why a golden that calls a term undefined still does on
this version. A held-out question's lines are in `held-out/routes.jsonl`. They are not part
of the set's version (`dataset_sha`).

Beside it, `model-versions.jsonl` has one line per model version the set has seen: `model`, the content hash;
`fields`, the ids of the fields it publishes; and `madeBy`, when the loop made it.

A question has several routes. Each is a source and the fields read on it, and `origin` says where it
came from: `golden_agent` (the golden agent wrote it), `copy` (the same query on a published source
built on a route's source: `from` names that source, `model_path` the file the query went to, `built` how
the copy is built) or `answer` (a right answer's final query read it: `from` names the run). An `answer`
route `reproduces` when `golden_routes.py answers` found the golden's value in that query's rows. When no
script could, it is kept in state `runs` with `attested_by: "judges"`: it rests on the judges who called
the answer right, and a person can look. A question whose `missing` names a definition gets such a route
too, and is then searched for like any other; one whose `missing` says the data has no such thing never
does. Search is judged against every route that `reproduces` or `runs`. The route check of an answer reads the golden agent's routes alone.

## Term files (`eval-retrieval` only)

The engine-side `eval-retrieval` skill keeps `intents.jsonl` fixtures beside its
own scripts; their shape is documented there and validated here. A customer set
has none.

## `run.json`

Every field of a run's `run.json` is in `reference/ledger-schema-run.md`.
