<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A recorded optimize run on FeederWatch

One run of the eval loop (`skills/eval-loop`) on the FeederWatch reference model, recorded on
2026-12-10 and kept here so you can read it without running anything. It has three steps:

1. **Measure** the model on the 88-question set in `../quality/`.
2. **Improve**: try one edit to the model, and let the keep rule decide.
3. **Measure after**: the same 88 questions with the edit.

Beside it is one latency run, which made the model's slow queries faster and confirmed the
change by building the tables (section 4).

Publisher never loads this folder by default. It is a worked example, not part of the runnable
set: the set in `../quality/` is only questions and keys.

## Open it

`feederwatch-optimization/` is a package: the history app, its model, and the rows the runs
recorded. It needs nothing but a running Publisher (0.22.1 or newer). No Python, no data
download, no second server.

```bash
# 1. Any Publisher you already run will do. If you have none:
npx @malloy-publisher/server@latest --port 4000

# 2. Give the recording its own environment, then load the package by its absolute path.
curl -s -X POST http://localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST http://localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$(pwd)/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then open
`http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch`.

The app shows this recording. Nothing in it runs again live, and every page says so at the top.
Each page below is that address plus the part after `#`.

| What | Page |
|---|---|
| The quality run: measure, improve, measure after | `#/run/261210054637_6875a5` |
| Its one candidate, kept | `#/candidate/261210054637_6875a5_c1` |
| The latency run | `#/run/261209190903_915bf2`, `#/candidate/261209190903_915bf2_c1`, `#/latency` |

The app shows answer keys and answers to the person reading it. That is fine here: every key is
already in `../quality/`.

## What it was recorded on

- The model: `examples/feederwatch`, served in watch mode so an edit reloads in place.
- The set: `../quality`, 88 questions in two groups. The loop reads the 63 **working** questions
  and may target them. It never reads the 25 **holdout** questions, their keys, or why they
  failed: they show whether an edit carries over to questions nobody tuned against. Holdout keys
  sit in a separate folder the conducting agent never opened, and a key audit checks that.
- Publisher 0.22.2, model server on ports 4911 and 4912. Data: the May 2024 files, seasons
  2020-21 to 2023-24, as local Parquet in DuckDB.
- Retrieval was semantic: an embedding key was set, and a `get_context` call reported
  `semantic` before any money was spent. Every run recorded it too: about 100 ranking calls a
  run, none lexical.
- The answerer and the judge were both Sonnet, 5 answers at a time.

## 1. Measure

Workflow run `261210054637_6875a5` answered all 88 questions twice on the unedited model. The
check was VALID. Ranges are 95% Wilson intervals.

| | All | Working | Holdout |
|---|---|---|---|
| Run a | 81 of 88 (84-96%) | 57 of 63 | 24 of 25 |
| Run b | 74 of 88 (75-90%) | 51 of 63 | 23 of 25 |

Nine questions changed result between the two runs. Most were species questions.

Diagnose read the working failures and grouped them by cause. The largest group, owned by the
model, was seven species questions (`mallard-2022`, `top-species-birds-2023`,
`top-species-checklists-2023`, `widespread-species-2023`, `foxspa-top-places-2022`, `rocpig-2023`,
`species-10k-checklists-2023`). Their answers filtered or grouped on a species' name or code. A
species can have several codes: Mallard has a separate "Mallard (Domestic type)" code, and Fox
Sparrow has four subspecies groups. So a filter on one code or one name misses part of the
count.

The set had changed by one repaired key since its last judge check (which judges every answer
three times, to see whether the judge agrees with itself). That check had changed 0 of 86 sure
verdicts. Running it again would have passed the run's spending cap, so the candidate went
ahead without it, and the reason is stored on the candidate.

## 2. Improve

**One candidate**, `edits/quality-88-c1-kept.diff`: three docs in `species.malloy` that say a
species total, or a breakdown by species, filters or groups on `species_level_code`. That field
maps every subspecies group, domestic type and intergrade to its species. Each claim in the docs
was checked by a query on the model server first.

Its targets were five of the seven: `mallard-2022`, `top-species-birds-2023`,
`top-species-checklists-2023`, `foxspa-top-places-2022` and `widespread-species-2023`. Its check
answered all 88 questions. The keep rule then asked for reruns, so each target had at least 5
tries on each side.

**The keep rule kept it.**

- The targets passed 6 of 25 tries before and 25 of 25 with the edit.
- Working questions passed 110 of 139 tries before and 135 of 139 with it: gained 11, lost 1,
  net +10.
- No holdout question that passed every try before failed with it.
- The one lost question, `states-count-2023`, had already passed only 1 of 2 tries before. It
  is about which codes count as a state, not species.

The rule asked for a person's judgement once, because three of these questions had also moved
under a kept edit in an earlier run, on a different model and set. The written reason: two of
them now pass every try, which is recovery, and the third failed in this run's own baseline
too. The reason is stored with the decision.

## 3. Measure after

The candidate's own check is the full 88 questions with the edit, so it is the after number. It
was VALID.

| | All | Working | Holdout |
|---|---|---|---|
| Before, run a | 81 of 88 (84-96%) | 57 of 63 | 24 of 25 |
| Before, run b | 74 of 88 (75-90%) | 51 of 63 | 23 of 25 |
| After, run a | 84 of 88 (89-98%) | 60 of 63 | 24 of 25 |
| After, run b | 83 of 88 (87-98%) | 60 of 63 | 23 of 25 |

Two questions changed result between the two after runs, against nine before. The holdout held:
the loop never read those questions, so it is the honest sign the edit carries over.

The judge doubted the key of `woodpecker-share-2023` in both checks. It is held for repair and
left out of the keep rule. The edit stays in the eval repository's branch for a person to
publish; `examples/feederwatch` here is unchanged.

The key audit read the conducting agent's whole transcript at each decision and at the end, and
found 0 reads of a held-out key.

## 4. Latency: confirmed on released 0.22.2

Workflow run `261209190903_915bf2`, no model spend. It started from an overnight replay of the
workload (`l-261209092146_b6a14e-1`: 18 distinct queries, each counted as often as it ran in a
morning of traffic). The app keeps that replay because the run compares with it.

The change, `edits/latency-candidate-c1-confirmed.diff`:

- `#(materialize)` on `checklists`;
- `#(rollup)` of `species_richness` at season, species and state;
- one line in the model's `index.malloy`, `import "observations_base.malloy"`. Without it,
  Publisher could not find where `observations` inherits its `where:`, and refused the rollup's
  query. The import is not exported: the package still lists only `observations`, `checklists`,
  `species` and `sites`.

1. The simulator scored the options from the overnight replay's times and chose these tables.
   The dry run said both would serve.
2. Publisher 0.22.2 built both: 2,476 ms.
3. The confirm replay: 18 queries, 0 errors, every query's rows unchanged. The `checklists`
   copy answered 3 queries and the rollup 1.
4. The base model was replayed right after, on the same server, all live.

Each query counted as often as it ran:

| | Base, replayed beside | Candidate |
|---|---|---|
| p50 | 98 ms | 11 ms |
| p95 | 1,849 ms | 400 ms |
| Over 1 second | 11.5% | 0% |
| Each query once | 3,781 ms | 1,344 ms |

The change is `confirmed`: a person can now publish it.

## What it cost

| Part | Cost |
|---|---|
| Measure: two runs | $25.65 |
| Diagnose | $4.10 |
| Candidate 1: two runs | $26.04 |
| Reruns the keep rule asked for: 3 on each model | $6.18 |
| Flip triage, two passes | not printed, about $1.50 |
| The latency run | $0 (local DuckDB, no model calls) |

About $63.50 in all. The conducting agent's own model use is not in these figures.

## Earlier runs

Earlier runs on this model, on the 40-, 75- and 88-question sets, are in git history: their
records, diffs, rows and write-ups.

## Left out, and why

- **Transcripts** (the `message` table). The app's per-answer transcript block is empty here.
  Verdicts, final queries, answers, judges' reasons and search results are all kept.
- **The truth model and the data.** They need about 100 MB of Parquet, which is never
  committed (`../../feederwatch/scripts/fetch.sh`).
- **This run's ledgers and `artifacts/` folders** under `runs/261210054637_6875a5/`. The ledger
  holds the same answers, verdicts and tool calls as `feederwatch-optimization/rows/`, which is
  what the app reads, so keeping both would double the folder. Each run's `run.json`, model
  snapshot, flips and diagnosis are kept, with the workflow's state, key audit and candidate
  notes.
