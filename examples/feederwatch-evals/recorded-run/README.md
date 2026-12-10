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
| The quality run: measure, improve, measure after | `#/run/261210043503_e181a8` |
| Its one candidate | `#/candidate/261210043503_e181a8_c1` |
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

Workflow run `261210043503_e181a8` answered all 88 questions twice on the unedited model. The
check was VALID. Ranges are 95% Wilson intervals.

| | All | Working | Holdout |
|---|---|---|---|
| Run a | 79 of 88 (82-95%) | 56 of 63 | 23 of 25 |
| Run b | 81 of 88 (84-96%) | 57 of 63 | 24 of 25 |

Seven questions changed result between the two runs. A judge check, which judges every answer
three times to see whether the judge agrees with itself, had already run on this set version,
so it was not run again.

Diagnose read the working failures and grouped them by cause. The largest group, owned by the
model, was six species questions (`mallard-2022`, `top-species-checklists-2023`,
`foxspa-top-places-2022`, `top-species-birds-2023`, `rocpig-2023`,
`species-10k-checklists-2023`). Their answers filtered or grouped on a species' name or code. A
species can have several codes: Mallard has a separate "Mallard (Domestic type)" code, and
Yellow-rumped Warbler has four. So a filter on one code misses part of the count.

## 2. Improve

**One candidate**, `edits/quality-88-c1-rejected.diff`: three docs in `species.malloy` that say a
species total filters or groups on `species_level_code`, the field that maps every subspecies
group and domestic type to its species. Each claim in the docs was checked by a query on the
model server first.

Its targets were `mallard-2022` and `top-species-checklists-2023`. Two other questions in the
group were left out, because the judge had doubted their keys in the baseline. With only two
targets, the check answered every question, not a subset.

**The keep rule rejected it**, on one rule. With the edit, the judge doubted the key of
`top-species-on-2023`, a question that had passed both baseline runs. A doubted key stops the
decision: the edit may be right and the key wrong, and the loop cannot tell which until the key
is settled. Everything else pointed the other way:

- the targets passed 2 of 4 tries before and 4 of 4 with the edit;
- working questions passed 113 of 124 tries before and 117 of 124 with it: gained 7, lost 3,
  net +4;
- no holdout question that passed every try before failed with it.

The likely cause: the edit makes a "top species" ranking group by full species, which merges
subspecies groups into their species, and this key may count each code on its own. Two other
ranking keys had that problem and were repaired before this run. The next step is to have the
repair agent settle this key, then try the same edit again. That was not done here: a second
full check would have passed the run's spending cap.

## 3. Measure after

The candidate's own check is the full 88 questions with the edit, so it is the after number. It
was VALID.

| | All | Working | Holdout |
|---|---|---|---|
| Before, run a | 79 of 88 | 56 of 63 | 23 of 25 |
| Before, run b | 81 of 88 | 57 of 63 | 24 of 25 |
| After, run a | 83 of 88 (87-98%) | 59 of 63 | 24 of 25 |
| After, run b | 82 of 88 (86-97%) | 58 of 63 | 24 of 25 |

The ranges overlap, so the two checks alone do not show a difference. The per-question
comparison in section 2 is what the keep rule reads. Three questions changed result between
the two after runs, against seven before.

The edit was not kept, so the model in `examples/feederwatch` is unchanged.

The key audit read the conducting agent's whole transcript at the decision and at the end, and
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
| Measure: two runs | $27.15 |
| Diagnose | $3.61 |
| Candidate 1: two runs | $26.23 |
| Flip triage, two passes | not printed, about $1.50 |
| The latency run | $0 (local DuckDB, no model calls) |

About $58.50 in all. The conducting agent's own model use is not in these figures.

## Earlier runs

Earlier runs on this model, on the 40- and 75-question sets, are no longer in the app. Their
records stay in `runs/`, their diffs in `edits/`, and their rows and write-ups in git history
(this README before 2026-12-10).

## Left out, and why

- **Transcripts** (the `message` table). The app's per-answer transcript block is empty here.
  Verdicts, final queries, answers, judges' reasons and search results are all kept.
- **The truth model and the data.** They need about 100 MB of Parquet, which is never
  committed (`../../feederwatch/scripts/fetch.sh`).
- **This run's folder under `runs/`.** The conducting agent never opens a run's files, and
  copying a run folder opens them, so `runs/` holds only the earlier runs' records.
