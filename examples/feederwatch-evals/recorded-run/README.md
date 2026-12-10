<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The recorded quality run

One quality run of the eval loop (`skills/eval-loop`) on the FeederWatch reference model,
`examples/feederwatch`, recorded on 2026-12-10. It has three steps:

1. **Measure** the model on the 88-question set in `../quality/`.
2. **Improve**: try one edit to the model, and let the keep rule decide.
3. **Measure after**: the same 88 questions with the edit.

This folder holds the history app (`feederwatch-optimization/`), this run's records (`runs/`) and
its kept edit (`edits/`). The app also holds the latency run that `../latency/README.md` tells.
`../README.md` says how to open the app.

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

## What it cost

| Part | Cost |
|---|---|
| Measure: two runs | $25.65 |
| Diagnose | $4.10 |
| Candidate 1: two runs | $26.04 |
| Reruns the keep rule asked for: 3 on each model | $6.18 |
| Flip triage, two passes | not printed, about $1.50 |

About $63.50 in all. The conducting agent's own model use is not in these figures.

## Earlier runs

Earlier runs on this model, on the 40-, 75- and 88-question sets, and an older latency run, are in
git history: their records, diffs, rows and write-ups.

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
