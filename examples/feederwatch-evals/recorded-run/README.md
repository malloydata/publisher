<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The recorded quality run

Two improve steps of the eval loop (`skills/eval-loop`) on the FeederWatch reference model,
`examples/feederwatch`, recorded on 2026-12-10. The story has five steps:

1. **Measure** the model on the 88-question set in `../quality/`.
2. **Improve**: try one edit to the model, and let the keep rule decide.
3. **A person steps in**: someone who knows the data fixes two goldens and names three
   things the model is missing.
4. **Improve again**: one candidate with those three edits, decided by the keep rule.
5. **Measure**: the same 88 questions with both kept edits.

This folder holds the history app (`feederwatch-optimization/`, downloaded by
`../scripts/fetch-recording.sh`, which also says how to publish a new one), the two workflow runs' records
(`runs/`) and their kept edits (`edits/`). The app also holds the latency run that
`../latency/README.md` tells. `../README.md` says how to open the app.

## What it was recorded on

- The model: `examples/feederwatch`, served in watch mode so an edit reloads in place.
- The set: `../quality`, 88 questions in two groups. The loop reads the 63 **working** questions
  and may target them. It never reads the 25 **holdout** questions, their goldens, or why they
  failed: they show whether an edit carries over to questions nobody tuned against. Holdout goldens
  sit in a separate folder the conducting agent never opened, and a golden audit checks that.
- Publisher 0.22.2, model server on ports 4911 and 4912, in both workflow runs. Data: the May 2024 files, seasons
  2020-21 to 2023-24, as local Parquet in DuckDB.
- Retrieval was semantic: an embedding key was set, and a `get_context` call reported
  `semantic` before any money was spent. Every run recorded it too: about 100 ranking calls a
  run, none lexical.
- The answerer and the judge were both Sonnet, 5 answers at a time.

## 1. Measure (workflow run `261210054637_6875a5`)

It answered all 88 questions twice on the unedited model. The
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

The set had changed by one repaired golden since its last judge check (which judges every answer
three times, to see whether the judge agrees with itself). That check had changed 0 of 86 sure
verdicts. Running it again would have passed the run's spending cap, so the candidate went
ahead without it, and the reason is stored on the candidate.

## 2. Improve (the same workflow run)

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

The candidate's own check answered all 88 questions with the edit, so it is this step's after
number. It was VALID.

| | All | Working | Holdout |
|---|---|---|---|
| Before, run a | 81 of 88 (84-96%) | 57 of 63 | 24 of 25 |
| Before, run b | 74 of 88 (75-90%) | 51 of 63 | 23 of 25 |
| After, run a | 84 of 88 (89-98%) | 60 of 63 | 24 of 25 |
| After, run b | 83 of 88 (87-98%) | 60 of 63 | 23 of 25 |

The judge doubted the golden of `woodpecker-share-2023` in both checks, so it was held for repair
and left out of the keep rule.

## 3. A person steps in

A person who knows the data read the results and decided two goldens were wrong and three things
were missing from the model.

**Two golden repairs.** Each new golden was derived twice on the truth model, and once more by a fresh
agent that saw only the question, the definition and the raw tables. All three agreed.

- `states-count-2023`: 65 became **63**. A count of states and provinces counts only US and
  Canadian codes. The 2023-24 data has 65 codes on valid rows: 51 `US-*`, 12 `CA-*`, and two more.
  `XX-` means the location is unknown, and `PM-` is Saint Pierre and Miquelon.
- `woodpecker-share-2023`: "cannot be answered" became **about 5.7%**, 500,116 of 8,739,298
  birds. Woodpeckers are one family that the scientific name settles: the genus is Melanerpes,
  Sphyrapicus, Picoides, Dryobates, Dryocopus or Colaptes, or the name is "Picidae sp.". Every
  other bird-family question stays "cannot be answered".

**Three model gaps**, the candidate of step 4: a state count for the US and Canada only, a count
of counting sites that reported cats, and a woodpecker field.

## 4. Improve again (workflow run `261210152943_6f55a8`)

A new workflow run first measured the step-2 model again under the repaired goldens. Its check was
VALID: run a 84 of 88 (89-98%; working 60 of 63, holdout 24 of 25), run b 83 of 88 (87-98%;
working 59 of 63, holdout 24 of 25). Both repaired questions already passed both runs. Still
failing: `sites-with-cats-2023`, `top-seasons-sites-2016` and `sites-all-time`. Diagnose put the
last two in one group, owned by the model: nothing says which seasons the data holds.

**One candidate**, `edits/quality-88-step2-c1-kept.diff`:

- `us_canada_state_count` on observations and checklists. Its doc says what XX and PM are and
  that a count of states and provinces means this measure. The checklists `country` doc no
  longer says country is always US or CA.
- `sites_with_cats` on observations: distinct sites that counted and reported cats. The `sites`
  doc now says a site description does not mean the site counted. In 2023-24, 6,899 sites
  described cats, and 5,819 of them counted.
- `is_woodpecker` on species, by the genus rule. Its doc says it is the model's only bird-family
  grouping.
- The season doc says which seasons the data holds, and to check before answering about a span
  of seasons.

It targeted `states-count-2023`, `sites-with-cats-2023`, `woodpecker-share-2023`,
`top-seasons-sites-2016` and `sites-all-time`, and its check answered all 88 questions.

**The keep rule kept it.**

- The targets passed 14 of 25 tries before and 21 of 25 with the edit. Three now pass every
  try: `sites-with-cats-2023` went from 1 to 5 of 5, `top-seasons-sites-2016` from 2 to 5 and
  `woodpecker-share-2023` from 4 to 5. `sites-all-time` stayed at 3 of 5.
- Working questions passed 129 of 141 tries before and 136 of 141 with it: gained 3, lost 1,
  net +2.
- No holdout question that passed every try before failed with it.
- The one lost question is `states-count-2023`, 4 of 5 to 3 of 5. The likely cause: the answer
  now meets two state measures and sometimes leads with the 65. That is a guess from the
  verdicts; the conducting agent may not read the answers.

The rule asked for a person's judgement once, because three questions had moved under kept edits
in earlier runs. None of the three moves came from this edit going back and forth: one failed in
this run's own baseline and improved, and two pass every try. The written reason is stored with
the decision.

## 5. Measure

The candidate's own check is all 88 questions with both kept edits. It was VALID.

| | All | Working | Holdout |
|---|---|---|---|
| Step 1, run a | 81 of 88 (84-96%) | 57 of 63 | 24 of 25 |
| Step 1, run b | 74 of 88 (75-90%) | 51 of 63 | 23 of 25 |
| Step 4 baseline, run a | 84 of 88 (89-98%) | 60 of 63 | 24 of 25 |
| Step 4 baseline, run b | 83 of 88 (87-98%) | 59 of 63 | 24 of 25 |
| After, run a | 87 of 88 (94-100%) | 62 of 63 | 25 of 25 |
| After, run b | 86 of 88 (92-99%) | 61 of 63 | 25 of 25 |

The step-4 baseline scores the step-2 model under the repaired goldens, so it is the fair "before"
for step 4. The holdout went from 24 to 25 of 25 in both runs. The loop never read those
questions, so that is the honest sign the edits carry over.

Both edits stay in the eval repository's branch for a person to publish; `examples/feederwatch`
here is unchanged. The golden audit read the conducting agent's transcript up to each decision of
both workflow runs, and found 0 reads of a held-out golden before one.

**One fix along the way.** In step 4 the keep rule's first reruns of the base model were wrong.
R wrote the base files into a folder inside the model folder, so those three reruns answered
against the edit. The check refused them, because they served a different model. They were set
aside, unread, as `voided-wrong-model-*`, and run again on the base. The bug is fixed in
`record.py` with a test.

## What it cost

| Part | Step 1-2 | Step 4 |
|---|---|---|
| Measure: two runs | $25.65 | $29.22 |
| Diagnose | $4.10 | $2.65 |
| Candidate: two runs | $26.04 | $29.18 |
| Reruns the keep rule asked for | $6.18 | $7.42 (of it $2.30 voided) |
| Flip triage and key derivations | not printed, about $1.50 | not printed, about $1.50 |

About $63.50 and $70 in all. The conducting agent's own model use is not in these figures.

## Earlier runs

Earlier runs on this model, on the 40-, 75- and 88-question sets, and an older latency run, are in
git history: their records, diffs, rows and write-ups.

## Left out, and why

- **Transcripts** (the `message` table). The app's per-answer transcript block is empty here.
  Verdicts, final queries, answers, judges' reasons and search results are all kept.
- **The truth model and the data.** They need about 100 MB of Parquet, which is never
  committed (`../../feederwatch/scripts/fetch.sh`).
- **This run's ledgers and `artifacts/` folders** under `runs/`. The ledger
  holds the same answers, verdicts and tool calls as `feederwatch-optimization/rows/`, which is
  what the app reads, so keeping both would double the folder. Each run's `run.json`, model
  snapshot, flips and diagnosis are kept, with the workflow's state, key audit and candidate
  notes.

## The set has changed since

Every golden in `../quality/` was written again on 2026-12-23, after these runs. One working golden's
value changed, and `states-count-2023` (63) and `woodpecker-share-2023` (about 5.7%) hold the repairs
this recording made. Three things no longer match the scores here:

- `birds-by-month-2024` now has January alone as its golden. Here it was scored against a ranking of
  all four months.
- Most goldens carry a higher revision than the one recorded here, because each gained a query on
  the model. A revision number in this recording is not the one in `../quality/`.
- A golden's content hash changed with it, so the rows below can be rebuilt only from the older
  checkout the recipe names.

## Corrections made by hand

The recording was trimmed from a longer history (commit 0ae95462a), and the trim deleted rows the
kept runs still point at. `recording-corrections.py`, a script of that older checkout, puts them back. It rebuilds each
row from the quality set of its own checkout with the harness's own code and writes it only when its hash
equals the one the runs stored, so every restored row is the row the harness wrote. Run it on the
downloaded app, which still holds its rows as CSV batches, then convert them once into the
Parquet store the model reads, and rebuild the app from `feederwatch-optimization/`. These
steps need the eval-loop of commit `ed6d7fbb1` or older: the recording is in record shape 1,
which today's loop neither converts nor reads (`record.RECORD_SCHEMA_VERSION`). The recorded
package ships its own frozen model, so it is served as it is.

Every command below runs the scripts of `ed6d7fbb1`, from a checkout of it beside this one, so
the recipe is one tree: today's checkout has no `convert_record.py`, and its `history_model.py`
refuses record shape 1. Run it from the root of this checkout, with the downloaded app in place.

```bash
git worktree add ../publisher-ed6d7fbb1 ed6d7fbb1
old=$(cd ../publisher-ed6d7fbb1 && pwd)
rec=$PWD/examples/feederwatch-evals/recorded-run/feederwatch-optimization   # the downloaded app
python3 "$old/examples/feederwatch-evals/scripts/recording-corrections.py" "$rec"
cd "$rec"
python3 "$old/skills/eval-loop/scripts/convert_record.py" rows
python3 "$old/skills/eval-loop/scripts/history_model.py" --record local --package . \
  --recording --run 261210155008_1f735c --target feederwatch
```

What it changes, each in `rows/<table>/1797000000000001__hand_corrections.csv`:

- **35 questions had no text.** The questions written on 2026-12-09 had no `case` row, so the app
  showed their id and said "This question is not in the set". 35 case rows are added.
- **11 holdout questions showed as working.** Their newest case row was a hand-made resplit of
  2026-12-09 that put all 40 first questions in the working group. The content the runs measured
  is added as revision 3 of each (12 rows, one of them `top-species-birds-2023`).
- **38 questions had no golden, or the wrong one.** The 35 new questions had no `golden` row,
  and three goldens repaired in an earlier run (`top-species-birds-2023`,
  `top-species-checklists-2023`, `widespread-species-2023`) showed at revision 1, not the
  revision 2 their answers were scored against. 38 golden rows are added.
- **Three base reruns showed twice.** Steps 10 to 12 of run `261210152943_6f55a8` are the reruns
  voided for answering against the edit (step 4 above). They still named the measurements the
  redone reruns took over. They now name none and end stopped, so they read as tried again.

Not corrected, because no file here says what the right value is:

- `mallard-2022`'s first golden (revision 1) is gone; only the repaired revision 2 is shown. It is in
  git history (commit 40456dad1).
- Six keep-rule rows name `261209191328_67b9e8_c2`, a candidate of an earlier run the trim
  dropped, as an earlier mover of a question.
- `states-count-2023` still names `state_count` as the field its answer needs, and the repaired
  `woodpecker-share-2023` names none, so search is not scored for it.
