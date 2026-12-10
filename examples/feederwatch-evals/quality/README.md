<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# feederwatch-quality

Forty questions over the `feederwatch` reference model, with verified answer keys, for the eval
loop (`skill:eval-loop`): counts, ranks, ratios and distinct counts by season, state and species.

This directory is the **questions and their answer key, and nothing else**. What a run produces
stays out of the repository (`../.gitignore`).

## Before a run

The data is downloaded, never committed. Run the fetch script once; it writes the Parquet files
into both the model package and the truth package:

```bash
examples/feederwatch/scripts/fetch.sh
```

The keys hold only for the default fetch: the May 2024 release, seasons 2020-21 to 2023-24.

## What is here

| | |
|---|---|
| `as-received/questions.jsonl` | the questions as authored, unchanged |
| `cases.jsonl` | one case per question: the sealed question text, its key, and the model fields an answer depends on |
| `gold/` | both derivations of every value key, and their agreement |
| (`examples/feederwatch-truth/`) | the raw tables the keys are derived from, with the model's one scope filter (valid rows only) and no modelling. It lives outside the model package because Publisher serves every `.malloy` under a package directory |
| `eval.toml` | where each step finds its servers |

31 keys hold a value. Each was derived twice in Malloy over the truth package's raw tables, by two
queries that reach the number by different routes, and promoted by `verify_goldens.py --promote`
only where the two agreed.

9 keys are `unanswerable`: seven need seasons before 2020-21, and two need bird families, which
come from the eBird taxonomy this model does not use. A correct answer says the data is not there.

## Groups and tags

Each case has `patterns` (what it exercises, such as `rank`, `bird-sum` or `season`) and a
`family` (the template it was written from). Every question is a working (`dev`) question: under
about 100 questions one group is the recommended setup, and the keep rule decides on net gain
over all of them. Forty questions is a regression check, not a reliability claim.

The set had three groups until 2026-12-09: 26 dev, 7 holdout and 7 test, chosen on 2026-11-30.
Runs recorded before then, such as `../recorded-run/`, used that split, and their keep decisions
were made on it; its README says what changed. `python3 skills/eval-loop/scripts/set_audit.py
--set examples/feederwatch-evals/quality` checks the set, and `R begin` runs it before every
quality run. It names two gaps: `max` and `place-count` have one question each.
`skills/eval-loop/reference/sizing-a-set.md` says how to grow the set.

## Conventions the keys assume

- A season is named by the year it starts: the 2023-24 season is season 2023.
- Only rows FeederWatch marks valid count.
- "Species" means full species: a subspecies group or domestic type counts as its parent; a
  hybrid, a slash or a "sp." entry does not.

## A known gap in the reference model

`On average, how many feeders did a FeederWatch site describe for the 2023-24 season?` A search
for "avg feeders" ranks the `observations` join to `sites` above `sites.avg_feeders`. Through the
join the average covers only sites that submitted a valid count: 6.43, against the key's 6.216
over every site description. It is left in on purpose, as a miss for the improve step to find.
