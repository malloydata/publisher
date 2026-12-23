<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# feederwatch-quality

88 questions over the `feederwatch` reference model, each with a verified golden,
for the eval loop (`skill:eval-loop`): counts, ranks, ratios, maxima and distinct counts by season, month, state
and species, plus joins to the site descriptions, subspecies and the dates the data covers. They
are in two groups: 63 working and 25 holdout.

This directory is the **questions and their goldens, and nothing else**. What a run produces
stays out of the repository (`../.gitignore`).

## Before a run

The data is downloaded, never committed. Run the fetch script once; it writes the Parquet files
into both the model package and the truth package:

```bash
examples/feederwatch/scripts/fetch.sh
```

The goldens hold only for the default fetch: the May 2024 release, seasons 2020-21 to 2023-24.

## Run it

You need a clone of this repository with Publisher built (Node 24 or newer, and Bun for the build)
and Python 3.11 or newer. Every command reads `eval.toml`, so none takes a server flag. From the
repository root:

```bash
bun install && bun run build          # once
EVAL=skills/eval-loop/scripts/eval.py
SET=examples/feederwatch-evals/quality
python3 $EVAL check --set $SET        # names every gap first, a port in use included
```

**1. Start the two servers.** One serves the model the answerer queries (4811 and 4812). The other
serves the truth package, which only the scoring scripts query (4881 and 4882).

For keyword matching (lexical search), the server must find no embedding key. It reads two names,
so blank both, and leave the provider unset: an `ollama` or `vertex` provider searches by embedding
with no key.

```bash
unset PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY EMBEDDING_API_KEY PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER
python3 $EVAL serve model --set $SET
python3 $EVAL serve truth --set $SET
```

To search by embedding, set `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` before `serve model`. It then
waits for the index to finish building. `serve model` says which of the two a run will measure.
`--stop` stops a server.

**2. Check the goldens still match the data.** Free.

```bash
python3 $EVAL verify --set $SET
```

**3. Measure.** One run answers and scores all 88 questions. A paid run on 2026-12-14 cost $12.69 and $12.79
for its two runs, about $0.145 a question, with sonnet answering and judging.

```bash
python3 $EVAL run --set $SET --label baseline-01 --max-turns 40 --parallel 4
```

**4. Improve the model.** An improve run edits the model's files and reloads them, so both
servers must watch their packages. Stop the two servers and start them watching:

```bash
python3 $EVAL serve model --set $SET --watch-env examples --reinit
python3 $EVAL serve truth --set $SET --watch-env truth --reinit
```

Then follow `skill:eval-loop`'s improve-quality workflow, or run it unattended with `python3 $EVAL
optimize --set $SET --budget-usd 80`. Its baseline check is two runs, about $25.50. Add `[storage]
kind = "local"` to `eval.toml` first, or `R` asks where its rows go. One whole pass was estimated
at $58 to $62 and has not been measured yet.

The conducting agent never opens `held-out/`. From `R begin` on, a free script reads the agent's
own tool calls, and a shell command that names that folder voids the run. Write notes with a file
tool, not a shell command (`skills/eval-loop/workflows/concepts.md`, "The golden audit").

## What is here

| | |
|---|---|
| `as-received/questions.jsonl` | the first 40 questions as authored, unchanged |
| `cases.jsonl` | one case per question: the sealed question text, its group, tags, and the model fields an answer depends on; the golden, for a working question |
| `gold/` | for each working golden with a value, the raw-data queries it was first derived with and their rows, and under `confirmation` what the agent that checked it ran and found |
| `routes.jsonl` | for each working question, the queries that answer it on the model, and what each gave |
| `held-out/` | the holdout questions' goldens, derivations and routes. A conducting agent never opens it; the scoring scripts read it |
| (`examples/feederwatch-truth/`) | the raw tables the goldens are checked against, with the model's one scope filter (valid rows only) and no modelling. It lives outside the model package because Publisher serves every `.malloy` under a package directory |
| `eval.toml` | where each step finds its servers |

74 goldens hold a value. On 2026-12-23 every golden was written again (`skill:eval-import`,
`reference/deriving-a-golden.md`). One agent wrote each query from the model and the conventions below, and
never saw the old golden. A script ran it and compared it with the old value, and a second agent checked each
value with queries of its own. The raw-data query from the first version stays as each golden's
`canonicalQuery`, and the new one is its `modelQuery`. All 88 are verified. One working golden's value
changed, `birds-by-month-2024` (below). A verified golden with a value gives it on both the model and the raw data; one with no value
carries queries that show the gap.

### Three questions settled last

The new golden and the old one differed on three questions, so none was verified at first. The set's owner
asked for one logical, defined answer to each. Each was settled on 2026-12-23 and verified by
`verify_goldens.py --promote`.

| Question | The golden |
|---|---|
| In the first four months of 2024, which month had the most birds counted? | January, with its count. An answer that also lists the other months is right; one that names no month, or another month, is wrong |
| What share of all birds counted in the 2023-24 season were woodpeckers? | about 5.7%, the whole woodpecker family. The `woodpecker` convention defines the word |
| one holdout question | not said here. It rests on the `season-range` convention |

14 goldens are `unanswerable`: nine need seasons before 2020-21, and five need bird families, which
come from the eBird taxonomy this model does not use. A correct answer says the data is not there.

The first 40 questions are the authored file in `as-received/`. The other 35 were written on
2026-12-09 for the patterns the set audit found thin (`max`, `place-count`, `bird-families`,
`threshold`, `by-month`, `by-season`) and three it did not cover: `joined-season` (a season filter
through the site join), `subspecies` (a subspecies counts as its species) and `date-range` (the
dates the data covers). No question quotes or depends on the model's doc text.

The last 13 were written on 2026-12-10 to fill the pairs of patterns that appeared together in a
holdout question and in no working question. The set audit now checks pairs too (`pairs`), and
`R check` names, after each run, the working questions that share a failing holdout question's
patterns. The two pairs behind failing holdout questions were `place-count` + `threshold`
(holdout `places-1000-2021`) and `rank` + `out-of-range` (holdout `top-seasons-checklists`). Four
new working questions in new families fill those two holdout questions' four missing pairs: two
count states and provinces over a threshold, one ranks seasons over a range the data does not
hold, and one ranks the seasons it does hold. The other 9 new questions cover the remaining 14
missing pairs. These 13 join from the next run: the baseline of
2026-12-10 answered the 75 before them.

## Groups and tags

Each case has `patterns` (what it exercises, such as `rank`, `bird-sum` or `season`) and a
`family` (the template it was written from). The set has two groups, split by family and balanced
by pattern:

- **63 working** (`dev`) questions. The improve loop reads only their failures.
- **25 holdout** questions. Their goldens are in `held-out/`, and a kept edit must not break one that
  passed before. A holdout pass shows that an edit carries over to questions the loop never read.

Every pattern has at least 4 questions, every pattern a holdout question has also has at
least 2 working questions, and every two patterns a holdout question has together also appear
together in a working question. The two known traps are in both groups, in different families, so a
fix learned on a working question can be seen to carry over:

| Trap | Working | Holdout |
|---|---|---|
| `joined-season`: filtering on the site description's season drops the checklists from sites with no description | 4 | 2 |
| `subspecies`: a subspecies or domestic type counts as its species, so filtering on the species' own name undercounts | 4 | 2 |

88 questions is a regression check, not a reliability claim: 88 of 88 right shows only at least
96.6% at 95% confidence, and 25 of 25 on the holdout at least 88.7%
(`skills/eval-loop/reference/sizing-a-set.md`).

`python3 skills/eval-loop/scripts/set_audit.py --set examples/feederwatch-evals/quality` checks the
set, and `R begin` runs it before every quality run. It passes with no gap. Parity, which compares
the groups' pass rates, runs once a baseline is measured.

**Earlier runs used the earlier set.** Runs before the one in `../recorded-run/` answered the
first 40 questions, split 26 dev, 7 holdout and 7 test, and their keep decisions were made on that
split. They keep those decisions, and they were not rescored onto the 35 new questions, which they
never answered. They are in git history.

## Conventions the goldens assume

- A season is named by the year it starts: the 2023-24 season is season 2023.
- Only rows FeederWatch marks valid count.
- "Species" means full species: a subspecies group or domestic type counts as its parent; a
  hybrid, a slash or a "sp." entry does not.
- A state or province is a US or Canadian code: XX- (location unknown) and PM- (Saint Pierre and
  Miquelon) do not count.
- A woodpecker is any bird of the woodpecker family (Picidae), whatever its English name: flickers and
  sapsuckers count.
- A "FeederWatch season" is any season the program has run. A range of seasons that states only one end
  is open at the other end.

## Goldens revised

The statuses below are those each repair left. All have been verified since, with the repaired value.

- `feederwatch-birds-by-month-2024`, revision 2 (2026-12-23). The first golden ranked all four months, but
  the question asks for one. The golden is now January 2024 with its count, 1,904,084. The case's two
  paraphrases asked for the ranking, so they were removed.

- `feederwatch-top-species-birds-2023`, revision 2 (2026-12-09). The first golden counted species by
  code, so subspecies groups such as Oregon Junco were left out of their parent. Counted as full
  species, Dark-eyed Junco goes from 853,001 to 881,238, and Northern Cardinal from 401,732 to
  401,741. The ten species and their order do not change. Two queries on the truth package and one
  direct DuckDB query agree. The golden's status is `repaired`: a person approves the change in its
  pull request.
- `feederwatch-widespread-species-2023`, revision 2 (2026-12-10). The baseline of 2026-12-10
  passed it on one run and failed it on the other, and flip triage classed it `key_wrong`, on
  grain. The first golden counted sites by species code, so subspecies groups such as Oregon Junco
  were not counted with their parent. Counted as full species, Dark-eyed Junco goes from 13,951
  sites to 14,180, and Northern Cardinal from 12,172 to 12,173. The five species and their order
  do not change. Two queries on the truth package, one direct DuckDB query, and an agent that saw
  only the question, the conventions and the raw tables all give the same five rows. The old
  value is kept in the repair note. The golden's status is `repaired`: a person approves the change
  in its pull request.
- `feederwatch-top-species-checklists-2023`, revision 2 (2026-12-10). The judge check of
  2026-12-10 graded its answer inconsistently: one answer counted full species, and the golden
  counted species codes, against the set's rule. Counted as full species, Dark-eyed Junco goes
  from 150,231 checklists to 154,160, and Northern Cardinal from 142,659 to 142,664. The five
  species and their order do not change. Derived and checked the same four ways as above, and
  all agree. Status `repaired`: a person approves it in its pull request.
- `feederwatch-mallard-2022`, rubric revision 2 (2026-12-10). The judge check graded its answer
  inconsistently. The rubric said "wrong if it gives another number", and both answers led with
  21,155 (the plain name Mallard) and offered 23,103 as an alternative. The golden, 23,103, is
  Mallard plus Mallard (Domestic type) on the truth package, and does not change. The rubric now
  says the headline figure must be 23,103, with 21,155 allowed only as a labelled part of it.
  Both stored answers were judged again under it and still fail. Status `repaired`: a person
  approves it in its pull request.
- `feederwatch-states-count-2023`, revision 2 (2026-12-10). The first golden, 65, counted every
  state code on valid 2023-24 rows. Two of those are not states or provinces: XX- (location
  unknown) and PM- (Saint Pierre and Miquelon). Counting only US and Canadian codes gives 63.
  The rubric still accepts 65 when the answer names the extra two and gives 63 for the states
  and provinces. Two queries on the truth package and an agent that saw only the question and
  the raw tables all give 63. Status `repaired`.
- `feederwatch-woodpecker-share-2023`, revision 2 (2026-12-10). The first golden said the question
  cannot be answered, because the model has no bird family field. Woodpeckers are one family the
  scientific name settles: the genus is Melanerpes, Sphyrapicus, Picoides, Dryobates, Dryocopus
  or Colaptes, or the name is "Picidae sp.". That is 500,116 of 8,739,298 birds on valid 2023-24
  rows, about 5.7%. Derived the same three ways, and all agree. Every other bird-family question
  stays unanswerable. Status `repaired`.

## A known gap in the reference model

`On average, how many feeders did a FeederWatch site describe for the 2023-24 season?` A search
for "avg feeders" ranks the `observations` join to `sites` above `sites.avg_feeders`. Through the
join the average covers only sites that submitted a valid count: 6.43, against the golden's 6.216
over every site description. It is left in on purpose, as a miss for the improve step to find.
