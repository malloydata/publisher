# storefront-tour

Fifteen natural-language questions over the bundled `storefront` package, with
verified goldens, as a worked example of the eval loop (`skill:eval-loop`).
Run it to see what an evaluation produces: a score, retrieval recall, a
diagnosis of each failure, and a servable report.

This directory is the **questions and their answer key, and nothing else**.
Running it is what you do with it; what an arm produces is yours and stays out
of this repository (`evals/.gitignore`).

## What is here

| | |
|---|---|
| `as-received/questions.md` | the questions as authored, plus the business conventions that arrived with them |
| `cases.jsonl` | one case per question: the sealed question text, its golden, and the entities its answer depends on |
| `gold/` | both derivations of every value-bearing golden, and their agreement |
| (`examples/storefront-tour-truth/`) | the raw tables the goldens are derived from, with no modelling. It lives OUTSIDE the storefront package on purpose: Publisher serves every `.malloy` under a package directory, so a truth package kept in here is served as one of storefront's own models and the answerer can query the raw tables |
| `eval.toml` | where each step finds its servers (the model package and its ports, the truth package and the truth server's ports), and where runs and stored rows go: `~/.malloy-eval/storefront-tour`, outside this repository. The truth server serves a copy of the truth package there ("Run it") |

Every golden is `verified`: derived twice in Malloy over the truth package's
raw tables, by two queries that reach the number by different routes, and
promoted only where the two agreed. Summer sales, for example, is the season
window summed directly, and the year's total less every line outside the
window. Neither derivation is SQL, and neither goes through the model under
test.

## Some of these SHOULD fail

A perfect score here would mean the set was not worth running. Questions here
fail for two different reasons. Some ask for a definition the model does not
have. Others use a word the model does not, so search cannot find the field
that answers them, though the field is there.

Three questions ask for business knowledge that `storefront.malloy` does not
encode, and against the bundled model they are expected to come back wrong.
That is the measurement, not a defect in the model and not a bug in the set.

**Do not fix the model to make them pass.** The eval exists to show the gap
between what the business means and what the model says. Closing it by hand
deletes the finding and leaves a set that proves nothing. If you want the gap
closed, close it through `skill:eval-improve` behind an acceptance check, and
expect these cases to flip — that flip is the evidence the edit worked.

| Question | The business means | The model offers | Why it cannot get there |
|---|---|---|---|
| What were our summer sales in 2025? | 25 May – 15 Sep, the sales calendar: **$267,423** | a date column and a revenue measure | no field, given, filter or doc expresses a season, so an agent reads "summer" as June–August and lands 20% low |
| How many customers do we have? | people the company has **delivered** to: **943** | `customer_count`, which returns 974 through `order_items` and 1,000 on the customers source | nothing expresses delivery. 966 and 960 are the other near misses |
| What were net sales in 2025, excluding cancelled and returned items? | **$834,216** | `total_sales`, which carries no status filter and returns gross | reachable, because `status` is a dimension — this one tests whether the agent builds the filter rather than trusting the named measure |

The conventions themselves are written down in
[`as-received/questions.md`](as-received/questions.md), as part of the material
the questions arrived with. They are deliberately nowhere in the model.

The package's `skill_sets/default/storefront-conventions` guide
does teach the net-sales filter, which is the product as shipped, so the default
`--package-skills tool` arm measures the question with that guidance on. To
compare against no guidance, serve a copy of the package without `skill_sets/`
and `workflows/` (and their `skillSets` and `workflows` manifest keys) and run a second arm with
`--package <that copy> --package-skills off`; `off` refuses while the server
still serves package skills.

The same guide is why three keys accept a second basis. Asked for the top category
by revenue, for the revenue from a signup cohort, or for the best customers, an
agent following the guide may leave out cancelled and returned lines and say so. The guide tells it to do exactly
that when the question does not say ("Decide which one the question wants, and
say which you used"), so `top-category` also accepts Outerwear at about
$422,373, and `signup-cohort-2025` also accepts about $445,319. "Total spend"
does say which, so `top-customer-spend` does not. An improve run doubted that
key too (2026-11-13), and it stands: on the other basis the top customer is a
different person, and "total" rules that basis out.

`best-customers` is stricter. The model does not define "best", so the key
wants the agent to say so: ask which definition the business wants, or show who
leads under more than one measure. Picking one measure, even a stated one, is a
near match. The key lists who leads under each measure, including customer 395
on spend without cancelled and returned lines.

### Three words search does not know

Three questions, tagged `search-miss`, name a field with a word a store's
analyst would use and the model does not. Without an embedding key, search
matches words, so `get_context` does not return the field for those words.
Each case stores the searches a careful agent would send. Sending them again
is free: no answerer, no judge. `eval.py replay` does it (step 2 below), and
in an improve run `R measure --search` does it with the searches the answerer
really sent. Both report the three as missed.

Each is fixed by a description edit alone. Finding that edit is the exercise.
Check again after it: the question should now be found, and no other question
should lose its field. Beyond the three, what `R measure --search` reports
depends on the searches the run's answerer sent, so it varies from run to
run.

Do not fix these by hand before a run either. The miss is the measurement.

### One wrong doc, left wrong on purpose

`storefront.malloy` documents its `customers` source as "People who have placed
orders". That is false for 26 of the 1,000 rows, which have no order line at
all. It stays as it is: a model that misdescribes its own table is exactly the
condition the customer question is measuring, and correcting the sentence here
would hide it. A run should surface it; `skill:eval-improve` is where it gets
fixed, if you decide to fix it.

### What is expected, and not a defect

- `verify` prints `ok=14  skipped=1`, then 27 "rubric figures to review" and
  2 "other review items" on `best-customers`. Both lists are prompts to read a
  rubric against its rows, not failures; the figures are the tolerance band
  each rubric accepts and the wrong answers it names.
- With `--model examples/storefront`, `verify` also audits every entity id
  against the model text, and reports that `signup_date` and `retail_price`
  appear nowhere in it. They are columns the sources expose implicitly from the
  parquet, invisible to a grep of the `.malloy`, and both cases pass.
- `check_findable.py` reports that the stored searches of the three
  `search-miss` questions do not find their own fields. That is the miss they
  exist to show.
- `check_coverage.py` marks `signup-cohort-2025` and `avg-discount` as not
  answerable, for the same reason: it judges from the model text. This drags
  reported coverage down by two and is a limitation of the coverage check, not
  of the model.

Do not declare those fields to silence either warning: the cases pass, and
declaring a field to quiet a checker changes the thing being measured.

## Run it

You need a clone of this repository with Publisher built (Node 24+, Bun for the
build only, and a Java runtime for the SDK build), and Python 3.11+ for the
eval scripts. The scripts run Publisher with Node; everything else here is
Python. Every command reads `eval.toml`, so none of them takes a server flag.
From the repository root:

```bash
bun install && bun run build          # once: the repo's build: builds Publisher
EVAL=skills/eval-loop/scripts/eval.py
SET=examples/storefront-evals/storefront-tour
# once: the truth server serves this copy ([truth] package_dir), and R's rows
# and the history app go into it, outside this repository
mkdir -p ~/.malloy-eval/storefront-tour && cp -R examples/storefront-tour-truth ~/.malloy-eval/storefront-tour/

python3 $EVAL check --set $SET
```

`serve` runs this clone's built server. To run another clone's build, set
`[paths] publisher_dir = "<that clone>/packages/server"` in `eval.toml`.

`check` names every gap before anything starts, including a port another
process already holds. The two servers use 4811/4812 and 4881/4882, which a
Publisher started the usual way (4000/4040) does not. If one is taken, change
the port in `eval.toml`, which every later step reads. `serve` refuses a
`--port` flag that disagrees with the file, because the later steps would not
find that server.

**1. Start the two servers.** One serves the model the answerer queries. The
other serves the truth package, the raw tables the answer key is derived
from, so it must never be a server the answerer can reach.

```bash
export PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY=...          # optional; without it retrieval is keyword matching
python3 $EVAL serve model --set $SET  # :4811 / :4812
python3 $EVAL serve truth --set $SET  # :4881 / :4882
```

For keyword matching (lexical search), the server must find no embedding
key. It reads two names: `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` and the
older `EMBEDDING_API_KEY`. Leave both blank (`unset
PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY EMBEDDING_API_KEY`), and leave
`PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER` unset: an `ollama` or `vertex`
provider searches by embedding with no key.

Each returns once its server answers, and keeps it running after the shell
exits; `--stop` stops it. With an embedding key, `serve model` also waits for
the retrieval index to finish building, so the run's first questions are
ranked semantically rather than by keyword. Without a key it says the run will
measure keyword matching.

**2. Check the answer key still matches the data.** Free, and it refuses the
run rather than spending on a drifted key.

```bash
python3 $EVAL verify --set $SET
```

To see the search misses, also free, send each case's stored searches again:

```bash
python3 $EVAL replay --set $SET --label replay-01
```

It scores the six cases that store searches, and prints recall by tag:
`search-miss` is the low one.

**3. Run the arm.** About $2.90 for the fifteen cases with sonnet answering and
judging (measured: the third paid improve run's answer runs cost $2.64 to
$2.92 each). It first measures **coverage** -- whether the model can express an
answer to each question at all, read from the model with no answerer and no
warehouse -- because a question the model cannot express was never winnable,
and a score that cannot separate those from wrong answers is not worth much.
`--no-coverage` skips it.

```bash
python3 $EVAL run --set $SET --label baseline-01 --max-turns 40 --parallel 4
```

The run goes to `~/.malloy-eval/storefront-tour/runs/baseline-01` (`[paths]
workdir` in `eval.toml`), outside this repository. It holds the transcripts,
the verdicts and the pins, and the path is printed at the start.

**4. Diagnose what failed.** About $0.30 per failed case (measured: $0.31 for
one case in the third paid run): an agent reads each failure's transcript,
then one more clusters them. A run where
everything passed records an empty diagnosis, so step 5 still builds.

```bash
python3 $EVAL diagnose --set $SET --label baseline-01 --verdicts no_match,near_match
```

**5. Build the report.** It refuses a run that has not been diagnosed, then
builds the report, registers it on the truth server, and prints its two links:
the case matrix, and the report of aggregate tables.

```bash
python3 $EVAL package --set $SET --label baseline-01
```

On the bundled model the paid improve runs' baseline checks scored 11 of 15 on
both runs, and 11 and 10, with best customers a near match unless the agent
says "best" is not modeled. Summer sales and customer
count fail, as the section above says they should. Top customer by spend failed
or came close in all three runs so far, and it is not one of the designed gaps:
the package's conventions guide warns that `total_sales` includes cancelled and
returned lines, and the agent carries that filter into a question that asks for
total spend. That is a real finding about the guide, so the key stays strict.
It is also partly a search miss: search does not lead from "spend" to the
revenue measure. In the paid runs the agent answered the three `search-miss`
questions right anyway, by another word: their miss shows in `R measure
--search`, not in the score.
Answers vary between runs, so run the arm twice before reading a score.

Then write the run up per `skill:eval-report`. It is your report on your run;
it does not belong in this directory.

## Improve the model

`skill:eval-loop`'s improve-quality workflow, or `python3 $EVAL optimize --set
$SET --budget-usd 20` unattended, makes one pass: the baseline check, the judge
check, the free search phase (description edits checked by search, no answer
run), one diagnose of what is still wrong, one candidate that carries the
fixes for every failing question, and one answer check over it and the search
edits. Estimated from the third paid run's stored costs, one pass costs about
$14.50:

| Step | Estimate | What it cost in the third paid run, in the old order |
|---|---|---|
| baseline check (two runs) | $5.74 | $5.74 |
| judge check | about $1.00; nothing when a run of this set with the same judge stored one | $2.69 |
| search phase | $0 | $0, then $5.60 for an answer check of the search edit alone |
| diagnose, one call | about $1.30 | $1.29, in two calls |
| one candidate's answer check, with its reruns | about $6.50 | $13.42, two candidates |
| total | about $14.50 | $28.73 |

A second round, when questions are still wrong, is one more diagnose and one
more answer check: about $8.

R stores its rows under `~/.malloy-eval/storefront-tour/storefront-tour-truth/rows`,
in the copy of the truth package "Run it" made, never in this repository. `R
publish-recording` builds the history app into that copy, which the truth
server serves (`skills/eval-loop/workflows/build-history-app.md`).

## Running it on your own questions

[`skills/eval-loop/reference/setting-up-a-set.md`](../../../skills/eval-loop/reference/setting-up-a-set.md)
is that path in order: the files a set needs, the truth package, `eval.toml`,
and when to run `check`. `skill:eval-import` turns questions in any shape into
cases.

The truth package is the part worth copying rather than reinventing: one
source per raw table your model reads, no measures, no joins, nothing else. A
golden derived through the model can inherit the bug it is meant to catch.
