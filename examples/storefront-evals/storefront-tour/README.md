# storefront-tour

Fifteen natural-language questions over the bundled `storefront` package, with
verified goldens, as a worked example of the eval loop (`skill:eval-loop`).
Run it to see what an evaluation produces: a score, retrieval recall, a
diagnosis of each failure, and a servable report.

This directory is the **questions and their goldens, and nothing else**.
Running it is what you do with it; what an arm produces is yours and stays out
of this repository (`evals/.gitignore`).

## What is here

| | |
|---|---|
| `as-received/questions.md` | the questions as authored, plus the business conventions that arrived with them and what was clarified later |
| `cases.jsonl` | one case per question: the sealed question text, its golden, and the entities its answer depends on |
| `gold/` | for each golden with a value, the raw-data queries it was first derived with and their rows, and under `confirmation` what the agent that checked it ran and found |
| (`examples/storefront-tour-truth/`) | the raw tables the goldens are checked against, with no modelling. It lives OUTSIDE the storefront package on purpose: Publisher serves every `.malloy` under a package directory, so a truth package kept in here is served as one of storefront's own models and the answerer can query the raw tables |
| `eval.toml` | where each step finds its servers (the model package and its ports, the truth package and the truth server's ports), and where runs and stored rows go: `~/.malloy-eval/storefront-tour`, outside this repository. The truth server serves a copy of the truth package there ("Run it") |

On 2026-12-23 every golden was written again (`skill:eval-import`,
`reference/deriving-a-golden.md`). One agent wrote each query and value from
the model and the business conventions, and never saw the old golden. A second
agent checked each value with queries of its own. The raw-data query from the
first version stays as each golden's `canonicalQuery`, so the thirteen goldens
with a value rest on both the model and the raw data. `best-customers` and
`avg-discount` hold no single value and rest on their rubrics.

### Four goldens a person decided

The rewrite read four questions another way than the first goldens did. The
data settles none of them: each turns on what a word means. The set's owner decided them
on 2026-12-23, and
[`as-received/questions.md`](as-received/questions.md) and `set.json` record it.

| Question | The readings | Decided |
|---|---|---|
| How many orders does the average customer place? | 11.29 over the 974 customers who ordered, the model's own measure; or 11.61 over the 943 who had an order delivered | **11.29**. "Customer means delivered to" applies only when customers are counted |
| How much revenue came from customers who signed up in 2025? | $488,971 from everyone who signed up; or $485,310 without the 12 who were never delivered to | **$488,971**, for the same reason |
| How many transactions did we have in 2025? | 4,789 orders, or 11,018 order lines | **4,789**. A transaction is an order |
| On average, how far below list price do we actually sell? | 5.43% weighted by dollars, 5.41% averaged per line, or $4.75 a line | each is right when the answer says which it used |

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

The same guide is why several goldens accept a second basis. Asked for the top category
by revenue, for the revenue from a signup cohort, or for the best customers, an
agent following the guide may leave out cancelled and returned lines and say so. The guide tells it to do exactly
that when the question does not say ("Decide which one the question wants, and
say which you used"), so `top-category` also accepts Outerwear at about
$422,373, and `signup-cohort-2025` also accepts about $445,319.
`top-customer-spend` accepts customer 395 at about $7,737 the same
way, when the answer says cancelled and returned lines were left out.

`best-customers` is the open one. Nobody defines "best", so the set's policy
for an unclear question decides (`unclearPolicy` in `set.json`: answer, and
state the assumption). An answer is right when it says which measure it took,
or shows who leads under several, and names customers who are right under that
measure; asking which measure the business wants is right too. A confident
list with no measure named is wrong. The golden lists who leads under each
measure, including customer 395 on spend without cancelled and returned lines.

### Three words search does not know

Three questions, tagged `search-miss`, name a field with a word a store's
analyst would use and the model does not. Without an embedding key, search
matches words, so `get_context` does not return the field for those words.
Each case stores the searches a careful agent would send. Sending them again
is free: no answerer, no judge. `eval.py replay` does it (step 2 below), and
in an improve run `R measure --search` does it with the searches the answerer
really sent. Neither finds the three cleanly. In the sixth paid run `R measure
--search` read `top-label-items` and `avg-price-paid` as missed, and
`transactions-2025` as shaky: its field came back, behind one it does not need.

A description edit puts the word on the field. Finding that edit is the
exercise. Check again after it, and read what the check says, because a
description alone does not settle every one:

- `R measure --search` sends each search under the scope the answerer sent,
  which is the whole package. This package has no `index.malloy`, so it
  publishes the report source `overview` and the data app's `scoped_orders`
  beside `order_items`, which both are built on. Search returns their copy
  of a field in place of `order_items`' own. A copy that gives the same
  answer counts: the check reads that question as "found on a copy". The
  finding is about the package, once: "copies of a published source". `R
  show` names it first, and its fix is a curate edit (`eval-improve`, "The
  curate edit"). A free replay of the eighth paid run's searches read the
  shipped model as 1 found, 2 found on a copy, 9 missed and 3 with nothing
  to find. The copies also take places in a search's few results: for
  "total revenue" search returned `margin_rate` on two sources and
  `total_sales` on none.
- `transactions-2025` has a second miss no description fixes. Its date is
  `created_at`, a column the model reads and does not declare, so it has no
  `#(doc)` and cannot take one. `R show` names it as a column. Do not
  declare a dimension for it to quiet the checker: the answerers find it by
  listing the source.

No other question should lose its field. Beyond the three, what `R measure --search` reports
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

- `verify` prints `ok=13  skipped=2`, for `best-customers` and `avg-discount`,
  which hold no single value. Then 1 "other review item" on `best-customers`. It is a prompt to read that rubric against its rows, not a
  failure.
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
other serves the truth package, the raw tables the goldens are checked
against, so it must never be a server the answerer can reach.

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

**2. Check the goldens still match the data.** Free, and it refuses the
run rather than spending on a drifted golden.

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
python3 $EVAL diagnose --set $SET --label baseline-01 --verdicts no_match
```

**5. Build the report.** It refuses a run that has not been diagnosed, then
builds the report, registers it on the truth server, and prints its two links:
the case matrix, and the report of aggregate tables.

```bash
python3 $EVAL package --set $SET --label baseline-01
```

A run scores all fifteen questions. The scores below are from before the
goldens were written again, and `avg-discount` now asks an answer to say which
average it used. On the bundled model the seventh paid improve run (2026-12-13, on the scoring
this skill now uses) scored 13 of 15 right on every try of its baseline check,
as the sixth did.
Summer sales and customer count were wrong on every try, as the section above
says they should be. The judge tagged one summer try "another definition" and
the other "another population" for the same June to August answer; it is now
told that a wrong window for a named period is another definition. Best
customers followed the set's policy on every try. Orders per customer was
right by another route on both tries: the answers divided the two counts
instead of using `orders_per_customer`. Top customer by spend was right in that run.
In the three paid runs before it, on the older scoring, it failed or came
close, and it is not one of the designed gaps: the package's conventions guide
warns that `total_sales` includes cancelled and returned lines, and the agent
carries that filter into a question that asks for total spend. That is a real
finding about the guide. The golden now accepts that basis when the answer
states it. It is also partly a search
miss: search does not lead from "spend" to the revenue measure. In the paid
runs the agent answered the three `search-miss` questions right anyway, by
another word: their miss shows in `R measure --search`, not in the score.
Answers vary between runs, so run the arm twice before reading a score.

Then write the run up per `skill:eval-report`. It is your report on your run;
it does not belong in this directory.

## Improve the model

An improve run edits the model's files and reloads them, so both servers
must watch their packages. `R begin` refuses a model server that does not.
Stop the two servers of "Run it" (`serve model --stop`, `serve truth
--stop`) and start them watching, once with `--reinit`:

```bash
python3 $EVAL serve model --set $SET --watch-env examples --reinit
python3 $EVAL serve truth --set $SET --watch-env truth --reinit
```

Nothing else is needed before `R begin`. The run stores the set it measures,
`R push` at the end makes the local store, and `R publish-recording` builds
the history app. `skills/eval-loop/reference/optimizing-locally.md` is the
same path for a set of your own.

`skill:eval-loop`'s improve-quality workflow, or `python3 $EVAL optimize --set
$SET --budget-usd 20` unattended, makes one pass: the model reading, the
baseline check, the judge check, the free search phase (description edits
checked by search, no answer run), one diagnose of what is still wrong, one
candidate that carries the fixes for every failing question, and one answer
check over it and the search edits. Before that answer check is paid for, an
edit that added a field is sent the searches the base's answerers sent, free,
and `R measure` stops when a new field is neither returned nor named in a
description that comes back. The seventh paid run (2026-12-13) went from 13
to 15 of 15 for $23.65, in two rounds, before that check existed:

| Step | What it cost in the seventh paid run |
|---|---|
| model reading, one agent call | $0.48 |
| baseline check (two runs) | $6.64 |
| judge check | $0.90; nothing when a run of this set with the same judge stored one |
| search phase, one description edit | $0 |
| diagnose, one call, two questions | $0.76 |
| the golden agent writing again the routes of the two questions a field-changing edit aims at | $0.22 |
| one candidate's answer check (two runs) | $6.08 |
| its reruns, which `R decide` ran itself | $0.83 |
| first pass | $15.91 |
| second round: one diagnose, one answer check, five reruns | $7.74 |
| total | $23.65 |

The second round was needed because the first edit added `is_summer_season`
and most answerers never searched for a season, so they never saw it. The
free check now stops there and names the field, the question and the
searches, so the fix (words in the field's description, or the package's
search guide) is made before the answer check, not after it. `R show` prints
what the run has spent so far, by step.

Each `R measure` of an edit appends lines to this set's `routes.jsonl`, one
per question and model version. Commit them with the edit they were written
for (`skills/eval-loop/workflows/improve-quality.md`, step 2.4).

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
