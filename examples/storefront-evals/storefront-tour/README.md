# storefront-tour

Fifteen natural-language questions over the bundled `storefront` package, with
approved goldens, as a worked example of the evaluation loop (`skill:eval-loop`).
Run it to see what an evaluation gives you: a score, what search returned, the
cause of each failure, and pages that show it.

This directory is the **questions and their goldens, and nothing else**. What a
run produces is yours and stays out of this repository.

## What is here

| | |
|---|---|
| `as-received/questions.md` | the questions as authored, the business conventions that arrived with them, and what was clarified later |
| `cases.jsonl` | one question a line, with its golden: the approved value, one query on the model that gives it, and the rubric the judge reads |
| `set.json` | what the set is, its business conventions, and where the goldens come from |

Thirteen goldens hold a value and a query. All 13 queries give their approved
value on the package as it is here. `best-customers` and `avg-discount` have no
single right value: their rubrics list the readings that are right. The set has
no held-out questions.

### Four goldens a person decided

The data settles none of these: each turns on what a word means. The set's owner
decided them on 2026-12-23, and
[`as-received/questions.md`](as-received/questions.md) records it.

| Question | The readings | Decided |
|---|---|---|
| How many orders does the average customer place? | 11.29 over the 974 customers who ordered, the model's own measure; or 11.61 over the 943 who had an order delivered | **11.29**. "Customer means delivered to" applies only when customers are counted |
| How much revenue came from customers who signed up in 2025? | $488,971 from everyone who signed up; or $485,310 without the 12 who were never delivered to | **$488,971**, for the same reason |
| How many transactions did we have in 2025? | 4,789 orders, or 11,018 order lines | **4,789**. A transaction is an order |
| On average, how far below list price do we actually sell? | 5.43% weighted by dollars, 5.41% averaged per line, or $4.75 a line | each is right when the answer says which it used |

## Some of these should fail

A perfect score here would mean the set was not worth running. Three questions
ask for business knowledge, and two of them for knowledge `storefront.malloy`
does not hold. That is the measurement, not a defect in the set.

**Do not fix the model by hand to make them pass.** Let the loop find the gap and
propose the edit. That is what the example shows.

| Question | The business means | The model offers | Why it is hard |
|---|---|---|---|
| What were our summer sales in 2025? | 25 May to 15 September: **$267,423** | a date column and a revenue measure | nothing in the model says what a season is, so an agent reads "summer" as June to August and lands 20% low |
| How many customers do we have? | people the company has **delivered** to: **943** | `customer_count`, which gives 974 through `order_items` and 1,000 on the customers source | nothing in the model speaks of delivery |
| What were net sales in 2025, excluding cancelled and returned items? | **$834,216** | `total_sales`, which counts every line | the agent has to add the `status` filter and not trust the named measure |

The first two goldens write the missing rule in their query, and say in `logic`
that it belongs in the model.

The package's `skill_sets/default/storefront-conventions` guide tells an agent to
decide whether a question wants cancelled and returned lines, and to say which it
used. So several goldens accept a second basis when the answer states it. For
example `top-category` also accepts Outerwear at about $422,373.

`best-customers` is the open one. Nobody defines "best". An answer is right when it
says which measure it took, or shows who leads under several. A confident list with
no measure named is wrong.

### Three words search does not know

`transactions-2025`, `avg-price-paid` and `top-label-items` name a field with a word
a store's analyst would use and the model does not. Without an embedding key, search
matches words, so it may not return the field. The loop's search stage is where such
a miss shows, and a better description is the usual fix.

### One wrong description, left wrong on purpose

`storefront.malloy` describes its `customers` source as "People who have placed
orders". That is false for 26 of the 1,000 rows, which have no order line. It stays:
a model that describes its own table wrongly is part of what the customer question
measures.

## Run it

You need Node 24 or newer, Python 3.11 or newer, the DuckDB command (`duckdb`) and the
`claude` command, signed in. An improve run edits the model, so work on a copy. From
the root of a clone of this repository:

```bash
W=~/.malloy-eval/storefront-tour
mkdir -p $W/loop && cp -R examples/storefront $W/storefront
(cd $W/storefront && git init -q . && git add -A && git commit -qm "storefront as shipped")

cat > $W/publisher.config.json <<EOF
{"environments": [{"name": "local", "connections": [],
  "packages": [{"name": "storefront", "location": "$W/storefront"}]}]}
EOF
cat > $W/loop/loop.toml <<EOF
target      = "storefront"
environment = "local"
package     = "storefront"
model_path  = "storefront.malloy"
repo        = "$W/storefront"
publisher   = "http://localhost:4000"
mcp_url     = "http://localhost:4040/mcp"
rows        = "rows"
answerer    = "sonnet"
judge       = "sonnet"
parallel    = 4
EOF

# In a second terminal, and leave it running:
npx @malloy-publisher/server@latest --config $W/publisher.config.json --root $W --watch-env local --init
```

Then import the questions and measure:

```bash
S=skills/eval-loop/scripts
python3 $S/loop_host_local.py import-set --loop $W/loop --set examples/storefront-evals/storefront-tour \
    --approved-by "the set's owner"
python3 $S/loop.py next --loop $W/loop --kind measure_quality   # again, without --kind, until it says the run is over
python3 $S/loop.py status --loop $W/loop
```

Fifteen questions are answered three times each and judged. To improve the model, leave
out `--kind`: `next` then also asks you, or the agent that conducts the run, for a
finding about each failure and for one small edit at a time.
[`small-loop.md`](../../../skills/eval-loop/reference/small-loop.md) is the guide.

The pages that show every run are a package:
[`skills/eval-loop/SKILL.md`](../../../skills/eval-loop/SKILL.md), "See the results".

## Your own questions

The `eval-loop` skill's `reference/import.md` says how to turn questions in any shape into a set like this one.
